'use strict';

// WebRTC-голос для lolka.js.
//
// lolka voice работает через WebRTC (как клиенты lolka), а не через Discord UDP. Транспорт —
// node-datachannel (libdatachannel) без libwebrtc: ffmpeg -> Ogg/Opus -> RTP -> SRTP. Сигналинг —
// простой JSON-RPC поверх WebSocket (VoiceSignaling), SDP для mediasoup собираем сами (media/sdp.js).
//
// Публичный API в духе @discordjs/voice:
//   const conn = joinVoiceChannel({ channelId, guildId, adapterCreator });
//   await conn.awaitReady();
//   conn.play('song.mp3');                       // путь к файлу или Readable-поток
//   conn.pause(); conn.resume();                 // после короткого хвоста тишины пакетов нет
//   conn.subscribe(player);                      // один трек из createAudioPlayer() во многих каналах
//   conn.on('track', (track, userId) => {});     // приём чужого звука (RemoteAudioTrack), включает приём
//   conn.receiver.subscribe(userId);             // Readable с Opus-пакетами участника, включает приём
//   conn.destroy();

const EventEmitter = require('node:events');
const { ensureVoiceDeps } = require('./media/deps');
const { VoiceSignaling } = require('./VoiceSignaling');
const { opusFromCaps, produceRtpParameters } = require('./media/caps');
const { NativeSendTransport } = require('./media/NativeTransport');
const { OpusPlayback } = require('./media/OpusPlayback');
const { Sender } = require('./media/Sender');
const { Receiver, RecvSession } = require('./media/Receiver');
const { RtpStream, randomU32 } = require('./media/rtp');

const DEFAULT_KICK_GRACE_MS = 5000;

// Живые соединения: owner (голосовой менеджер клиента) -> guildId -> соединение. Повторный
// joinVoiceChannel переиспользует соединение через rejoin(); разные клиенты не пересекаются.
const defaultOwner = {};
const connections = new WeakMap();

function ownerOf(adapterCreator) {
  return adapterCreator?.voiceManager ?? defaultOwner;
}

/**
 * Активное голосовое соединение в канале.
 * @extends {EventEmitter}
 */
class VoiceConnection extends EventEmitter {
  constructor({ channelId, guildId, adapterCreator, selfMute = false, selfDeaf = false, receive = false }) {
    super();
    if (!channelId || !guildId || typeof adapterCreator !== 'function') {
      throw new TypeError('joinVoiceChannel requires { channelId, guildId, adapterCreator }');
    }
    ensureVoiceDeps();

    this._owner = ownerOf(adapterCreator);
    this.channelId = channelId;
    this.guildId = guildId;
    this.state = 'connecting';

    this.sessionId = null;
    this.token = null;
    this.endpoint = null;

    this._signaling = null;
    this._opus = null; // Opus и расширения из router caps текущей сессии
    this._sendTransport = null;
    this._sink = null; // получатель пакетов плеера: send-транспорт + RTP-поток текущей сессии
    this._recv = null; // RecvSession: появляется только когда приём запрошен
    this._recvPromise = null;
    this._wantReceive = Boolean(receive);
    this._canPlay = false;
    this._sender = new Sender(); // часы и отправка в пейсере; переживает play() и переезд
    this._playback = null; // текущий источник; к отправителю при переезде подключается новый sink
    this._subscription = null; // подписка на плеер (PlayerSubscription), вместо собственного источника
    this._startPending = 0;
    this._sender.on('failure', error => {
      if (this.listenerCount('error') > 0) this.emit('error', error);
    });
    this._sender.on('idle', playback => {
      if (this._playback !== playback) return;
      this._playback = null;
      this.emit('idle');
    });

    /**
     * Приёмник чужого звука: `subscribe(userId)` и треки участников. Пока приём не запрошен
     * (`receive: true`, слушатель 'track' или `subscribe`), recv-транспорта и consume нет.
     * @type {Receiver}
     */
    this.receiver = new Receiver(this);
    this.on('newListener', event => {
      if (event === 'track') this._enableReceive();
    });

    this._kickTimer = null;
    this._started = false;
    this._destroyed = false;
    this._migration = 0; // счётчик переездов: результат устаревшего старта/переезда игнорируется
    this._readyAnnounced = false;
    this._roomChanged = false;
    this._stateReceived = false;

    let readyResolve;
    let readyReject;
    this._ready = new Promise((res, rej) => {
      readyResolve = res;
      readyReject = rej;
    });
    this._ready.catch(() => {}); // не роняем процесс, если никто не ждёт
    this._readyResolve = readyResolve;
    this._readyReject = readyReject;

    this._selfMute = Boolean(selfMute);
    this._selfDeaf = Boolean(selfDeaf);

    this._adapter = adapterCreator({
      onVoiceStateUpdate: data => {
        this.sessionId = data.session_id;
        if (data.channel_id === null || data.channel_id === undefined) {
          if (this._stateReceived) this.destroy();
          return;
        }
        this._stateReceived = true;
        const channelId = String(data.channel_id);
        if (channelId !== String(this.channelId)) {
          this.channelId = channelId;
          if (this._started) this._roomChanged = true;
        }
      },
      onVoiceServerUpdate: data => {
        // Повторный Voice Server Update у уже поднятого соединения приходит, когда голосовой сервер
        // канала сменили вручную (SetChannelVoiceServer -> migrateBotParticipant) или назначенный
        // сервер нездоров и бот повторил op 4; также после перемещения бота в другой канал (тот же
        // endpoint, но новая комната). Failover мёртвого сервера сюда не приходит — он только кикает.
        // Смена одного лишь токена сессию не трогает: бэкенд перевыпускает его на каждый
        // Voice State Update (например, при self_mute).
        const serverChanged =
          this._started && Boolean(data.endpoint) && (data.endpoint !== this.endpoint || this._roomChanged);
        this.token = data.token;
        if (data.endpoint || !this._started) this.endpoint = data.endpoint;
        if (serverChanged) {
          this._roomChanged = false;
          this._migrate();
        } else {
          this._maybeStart();
        }
      },
      // Шард отключился безвозвратно: полный локальный teardown без op 4 и без adapter.destroy().
      destroy: () => {
        if (this._destroyed) return;
        this._destroyed = true;
        this.state = 'destroyed';
        this._finalize();
        this.emit('destroyed');
      },
    });

    this._sendState(channelId);
  }

  _sendState(channelId) {
    // Op 4 — Voice State Update (просим сервер подключить нас к каналу).
    return this._adapter.sendPayload({
      op: 4,
      d: { guild_id: this.guildId, channel_id: channelId, self_mute: this._selfMute, self_deaf: this._selfDeaf },
    });
  }

  /**
   * Переместить соединение в другой канал (или обновить mute/deaf) без пересоздания.
   * @param {Object} options
   * @param {string} [options.channelId] ID нового голосового канала
   * @param {boolean} [options.selfMute]
   * @param {boolean} [options.selfDeaf]
   * @returns {boolean} Удалось ли отправить op 4
   */
  rejoin({ channelId = this.channelId, selfMute = this._selfMute, selfDeaf = this._selfDeaf } = {}) {
    if (this._destroyed) throw new Error('voice connection is destroyed');
    this._selfMute = Boolean(selfMute);
    this._selfDeaf = Boolean(selfDeaf);
    return this._sendState(channelId);
  }

  /** Дождаться готовности соединения (WebRTC поднят). */
  awaitReady(timeout = 30000) {
    let timer;
    const timeoutPromise = new Promise((_, rej) => {
      timer = setTimeout(() => rej(new Error('voice connection timeout')), timeout);
    });
    return Promise.race([this._ready, timeoutPromise]).finally(() => clearTimeout(timer));
  }

  async _maybeStart() {
    if (this._started || this._destroyed || !this.token || !this.endpoint) return;
    this._started = true;
    const migration = this._migration;
    try {
      await this._start(migration);
      // Пока поднимались, голосовой сервер сменился — исход этого старта уже не важен,
      // готовность объявит _migrate.
      if (migration !== this._migration) return;
      this._markReady();
    } catch (error) {
      if (migration !== this._migration || this._destroyed) return;
      this._readyReject(error);
      if (this.listenerCount('error') > 0) this.emit('error', error);
      this.destroy();
    }
  }

  /** Соединение поднято: `ready` и awaitReady() срабатывают один раз, даже после переездов. */
  _markReady() {
    this.state = 'ready';
    if (this._readyAnnounced) return;
    this._readyAnnounced = true;
    this.emit('ready');
    this._readyResolve();
  }

  _signalingUrl() {
    let ep = this.endpoint || '';
    if (!ep.includes('://')) ep = `ws://${ep}`;
    return `${ep}${ep.includes('?') ? '&' : '?'}token=${this.token}`;
  }

  /**
   * Голосовой сервер сменился — пересобираем сессию на новом endpoint. Исходящий трек
   * сохраняется, поэтому текущее воспроизведение не прерывается.
   */
  async _migrate() {
    if (this._destroyed) return;
    const migration = ++this._migration;
    this.state = 'connecting';
    this._closeSession();
    try {
      await this._start(migration);
      if (migration !== this._migration || this._destroyed) return;
      this._markReady();
    } catch (error) {
      if (migration !== this._migration || this._destroyed) return;
      this._readyReject(error);
      if (this.listenerCount('error') > 0) this.emit('error', error);
      this.destroy();
    }
  }
  async _start(migration) {
    this._startPending++;
    try {
      await this._startSession(migration);
    } finally {
      this._startPending--;
    }
  }

  async _startSession(migration) {
    const check = () => {
      if (migration !== this._migration || this._destroyed) throw new Error('voice session superseded');
    };
    const signaling = new VoiceSignaling(
      this._signalingUrl(),
      (method, data) => {
        // Уведомления от уже заменённого сигналинга (прежний голосовой сервер) игнорируем —
        // иначе его запоздалый `kicked` уничтожил бы переехавшее соединение.
        if (this._signaling !== signaling) return undefined;
        return this._onNotification(method, data);
      },
      () => {
        if (this._signaling === signaling) this._scheduleKickDestroy();
      },
    );
    this._signaling = signaling;
    await signaling.connect();
    check();

    const routerRtpCapabilities = await signaling.request('getRouterRtpCapabilities', {});
    check();
    const opus = opusFromCaps(routerRtpCapabilities);
    this._opus = opus;

    const ssrc = randomU32();
    const cname = `lolka-${randomU32().toString(36)}`;
    const transport = await this._createSendTransport(check, { opus, ssrc, cname });

    // Проигрывать можно, как только есть send-сессия; плеер переживает смену голосового сервера.
    this._canPlay = true;
    await signaling.request('produce', {
      transportId: transport.params.id,
      kind: 'audio',
      rtpParameters: produceRtpParameters({ opus, ssrc, cname }),
      appData: { source: 'mic' },
    });
    check();
    const rtp = new RtpStream({ pt: opus.pt, mid: '0', midId: opus.midId, levelId: opus.levelId, ssrc });
    this._sink = {
      get ready() {
        return transport.ready;
      },
      send: (payload, samples, silent, marker) => transport.send(rtp.packet(payload, samples, { silent, marker })),
    };
    this._sender.setSink(this._sink);

    if (this._wantReceive) await (this._recvPromise ?? this._startReceive(check));
  }

  async _createSendTransport(check, { opus, ssrc, cname }) {
    const signaling = this._signaling;
    const params = await signaling.request('createWebRtcTransport', { direction: 'send', bwe: false });
    check();
    const transport = new NativeSendTransport({ name: `lolka-send-${this.guildId}`, params, opus, ssrc, cname });
    this._sendTransport = transport;
    await transport.connect((method, data) => signaling.request(method, data));
    check();
    return transport;
  }

  /**
   * Включить приём (идемпотентно): recv-транспорт, getProducers и consume всех аудио-продюсеров,
   * дальше consume на каждый newProducer. Раз включённый, приём живёт до конца сессии:
   * закрыть консьюмер на сервере нельзя.
   */
  _enableReceive() {
    if (this._destroyed) return;
    this._wantReceive = true;
    if (!this._opus || !this._signaling || this._recv) return;
    const migration = this._migration;
    this._startReceive(() => {
      if (migration !== this._migration || this._destroyed) throw new Error('voice session superseded');
    }).catch(error => {
      // во время старта ошибку приёма отдаёт сам старт (и уничтожает соединение), второй раз не эмитим
      if (this._startPending > 0 || migration !== this._migration || this._destroyed) return;
      if (this.listenerCount('error') > 0) this.emit('error', error);
    });
  }

  _startReceive(check) {
    const signaling = this._signaling;
    const session = new RecvSession({
      request: (method, data) => signaling.request(method, data),
      opus: this._opus,
      name: `lolka-${this.guildId}`,
      receiver: this.receiver,
      maxClosedSections: VoiceConnection.recvRebuildThreshold,
      onTrack: track => this.emit('track', track, track.userId, track.producerId),
      onError: error => {
        if (this._recv === session && this.listenerCount('error') > 0) this.emit('error', error);
      },
    });
    this._recv = session;
    this._recvPromise = (async () => {
      await session.start();
      check();
      const { producers } = await signaling.request('getProducers', {});
      check();
      for (const p of producers) await this._consume(session, p.producerId, p.userId, p.kind, p.peerId);
    })().catch(error => {
      // неудачное включение не залипает: следующий запрос приёма попробует снова
      if (this._recv === session) {
        this._recv = null;
        this._recvPromise = null;
      }
      session.close();
      throw error;
    });
    return this._recvPromise;
  }

  async _consume(session, producerId, userId, kind, peerId) {
    if (kind !== 'audio' || this._recv !== session) return;
    try {
      await session.consume(producerId, userId, peerId);
    } catch (error) {
      if (this._recv === session && !session.closed && this.listenerCount('error') > 0) this.emit('error', error);
    }
  }

  async _onNotification(method, data) {
    if (method === 'newProducer') {
      if (this._recv) await this._consume(this._recv, data.producerId, data.userId, data.kind, data.peerId);
    } else if (method === 'producerClosed') {
      if (data.producerId) this._recv?.producerClosed(data.producerId);
    } else if (method === 'peerClosed') {
      this._recv?.peerClosed(data.peerId);
    } else if (method === 'consumerClosed') {
      this._recv?.consumerClosed(data.consumerId);
    } else if (method === 'peerTalking') {
      this.emit('speaking', String(data.userId), true);
    } else if (method === 'peerStoppedTalking') {
      this.emit('speaking', String(data.userId), false);
    } else if (method === 'kicked') {
      this._scheduleKickDestroy();
    }
  }

  /**
   * Сервер кикнул нас (или сигналинг оборвался). При перемещении бота в другой канал за киком сразу
   * следует переезд, поэтому уничтожаем соединение только если за grace-период переезда не было.
   */
  _scheduleKickDestroy() {
    if (this._destroyed) return;
    const migration = this._migration;
    clearTimeout(this._kickTimer);
    this._kickTimer = setTimeout(() => {
      this._kickTimer = null;
      if (!this._destroyed && migration === this._migration) this.destroy();
    }, VoiceConnection.kickGraceMs);
    this._kickTimer.unref?.();
  }

  /**
   * Проиграть аудио в канал. Opus уходит в SFU без декодирования и повторного кодирования
   * (для `'arbitrary'` ffmpeg один раз кодирует вход в Opus).
   * @param {string|import('node:stream').Readable} input Путь к файлу или Readable-поток.
   * @param {Object} [options]
   * @param {'arbitrary'|'raw'|'ogg/opus'|'webm/opus'|'opus'} [options.inputType='arbitrary'] Формат входа:
   * любой через ffmpeg, PCM s16le 48 кГц стерео без заголовка через ffmpeg, Ogg/Opus или WebM/Opus без ffmpeg,
   * объектный поток готовых Opus-пакетов.
   * @param {number} [options.bitrate=128] Битрейт кодирования в кбит/с (только для `'arbitrary'` и `'raw'`).
   */
  play(input, { inputType, bitrate } = {}) {
    if (!this._canPlay || this._destroyed) throw new Error('voice connection is not ready');
    this.stop();
    const playback = new OpusPlayback(input, { inputType, bitrate });
    playback.on('error', error => {
      if (this._playback !== playback) return;
      this._playback = null;
      this._sender.detach();
      // как в 0.4.4: после ошибки источника соединение сообщает 'idle'
      setImmediate(() => this.emit('idle'));
      if (this.listenerCount('error') > 0) this.emit('error', error);
    });
    this._playback = playback;
    this._sender.attach(playback);
    this.emit('playing');
  }

  /**
   * Остановить текущее воспроизведение и снять подписку на плеер.
   * Хвост тишины уходит как при паузе; события `'idle'` нет.
   */
  stop() {
    this._subscription?.unsubscribe();
    this._sender.detach();
    this._playback = null;
  }

  /**
   * Подписаться на плеер (`createAudioPlayer()`): канал играет то, что играет плеер, с текущего места.
   * Один плеер можно подписать на сколько угодно соединений, у соединения подписка одна: новая снимает
   * прежнюю. Собственное проигрывание (`play()`) останавливается без события `'idle'`.
   * @param {import('./AudioPlayer').AudioPlayer} player
   * @returns {import('./AudioPlayer').PlayerSubscription|undefined} `undefined` у уничтоженного соединения
   */
  subscribe(player) {
    if (!player || typeof player._subscribe !== 'function') throw new TypeError('subscribe() requires an audio player');
    if (this._destroyed) return undefined;
    const existing = this._subscription;
    if (existing && existing.player === player) return existing;
    existing?.unsubscribe();
    this._sender.detach();
    this._playback = null;
    const subscription = player._subscribe(this);
    this._subscription = subscription;
    this._sender.attachTap(subscription.tap);
    return subscription;
  }

  /**
   * Текущая подписка на плеер. Состояние соединения (`state`) здесь строка, поэтому подписка лежит
   * отдельно, а не в `state.subscription`, как в @discordjs/voice.
   * @type {import('./AudioPlayer').PlayerSubscription|undefined}
   */
  get subscription() {
    return this._subscription ?? undefined;
  }

  /** @internal Вызывает `PlayerSubscription#unsubscribe()`. */
  _onSubscriptionRemoved(subscription) {
    if (this._subscription !== subscription) return;
    this._subscription = null;
    this._sender.detachTap();
  }

  /**
   * Поставить воспроизведение на паузу: в эфир не уходит ни одного пакета. При подписке на плеер
   * пауза касается только этого соединения.
   * @returns {boolean} Изменилось ли состояние
   */
  pause() {
    return this._sender.pause();
  }

  /**
   * Продолжить воспроизведение с того же места (при подписке на плеер – с текущего места плеера).
   * @returns {boolean} Изменилось ли состояние
   */
  resume() {
    return this._sender.resume();
  }

  /** Алиас {@link VoiceConnection#resume}. */
  unpause() {
    return this.resume();
  }

  /** Воспроизведение на паузе. */
  get paused() {
    return this._sender.paused;
  }

  /**
   * Счётчики отправки и состояние: packetsSent, bytesSent, underruns, lateTicks, bursts, resyncs,
   * silentSkipped, drops, skipped (кадры плеера, пропущенные из-за отставания), а также playing, paused,
   * subscribed, queuedFrames, transportState, receiving, consumers.
   * @returns {Object}
   */
  stats() {
    const playback = this._playback;
    return {
      state: this.state,
      playing: Boolean(playback && !playback.finished),
      paused: this.paused,
      subscribed: Boolean(this._subscription),
      queuedFrames: playback?.queued ?? 0,
      transportState: this._sendTransport?.state ?? null,
      receiving: Boolean(this._recv),
      consumers: this._recv?.consumerCount ?? 0,
      ...this._sender.counters,
    };
  }

  /** Выйти из канала и освободить ресурсы. */
  destroy() {
    if (this._destroyed) return;
    this._destroyed = true;
    this.state = 'destroyed';
    try {
      this._adapter?.sendPayload({
        op: 4,
        d: { guild_id: this.guildId, channel_id: null, self_mute: false, self_deaf: false },
      });
    } catch {
      // ignore
    }
    this._finalize();
    try {
      this._adapter?.destroy();
    } catch {
      // ignore
    }
    this.emit('destroyed');
  }

  _finalize() {
    clearTimeout(this._kickTimer);
    this._kickTimer = null;
    this.stop();
    this._closeSession();
    this._sender.destroy();
    this._canPlay = false;
    this.receiver._destroy();
    if (!this._readyAnnounced) this._readyReject(new Error('voice connection destroyed'));
    const byGuild = connections.get(this._owner);
    if (byGuild?.get(this.guildId) === this) byGuild.delete(this.guildId);
  }

  /** Закрыть сессию с текущим голосовым сервером, не трогая плеер: его sink заменит новая сессия. */
  _closeSession() {
    this._sender.setSink(null);
    this._sink = null;
    this._recv?.close();
    this._recv = null;
    this._recvPromise = null;
    this._sendTransport?.close();
    this._sendTransport = null;
    this._opus = null;
    this._signaling?.close();
    this._signaling = null;
  }
}

/**
 * Подключиться к голосовому каналу.
 * @param {Object} options
 * @param {string} options.channelId ID голосового канала
 * @param {string} options.guildId ID сервера
 * @param {Function} options.adapterCreator `guild.voiceAdapterCreator`
 * @param {boolean} [options.selfMute=false]
 * @param {boolean} [options.selfDeaf=false]
 * @param {boolean} [options.receive=false] Сразу включить приём чужого звука (иначе он включается
 * слушателем 'track' или `receiver.subscribe()`)
 * @returns {VoiceConnection}
 */
function joinVoiceChannel(options) {
  const owner = ownerOf(options.adapterCreator);
  let byGuild = connections.get(owner);
  const existing = byGuild?.get(options.guildId);
  if (existing && !existing._destroyed) {
    existing.rejoin({ channelId: options.channelId, selfMute: options.selfMute, selfDeaf: options.selfDeaf });
    if (options.receive) existing._enableReceive();
    return existing;
  }
  const connection = new VoiceConnection(options);
  if (!byGuild) {
    byGuild = new Map();
    connections.set(owner, byGuild);
  }
  byGuild.set(options.guildId, connection);
  return connection;
}

/**
 * How long (ms) the connection survives a kick or a lost signaling socket waiting for a move.
 * @type {number}
 */
VoiceConnection.kickGraceMs = DEFAULT_KICK_GRACE_MS;

/**
 * How many closed (`m=audio 0`) receive sections a connection tolerates before it rebuilds its receive
 * transport (consuming the active participants again; tracks and subscriptions survive).
 * @type {number}
 */
VoiceConnection.recvRebuildThreshold = 128;

module.exports = { VoiceConnection, joinVoiceChannel };
