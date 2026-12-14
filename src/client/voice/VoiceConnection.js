'use strict';

// WebRTC-голос для lolka.js.
//
// lolka voice работает через WebRTC (как клиенты lolka), а не через Discord UDP. Транспорт – встроенное
// нативное ядро lolka-voice (libdatachannel + Opus, бинари внутри пакета): ffmpeg -> Ogg/Opus -> RTP -> SRTP.
// Пейсинг, RTP и отправка идут в нативном потоке, JS на пакет не выполняется. Сигналинг (JSON-RPC поверх
// WebSocket), SDP голосового сервера, транспорты и приём – во вложенном слое `_lolka_voice` (VoiceSession); здесь
// остаётся то, что видит пользователь: адаптер и op 4, rejoin, переезды, kick grace, `play`/`subscribe`, события.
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
const { OpusPlayback } = require('./media/OpusPlayback');
const { Receiver, RemoteAudioTrack } = require('./media/Receiver');

const DEFAULT_KICK_GRACE_MS = 5000;

const NO_COUNTERS = Object.freeze({
  packetsSent: 0,
  bytesSent: 0,
  underruns: 0,
  lateTicks: 0,
  bursts: 0,
  resyncs: 0,
  silentSkipped: 0,
  drops: 0,
  skipped: 0,
});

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

    this._session = null; // VoiceSession текущего голосового сервера
    this._wantReceive = Boolean(receive);
    this._canPlay = false;
    // отправитель в ядре: часы и RTP-состояние переживают play() и переезд на другой голосовой сервер
    this._player = new (ensureVoiceDeps().voice.SendPlayer)();
    this._playback = null; // текущий собственный источник (OpusPlayback)
    this._subscription = null; // подписка на плеер (PlayerSubscription), вместо собственного источника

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

    try {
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
    } catch (error) {
      // адаптер не создался: отправитель в ядре уже есть и без владельца не закроется
      this._player.close();
      throw error;
    }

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
    const session = this._createSession();
    this._session = session;
    try {
      await session.start();
    } catch (error) {
      // сессия при сбое старта закрылась сама; устаревшая (переезд, destroy) уже закрыта нами
      if (this._session === session) {
        this._session = null;
        this.receiver._sessionClosed();
      }
      throw error;
    }
    if (migration !== this._migration || this._destroyed) throw new Error('voice session superseded');
    // проигрывать можно, как только есть send-сессия; отправитель переживает смену голосового сервера
    this._canPlay = true;
  }

  /**
   * Сессия с текущим голосовым сервером: сигналинг, транспорты, produce, приём (во вложенном слое). Колбэки
   * устаревшей сессии (уже закрытой переездом) игнорируются.
   */
  _createSession() {
    const { voice } = ensureVoiceDeps();
    const current = () => this._session === session && !this._destroyed;
    const session = new voice.VoiceSession({
      endpoint: this.endpoint,
      token: this.token,
      name: `lolka-${this.guildId}`,
      player: this._player,
      receive: this._wantReceive,
      recvRebuildThreshold: VoiceConnection.recvRebuildThreshold,
      // кик, обрыв сигналинга или потеря голосового транспорта: при переезде за ним сразу следует новый Voice Server Update
      onClosed: () => {
        if (current()) this._scheduleKickDestroy();
      },
      onTrack: remote => {
        if (!current()) return;
        const track = new RemoteAudioTrack(remote);
        this.receiver._trackAdded(track);
        this.emit('track', track, track.userId, track.producerId);
      },
      onTrackEnded: remote => {
        const track = this.receiver.tracks.get(remote.producerId);
        if (track && track._remote === remote) this.receiver._trackClosed(track);
      },
      onSpeaking: (userId, speaking) => {
        if (current()) this.emit('speaking', userId, speaking);
      },
      onError: error => {
        if (current() && this.listenerCount('error') > 0) this.emit('error', error);
      },
    });
    return session;
  }

  /**
   * Включить приём (идемпотентно): recv-транспорт, getProducers и consume всех аудио-продюсеров, дальше consume
   * на каждый newProducer. Раз включённый, приём живёт до конца сессии: закрыть консьюмер на сервере нельзя.
   * Пока сессия не поднялась, запрос запоминается и выполняется при старте.
   */
  _enableReceive() {
    if (this._destroyed) return;
    this._wantReceive = true;
    this._session?.requestReceive();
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
    this._playback = playback;
    this._player.play(playback.pump, error => this._onPlayEnd(playback, error));
    this.emit('playing');
  }

  // Источник доигран (после хвоста) или сломался; не вызывается после stop() и play() поверх.
  _onPlayEnd(playback, error) {
    if (this._playback !== playback) return;
    this._playback = null;
    try {
      if (error && this.listenerCount('error') > 0) this.emit('error', error);
    } finally {
      this.emit('idle');
    }
  }

  /**
   * Остановить текущее воспроизведение и снять подписку на плеер.
   * Хвост тишины уходит как при паузе; события `'idle'` нет.
   */
  stop() {
    this._subscription?.unsubscribe();
    this._player.stop();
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
    const feed = player._ensureFeed();
    existing?.unsubscribe();
    this._player.stop();
    this._playback = null;
    this._player.follow(feed);
    const subscription = player._subscribe(this);
    this._subscription = subscription;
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
    this._player.leave();
  }

  /** Отправитель может сейчас слать звук трансляции: открыт транспорт, нет паузы соединения. @internal */
  get _canSend() {
    return this._player.playable;
  }

  /**
   * Поставить воспроизведение на паузу: в эфир не уходит ни одного пакета. При подписке на плеер
   * пауза касается только этого соединения.
   * @returns {boolean} Изменилось ли состояние
   */
  pause() {
    return !this._player.closed && this._player.pause();
  }

  /**
   * Продолжить воспроизведение с того же места (при подписке на плеер – с текущего места плеера).
   * @returns {boolean} Изменилось ли состояние
   */
  resume() {
    return !this._player.closed && this._player.resume();
  }

  /** Алиас {@link VoiceConnection#resume}. */
  unpause() {
    return this.resume();
  }

  /** Воспроизведение на паузе. */
  get paused() {
    return !this._player.closed && this._player.paused;
  }

  /**
   * Счётчики отправки и состояние: packetsSent, bytesSent, underruns, lateTicks, bursts, resyncs,
   * silentSkipped, drops, skipped (кадры плеера, пропущенные из-за отставания), а также playing, paused,
   * subscribed, queuedFrames, transportState, receiving, consumers.
   * @returns {Object}
   */
  stats() {
    const session = this._session;
    const closed = this._player.closed;
    const counters = closed ? NO_COUNTERS : this._player.stats();
    return {
      state: this.state,
      playing: !closed && this._player.playing,
      paused: this.paused,
      subscribed: Boolean(this._subscription),
      queuedFrames: counters.queuedFrames ?? 0,
      transportState: session?.transportState ?? null,
      receiving: Boolean(session?.receiving),
      consumers: session?.consumers.size ?? 0,
      packetsSent: counters.packetsSent,
      bytesSent: counters.bytesSent,
      underruns: counters.underruns,
      lateTicks: counters.lateTicks,
      bursts: counters.bursts,
      resyncs: counters.resyncs,
      silentSkipped: counters.silentSkipped,
      drops: counters.drops,
      skipped: counters.skipped,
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
    this._player.close();
    this._canPlay = false;
    this.receiver._destroy();
    if (!this._readyAnnounced) this._readyReject(new Error('voice connection destroyed'));
    const byGuild = connections.get(this._owner);
    if (byGuild?.get(this.guildId) === this) byGuild.delete(this.guildId);
  }

  /** Закрыть сессию с текущим голосовым сервером, не трогая отправитель: к нему подключится новая сессия. */
  _closeSession() {
    const session = this._session;
    this._session = null;
    session?.close().catch(() => {});
    this.receiver._sessionClosed();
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
