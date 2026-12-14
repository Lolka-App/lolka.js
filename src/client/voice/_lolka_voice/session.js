'use strict';

// Сессия голоса с одним голосовым сервером: сигналинг, send-транспорт, produce, приём.
// Это то, что в lolka.js 0.5.0 лежало в VoiceConnection (_startSession, _createSendTransport, _startReceive,
// _consume, _onNotification). Соединение (VoiceConnection) остаётся у владельца: адаптер, op 4, rejoin, kick grace.
//
// `onClosed(reason)` вызывается, когда сессия закончилась не по инициативе владельца: `'kicked'` (сервер выкинул
// пира, например при переезде в другой канал) или `'disconnected'` (оборвался сигналинг либо пропал уже поднятый транспорт: UDP до сервера не ходит).
//
// Порядок старта – как `_startSession` в lolka.js: сигналинг, router caps, send-транспорт, produce, отправитель,
// приём (если запрошен). Отправитель (`SendPlayer`) принадлежит владельцу и переживает сессии: сессия только
// подключает к нему свой send-трек и отключает при закрытии.

const { debuglog } = require('node:util');
const { randomBytes } = require('node:crypto');
const { opusFromCaps, produceRtpParameters } = require('./caps');
const { getRuntime } = require('./events');
const { SendPlayer } = require('./player');
const { RecvSession, DEFAULT_MAX_CLOSED_SECTIONS } = require('./receive');
const { Signaling } = require('./signaling');
const { SendTransport } = require('./transport');

const debug = debuglog('lolkajs-voice');

const randomU32 = () => randomBytes(4).readUInt32BE(0);

class VoiceSession {
  /**
   * @param {Object} options
   * @param {string} options.endpoint адрес голосового сервера
   * @param {string} options.token
   * @param {string} [options.name] префикс имён нативных Peer
   * @param {SendPlayer} [options.player] отправитель владельца; без него сессия создаёт и закрывает свой
   * @param {boolean} [options.receive] включить приём сразу при старте
   * @param {number} [options.recvRebuildThreshold] сколько закрытых секций терпит recv-транспорт до пересоздания
   * @param {number} [options.requestTimeoutMs]
   * @param {number} [options.disconnectedGraceMs] сколько поднятый транспорт терпит `disconnected` до потери
   * @param {(reason: 'kicked' | 'disconnected') => void} [options.onClosed]
   * @param {(remote: import('./receive').RemoteAudio) => void} [options.onTrack]
   * @param {(remote: import('./receive').RemoteAudio) => void} [options.onTrackEnded]
   * @param {(userId: string, speaking: boolean) => void} [options.onSpeaking]
   * @param {(error: Error) => void} [options.onError] ошибки фоновых операций и колбэков владельца
   * @param {{ core: Object, router: Object }} [options.runtime] ядро и маршрутизатор (подмена в тестах)
   */
  constructor({
    endpoint,
    token,
    name = 'lolka',
    player = null,
    receive = false,
    recvRebuildThreshold = DEFAULT_MAX_CLOSED_SECTIONS,
    requestTimeoutMs = 15000,
    disconnectedGraceMs,
    onClosed,
    onTrack,
    onTrackEnded,
    onSpeaking,
    onError,
    runtime = getRuntime(),
  }) {
    this._runtime = runtime;
    this._endpoint = endpoint;
    this._token = token;
    this._name = name;
    this._recvRebuildThreshold = recvRebuildThreshold;
    this._requestTimeoutMs = requestTimeoutMs;
    this._disconnectedGraceMs = disconnectedGraceMs;
    this._onClosed = onClosed;
    this._onTrack = onTrack;
    this._onTrackEnded = onTrackEnded;
    this._onSpeaking = onSpeaking;
    this._onError = onError;
    this.player = player ?? new SendPlayer({ runtime });
    this._ownPlayer = player === null;

    this.signaling = null;
    this.sendTransport = null;
    this.opus = null;
    this._recv = null;
    this._receiveWanted = Boolean(receive);
    this._receiving = false;
    this._producersSynced = false;
    this._receiveChain = Promise.resolve();
    this._started = false;
    this._closeNotified = false;
    this._pendingClose = null;
    this._closed = false;
  }

  get endpoint() {
    return this._endpoint;
  }

  get token() {
    return this._token;
  }

  /** Включён ли приём чужого звука (создан recv-транспорт). */
  get receiving() {
    return this._receiving;
  }

  /** Живые консьюмеры по producerId. */
  get consumers() {
    return this._recv ? this._recv.consumers : new Map();
  }

  /** Состояние send-транспорта или `null`, пока его нет. */
  get transportState() {
    return this.sendTransport ? this.sendTransport.state : null;
  }

  /**
   * Включить приём чужого звука (идемпотентно). Приём, однажды включённый, остаётся до конца сессии:
   * на сервере нельзя закрыть consumer. Ошибка включения уходит в `onError`; следующий запрос попробует снова.
   */
  requestReceive() {
    this._receiveWanted = true;
    // приём без синхронизации со списком продюсеров (getProducers упал) повторяется: consume уже дедуплицирует
    if (!this._started || this._closed || (this._receiving && this._producersSynced)) return;
    this.enableReceive().catch(error => {
      if (!this._closed) this._fail(error);
    });
  }

  _signalingUrl() {
    let endpoint = this._endpoint || '';
    if (!endpoint.includes('://')) endpoint = `ws://${endpoint}`;
    return `${endpoint}${endpoint.includes('?') ? '&' : '?'}token=${this._token}`;
  }

  _request(method, data) {
    const signaling = this.signaling;
    if (!signaling) return Promise.reject(new Error('voice signaling closed'));
    return signaling.request(method, data);
  }

  _check() {
    if (this._closed) throw new Error('voice connection was closed while starting');
  }

  // Колбэк владельца не должен ломать сессию: ошибка уходит в onError (или в debug).
  _safe(callback, ...args) {
    if (!callback) return;
    try {
      callback(...args);
    } catch (error) {
      this._fail(error);
    }
  }

  _fail(error) {
    if (this._onError) {
      try {
        this._onError(error);
      } catch (inner) {
        debug('onError failed: %s', inner?.message);
      }
    } else {
      debug('voice session error: %s', error?.message);
    }
  }

  async start() {
    try {
      await this._start();
    } catch (error) {
      // любой сбой (в том числе закрытие во время старта): добиваем всё, что успело подняться –
      // сигналинг, транспорты, «призрачный» пир в SFU
      const closedMeanwhile = this._closed;
      this._closed = true;
      await this._cleanup();
      if (closedMeanwhile) throw new Error('voice connection was closed while starting', { cause: error });
      throw error;
    }
    this._started = true;
    // requestReceive() мог прийти между проверкой в _start() и этой строкой
    if (this._pendingClose === null && this._receiveWanted && !(this._receiving && this._producersSynced)) this.requestReceive();
    const pending = this._pendingClose;
    this._pendingClose = null;
    if (pending !== null) this._notifyClosed(pending);
  }

  async _start() {
    const signaling = new Signaling(
      this._signalingUrl(),
      (method, data) => this._onNotification(method, data),
      () => this._notifyClosed('disconnected'),
      { requestTimeoutMs: this._requestTimeoutMs },
    );
    this.signaling = signaling;
    await signaling.connect();
    this._check();

    const caps = await this._request('getRouterRtpCapabilities', {});
    this._check();
    const opus = opusFromCaps(caps);
    this.opus = opus;

    const ssrc = randomU32();
    const cname = `lolka-${randomU32().toString(36)}`;
    const params = await this._request('createWebRtcTransport', { direction: 'send', bwe: false });
    this._check();
    const transport = new SendTransport(this._runtime, {
      name: `${this._name}-send`,
      params,
      opus,
      ssrc,
      cname,
      disconnectedGraceMs: this._disconnectedGraceMs,
      onLost: (state, lost) => this._onTransportLost(state, lost),
    });
    this.sendTransport = transport;
    await transport.connect((method, data) => this._request(method, data));
    this._check();

    await this._request('produce', {
      transportId: params.id,
      kind: 'audio',
      rtpParameters: produceRtpParameters({ opus, ssrc, cname }),
      appData: { source: 'mic' },
    });
    this._check();
    debug('producer created ssrc=%s', ssrc);
    this.player.attach(transport.track, { pt: opus.pt, ssrc, mid: '0', midExt: opus.midId, levelExt: opus.levelId });

    if (this._receiveWanted) await this.enableReceive();
  }

  /** Включить приём: recv-транспорт, getProducers, consume всех аудио-продюсеров. Идемпотентно. */
  enableReceive() {
    const task = this._receiveChain.then(() => this._enableReceive());
    this._receiveChain = task.catch(() => {});
    return task;
  }

  async _enableReceive() {
    if (this._closed) return;
    if (!this._receiving) {
      const session = new RecvSession({
        runtime: this._runtime,
        request: (method, data) => this._request(method, data),
        opus: this.opus,
        name: this._name,
        onTrack: remote => this._safe(this._onTrack, remote),
        onTrackEnded: remote => this._safe(this._onTrackEnded, remote),
        onError: error => this._fail(error),
        maxClosedSections: this._recvRebuildThreshold,
        disconnectedGraceMs: this._disconnectedGraceMs,
        onTransportLost: (state, lost) => this._onTransportLost(state, lost),
      });
      this._recv = session;
      try {
        await session.start();
        this._check();
        this._receiving = true;
      } catch (error) {
        this._recv = null;
        session.close();
        throw error;
      }
    }
    if (this._producersSynced) return;
    const { producers } = await this._request('getProducers', {});
    this._check();
    for (const p of producers ?? []) {
      await this._consume(p.producerId, p.userId, p.kind, p.peerId);
      this._check();
    }
    this._producersSynced = true;
  }

  async _consume(producerId, userId, kind, peerId = null) {
    // бот слушает только голос: видео-продюсеры (камера и т.п.) не потребляем
    const recv = this._recv;
    if (kind !== 'audio' || !producerId || !recv || this._closed) return;
    try {
      await recv.consume(producerId, userId, peerId);
    } catch (error) {
      if (!recv.closed) this._fail(error);
    }
  }

  // уведомления сервера

  _notifyClosed(reason) {
    if (this._closed || this._closeNotified) return;
    if (!this._started) {
      // закрытие во время start(): сообщим владельцу, когда сессия поднимется
      if (this._pendingClose === null) this._pendingClose = reason;
      return;
    }
    this._closeNotified = true;
    this._safe(this._onClosed, reason);
  }

  // Поднятый транспорт пропал при живом сигналинге: закрываем сессию так же, как при обрыве сигналинга
  _onTransportLost(state, transport) {
    if (this._closed) return;
    debug('transport %s lost (%s), closing session', transport.peer.id, state);
    this._notifyClosed('disconnected');
  }

  async _onNotification(method, data) {
    if (this._closed) return;
    debug('notification %s', method);
    const recv = this._recv;
    if (method === 'newProducer') {
      if (this._receiving && !this._closeNotified && this._pendingClose === null) await this._consume(data.producerId, data.userId, data.kind, data.peerId);
    } else if (method === 'producerClosed') {
      if (recv && data.producerId) recv.producerClosed(data.producerId);
    } else if (method === 'peerClosed') {
      recv?.peerClosed(data.peerId);
    } else if (method === 'consumerClosed') {
      if (recv && data.consumerId) recv.consumerClosed(data.consumerId);
    } else if (method === 'peerTalking') {
      this._safe(this._onSpeaking, String(data.userId), true);
    } else if (method === 'peerStoppedTalking') {
      this._safe(this._onSpeaking, String(data.userId), false);
    } else if (method === 'kicked') {
      this._notifyClosed('kicked');
    }
  }

  // закрытие

  /** Закрыть сессию: снимает только свой send-трек с отправителя. Идемпотентно; ждёт закрытия нативных Peer. */
  async close() {
    if (this._closed) return;
    this._closed = true;
    await this._cleanup();
  }

  // Освобождает всё, что успело подняться; безопасно вызывать повторно.
  async _cleanup() {
    const closing = [];
    const recv = this._recv;
    this._recv = null;
    if (recv) closing.push(recv.close());
    const transport = this.sendTransport;
    this.sendTransport = null;
    if (transport) {
      // отправитель переживает сессию: отключаем только свой трек
      this.player.detach(transport.track);
      closing.push(transport.close());
    }
    if (this._ownPlayer) this.player.close();
    const signaling = this.signaling;
    this.signaling = null;
    signaling?.close();
    await Promise.all(closing);
  }
}

module.exports = { VoiceSession };
