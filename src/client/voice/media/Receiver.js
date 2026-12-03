'use strict';

// Приём чужого звука — только по запросу: recv-транспорт создаётся, когда на соединении
// появился слушатель 'track', вызван `receiver.subscribe()` или передан `receive: true`.

const EventEmitter = require('node:events');
const { debuglog } = require('node:util');
const { Readable } = require('node:stream');
const { NativeRecvTransport } = require('./NativeTransport');
const { recvCapabilities } = require('./caps');
const { parseRtp } = require('./rtp');

const debug = debuglog('lolkajs-voice');
const STREAM_HIGH_WATER_MARK = 100;

/**
 * Входящий звук одного участника (одного продюсера): Opus-пакеты как есть.
 * @extends {EventEmitter}
 * События: 'packet' `(opus: Buffer, { sequence, timestamp, ssrc })`, 'ended'.
 */
class RemoteAudioTrack extends EventEmitter {
  constructor({ userId, producerId, consumerId, ssrc }) {
    super();
    this.userId = userId;
    this.producerId = producerId;
    this.consumerId = consumerId;
    this.ssrc = ssrc;
    this.readyState = 'live';
    this._streams = new Set();
    this.dropped = 0;
  }

  /** Поток Opus-пакетов (objectMode): один Buffer — один пакет. Закрывается вместе с треком. */
  createReadStream() {
    const stream = new Readable({
      objectMode: true,
      highWaterMark: STREAM_HIGH_WATER_MARK,
      read() {},
      destroy: (error, callback) => {
        this._streams.delete(stream);
        callback(error);
      },
    });
    if (this.readyState === 'ended') stream.push(null);
    else this._streams.add(stream);
    return stream;
  }

  /** Перестать получать звук этого участника: трек завершается, сервер консьюмер не закрывает. */
  stop() {
    this._end();
  }

  _push(opus, info) {
    if (this.readyState !== 'live') return;
    this.emit('packet', opus, info);
    for (const stream of this._streams) {
      if (stream.readableLength >= STREAM_HIGH_WATER_MARK * 2) this.dropped++;
      else stream.push(opus);
    }
  }

  _end() {
    if (this.readyState === 'ended') return;
    this.readyState = 'ended';
    for (const stream of this._streams) stream.push(null);
    this._streams.clear();
    this.emit('ended');
  }
}

/**
 * Приёмник соединения: треки участников и подписки по userId. Живёт всё время соединения;
 * подписки переживают переезд на другой голосовой сервер (треки переподключаются).
 */
class Receiver {
  /** @param {{ _enableReceive: () => void }} connection */
  constructor(connection) {
    this._connection = connection;
    this._tracks = new Map(); // producerId -> RemoteAudioTrack
    this._subscriptions = new Map(); // userId -> Set<Readable>
    this._destroyed = false;
  }

  /** Живые треки по producerId. */
  get tracks() {
    return this._tracks;
  }

  /**
   * Opus-пакеты участника (objectMode), `stream.dropped` — сколько пакетов отброшено при
   * переполнении. Включает приём. Поток закрывается, когда закрывается продюсер участника или
   * уничтожено соединение; после destroy() возвращается сразу закрытый поток.
   * @param {string} userId
   * @returns {import('node:stream').Readable}
   */
  subscribe(userId) {
    userId = String(userId);
    const stream = new Readable({
      objectMode: true,
      highWaterMark: STREAM_HIGH_WATER_MARK,
      read() {},
      destroy: (error, callback) => {
        this._unlink(userId, stream);
        callback(error);
      },
    });
    stream.dropped = 0;
    stream._ended = false;
    if (this._destroyed) {
      stream._ended = true;
      stream.push(null);
      return stream;
    }
    this._connection._enableReceive();
    let set = this._subscriptions.get(userId);
    if (!set) {
      set = new Set();
      this._subscriptions.set(userId, set);
    }
    set.add(stream);
    for (const track of this._tracks.values()) if (track.userId === userId) this._attach(track, stream);
    return stream;
  }

  _unlink(userId, stream) {
    const set = this._subscriptions.get(userId);
    set?.delete(stream);
    if (set?.size === 0) this._subscriptions.delete(userId);
    stream._detach?.();
    stream._detach = null;
  }

  // Заканчиваем поток один раз: после push(null) писать в него нельзя (ERR_STREAM_PUSH_AFTER_EOF).
  _endStream(userId, stream) {
    if (stream._ended) return;
    stream._ended = true;
    this._unlink(userId, stream);
    stream.push(null);
  }

  _attach(track, stream) {
    const onPacket = opus => {
      if (stream._ended || stream.destroyed) return;
      if (stream.readableLength >= STREAM_HIGH_WATER_MARK * 2) stream.dropped++;
      else stream.push(opus);
    };
    track.on('packet', onPacket);
    const previous = stream._detach;
    stream._detach = () => {
      previous?.();
      track.off('packet', onPacket);
    };
  }

  _trackAdded(track) {
    this._tracks.set(track.producerId, track);
    for (const stream of this._subscriptions.get(track.userId) ?? []) this._attach(track, stream);
  }

  // Закрылся продюсер: поток подписки заканчивается, если у участника не осталось живых треков.
  _trackClosed(track) {
    if (this._tracks.get(track.producerId) === track) this._tracks.delete(track.producerId);
    track._end();
    const alive = [...this._tracks.values()].some(t => t.userId === track.userId && t.readyState === 'live');
    if (alive) return;
    for (const stream of [...(this._subscriptions.get(track.userId) ?? [])]) this._endStream(track.userId, stream);
  }

  // Сессия закрыта (переезд): треки заканчиваются, подписки остаются и подключатся к новым трекам.
  _sessionClosed() {
    for (const track of [...this._tracks.values()]) {
      track._end();
      this._tracks.delete(track.producerId);
    }
  }

  _destroy() {
    this._destroyed = true;
    this._sessionClosed();
    for (const [userId, set] of [...this._subscriptions]) for (const stream of [...set]) this._endStream(userId, stream);
    this._subscriptions.clear();
  }
}

const DEFAULT_MAX_CLOSED_SECTIONS = 128;
const CLOSE_GRACE_MS = 100;

/**
 * Recv-сессия с одним голосовым сервером: транспорт + консьюмеры. Закрытые консьюмеры остаются
 * в SDP как `m=audio 0`; когда их больше порога, транспорт пересоздаётся (новый recv-транспорт,
 * активные продюсеры consume заново, объекты треков и подписки сохраняются).
 */
class RecvSession {
  /**
   * @param {Object} options
   * @param {(method: string, data?: Object) => Promise<Object>} options.request
   * @param {Object} options.opus результат opusFromCaps()
   * @param {string} options.name
   * @param {Receiver} options.receiver
   * @param {(track: RemoteAudioTrack) => void} options.onTrack
   * @param {(error: Error) => void} [options.onError] ошибки фоновых операций (закрытие, пересоздание)
   * @param {number} [options.maxClosedSections]
   */
  constructor({ request, opus, name, receiver, onTrack, onError, maxClosedSections = DEFAULT_MAX_CLOSED_SECTIONS }) {
    this._request = request;
    this._opus = opus;
    this._name = name;
    this._receiver = receiver;
    this._onTrack = onTrack;
    this._onError = onError ?? (() => {});
    this._maxClosed = maxClosedSections;
    this._consumers = new Map(); // producerId -> RemoteAudioTrack
    this._byConsumerId = new Map();
    this._bySsrc = new Map();
    this._pending = new Map(); // producerId -> { closed, consumerId, done }
    this._transport = null;
    this._starting = null;
    this._rebuilding = null;
    this.rebuilds = 0;
    this.closed = false;
  }

  get consumerCount() {
    return this._consumers.size;
  }

  get transport() {
    return this._transport;
  }

  start() {
    this._starting = this._start();
    return this._starting;
  }

  _newTransport(params) {
    return new NativeRecvTransport({
      name: `${this._name}-recv`,
      params,
      onRtp: rtp => this._onRtp(rtp),
    });
  }

  async _start() {
    const params = await this._request('createWebRtcTransport', { direction: 'recv', bwe: false });
    if (this.closed) return;
    this._transport = this._newTransport(params);
  }

  _onRtp(buf) {
    const packet = parseRtp(buf);
    if (!packet) return;
    // SSRC консьюмера не равен SSRC продюсера — ищем по encodings[0].ssrc из ответа consume
    const track = this._bySsrc.get(packet.ssrc);
    track?._push(packet.payload, { sequence: packet.sequence, timestamp: packet.timestamp, ssrc: packet.ssrc });
  }

  async _ready() {
    await this._starting;
    while (this._rebuilding) await this._rebuilding;
  }

  consume(producerId, userId, peerId = null) {
    if (this.closed || this._consumers.has(producerId) || this._pending.has(producerId)) return Promise.resolve();
    const entry = { closed: false, consumerId: null, peerId, done: null };
    this._pending.set(producerId, entry);
    entry.done = this._consume(entry, producerId, userId).finally(() => this._pending.delete(producerId));
    return entry.done;
  }

  // Закрытие продюсера/консьюмера во время consume: тихо выходим, трек не эмитим, ошибки не пробрасываем.
  async _consume(entry, producerId, userId) {
    const gone = () => this.closed || entry.closed;
    // ответ-ошибка на consume может обогнать уведомление о закрытии продюсера: даём ему шанс дойти
    const failed = async error => {
      if (!gone()) await new Promise(resolve => setTimeout(resolve, CLOSE_GRACE_MS));
      if (gone()) return;
      throw error;
    };
    await this._ready();
    if (gone()) return;
    const transport = this._transport;
    let params;
    try {
      params = await this._request('consume', {
        transportId: transport.params.id,
        producerId,
        rtpCapabilities: recvCapabilities(this._opus),
      });
    } catch (error) {
      return failed(error);
    }
    entry.consumerId = params.id;
    if (gone()) return;
    try {
      await transport.addConsumer(params, this._request);
    } catch (error) {
      return failed(error);
    }
    if (gone()) {
      this._closeSection(transport, params.id);
      return;
    }
    try {
      await this._request('resumeConsumer', { consumerId: params.id });
    } catch (error) {
      await failed(error);
      this._closeSection(transport, params.id); // failed() вернулся без ошибки: участник ушёл
      return;
    }
    if (gone()) {
      this._closeSection(transport, params.id);
      return;
    }
    const track = new RemoteAudioTrack({
      userId: String(userId),
      producerId,
      consumerId: params.id,
      ssrc: params.rtpParameters.encodings[0].ssrc,
    });
    track._peerId = entry.peerId;
    this._consumers.set(producerId, track);
    this._byConsumerId.set(params.id, track);
    this._bySsrc.set(track.ssrc, track);
    this._receiver._trackAdded(track);
    this._onTrack(track);
  }

  producerClosed(producerId) {
    const pending = this._pending.get(producerId);
    if (pending) pending.closed = true;
    const track = this._consumers.get(producerId);
    if (track) this._drop(track);
  }

  // Участник вышел из комнаты: сервер шлёт peerClosed (producerClosed в этом случае нет).
  peerClosed(peerId) {
    if (!peerId) return;
    for (const entry of this._pending.values()) if (entry.peerId === peerId) entry.closed = true;
    for (const track of [...this._consumers.values()]) if (track._peerId === peerId) this._drop(track);
  }

  consumerClosed(consumerId) {
    for (const entry of this._pending.values()) if (entry.consumerId === consumerId) entry.closed = true;
    const track = this._byConsumerId.get(consumerId);
    if (track) this._drop(track);
  }

  // Старый транспорт закрываем и на SFU (closeTransport), чтобы он не слал трафик в закрытый сокет.
  // На SFU без этого метода ответ будет «неизвестный метод» — это только строка в debug-логе.
  _closeServerTransport(transportId) {
    this._request('closeTransport', { transportId }).catch(error => {
      debug('closeTransport %s failed: %s', transportId, error?.message);
    });
  }

  // Пересогласование закрытой секции: сбой не важен, если транспорт уже закрыт или пересоздан.
  _closeSection(transport, consumerId) {
    transport.closeConsumer(consumerId, this._request).catch(error => {
      if (!transport.closed && !this.closed) this._onError(error);
    });
  }

  _drop(track) {
    this._consumers.delete(track.producerId);
    this._byConsumerId.delete(track.consumerId);
    this._bySsrc.delete(track.ssrc);
    this._receiver._trackClosed(track);
    const transport = this._transport;
    this._closeSection(transport, track.consumerId);
    if (transport.closedCount > this._maxClosed) this._rebuild();
  }

  // Пересоздание recv-стороны: новый транспорт, активные продюсеры consume заново, треки сохраняются.
  _rebuild() {
    if (this._rebuilding || this.closed) return;
    this._rebuilding = (async () => {
      await Promise.allSettled([...this._pending.values()].map(entry => entry.done));
      if (this.closed) return;
      const params = await this._request('createWebRtcTransport', { direction: 'recv', bwe: false });
      const fresh = this._newTransport(params);
      try {
        const bound = [];
        for (const track of [...this._consumers.values()]) {
          try {
            const consumer = await this._request('consume', {
              transportId: params.id,
              producerId: track.producerId,
              rtpCapabilities: recvCapabilities(this._opus),
            });
            await fresh.addConsumer(consumer, this._request);
            await this._request('resumeConsumer', { consumerId: consumer.id });
            bound.push([track, consumer]);
          } catch (error) {
            // участник мог уйти за время пересоздания: уведомление о закрытии продюсера дойдёт с задержкой
            await new Promise(resolve => setTimeout(resolve, CLOSE_GRACE_MS));
            if (this._consumers.get(track.producerId) === track) throw error;
          }
        }
        if (this.closed) throw new Error('voice session closed');
        const old = this._transport;
        this._transport = fresh;
        for (const [track, consumer] of bound) {
          if (this._consumers.get(track.producerId) !== track) {
            this._closeSection(fresh, consumer.id); // участник ушёл за время пересоздания
            continue;
          }
          this._byConsumerId.delete(track.consumerId);
          this._bySsrc.delete(track.ssrc);
          track.consumerId = consumer.id;
          track.ssrc = consumer.rtpParameters.encodings[0].ssrc;
          this._byConsumerId.set(track.consumerId, track);
          this._bySsrc.set(track.ssrc, track);
        }
        old.close();
        this._closeServerTransport(old.params.id);
        this.rebuilds++;
      } catch (error) {
        fresh.close();
        this._closeServerTransport(params.id);
        throw error;
      }
    })()
      .catch(error => {
        if (!this.closed) this._onError(error);
      })
      .finally(() => {
        this._rebuilding = null;
      });
  }

  close() {
    if (this.closed) return;
    this.closed = true;
    for (const entry of this._pending.values()) entry.closed = true;
    this._consumers.clear();
    this._byConsumerId.clear();
    this._bySsrc.clear();
    this._transport?.close();
    this._receiver._sessionClosed();
  }
}

module.exports = { Receiver, RecvSession, RemoteAudioTrack };
