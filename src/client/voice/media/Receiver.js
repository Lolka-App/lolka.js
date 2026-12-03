'use strict';

// Приём чужого звука — только по запросу: recv-транспорт создаётся, когда на соединении
// появился слушатель 'track', вызван `receiver.subscribe()` или передан `receive: true`.

const EventEmitter = require('node:events');
const { Readable } = require('node:stream');
const { NativeRecvTransport } = require('./NativeTransport');
const { recvCapabilities } = require('./caps');
const { parseRtp } = require('./rtp');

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
  }

  /** Живые треки по producerId. */
  get tracks() {
    return this._tracks;
  }

  /**
   * Opus-пакеты участника (objectMode). Включает приём. Поток закрывается, когда закрывается
   * продюсер участника или уничтожено соединение.
   * @param {string} userId
   * @returns {import('node:stream').Readable}
   */
  subscribe(userId) {
    userId = String(userId);
    this._connection._enableReceive();
    const stream = new Readable({
      objectMode: true,
      highWaterMark: STREAM_HIGH_WATER_MARK,
      read() {},
      destroy: (error, callback) => {
        this._unlink(userId, stream);
        callback(error);
      },
    });
    let set = this._subscriptions.get(userId);
    if (!set) {
      set = new Set();
      this._subscriptions.set(userId, set);
    }
    set.add(stream);
    stream.dropped = 0;
    for (const track of this._tracks.values()) if (track.userId === userId) this._attach(track, stream);
    return stream;
  }

  _unlink(userId, stream) {
    const set = this._subscriptions.get(userId);
    set?.delete(stream);
    if (set?.size === 0) this._subscriptions.delete(userId);
    stream._detach?.();
  }

  _attach(track, stream) {
    const onPacket = opus => {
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
    for (const stream of [...(this._subscriptions.get(track.userId) ?? [])]) stream.push(null);
  }

  // Сессия закрыта (переезд): треки заканчиваются, подписки остаются и подключатся к новым трекам.
  _sessionClosed() {
    for (const track of [...this._tracks.values()]) {
      track._end();
      this._tracks.delete(track.producerId);
    }
  }

  _destroy() {
    this._sessionClosed();
    for (const set of this._subscriptions.values()) for (const stream of [...set]) stream.push(null);
    this._subscriptions.clear();
  }
}

/** Recv-сессия с одним голосовым сервером: транспорт + консьюмеры. */
class RecvSession {
  /**
   * @param {Object} options
   * @param {(method: string, data?: Object) => Promise<Object>} options.request
   * @param {Object} options.opus результат opusFromCaps()
   * @param {string} options.name
   * @param {Receiver} options.receiver
   * @param {(track: RemoteAudioTrack) => void} options.onTrack
   */
  constructor({ request, opus, name, receiver, onTrack }) {
    this._request = request;
    this._opus = opus;
    this._name = name;
    this._receiver = receiver;
    this._onTrack = onTrack;
    this._consumers = new Map(); // producerId -> { track, consumerId }
    this._byConsumerId = new Map();
    this._bySsrc = new Map();
    this._pending = new Set();
    this._transport = null;
    this._starting = null;
    this.closed = false;
  }

  get consumerCount() {
    return this._consumers.size;
  }

  start() {
    this._starting = this._start();
    return this._starting;
  }

  async _start() {
    const params = await this._request('createWebRtcTransport', { direction: 'recv', bwe: false });
    if (this.closed) return;
    this._transport = new NativeRecvTransport({
      name: `${this._name}-recv`,
      params,
      onRtp: rtp => this._onRtp(rtp),
    });
  }

  _onRtp(buf) {
    const packet = parseRtp(buf);
    if (!packet) return;
    // SSRC консьюмера не равен SSRC продюсера — ищем по encodings[0].ssrc из ответа consume
    const track = this._bySsrc.get(packet.ssrc);
    track?._push(packet.payload, { sequence: packet.sequence, timestamp: packet.timestamp, ssrc: packet.ssrc });
  }

  async consume(producerId, userId) {
    if (this.closed || this._consumers.has(producerId) || this._pending.has(producerId)) return;
    this._pending.add(producerId);
    try {
      await this._starting;
      const transport = this._transport;
      if (this.closed || !transport) return;
      const params = await this._request('consume', {
        transportId: transport.params.id,
        producerId,
        rtpCapabilities: recvCapabilities(this._opus),
      });
      if (this.closed) return;
      await transport.addConsumer(params, this._request);
      if (this.closed) return;
      await this._request('resumeConsumer', { consumerId: params.id });
      if (this.closed) return;
      const track = new RemoteAudioTrack({
        userId: String(userId),
        producerId,
        consumerId: params.id,
        ssrc: params.rtpParameters.encodings[0].ssrc,
      });
      this._consumers.set(producerId, track);
      this._byConsumerId.set(params.id, track);
      this._bySsrc.set(track.ssrc, track);
      this._receiver._trackAdded(track);
      this._onTrack(track);
    } finally {
      this._pending.delete(producerId);
    }
  }

  producerClosed(producerId) {
    const track = this._consumers.get(producerId);
    if (track) this._drop(track);
  }

  consumerClosed(consumerId) {
    const track = this._byConsumerId.get(consumerId);
    if (track) this._drop(track);
  }

  _drop(track) {
    this._consumers.delete(track.producerId);
    this._byConsumerId.delete(track.consumerId);
    this._bySsrc.delete(track.ssrc);
    this._receiver._trackClosed(track);
  }

  close() {
    if (this.closed) return;
    this.closed = true;
    this._consumers.clear();
    this._byConsumerId.clear();
    this._bySsrc.clear();
    this._transport?.close();
    this._receiver._sessionClosed();
  }
}

module.exports = { Receiver, RecvSession, RemoteAudioTrack };
