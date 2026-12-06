'use strict';

// Публичный приём чужого звука поверх `RemoteAudio` вложенного слоя. Приём включается только по запросу:
// recv-транспорт создаётся, когда на соединении появился слушатель 'track', вызван `receiver.subscribe()`
// или передан `receive: true`. Ядро отдаёт Opus-пакеты пачками раз в ≤ 40 мс и только тем трекам, у которых
// есть читатель ('packet', поток, подписка по userId): без читателя JS не просыпается вообще.

const EventEmitter = require('node:events');
const { Readable } = require('node:stream');

const STREAM_HIGH_WATER_MARK = 100;

/**
 * Входящий звук одного участника (одного продюсера): Opus-пакеты как есть.
 * @extends {EventEmitter}
 * События: 'packet' `(opus: Buffer, { sequence, timestamp, ssrc })`, 'ended'. `opus` – часть общего буфера
 * пачки, не изменяй его.
 */
class RemoteAudioTrack extends EventEmitter {
  /** @param {import('../_lolka_voice').RemoteAudio} remote */
  constructor(remote) {
    super();
    this.userId = remote.userId;
    this.producerId = remote.producerId;
    this.readyState = 'live';
    this._remote = remote;
    this._streams = new Set();
    this._overflow = 0;
    remote.onPackets = packets => {
      for (const { payload, sequence, timestamp, ssrc } of packets) this._push(payload, { sequence, timestamp, ssrc });
    };
    this._installHooks();
  }

  // Без читателя ядро не будит JS: слушаем, только пока есть слушатель 'packet' или поток. Хуки – обычные слушатели
  // служебных событий EventEmitter, их снимает removeAllListeners(), поэтому он переопределён (см. ниже).
  _installHooks() {
    this._onNewListener ??= event => {
      if (event === 'packet') this._remote.setListening(true);
    };
    this._onRemoveListener ??= event => {
      if (event === 'packet') this._syncListening();
    };
    // идемпотентно: переустановка не множит хуки, если один из них уцелел
    this.off('newListener', this._onNewListener);
    this.off('removeListener', this._onRemoveListener);
    this.on('newListener', this._onNewListener);
    this.on('removeListener', this._onRemoveListener);
  }

  // removeAllListeners() без аргумента снимает и хуки, а внутри себя вызывает removeAllListeners(тип) для каждого типа:
  // переустанавливаем хуки один раз, после внешнего вызова. Аргументы передаём как есть: у `(undefined)` и `()` разный смысл.
  removeAllListeners(...args) {
    if (this._removingAll) return super.removeAllListeners(...args);
    this._removingAll = true;
    try {
      super.removeAllListeners(...args);
    } finally {
      this._removingAll = false;
    }
    const [event] = args;
    if (args.length === 0 || event === 'newListener' || event === 'removeListener') this._installHooks();
    this._syncListening();
    return this;
  }

  /** Консьюмер на сервере: меняется, когда recv-транспорт пересоздаётся. */
  get consumerId() {
    return this._remote.consumerId;
  }

  /** SSRC консьюмера: меняется, когда recv-транспорт пересоздаётся. */
  get ssrc() {
    return this._remote.ssrc;
  }

  /** Сколько пакетов отброшено: переполнение очереди ядра и потоков. */
  get dropped() {
    return this._remote.dropped + this._overflow;
  }

  /** Поток Opus-пакетов (objectMode): один Buffer — один пакет. Закрывается вместе с треком. */
  createReadStream() {
    const stream = new Readable({
      objectMode: true,
      highWaterMark: STREAM_HIGH_WATER_MARK,
      read() {},
      destroy: (error, callback) => {
        this._streams.delete(stream);
        this._syncListening();
        callback(error);
      },
    });
    if (this.readyState === 'ended') stream.push(null);
    else {
      this._streams.add(stream);
      this._syncListening();
    }
    return stream;
  }

  /** Перестать получать звук этого участника: трек завершается, сервер консьюмер не закрывает. */
  stop() {
    this._end();
  }

  _syncListening() {
    this._remote.setListening(this.readyState === 'live' && (this.listenerCount('packet') > 0 || this._streams.size > 0));
  }

  _push(opus, info) {
    if (this.readyState !== 'live') return;
    this.emit('packet', opus, info);
    for (const stream of this._streams) {
      if (stream.readableLength >= STREAM_HIGH_WATER_MARK * 2) this._overflow++;
      else stream.push(opus);
    }
  }

  _end() {
    if (this.readyState === 'ended') return;
    this.readyState = 'ended';
    this._remote.setListening(false);
    this._remote.onPackets = null;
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

module.exports = { Receiver, RemoteAudioTrack };
