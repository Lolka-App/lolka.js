'use strict';

// Приём чужого звука. Порт RecvSession из Receiver.js lolka.js и RemoteAudio (внутренняя ручка консьюмера).
//
// Приём включается только по запросу: recv-транспорт создаётся, когда сессии нужно слушать (`requestReceive`).
// Ядро отдаёт Opus-пакеты как есть (MODE_OPUS), пачками раз в ≤ 40 мс: на пачку один Buffer с payload всех
// пакетов и Uint32Array [len, seq, ts]×n; слой режет `subarray` без копий. Пока слушателя нет (MODE_NONE),
// ядро не будит JS вообще.

const { debuglog } = require('node:util');
const { recvCapabilities } = require('./caps');
const { RecvTransport } = require('./transport');

const debug = debuglog('lolkajs-voice');

// режимы консьюмера в ядре; versions.test.js сверяет их с core.MODE_*
const MODE_NONE = 0;
const MODE_OPUS = 3;

const DEFAULT_MAX_CLOSED_SECTIONS = 128;
const CLOSE_GRACE_MS = 100;

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));

/**
 * Входящий звук одного продюсера: переживает пересоздание recv-транспорта (меняются consumerId и ssrc).
 * Пока `setListening(true)` не вызван, ядро не отдаёт пакеты и JS не просыпается.
 */
class RemoteAudio {
  constructor({ userId, producerId, consumerId, ssrc, peerId = null }) {
    this.userId = userId;
    this.producerId = producerId;
    this.consumerId = consumerId;
    this.ssrc = ssrc;
    this.peerId = peerId;
    this.mode = MODE_NONE;
    this.listening = false;
    this.ended = false;
    this.announced = false; // onTrack уже вызван
    /** Пакетов выброшено: переполнение очереди ядра и накопленной пачки (нативные `dropped`). */
    this.dropped = 0;
    /**
     * Колбэк владельца: пачка пакетов `[{ payload: Buffer, sequence, timestamp, ssrc }]` в порядке прихода.
     * `payload` – `subarray` общей пачки, без копий.
     * @type {((packets: Array<{ payload: Buffer, sequence: number, timestamp: number, ssrc: number }>) => void) | null}
     */
    this.onPackets = null;
    this._applyMode = null; // RecvSession: (remote, mode) => void
  }

  /** Слушать (MODE_OPUS) или нет (MODE_NONE). Закончившийся звук режим не меняет. */
  setListening(on) {
    on = Boolean(on);
    if (this.ended || on === this.listening) return;
    this.listening = on;
    this.mode = on ? MODE_OPUS : MODE_NONE;
    this._applyMode?.(this, this.mode);
  }

  // Пачка ядра. Событие после setListening(false) или после конца звука устарело: тихо игнорируется.
  _receive(payload, meta, dropped, ssrc) {
    if (this.ended || !this.listening) return;
    this.dropped += dropped;
    const packets = [];
    let offset = 0;
    for (let i = 0; i + 2 < meta.length; i += 3) {
      const length = meta[i];
      packets.push({ payload: payload.subarray(offset, offset + length), sequence: meta[i + 1], timestamp: meta[i + 2], ssrc });
      offset += length;
    }
    if (packets.length === 0) return;
    this.onPackets?.(packets);
  }

  _end() {
    if (this.ended) return;
    this.ended = true;
    this.listening = false;
    this.mode = MODE_NONE;
    this.onPackets = null;
  }
}

/**
 * Recv-сессия с одним голосовым сервером: транспорт и консьюмеры.
 *
 * Закрытые консьюмеры остаются в SDP как `m=audio 0`; когда их больше порога, транспорт пересоздаётся
 * (новый recv-транспорт, активные продюсеры consume заново, объекты RemoteAudio и их слушатели сохраняются,
 * меняются только consumerId и ssrc).
 */
class RecvSession {
  /**
   * @param {Object} options
   * @param {{ core: Object, router: import('./events').EventRouter }} options.runtime
   * @param {(method: string, data?: Object) => Promise<Object>} options.request
   * @param {Object} options.opus результат opusFromCaps()
   * @param {string} options.name
   * @param {(remote: RemoteAudio) => void} options.onTrack
   * @param {(remote: RemoteAudio) => void} [options.onTrackEnded] продюсер закрылся (после `onTrack`)
   * @param {(error: Error) => void} [options.onError] ошибки фоновых операций (закрытие, пересоздание)
   * @param {(state: string, transport: RecvTransport) => void} [options.onTransportLost] recv-транспорт пропал
   *   (см. PeerTransport `onLost`); закрытие сессии и плановое пересоздание его не вызывают
   * @param {number} [options.maxClosedSections]
   * @param {number} [options.disconnectedGraceMs]
   */
  constructor({
    runtime,
    request,
    opus,
    name,
    onTrack,
    onTrackEnded,
    onError,
    onTransportLost,
    maxClosedSections = DEFAULT_MAX_CLOSED_SECTIONS,
    disconnectedGraceMs,
  }) {
    this._runtime = runtime;
    this._request = request;
    this._opus = opus;
    this._name = name;
    this._onTrack = onTrack;
    this._onTrackEnded = onTrackEnded ?? (() => {});
    this._onError = onError ?? (() => {});
    this._onTransportLost = onTransportLost;
    this._disconnectedGraceMs = disconnectedGraceMs;
    this._maxClosed = maxClosedSections;
    this._consumers = new Map(); // producerId -> RemoteAudio
    this._byConsumerId = new Map();
    this._bySsrc = new Map();
    this._pending = new Map(); // producerId -> { closed, consumerId, peerId, done }
    this._transport = null;
    this._starting = null;
    this._rebuilding = null;
    this._unroutes = new Map(); // транспорт -> отписка от событий opus
    this.rebuilds = 0;
    this.closed = false;
  }

  get consumerCount() {
    return this._consumers.size;
  }

  get consumers() {
    return this._consumers;
  }

  get transport() {
    return this._transport;
  }

  start() {
    this._starting = this._start();
    return this._starting;
  }

  _newTransport(params) {
    const transport = new RecvTransport(this._runtime, {
      name: `${this._name}-recv`,
      params,
      disconnectedGraceMs: this._disconnectedGraceMs,
      onLost: (state, lost) => {
        if (!this.closed) this._onTransportLost?.(state, lost);
      },
    });
    this._unroutes.set(
      transport,
      this._runtime.router.route('opus', transport.peer.id, ev => {
        // событие закрытого транспорта устарело: маршрут снят в _closeTransport, здесь – запоздавшая пачка
        if (!transport.closed) this._onOpus(ev);
      }),
    );
    return transport;
  }

  _closeTransport(transport) {
    this._unroutes.get(transport)?.();
    this._unroutes.delete(transport);
    return transport.close();
  }

  async _start() {
    const params = await this._request('createWebRtcTransport', { direction: 'recv', bwe: false });
    if (this.closed) return;
    this._transport = this._newTransport(params);
  }

  _onOpus(ev) {
    // SSRC консьюмера не равен SSRC продюсера: ищем по encodings[0].ssrc из ответа consume
    const remote = this._bySsrc.get(ev[2]);
    remote?._receive(ev[3], ev[4], ev[5], remote.ssrc);
  }

  _setMode(remote, mode) {
    this._transport?.setMode(remote.ssrc, mode);
  }

  async _ready() {
    await this._starting;
    while (this._rebuilding) await this._rebuilding;
  }

  /** Consume продюсера; закрытие продюсера по ходу тихо отменяет, ошибки пробрасываются. */
  consume(producerId, userId, peerId = null) {
    if (this.closed || this._consumers.has(producerId) || this._pending.has(producerId)) return Promise.resolve();
    const entry = { closed: false, consumerId: null, peerId, done: null };
    this._pending.set(producerId, entry);
    entry.done = this._consume(entry, producerId, userId).finally(() => this._pending.delete(producerId));
    return entry.done;
  }

  // Закрытие продюсера/консьюмера во время consume: тихо выходим, трек не объявляем, ошибки не пробрасываем.
  async _consume(entry, producerId, userId) {
    const gone = () => this.closed || entry.closed;
    // ответ-ошибка на consume может обогнать уведомление о закрытии продюсера: даём ему шанс дойти
    const failed = async error => {
      if (!gone()) await sleep(CLOSE_GRACE_MS);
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
    const ssrc = params.rtpParameters.encodings[0].ssrc;
    const remote = new RemoteAudio({
      userId: userId === undefined || userId === null ? null : String(userId),
      producerId,
      consumerId: params.id,
      ssrc,
      peerId: entry.peerId,
    });
    remote._applyMode = (r, mode) => this._setMode(r, mode);
    try {
      await transport.addConsumer(params, this._request, remote.mode);
    } catch (error) {
      return failed(error);
    }
    if (gone()) {
      this._closeSection(transport, params.id);
      return;
    }
    // привязка SSRC до resumeConsumer: первые пакеты не теряются (в lolka.js 0.5.0 привязка шла после resume)
    this._consumers.set(producerId, remote);
    this._byConsumerId.set(params.id, remote);
    this._bySsrc.set(ssrc, remote);
    try {
      await this._request('resumeConsumer', { consumerId: params.id });
    } catch (error) {
      try {
        await failed(error);
      } finally {
        this._discard(remote);
        this._closeSection(transport, params.id);
      }
      return;
    }
    if (gone() || this._consumers.get(producerId) !== remote) {
      if (this._consumers.get(producerId) === remote) this._discard(remote);
      this._closeSection(transport, params.id);
      return;
    }
    remote.announced = true;
    this._onTrack(remote);
  }

  _discard(remote) {
    if (this._consumers.get(remote.producerId) === remote) this._consumers.delete(remote.producerId);
    this._byConsumerId.delete(remote.consumerId);
    this._bySsrc.delete(remote.ssrc);
  }

  producerClosed(producerId) {
    const pending = this._pending.get(producerId);
    if (pending) pending.closed = true;
    const remote = this._consumers.get(producerId);
    if (remote) this._drop(remote);
  }

  // Участник вышел из комнаты: сервер шлёт peerClosed (producerClosed в этом случае нет).
  peerClosed(peerId) {
    if (!peerId) return;
    for (const entry of this._pending.values()) if (entry.peerId === peerId) entry.closed = true;
    for (const remote of [...this._consumers.values()]) if (remote.peerId === peerId) this._drop(remote);
  }

  consumerClosed(consumerId) {
    for (const entry of this._pending.values()) if (entry.consumerId === consumerId) entry.closed = true;
    const remote = this._byConsumerId.get(consumerId);
    if (remote) this._drop(remote);
  }

  // Старый транспорт закрываем и на SFU (closeTransport), чтобы он не слал трафик в закрытый сокет.
  // На SFU без этого метода ответ будет «неизвестный метод»: это только строка в debug-логе.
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

  _drop(remote) {
    this._discard(remote);
    remote._end();
    const transport = this._transport;
    if (transport) {
      this._closeSection(transport, remote.consumerId);
      if (transport.closedCount > this._maxClosed) this._rebuild();
    }
    if (remote.announced) this._onTrackEnded(remote);
  }

  // Пересоздание recv-стороны: новый транспорт, активные продюсеры consume заново, объекты сохраняются.
  _rebuild() {
    if (this._rebuilding || this.closed) return;
    this._rebuilding = (async () => {
      await Promise.allSettled([...this._pending.values()].map(entry => entry.done));
      if (this.closed) return;
      const params = await this._request('createWebRtcTransport', { direction: 'recv', bwe: false });
      const fresh = this._newTransport(params);
      try {
        const bound = [];
        for (const remote of [...this._consumers.values()]) {
          if (this.closed) break;
          try {
            const consumer = await this._request('consume', {
              transportId: params.id,
              producerId: remote.producerId,
              rtpCapabilities: recvCapabilities(this._opus),
            });
            await fresh.addConsumer(consumer, this._request, remote.mode);
            await this._request('resumeConsumer', { consumerId: consumer.id });
            bound.push([remote, consumer]);
          } catch (error) {
            // участник мог уйти за время пересоздания: уведомление о закрытии продюсера дойдёт с задержкой
            await sleep(CLOSE_GRACE_MS);
            if (this._consumers.get(remote.producerId) === remote) throw error;
          }
        }
        if (this.closed) throw new Error('voice session closed');
        const old = this._transport;
        this._transport = fresh;
        for (const [remote, consumer] of bound) {
          if (this._consumers.get(remote.producerId) !== remote) {
            this._closeSection(fresh, consumer.id); // участник ушёл за время пересоздания
            continue;
          }
          this._byConsumerId.delete(remote.consumerId);
          this._bySsrc.delete(remote.ssrc);
          remote.consumerId = consumer.id;
          remote.ssrc = consumer.rtpParameters.encodings[0].ssrc;
          this._byConsumerId.set(remote.consumerId, remote);
          this._bySsrc.set(remote.ssrc, remote);
          // режим мог смениться за время пересоздания (запросы шли в старый транспорт)
          fresh.setMode(remote.ssrc, remote.mode);
        }
        if (old) {
          this._closeTransport(old);
          this._closeServerTransport(old.params.id);
        }
        this.rebuilds++;
      } catch (error) {
        this._closeTransport(fresh);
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

  /** Закрыть сессию приёма: звук всех консьюмеров заканчивается. Возвращает Promise закрытия нативных Peer. */
  close() {
    if (this.closed) return Promise.resolve();
    this.closed = true;
    for (const entry of this._pending.values()) entry.closed = true;
    const ended = [...this._consumers.values()];
    this._consumers.clear();
    this._byConsumerId.clear();
    this._bySsrc.clear();
    const closing = [];
    if (this._transport) closing.push(this._closeTransport(this._transport));
    for (const transport of [...this._unroutes.keys()]) closing.push(this._closeTransport(transport));
    for (const remote of ended) remote._end();
    return Promise.all(closing).then(() => undefined);
  }
}

module.exports = { RemoteAudio, RecvSession, MODE_NONE, MODE_OPUS, DEFAULT_MAX_CLOSED_SECTIONS, CLOSE_GRACE_MS };
