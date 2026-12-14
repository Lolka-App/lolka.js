'use strict';

// Транспорты голоса поверх нативного Peer. Порт NativeTransport.js lolka.js.
//
// Транспорт голоса – ICE-lite: SDP собираем сами из ответа createWebRtcTransport (sdp.js), клиентом
// DTLS становимся мы (`connectTransport` с role `client` и отпечатком из локального SDP) ровно один раз.
// Ловушки libdatachannel учтены в ядре: `setLocalDescription` вызывается внутри createOffer/answerOffer,
// пакеты шлются только после открытия трека, объекты Track держит ядро, закрытая последняя секция
// не пересогласуется (см. closeConsumer). Event loop держится, пока Peer не закрылся до конца.

const { debuglog } = require('node:util');
const { OPUS_SEND_PARAMETERS } = require('./caps');
const { buildSendAnswer, buildRecvOffer, fingerprintFromSdp, fmtpString } = require('./sdp');

const debug = debuglog('lolkajs-voice');

const CONNECT_TIMEOUT_MS = 15000;
const NEGOTIATION_TIMEOUT_MS = 10000;
// Сколько уже поднятый транспорт может оставаться в `disconnected`, прежде чем он считается потерянным.
const DISCONNECTED_GRACE_MS = 20000;

class PeerTransport {
  /**
   * @param {{ core: Object, router: import('./events').EventRouter }} runtime
   * @param {string} name
   * @param {Object} [options]
   * @param {(state: 'failed' | 'closed' | 'disconnected', transport: PeerTransport) => void} [options.onLost]
   *   транспорт, уже бывший `connected`, пропал: ушёл в `failed`/`closed` не по нашему `close()` или не вернулся из
   *   `disconnected` за `disconnectedGraceMs`. Вызывается не более одного раза; до первого `connected` не вызывается
   *   (ошибки старта разбирает `waitConnected`). Выход из `disconnected` ядро не обещает: потерю обычно сообщают
   *   `failed`/`closed`, grace – страховка
   * @param {number} [options.disconnectedGraceMs]
   */
  constructor(runtime, name, { onLost, disconnectedGraceMs = DISCONNECTED_GRACE_MS } = {}) {
    this.peer = new runtime.core.Peer(name);
    this.closed = false;
    this.state = 'new';
    this._waiters = new Set();
    this._onLost = onLost;
    this._graceMs = disconnectedGraceMs;
    this._graceTimer = null;
    this._wasConnected = false;
    this._lost = false;
    this._hold = runtime.router.hold();
    this._unroute = runtime.router.route('state', this.peer.id, ev => this._onState(ev[2]));
    /** Promise, который выполняется, когда нативный Peer закрыт до конца (после `close()`). */
    this.closePromise = null;
  }

  _onState(state) {
    if (this.closed) return;
    if ((state === 'failed' || state === 'disconnected') && this.state === 'connected') {
      debug('transport %s went %s', this.peer.id, state);
    }
    this.state = state;
    for (const waiter of [...this._waiters]) waiter(state);
    this._watchLoss(state);
  }

  // Потеря поднятого транспорта: failed/closed сразу, disconnected – по истечении grace.
  _watchLoss(state) {
    if (state === 'connected') {
      this._wasConnected = true;
      this._clearGrace();
    } else if (!this._wasConnected || this._lost) {
      return;
    } else if (state === 'failed' || state === 'closed') {
      this._notifyLost(state);
    } else if (state === 'disconnected' && this._graceTimer === null) {
      this._graceTimer = setTimeout(() => {
        this._graceTimer = null;
        if (!this.closed && this.state === 'disconnected') this._notifyLost('disconnected');
      }, this._graceMs);
      this._graceTimer.unref?.();
    }
  }

  _clearGrace() {
    clearTimeout(this._graceTimer);
    this._graceTimer = null;
  }

  _notifyLost(state) {
    if (this._lost || this.closed) return;
    this._lost = true;
    this._clearGrace();
    debug('transport %s lost (%s)', this.peer.id, state);
    this._onLost?.(state, this);
  }

  /** Дождаться connected; failed/closed и таймаут – ошибка. */
  waitConnected(timeout = CONNECT_TIMEOUT_MS) {
    return new Promise((resolve, reject) => {
      const check = state => {
        if (state === 'connected') done(resolve);
        else if (state === 'failed' || state === 'closed') done(() => reject(new Error(`voice transport ${state}`)));
      };
      const timer = setTimeout(() => done(() => reject(new Error('voice transport connect timeout'))), timeout);
      const done = fn => {
        clearTimeout(timer);
        this._waiters.delete(check);
        fn();
      };
      this._waiters.add(check);
      check(this.closed ? 'closed' : this.state);
    });
  }

  close() {
    if (this.closed) return this.closePromise;
    this.closed = true;
    this._clearGrace();
    for (const waiter of [...this._waiters]) waiter('closed');
    this._unroute();
    let closing;
    try {
      closing = Promise.resolve(this.peer.close());
    } catch (error) {
      closing = Promise.reject(error);
    }
    this.closePromise = closing
      .catch(error => debug('peer close failed: %s', error?.message))
      .finally(() => this._hold.release());
    return this.closePromise;
  }
}

/** Send-транспорт: один Opus-трек SendOnly, пакеты собирает и шлёт ядро. */
class SendTransport extends PeerTransport {
  /**
   * @param {{ core: Object, router: Object }} runtime
   * @param {Object} options
   * @param {string} options.name
   * @param {Object} options.params ответ createWebRtcTransport
   * @param {Object} options.opus результат opusFromCaps()
   * @param {number} options.ssrc
   * @param {string} options.cname
   * @param {Object} [options.parameters] fmtp Opus
   * @param {(state: string, transport: PeerTransport) => void} [options.onLost] см. PeerTransport
   * @param {number} [options.disconnectedGraceMs]
   */
  constructor(runtime, { name, params, opus, ssrc, cname, parameters = OPUS_SEND_PARAMETERS, onLost, disconnectedGraceMs }) {
    super(runtime, name, { onLost, disconnectedGraceMs });
    this.params = params;
    this.opus = opus;
    this.parameters = parameters;
    this.ssrc = ssrc;
    try {
      this.track = this.peer.addSendAudio({
        mid: '0',
        pt: opus.pt,
        fmtp: fmtpString(parameters),
        ssrc,
        cname,
        midExt: opus.midId,
        levelExt: opus.levelId,
      });
    } catch (error) {
      this.close();
      throw error;
    }
  }

  /** Трек открыт: можно слать RTP. */
  get ready() {
    return this.track.isOpen && !this.closed;
  }

  /**
   * ICE + DTLS. `request` – сигналинг (JSON-RPC); connectTransport вызывается ровно один раз.
   * @param {(method: string, data: Object) => Promise<Object>} request
   */
  async connect(request) {
    const offer = await this.peer.createOffer(NEGOTIATION_TIMEOUT_MS);
    await request('connectTransport', {
      transportId: this.params.id,
      dtlsParameters: { role: 'client', fingerprints: [fingerprintFromSdp(offer)] },
    });
    if (this.closed) throw new Error('voice transport closed');
    await this.peer.setRemoteDescription(buildSendAnswer(this.params, this.opus, this.parameters), 'answer');
    await this.waitConnected();
  }
}

/**
 * Recv-транспорт: по m-секции на консьюмер, пересогласование при добавлении и закрытии.
 * Закрытая секция остаётся в SDP как `m=audio 0` (порядок и mid не меняются); число закрытых
 * секций растёт, поэтому выше порога RecvSession пересоздаёт транспорт целиком.
 */
class RecvTransport extends PeerTransport {
  constructor(runtime, { name, params, onLost, disconnectedGraceMs }) {
    super(runtime, name, { onLost, disconnectedGraceMs });
    this.params = params;
    this.sections = []; // { consumer, closed, released }
    this._version = 1;
    this._connectedOnce = false;
    this._chain = Promise.resolve();
    this._closeQueued = false;
  }

  /** Число закрытых (m=audio 0) секций. */
  get closedCount() {
    let count = 0;
    for (const section of this.sections) if (section.closed) count++;
    return count;
  }

  /**
   * Добавить консьюмер: новая m-секция и пересогласование. SSRC привязывается в ядре до ответа,
   * то есть до resumeConsumer. Возвращает управление, когда answer применён и (для первого консьюмера)
   * транспорт соединён. Неудавшаяся секция помечается закрытой, а не вычёркивается: mid и порядок
   * секций должны сохраняться.
   * @param {Object} consumer ответ consume
   * @param {(method: string, data: Object) => Promise<Object>} request
   * @param {number} mode режим приёма
   */
  addConsumer(consumer, request, mode) {
    const section = { consumer, closed: false, released: false };
    this.sections.push(section);
    const ssrc = consumer.rtpParameters.encodings[0].ssrc;
    try {
      this.peer.addConsumer({ ssrc, key: ssrc, mode });
    } catch (error) {
      section.closed = true;
      throw error;
    }
    const task = this._chain.then(() => this._negotiate(request));
    this._chain = task.catch(() => {});
    return task.catch(error => {
      this._markClosed(section);
      throw error;
    });
  }

  _markClosed(section) {
    if (section.closed) return;
    section.closed = true;
    if (this.closed) return;
    try {
      this.peer.removeConsumer(section.consumer.rtpParameters.encodings[0].ssrc);
    } catch (error) {
      debug('removeConsumer failed: %s', error?.message);
    }
  }

  /** Сменить режим приёма консьюмера; закрытый транспорт и закрытая секция игнорируются. */
  setMode(ssrc, mode) {
    if (this.closed) return;
    const section = this.sections.find(s => !s.closed && s.consumer.rtpParameters.encodings[0].ssrc === ssrc);
    if (!section) return;
    this.peer.setConsumerMode(ssrc, mode);
  }

  /**
   * Закрыть секцию консьюмера (`m=audio 0`); близкие по времени закрытия сливаются в одно
   * пересогласование. Сервер консьюмер не закрывает (closeConsumer нет).
   * @param {string} consumerId
   * @param {(method: string, data: Object) => Promise<Object>} request
   * @returns {Promise<void>}
   */
  closeConsumer(consumerId, request) {
    const section = this.sections.find(s => s.consumer.id === consumerId && !s.closed);
    if (!section) return Promise.resolve();
    this._markClosed(section);
    if (this._closeQueued) return this._chain;
    this._closeQueued = true;
    const task = this._chain.then(() => {
      this._closeQueued = false;
      // libdatachannel не принимает offer без активных секций: закрытие последней ждёт следующего consume
      if (this.closed || !this.sections.some(s => !s.closed)) return undefined;
      return this._negotiate(request);
    });
    this._chain = task.catch(() => {});
    return task;
  }

  async _negotiate(request) {
    if (this.closed) throw new Error('voice transport closed');
    const offer = buildRecvOffer(this.params, this.sections, this._version++);
    const answer = await this.peer.answerOffer(offer, NEGOTIATION_TIMEOUT_MS);
    if (this.closed) throw new Error('voice transport closed');
    if (!this._connectedOnce) {
      this._connectedOnce = true;
      try {
        await request('connectTransport', {
          transportId: this.params.id,
          dtlsParameters: { role: 'client', fingerprints: [fingerprintFromSdp(answer)] },
        });
        await this.waitConnected();
      } catch (error) {
        this._connectedOnce = false;
        throw error;
      }
    }
    await this._releaseClosedTracks();
  }

  // Track и RtcpReceivingSession закрытых секций больше не нужны.
  async _releaseClosedTracks() {
    if (this.closed) return;
    const sections = this.sections.filter(s => s.closed && !s.released);
    if (sections.length === 0) return;
    try {
      await this.peer.releaseTracks(sections.map(s => s.consumer.rtpParameters.mid));
      for (const section of sections) section.released = true;
    } catch (error) {
      debug('releaseTracks failed: %s', error?.message);
    }
  }
}

module.exports = {
  PeerTransport,
  SendTransport,
  RecvTransport,
  CONNECT_TIMEOUT_MS,
  NEGOTIATION_TIMEOUT_MS,
  DISCONNECTED_GRACE_MS,
};
