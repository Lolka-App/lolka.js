'use strict';

// Обёртка node-datachannel (libdatachannel) для транспортов mediasoup.
//
// Транспорт mediasoup — ICE-lite: SDP собираем сами из ответа createWebRtcTransport (sdp.js),
// клиентом DTLS становимся мы (`connectTransport` с role 'client' и отпечатком из local SDP).
//
// Подводные камни node-datachannel, учтённые здесь:
//  - local description не появляется без явного `setLocalDescription`;
//  - `sendMessageBinary` бросает «Track is not open» до `track.onOpen`;
//  - `bytesSent()`/`rtt()` без RTCP бесполезны — считаем сами;
//  - процесс не завершается, пока в libdatachannel есть потоки: после закрытия последнего
//    PeerConnection зовём `cleanup()`;
//  - JS-обёртки Track/Audio надо держать живыми: собранный сборщиком мусора Track перестаёт
//    вызывать свои onMessage/onOpen, приём молча замирает через несколько секунд.

const { ensureVoiceDeps } = require('./deps');
const { URI_MID, URI_LEVEL, OPUS_SEND_PARAMETERS } = require('./caps');
const { buildSendAnswer, buildRecvOffer, fingerprintFromSdp, fmtpString } = require('./sdp');

const CONNECT_TIMEOUT_MS = 15000;
const NEGOTIATION_TIMEOUT_MS = 10000;
const CLEANUP_DELAY_MS = 300;

let livePeers = 0;
let cleanupTimer = null;

function peerOpened() {
  livePeers++;
  clearTimeout(cleanupTimer);
  cleanupTimer = null;
}

function peerClosed() {
  livePeers--;
  if (livePeers > 0 || cleanupTimer) return;
  // даём нативным потокам завершить close() и освобождаем их, иначе процесс не выйдет сам
  cleanupTimer = setTimeout(() => {
    cleanupTimer = null;
    if (livePeers === 0) ensureVoiceDeps().ndc.cleanup();
  }, CLEANUP_DELAY_MS);
}

/** Число живых PeerConnection в процессе (для тестов и stats). */
function livePeerCount() {
  return livePeers;
}

class NativePeer {
  constructor(name) {
    const { ndc } = ensureVoiceDeps();
    this.name = name;
    this.closed = false;
    this.state = 'new';
    this._stateWaiters = new Set();
    this.pc = new ndc.PeerConnection(name, { iceServers: [], disableAutoNegotiation: true, forceMediaTransport: true });
    peerOpened();
    this.pc.onStateChange(state => {
      this.state = state;
      for (const waiter of [...this._stateWaiters]) waiter(state);
    });
  }

  /** Дождаться connected; failed/closed и таймаут — ошибка. */
  waitConnected(timeout = CONNECT_TIMEOUT_MS) {
    return new Promise((resolve, reject) => {
      const check = state => {
        if (state === 'connected') done(resolve);
        else if (state === 'failed' || state === 'closed') done(() => reject(new Error(`voice transport ${state}`)));
      };
      const timer = setTimeout(() => done(() => reject(new Error('voice transport connect timeout'))), timeout);
      const done = fn => {
        clearTimeout(timer);
        this._stateWaiters.delete(check);
        fn();
      };
      this._stateWaiters.add(check);
      check(this.state);
    });
  }

  close() {
    if (this.closed) return;
    this.closed = true;
    this._tracks?.clear();
    for (const waiter of [...this._stateWaiters]) waiter('closed');
    try {
      this.pc.close();
    } catch {
      // ignore
    }
    peerClosed();
  }
}

/** Send-транспорт: один Opus-трек SendOnly, пакеты уходят целиком готовым RTP. */
class NativeSendTransport extends NativePeer {
  /**
   * @param {Object} options
   * @param {string} options.name
   * @param {Object} options.params ответ createWebRtcTransport
   * @param {Object} options.opus результат opusFromCaps()
   * @param {number} options.ssrc
   * @param {string} options.cname
   * @param {Object} [options.parameters] fmtp Opus
   */
  constructor({ name, params, opus, ssrc, cname, parameters = OPUS_SEND_PARAMETERS }) {
    super(name);
    const { ndc } = ensureVoiceDeps();
    this.params = params;
    this.opus = opus;
    this.parameters = parameters;
    this._open = false;
    const audio = new ndc.Audio('0', 'SendOnly');
    this._audio = audio;
    audio.addOpusCodec(opus.pt, fmtpString(parameters));
    audio.addSSRC(ssrc, cname, name, `${name}-audio`);
    audio.parseSdpLine(`a=extmap:${opus.midId} ${URI_MID}`);
    audio.parseSdpLine(`a=extmap:${opus.levelId} ${URI_LEVEL}`);
    this.track = this.pc.addTrack(audio);
    this.track.onOpen(() => {
      this._open = true;
    });
  }

  /** Трек открыт: можно слать RTP. */
  get ready() {
    return this._open && !this.closed;
  }

  /**
   * ICE + DTLS. `request` — сигналинг (JSON-RPC); connectTransport вызывается ровно один раз.
   * @param {(method: string, data: Object) => Promise<Object>} request
   */
  async connect(request) {
    const offer = new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('voice local description timeout')), NEGOTIATION_TIMEOUT_MS);
      this.pc.onLocalDescription((sdp, type) => {
        if (String(type).toLowerCase() !== 'offer') return;
        clearTimeout(timer);
        resolve(sdp);
      });
    });
    this.pc.setLocalDescription('offer');
    const localSdp = await offer;
    await request('connectTransport', {
      transportId: this.params.id,
      dtlsParameters: { role: 'client', fingerprints: [fingerprintFromSdp(localSdp)] },
    });
    if (this.closed) throw new Error('voice transport closed');
    this.pc.setRemoteDescription(buildSendAnswer(this.params, this.opus, this.parameters), 'answer');
    await this.waitConnected();
  }

  /** @returns {boolean} false — не открыт трек, backpressure или ошибка отправки */
  send(rtp) {
    if (!this.ready) return false;
    try {
      return this.track.sendMessageBinary(rtp) !== false;
    } catch {
      return false;
    }
  }
}

/**
 * Recv-транспорт: по m-секции на консьюмер, пересогласование при добавлении и закрытии.
 * Закрытая секция остаётся в SDP как `m=audio 0` (порядок и mid не меняются); число закрытых
 * секций растёт, поэтому выше порога RecvSession пересоздаёт транспорт целиком.
 */
class NativeRecvTransport extends NativePeer {
  /**
   * @param {Object} options
   * @param {string} options.name
   * @param {Object} options.params ответ createWebRtcTransport
   * @param {(rtp: Buffer, mid: string) => void} options.onRtp
   */
  constructor({ name, params, onRtp }) {
    super(name);
    const { ndc } = ensureVoiceDeps();
    this.params = params;
    this.sections = []; // { consumer, closed }
    this._version = 1;
    this._connectedOnce = false;
    this._tracks = new Map(); // mid -> { track, session }: ссылки не дают сборщику мусора забрать обёртки
    this._answerWaiters = [];
    this._chain = Promise.resolve();
    this._closeQueued = false;
    this.pc.onLocalDescription((sdp, type) => {
      if (String(type).toLowerCase() !== 'answer') return;
      this._answerWaiters.shift()?.resolve(sdp);
    });
    this.pc.onTrack(track => {
      const session = new ndc.RtcpReceivingSession();
      track.setMediaHandler(session);
      const mid = track.mid();
      this._tracks.set(mid, { track, session });
      track.onMessage(message => {
        if (!this.closed) onRtp(Buffer.from(message), mid);
      });
    });
  }

  /** Число закрытых (m=audio 0) секций. */
  get closedCount() {
    let count = 0;
    for (const section of this.sections) if (section.closed) count++;
    return count;
  }

  /**
   * Добавить консьюмер: новое пересогласование с дополнительной m-секцией. Возвращает управление,
   * когда answer применён и (для первого консьюмера) транспорт соединён. Неудавшаяся секция
   * помечается закрытой, а не вычёркивается: mid и порядок секций должны сохраняться.
   * @param {Object} consumer ответ consume
   * @param {(method: string, data: Object) => Promise<Object>} request
   */
  addConsumer(consumer, request) {
    const section = { consumer, closed: false };
    this.sections.push(section);
    const task = this._chain.then(() => this._negotiate(request));
    this._chain = task.catch(() => {});
    return task.catch(error => {
      section.closed = true;
      throw error;
    });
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
    section.closed = true;
    if (this._closeQueued) return this._chain;
    this._closeQueued = true;
    const task = this._chain.then(() => {
      this._closeQueued = false;
      // libdatachannel не принимает offer без активных секций: закрытие последней ждёт следующего consume
      if (!this.sections.some(s => !s.closed)) return undefined;
      return this._negotiate(request);
    });
    this._chain = task.catch(() => {});
    return task;
  }

  async _negotiate(request) {
    if (this.closed) throw new Error('voice transport closed');
    const waiter = {};
    const answered = new Promise((resolve, reject) => {
      waiter.resolve = sdp => {
        clearTimeout(waiter.timer);
        resolve(sdp);
      };
      waiter.reject = error => {
        clearTimeout(waiter.timer);
        reject(error);
      };
      waiter.timer = setTimeout(() => waiter.reject(new Error('voice negotiation timeout')), NEGOTIATION_TIMEOUT_MS);
    });
    answered.catch(() => {}); // отказ без ожидающего (setRemoteDescription бросил) не должен стать unhandledRejection
    this._answerWaiters.push(waiter);
    try {
      this.pc.setRemoteDescription(buildRecvOffer(this.params, this.sections, this._version++), 'offer');
      this.pc.setLocalDescription('answer');
      const answer = await answered;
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
    } catch (error) {
      clearTimeout(waiter.timer);
      const index = this._answerWaiters.indexOf(waiter);
      if (index !== -1) this._answerWaiters.splice(index, 1);
      throw error;
    }
    this._releaseClosedTracks();
  }

  // Track и RtcpReceivingSession закрытых секций больше не нужны.
  _releaseClosedTracks() {
    for (const section of this.sections) {
      if (section.closed) this._tracks.delete(section.consumer.rtpParameters.mid);
    }
  }

  close() {
    if (this.closed) return;
    for (const waiter of this._answerWaiters.splice(0)) waiter.reject(new Error('voice transport closed'));
    super.close();
  }
}

module.exports = { NativePeer, NativeSendTransport, NativeRecvTransport, livePeerCount };
