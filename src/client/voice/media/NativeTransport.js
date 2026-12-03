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

/** Recv-транспорт: по m-секции на консьюмер, пересогласование при каждом новом. */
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
    this.consumers = [];
    this._version = 1;
    this._connectedOnce = false;
    this._tracks = new Map(); // mid -> { track, session }: ссылки не дают сборщику мусора забрать обёртки
    this._answerWaiters = [];
    this._chain = Promise.resolve();
    this.pc.onLocalDescription((sdp, type) => {
      if (String(type).toLowerCase() !== 'answer') return;
      const waiter = this._answerWaiters.shift();
      waiter?.(sdp);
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

  /**
   * Добавить консьюмер: новое пересогласование с дополнительной m-секцией. Секции уже
   * согласованных консьюмеров остаются в прежнем порядке. Возвращает управление, когда
   * answer применён и (для первого консьюмера) транспорт соединён.
   * @param {Object} consumer ответ consume
   * @param {(method: string, data: Object) => Promise<Object>} request
   */
  addConsumer(consumer, request) {
    const task = this._chain.then(() => this._negotiate(consumer, request));
    this._chain = task.catch(() => {});
    return task;
  }

  async _negotiate(consumer, request) {
    if (this.closed) throw new Error('voice transport closed');
    this.consumers.push(consumer);
    try {
      const answered = new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error('voice negotiation timeout')), NEGOTIATION_TIMEOUT_MS);
        this._answerWaiters.push(sdp => {
          clearTimeout(timer);
          resolve(sdp);
        });
      });
      this.pc.setRemoteDescription(buildRecvOffer(this.params, this.consumers, this._version++), 'offer');
      this.pc.setLocalDescription('answer');
      const answer = await answered;
      if (!this._connectedOnce) {
        this._connectedOnce = true;
        await request('connectTransport', {
          transportId: this.params.id,
          dtlsParameters: { role: 'client', fingerprints: [fingerprintFromSdp(answer)] },
        });
        await this.waitConnected();
      }
    } catch (error) {
      this.consumers = this.consumers.filter(c => c !== consumer);
      throw error;
    }
  }
}

module.exports = { NativePeer, NativeSendTransport, NativeRecvTransport, livePeerCount };
