// Спайк J0: голос lolka.js на node-datachannel (libdatachannel) вместо libwebrtc.
// Не входит в `files` пакета. Перед запуском: npm i --no-save node-datachannel@0.33.7
// (package.json спайк не меняет). Запуск: node scripts/spike-ndc.mjs <сценарий> [--флаги]
//
// Сценарии:
//   send     отправка Ogg/Opus в SFU: ICE/DTLS, connectTransport, produce, RTP с mid и ssrc-audio-level
//   recv     два продюсера + потребитель: пересогласование, track.onMessage по обоим SSRC
//   idle     send без RTP N секунд: транспорт должен остаться connected
//   load     N PeerConnection x 50 пакетов/с в одном процессе: CPU главного потока, процесса, потоки
//   platform require('node-datachannel') + минимальный loopback PeerConnection
//   reuse    3 раза: подключиться, отправить, close(), cleanup(), создать заново в том же процессе
//
// Флаги: --sfu ws://127.0.0.1:18190   --file /tmp/spike-music.opus   --seconds 10
//        --n 100   --idle 300   --token-base 1   --rooms per-peer|shared   --hold
//
// Токены для фейкового backend'а: `u<id>` (комната spike) или `u<id>r<room>`.

import { createRequire } from 'node:module';
import { createReadStream } from 'node:fs';
import { execFileSync } from 'node:child_process';
import { readdirSync } from 'node:fs';
import { performance } from 'node:perf_hooks';

const require = createRequire(import.meta.url);

const URI_MID = 'urn:ietf:params:rtp-hdrext:sdes:mid';
const URI_LEVEL = 'urn:ietf:params:rtp-hdrext:ssrc-audio-level';
const FMTP = { minptime: 10, useinbandfec: 1, usedtx: 1, 'sprop-stereo': 1, stereo: 1 };

const args = parseArgs(process.argv.slice(2));
const log = (...a) => console.log(new Date().toISOString().slice(11, 23), ...a);

function parseArgs(argv) {
  const out = { _: [] };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a.startsWith('--')) {
      const key = a.slice(2);
      const next = argv[i + 1];
      if (next === undefined || next.startsWith('--')) out[key] = true;
      else {
        out[key] = next;
        i++;
      }
    } else out._.push(a);
  }
  return out;
}

// ---------------------------------------------------------------------------------------
// Сигналинг (JSON-RPC поверх WS, как VoiceSignaling в lolka.js)
// ---------------------------------------------------------------------------------------

class Signaling {
  constructor(url, onNotification = () => {}) {
    this.url = url;
    this.onNotification = onNotification;
    this.pending = new Map();
    this.nextId = 1;
  }

  connect() {
    const WebSocket = require('ws');
    return new Promise((resolve, reject) => {
      this.ws = new WebSocket(this.url);
      this.ws.on('open', resolve);
      this.ws.on('error', reject);
      this.ws.on('close', (code) => {
        this.closedCode = code;
        for (const [, p] of this.pending) p.reject(new Error(`signaling closed ${code}`));
        this.pending.clear();
      });
      this.ws.on('message', (buf) => {
        const obj = JSON.parse(buf.toString());
        if (obj.response) {
          const p = this.pending.get(obj.id);
          if (!p) return;
          this.pending.delete(obj.id);
          if (obj.error) p.reject(new Error(String(obj.error)));
          else p.resolve(obj.data ?? {});
        } else if (obj.notification) this.onNotification(obj.method, obj.data ?? {});
      });
    });
  }

  request(method, data = {}) {
    return new Promise((resolve, reject) => {
      const id = this.nextId++;
      const timer = setTimeout(() => {
        this.pending.delete(id);
        reject(new Error(`timeout ${method}`));
      }, 15000);
      this.pending.set(id, {
        resolve: (v) => (clearTimeout(timer), resolve(v)),
        reject: (e) => (clearTimeout(timer), reject(e)),
      });
      this.ws.send(JSON.stringify({ id, method, data }));
    });
  }

  close() {
    this.ws?.close();
  }
}

// ---------------------------------------------------------------------------------------
// router caps, SDP
// ---------------------------------------------------------------------------------------

function opusFromCaps(caps) {
  const codec = caps.codecs.find((c) => c.mimeType.toLowerCase() === 'audio/opus');
  const ext = (uri) => caps.headerExtensions.find((e) => e.kind === 'audio' && e.uri === uri);
  return {
    codec,
    pt: codec.preferredPayloadType,
    midId: ext(URI_MID)?.preferredId,
    levelId: ext(URI_LEVEL)?.preferredId,
    midExt: ext(URI_MID),
    levelExt: ext(URI_LEVEL),
  };
}

// То, что шлёт mediasoup-client в consume: Opus как в router caps + два расширения.
function recvCapabilities(opus) {
  return {
    codecs: [{ ...opus.codec, rtcpFeedback: [] }],
    headerExtensions: [opus.midExt, opus.levelExt].filter(Boolean),
  };
}

function fmtpString(params) {
  return Object.entries(params)
    .map(([k, v]) => `${k}=${v}`)
    .join(';');
}

function iceBlock(t) {
  const lines = [`a=ice-ufrag:${t.iceParameters.usernameFragment}`, `a=ice-pwd:${t.iceParameters.password}`];
  for (const c of t.iceCandidates) {
    if (c.protocol !== 'udp') continue;
    lines.push(`a=candidate:${c.foundation} 1 udp ${c.priority} ${c.ip ?? c.address} ${c.port} typ ${c.type}`);
  }
  lines.push('a=end-of-candidates', 'a=ice-options:renomination');
  return lines;
}

function fingerprintLine(t) {
  const fp = t.dtlsParameters.fingerprints.find((f) => f.algorithm === 'sha-256') ?? t.dtlsParameters.fingerprints[0];
  return `a=fingerprint:${fp.algorithm} ${fp.value}`;
}

function candidateConnAddr(t) {
  const c = t.iceCandidates.find((x) => x.protocol === 'udp');
  return c.ip ?? c.address;
}

// Remote answer для send-транспорта (SFU = ICE-lite, setup:passive -> мы DTLS-клиент).
function buildSendAnswer(t, opus, fmtp) {
  return (
    [
      'v=0',
      'o=lolka-spike 10000 1 IN IP4 0.0.0.0',
      's=-',
      't=0 0',
      'a=ice-lite',
      fingerprintLine(t),
      'a=msid-semantic: WMS *',
      'a=group:BUNDLE 0',
      `m=audio 7 UDP/TLS/RTP/SAVPF ${opus.pt}`,
      `c=IN IP4 ${candidateConnAddr(t)}`,
      `a=rtpmap:${opus.pt} opus/48000/2`,
      `a=fmtp:${opus.pt} ${fmtpString(fmtp)}`,
      `a=extmap:${opus.midId} ${URI_MID}`,
      `a=extmap:${opus.levelId} ${URI_LEVEL}`,
      'a=setup:passive',
      'a=mid:0',
      'a=recvonly',
      ...iceBlock(t),
      'a=rtcp-mux',
      'a=rtcp-rsize',
    ].join('\r\n') + '\r\n'
  );
}

// Remote offer для recv-транспорта: по m-секции на консьюмер.
function buildRecvOffer(t, consumers, version) {
  const mids = consumers.map((c) => c.rtpParameters.mid);
  const head = [
    'v=0',
    `o=lolka-spike 10000 ${version} IN IP4 0.0.0.0`,
    's=-',
    't=0 0',
    'a=ice-lite',
    fingerprintLine(t),
    'a=msid-semantic: WMS *',
    `a=group:BUNDLE ${mids.join(' ')}`,
  ];
  const sections = consumers.map((c) => {
    const rp = c.rtpParameters;
    const codec = rp.codecs[0];
    const ssrc = rp.encodings[0].ssrc;
    const lines = [
      `m=audio 7 UDP/TLS/RTP/SAVPF ${codec.payloadType}`,
      `c=IN IP4 ${candidateConnAddr(t)}`,
      `a=rtpmap:${codec.payloadType} opus/48000/2`,
    ];
    if (codec.parameters && Object.keys(codec.parameters).length)
      lines.push(`a=fmtp:${codec.payloadType} ${fmtpString(codec.parameters)}`);
    for (const e of rp.headerExtensions) lines.push(`a=extmap:${e.id} ${e.uri}`);
    lines.push('a=setup:actpass', `a=mid:${rp.mid}`, 'a=sendonly', ...iceBlock(t), 'a=rtcp-mux', 'a=rtcp-rsize');
    lines.push(`a=msid:${c.producerId} ${c.id}`);
    lines.push(`a=ssrc:${ssrc} cname:${rp.rtcp.cname}`);
    return lines.join('\r\n');
  });
  return [...head, ...sections].join('\r\n') + '\r\n';
}

function fingerprintFromSdp(sdp) {
  const m = /a=fingerprint:(\S+) (\S+)/.exec(sdp);
  return { algorithm: m[1].toLowerCase(), value: m[2].toUpperCase() };
}

// ---------------------------------------------------------------------------------------
// RTP / Opus
// ---------------------------------------------------------------------------------------

// Длительность одиночного Opus-пакета (code 0) по TOC, мс. Для спайка достаточно проверить 20 мс.
function opusFrameMs(packet) {
  const cfg = packet[0] >> 3;
  if (cfg < 12) return [10, 20, 40, 60][cfg & 3];
  if (cfg < 16) return [10, 20][cfg & 1];
  return [2.5, 5, 10, 20][cfg & 3];
}

function isSilentOpus(packet) {
  return packet.length <= 3;
}

// RTP: V=2, X=1, one-byte-расширения 0xBEDE: mid (строка) и ssrc-audio-level.
function buildRtp({ pt, seq, ts, ssrc, marker, mid, midId, levelId, silent, payload }) {
  const midBuf = Buffer.from(mid);
  const extLen = 1 + midBuf.length + 1 + 1;
  const extPad = (4 - (extLen % 4)) % 4;
  const extWords = (extLen + extPad) / 4;
  const buf = Buffer.allocUnsafe(12 + 4 + extWords * 4 + payload.length);
  buf[0] = 0x90;
  buf[1] = (marker ? 0x80 : 0) | pt;
  buf.writeUInt16BE(seq & 0xffff, 2);
  buf.writeUInt32BE(ts >>> 0, 4);
  buf.writeUInt32BE(ssrc >>> 0, 8);
  buf.writeUInt16BE(0xbede, 12);
  buf.writeUInt16BE(extWords, 14);
  let o = 16;
  buf[o++] = (midId << 4) | (midBuf.length - 1);
  midBuf.copy(buf, o);
  o += midBuf.length;
  buf[o++] = levelId << 4;
  buf[o++] = silent ? 127 : 30; // V=0, -dBov: 127 = тишина, 30 = «говорит»
  for (let i = 0; i < extPad; i++) buf[o++] = 0;
  payload.copy(buf, o);
  return buf;
}

function parseRtp(buf, levelId = 10) {
  if (buf.length < 12 || buf[0] >> 6 !== 2) return null;
  const cc = buf[0] & 0xf;
  const x = (buf[0] >> 4) & 1;
  const pad = (buf[0] >> 5) & 1;
  let o = 12 + cc * 4;
  let level = null;
  let mid = null;
  if (x) {
    const profile = buf.readUInt16BE(o);
    const words = buf.readUInt16BE(o + 2);
    if (profile === 0xbede) {
      let p = o + 4;
      const end = o + 4 + words * 4;
      while (p < end) {
        if (buf[p] === 0) {
          p++;
          continue;
        }
        const id = buf[p] >> 4;
        const len = (buf[p] & 0xf) + 1;
        if (id === 15) break;
        if (len === 1 && id === levelId) level = buf[p + 1] & 0x7f;
        p += 1 + len;
      }
    }
    o += 4 + words * 4;
  }
  const end = buf.length - (pad ? buf[buf.length - 1] : 0);
  return { pt: buf[1] & 0x7f, seq: buf.readUInt16BE(2), ts: buf.readUInt32BE(4), ssrc: buf.readUInt32BE(8), level, mid, payload: buf.subarray(o, end) };
}

async function loadOpusPackets(file) {
  const prism = require('prism-media');
  const packets = [];
  await new Promise((resolve, reject) => {
    const demux = new prism.opus.OggDemuxer();
    demux.on('data', (p) => packets.push(Buffer.from(p)));
    demux.on('end', resolve);
    demux.on('error', reject);
    createReadStream(file).pipe(demux);
  });
  return packets;
}

// ---------------------------------------------------------------------------------------
// Транспорты
// ---------------------------------------------------------------------------------------

function ndcLib() {
  return require('node-datachannel');
}

function waitFor(pred, ms, what) {
  return new Promise((resolve, reject) => {
    const t0 = performance.now();
    const iv = setInterval(() => {
      if (pred()) {
        clearInterval(iv);
        resolve();
      } else if (performance.now() - t0 > ms) {
        clearInterval(iv);
        reject(new Error(`timeout waiting ${what}`));
      }
    }, 10);
  });
}

// Один клиент SFU: сигналинг + send-транспорт (+ опционально recv).
class Peer {
  constructor(name, sfu, token) {
    this.name = name;
    this.sfu = sfu;
    this.token = token;
    this.notifications = [];
    this.timeline = {};
  }

  async join() {
    const t0 = performance.now();
    this.sig = new Signaling(`${this.sfu}?token=${this.token}`, (m, d) => {
      this.notifications.push({ m, d, at: Date.now() });
      this.onNotification?.(m, d);
    });
    await this.sig.connect();
    this.caps = await this.sig.request('getRouterRtpCapabilities', {});
    this.opus = opusFromCaps(this.caps);
    this.timeline.signaling = performance.now() - t0;
  }

  async createSend({ extraFmtp = {} } = {}) {
    const ndc = ndcLib();
    const t0 = performance.now();
    const params = await this.sig.request('createWebRtcTransport', { direction: 'send', bwe: false });
    this.sendParams = params;
    const pc = new ndc.PeerConnection(`${this.name}-send`, {
      iceServers: [],
      disableAutoNegotiation: true,
      forceMediaTransport: true,
    });
    this.sendPc = pc;
    this.ssrc = (Math.random() * 0xffffffff) >>> 0;
    this.cname = `spike-${Math.random().toString(36).slice(2, 10)}`;
    const fmtp = { ...FMTP, ...extraFmtp };
    this.fmtp = fmtp;
    const audio = new ndc.Audio('0', 'SendOnly');
    audio.addOpusCodec(this.opus.pt, fmtpString(fmtp));
    audio.addSSRC(this.ssrc, this.cname, this.name, `${this.name}-audio`);
    audio.parseSdpLine(`a=extmap:${this.opus.midId} ${URI_MID}`);
    audio.parseSdpLine(`a=extmap:${this.opus.levelId} ${URI_LEVEL}`);
    this.track = pc.addTrack(audio);
    this.states = [];
    pc.onStateChange((s) => {
      this.states.push([Date.now(), `pc:${s}`]);
      this.onState?.('pc', s);
    });
    pc.onIceStateChange((s) => {
      this.states.push([Date.now(), `ice:${s}`]);
      this.onState?.('ice', s);
    });
    this.trackOpen = false;
    this.track.onOpen(() => {
      this.trackOpen = true;
      this.timeline.trackOpen = performance.now() - t0;
    });
    const localOffer = new Promise((res) => pc.onLocalDescription((sdp, type) => type.toLowerCase() === 'offer' && res(sdp)));
    pc.setLocalDescription('offer');
    this.localOffer = await localOffer;
    // connectTransport: role client + отпечаток из local SDP
    const fingerprint = fingerprintFromSdp(this.localOffer);
    await this.sig.request('connectTransport', {
      transportId: params.id,
      dtlsParameters: { role: 'client', fingerprints: [fingerprint] },
    });
    this.answerSdp = buildSendAnswer(params, this.opus, fmtp);
    pc.setRemoteDescription(this.answerSdp, 'answer');
    await waitFor(() => pc.state() === 'connected', 15000, `${this.name} pc connected`);
    this.timeline.connected = performance.now() - t0;
    await waitFor(() => this.trackOpen, 5000, `${this.name} track open`);
  }

  async produce() {
    const rtpParameters = {
      mid: '0',
      codecs: [
        {
          mimeType: 'audio/opus',
          payloadType: this.opus.pt,
          clockRate: 48000,
          channels: 2,
          parameters: this.fmtp,
          rtcpFeedback: [],
        },
      ],
      headerExtensions: [
        { uri: URI_MID, id: this.opus.midId, encrypt: false, parameters: {} },
        { uri: URI_LEVEL, id: this.opus.levelId, encrypt: false, parameters: {} },
      ],
      encodings: [{ ssrc: this.ssrc }],
      rtcp: { cname: this.cname, reducedSize: true },
    };
    const res = await this.sig.request('produce', {
      transportId: this.sendParams.id,
      kind: 'audio',
      rtpParameters,
      appData: { source: 'mic' },
    });
    this.producerId = res.id;
    this.seq = (Math.random() * 0xffff) | 0;
    this.tsOrigin = (Math.random() * 0xffffffff) >>> 0;
    this.sentPackets = 0;
    this.drops = 0;
    return res;
  }

  sendOpus(packet, index, marker = false) {
    const silent = isSilentOpus(packet);
    const rtp = buildRtp({
      pt: this.opus.pt,
      seq: this.seq + index,
      ts: this.tsOrigin + index * 960,
      ssrc: this.ssrc,
      marker,
      mid: '0',
      midId: this.opus.midId,
      levelId: this.opus.levelId,
      silent,
      payload: packet,
    });
    const ok = this.track.sendMessageBinary(rtp);
    if (ok) this.sentPackets++;
    else this.drops++;
    return ok;
  }

  async createRecv() {
    const ndc = ndcLib();
    const params = await this.sig.request('createWebRtcTransport', { direction: 'recv', bwe: false });
    this.recvParams = params;
    const pc = new ndc.PeerConnection(`${this.name}-recv`, {
      iceServers: [],
      disableAutoNegotiation: true,
      forceMediaTransport: true,
    });
    this.recvPc = pc;
    this.consumers = [];
    this.offerVersion = 1;
    this.recvConnected = false;
    this.rtpBySsrc = new Map();
    this.recvTracks = [];
    pc.onTrack((track) => {
      this.recvTracks.push(track);
      const sess = new ndc.RtcpReceivingSession();
      track.setMediaHandler(sess);
      track.onMessage((msg) => {
        const lv = this.consumers.flatMap((c) => c.rtpParameters.headerExtensions).find((e) => e.uri === URI_LEVEL)?.id;
        const p = parseRtp(Buffer.from(msg), lv);
        if (!p) return;
        let s = this.rtpBySsrc.get(p.ssrc);
        if (!s) {
          s = { count: 0, bytes: 0, first: Date.now(), levels: new Set(), lastSeq: null, gaps: 0, pt: p.pt };
          this.rtpBySsrc.set(p.ssrc, s);
        }
        s.count++;
        s.bytes += msg.length;
        if (p.level !== null) s.levels.add(p.level);
        if (s.lastSeq !== null && ((s.lastSeq + 1) & 0xffff) !== p.seq) s.gaps++;
        s.lastSeq = p.seq;
      });
    });
    pc.onStateChange((s) => {
      this.onState?.('pc', s);
    });
  }

  // consume + пересогласование: новая m-секция в offer.
  async consume(producerId) {
    const params = await this.sig.request('consume', {
      transportId: this.recvParams.id,
      producerId,
      rtpCapabilities: recvCapabilities(this.opus),
    });
    this.consumers.push(params);
    const pc = this.recvPc;
    const offer = buildRecvOffer(this.recvParams, this.consumers, this.offerVersion++);
    const answered = new Promise((res) => {
      pc.onLocalDescription((sdp, type) => type.toLowerCase() === 'answer' && res(sdp));
    });
    const tracksBefore = this.recvTracks.length;
    pc.setRemoteDescription(offer, 'offer');
    pc.setLocalDescription('answer');
    const answer = await answered;
    if (!this.recvConnected) {
      await this.sig.request('connectTransport', {
        transportId: this.recvParams.id,
        dtlsParameters: { role: 'client', fingerprints: [fingerprintFromSdp(answer)] },
      });
      this.recvConnected = true;
    }
    await waitFor(() => this.recvTracks.length > tracksBefore, 5000, 'onTrack');
    await waitFor(() => pc.state() === 'connected', 15000, 'recv pc connected');
    await this.sig.request('resumeConsumer', { consumerId: params.id });
    return { params, offer, answer };
  }

  close() {
    try {
      this.sendPc?.close();
      this.recvPc?.close();
    } catch {}
    this.sig?.close();
  }
}

// ---------------------------------------------------------------------------------------
// Пейсер для спайка: абсолютное расписание start + n*20 мс
// ---------------------------------------------------------------------------------------

function pace(tickFn, stepMs = 20) {
  let n = 0;
  let stopped = false;
  const start = performance.now();
  const lateness = [];
  const loop = () => {
    if (stopped) return;
    const now = performance.now();
    const target = start + n * stepMs;
    lateness.push(now - target);
    if (tickFn(n) === false) {
      stopped = true;
      return;
    }
    n++;
    setTimeout(loop, Math.max(0, start + n * stepMs - performance.now()));
  };
  setTimeout(loop, 0);
  return {
    stop: () => (stopped = true),
    lateness,
  };
}

// ---------------------------------------------------------------------------------------
// Сценарии
// ---------------------------------------------------------------------------------------

const SFU = args.sfu ?? 'ws://127.0.0.1:18190';

async function scenarioSend() {
  const file = args.file ?? '/tmp/spike-music.opus';
  const seconds = Number(args.seconds ?? 10);
  const packets = await loadOpusPackets(file);
  const durations = new Map();
  for (const p of packets) durations.set(opusFrameMs(p), (durations.get(opusFrameMs(p)) ?? 0) + 1);
  log(`файл ${file}: ${packets.length} пакетов, длительности кадров`, Object.fromEntries(durations));

  const peer = new Peer('send', SFU, `u${args['token-base'] ?? 1}`);
  await peer.join();
  log('router caps opus:', JSON.stringify(peer.opus.codec), 'midId', peer.opus.midId, 'levelId', peer.opus.levelId);
  await peer.createSend();
  log('send: connected, таймлайн мс', JSON.stringify(peer.timeline));
  log('local offer:\n' + peer.localOffer);
  log('remote answer:\n' + peer.answerSdp);
  log('pair:', JSON.stringify(peer.sendPc.getSelectedCandidatePair()));
  const res = await peer.produce();
  log('produce принят, id', res.id);
  if (args.hold) {
    log('hold: шлём файл по кругу, Ctrl+C для выхода (token u' + (args['token-base'] ?? 1) + ')');
  }
  let idx = 0;
  const total = Math.min(packets.length, seconds * 50);
  await new Promise((resolve) => {
    pace((n) => {
      const p = packets[idx % packets.length];
      peer.sendOpus(p, n, n === 0);
      idx++;
      if (!args.hold && n + 1 >= total) {
        resolve();
        return false;
      }
      return true;
    });
  });
  log(`отправлено ${peer.sentPackets}, drops ${peer.drops}, bytesSent ${peer.sendPc.bytesSent()}, rtt ${peer.sendPc.rtt()}`);
  await new Promise((r) => setTimeout(r, 500));
  peer.close();
  return peer;
}

async function scenarioRecv() {
  const file = args.file ?? '/tmp/spike-music.opus';
  const seconds = Number(args.seconds ?? 8);
  const packets = await loadOpusPackets(file);
  const listener = new Peer('listener', SFU, 'u3');
  await listener.join();
  await listener.createRecv();
  const newProducers = [];
  listener.onNotification = (m, d) => m === 'newProducer' && newProducers.push(d);

  const producers = [];
  for (const uid of [1, 2]) {
    const p = new Peer(`prod${uid}`, SFU, `u${uid}`);
    await p.join();
    await p.createSend();
    await p.produce();
    log(`продюсер u${uid}: ssrc ${p.ssrc}, producerId ${p.producerId}`);
    producers.push(p);
  }
  // Первый продюсер начинает слать до пересогласования, второй присоединяется позже.
  const pacers = [];
  const startSending = (p, offset) =>
    pacers.push(
      pace((n) => {
        p.sendOpus(packets[(n + offset) % packets.length], n, n === 0);
        return true;
      }),
    );
  startSending(producers[0], 0);
  const { producers: existing } = await listener.sig.request('getProducers', {});
  log('getProducers у слушателя:', existing.length, 'newProducer нотификаций:', newProducers.length);
  const r1 = await listener.consume(producers[0].producerId);
  log('consume #1: mid', r1.params.rtpParameters.mid, 'ssrc', r1.params.rtpParameters.encodings[0].ssrc);
  log('remote offer #1:\n' + r1.offer);
  log('local answer #1:\n' + r1.answer);
  await new Promise((r) => setTimeout(r, 1500));
  startSending(producers[1], 1000);
  const r2 = await listener.consume(producers[1].producerId);
  log('consume #2 (пересогласование): mid', r2.params.rtpParameters.mid, 'ssrc', r2.params.rtpParameters.encodings[0].ssrc);
  log('remote offer #2:\n' + r2.offer);
  log('local answer #2:\n' + r2.answer);
  await new Promise((r) => setTimeout(r, seconds * 1000));
  for (const p of pacers) p.stop();
  const expect = producers.map((p) => p.ssrc >>> 0);
  for (const [ssrc, s] of listener.rtpBySsrc) {
    log(`RTP у слушателя: ssrc ${ssrc} (${expect.includes(ssrc) ? 'продюсер' : '?'}) пакетов ${s.count}, байт ${s.bytes}, пропусков seq ${s.gaps}, pt ${s.pt}, уровни ${[...s.levels].slice(0, 6)}`);
  }
  log('ссрс консьюмеров:', listener.consumers.map((c) => c.rtpParameters.encodings[0].ssrc).join(','), 'продюсеров:', expect.join(','));
  log('consumer rtpParameters #1:', JSON.stringify(listener.consumers[0].rtpParameters));
  log('recv tracks:', listener.recvTracks.length, 'pc state', listener.recvPc.state());
  producers.forEach((p) => p.close());
  listener.close();
}

async function scenarioIdle() {
  const idle = Number(args.idle ?? 300);
  const packets = await loadOpusPackets(args.file ?? '/tmp/spike-music.opus');
  const peer = new Peer('idle', SFU, 'u1');
  await peer.join();
  await peer.createSend();
  await peer.produce();
  const changes = [];
  peer.onState = (kind, s) => changes.push([Math.round((performance.now() - t0) / 1000), kind, s]);
  const t0 = performance.now();
  // 3 секунды звука, чтобы убедиться в живости, затем тишина без RTP
  await new Promise((resolve) =>
    pace((n) => {
      peer.sendOpus(packets[n % packets.length], n, n === 0);
      if (n >= 150) return resolve(), false;
      return true;
    }),
  );
  log('звук отправлен, дальше idle', idle, 'с без RTP');
  const tIdle = performance.now();
  const probe = setInterval(() => {
    log(`idle +${Math.round((performance.now() - tIdle) / 1000)} с: pc=${peer.sendPc.state()} ice=${peer.sendPc.iceState()} rtt=${peer.sendPc.rtt()}`);
  }, 30000);
  await new Promise((r) => setTimeout(r, idle * 1000));
  clearInterval(probe);
  log('после idle: pc', peer.sendPc.state(), 'ice', peer.sendPc.iceState(), 'смены состояний за idle:', JSON.stringify(changes));
  // Пакеты после idle доходят? Слушатель консьюмит продюсера, шлём 2 с, считаем у слушателя.
  const listener = new Peer('idle-listener', SFU, 'u3');
  await listener.join();
  await listener.createRecv();
  await listener.consume(peer.producerId);
  await new Promise((resolve) =>
    pace((n) => {
      peer.sendOpus(packets[n % packets.length], 150 + n, n === 0);
      if (n >= 100) return resolve(), false;
      return true;
    }),
  );
  await new Promise((r) => setTimeout(r, 300));
  const got = [...listener.rtpBySsrc.values()].reduce((a, s) => a + s.count, 0);
  log(`после idle: отправлено ${peer.sentPackets - 150}, у слушателя получено ${got} пакетов`);
  listener.close();
  peer.close();
}

function threadCount() {
  try {
    if (process.platform === 'linux') return readdirSync(`/proc/${process.pid}/task`).length;
    const out = execFileSync('ps', ['-M', '-p', String(process.pid)]).toString().trim().split('\n');
    return out.length - 1;
  } catch {
    return -1;
  }
}

async function scenarioLoad() {
  const n = Number(args.n ?? 100);
  const seconds = Number(args.seconds ?? 20);
  const packets = await loadOpusPackets(args.file ?? '/tmp/spike-music.opus');
  const peers = [];
  const tj = performance.now();
  const concurrency = 10;
  let next = 0;
  const base = Number(args['token-base'] ?? 100);
  await Promise.all(
    Array.from({ length: concurrency }, async () => {
      while (next < n) {
        const i = next++;
        const sharedRoom = args.rooms === 'shared';
        const p = new Peer(`l${i}`, SFU, sharedRoom ? `u${base + i}` : `u${base + i}r${i}`);
        await p.join();
        await p.createSend();
        await p.produce();
        peers.push(p);
      }
    }),
  );
  log(`${peers.length} PeerConnection подняты за ${Math.round(performance.now() - tj)} мс, потоков ${threadCount()}`);
  await new Promise((r) => setTimeout(r, 2000));

  const cpu0 = process.cpuUsage();
  const thr0 = process.threadCpuUsage?.();
  const elu0 = performance.eventLoopUtilization();
  const t0 = performance.now();
  let tickCount = 0;
  const tickDur = [];
  const pacer = pace((k) => {
    const s0 = performance.now();
    for (const p of peers) p.sendOpus(packets[k % packets.length], k, k === 0);
    tickDur.push(performance.now() - s0);
    tickCount++;
    return true;
  });
  // 50 пакетов/с на PC = один тик 20 мс на всех: 5000 пакетов/с суммарно
  const samples = [];
  const sampler = setInterval(() => {
    samples.push(threadCount());
  }, 2000);
  await new Promise((r) => setTimeout(r, seconds * 1000));
  pacer.stop();
  clearInterval(sampler);
  const wall = (performance.now() - t0) / 1000;
  const cpu = process.cpuUsage(cpu0);
  const thr = process.threadCpuUsage?.(thr0);
  const elu = performance.eventLoopUtilization(elu0);
  const sent = peers.reduce((a, p) => a + p.sentPackets, 0);
  const drops = peers.reduce((a, p) => a + p.drops, 0);
  const late = pacer.lateness.slice().sort((a, b) => a - b);
  const pct = (q) => late[Math.min(late.length - 1, Math.floor(late.length * q))]?.toFixed(2);
  log('--- нагрузка ---');
  log(`PC ${peers.length}, окно ${wall.toFixed(1)} с, тиков ${tickCount}, отправлено ${sent} (${(sent / wall).toFixed(0)}/с), drops ${drops}`);
  log(`CPU процесса (все потоки): ${(((cpu.user + cpu.system) / 1e6 / wall) * 100).toFixed(1)}% одного ядра (user ${(cpu.user / 1e6 / wall * 100).toFixed(1)}%, sys ${(cpu.system / 1e6 / wall * 100).toFixed(1)}%)`);
  if (thr) log(`CPU главного потока (threadCpuUsage): ${(((thr.user + thr.system) / 1e6 / wall) * 100).toFixed(1)}%`);
  log(`event loop utilization главного потока: ${(elu.utilization * 100).toFixed(1)}%`);
  log(`опоздание тика мс: p50 ${pct(0.5)} p95 ${pct(0.95)} p99 ${pct(0.99)} max ${late[late.length - 1]?.toFixed(2)}`);
  const td = tickDur.slice().sort((a, b) => a - b);
  const tp = (q) => td[Math.min(td.length - 1, Math.floor(td.length * q))]?.toFixed(2);
  log(`время тела тика (100 sendMessageBinary) мс: p50 ${tp(0.5)} p95 ${tp(0.95)} p99 ${tp(0.99)} max ${td[td.length - 1]?.toFixed(2)}`);
  log(`потоков процесса: до нагрузки/в нагрузке ${samples.join(',')}`);
  const states = new Map();
  for (const p of peers) states.set(p.sendPc.state(), (states.get(p.sendPc.state()) ?? 0) + 1);
  log('состояния PC:', JSON.stringify(Object.fromEntries(states)));
  log(`RSS ${(process.memoryUsage.rss() / 1048576).toFixed(0)} МБ`);
  peers.forEach((p) => p.close());
}

// Жизненный цикл: close() подключённых PC, cleanup() и повторное создание в том же процессе.
async function scenarioReuse() {
  const packets = await loadOpusPackets(args.file ?? '/tmp/spike-music.opus');
  for (let round = 1; round <= 3; round++) {
    const peer = new Peer(`reuse${round}`, SFU, `u${40 + round}`);
    await peer.join();
    await peer.createSend();
    await peer.produce();
    await new Promise((resolve) =>
      pace((n) => {
        peer.sendOpus(packets[n % packets.length], n, n === 0);
        if (n >= 50) return resolve(), false;
        return true;
      }),
    );
    const t0 = performance.now();
    peer.close();
    await new Promise((r) => setTimeout(r, Number(args.wait ?? 300)));
    const t1 = performance.now();
    ndcLib().cleanup();
    log(`раунд ${round}: отправлено ${peer.sentPackets}, close+wait, cleanup() занял ${(performance.now() - t1).toFixed(0)} мс, потоков ${threadCount()}`);
    void t0;
  }
}

async function scenarioPlatform() {
  const ndc = ndcLib();
  log('node', process.version, process.platform, process.arch, 'libdatachannel', ndc.getLibraryVersion?.() ?? '?');
  // loopback: два PC обмениваются RTP-пакетом (проверка, что нативная часть реально работает)
  const a = new ndc.PeerConnection('a', { iceServers: [], disableAutoNegotiation: false });
  const b = new ndc.PeerConnection('b', { iceServers: [] });
  let got = 0;
  a.onLocalDescription((sdp, type) => b.setRemoteDescription(sdp, type));
  b.onLocalDescription((sdp, type) => a.setRemoteDescription(sdp, type));
  a.onLocalCandidate((c, m) => b.addRemoteCandidate(c, m));
  b.onLocalCandidate((c, m) => a.addRemoteCandidate(c, m));
  const audio = new ndc.Audio('0', 'SendOnly');
  audio.addOpusCodec(111);
  audio.addSSRC(1234, 'c');
  const track = a.addTrack(audio);
  b.onTrack((t) => t.onMessage(() => got++));
  a.setLocalDescription('offer');
  await new Promise((res, rej) => {
    const timer = setTimeout(() => rej(new Error('loopback timeout')), 10000);
    a.onStateChange((s) => s === 'connected' && (clearTimeout(timer), res()));
  });
  await waitFor(() => track.isOpen(), 5000, 'track open');
  for (let i = 0; i < 50; i++) {
    track.sendMessageBinary(buildRtp({ pt: 111, seq: i, ts: i * 960, ssrc: 1234, marker: false, mid: '0', midId: 1, levelId: 10, silent: false, payload: Buffer.alloc(80, 1) }));
    await new Promise((r) => setTimeout(r, 5));
  }
  await new Promise((r) => setTimeout(r, 300));
  log(`loopback OK: пакетов получено ${got}/50, потоков ${threadCount()}`);
  a.close();
  b.close();
}

const scenario = args._[0];
const table = { send: scenarioSend, recv: scenarioRecv, idle: scenarioIdle, load: scenarioLoad, platform: scenarioPlatform, reuse: scenarioReuse };
if (!table[scenario]) {
  console.error(`сценарий: ${Object.keys(table).join(' | ')}`);
  process.exit(2);
}
table[scenario]()
  .then(() => {
    // --natural-exit: проверка, что процесс завершается сам после close() без cleanup()/process.exit
    if (args['natural-exit']) {
      if (args['cleanup-after']) setTimeout(() => ndcLib().cleanup(), Number(args['cleanup-after']));
      setTimeout(() => console.log('handles', process.getActiveResourcesInfo().join(',')), 3000).unref();
      return;
    }
    ndcLib().cleanup?.();
    setTimeout(() => process.exit(0), 100);
  })
  .catch((e) => {
    console.error('FAIL', e);
    setTimeout(() => process.exit(1), 100);
  });
