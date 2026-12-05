'use strict';

// Голосовое соединение против поддельного node-datachannel и настоящего ws-«SFU» на localhost.
// Ответы SFU (router caps, транспорты, consume) взяты из записанных фикстур Node-SFU.

const assert = require('node:assert/strict');
const fs = require('node:fs');
const Module = require('node:module');
const path = require('node:path');
const { describe, it } = require('node:test');
const WebSocket = require('ws');
const { buildRtp, parseRtp } = require('../src/client/voice/media/rtp');
const { opusStream } = require('./helpers');

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
const fixture = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures', 'sfu-node.json'), 'utf8'));
const reg = { pcs: [], cleanups: 0 };

class FakeTrack {
  constructor(mid) {
    this._mid = mid;
    this.open = false;
    this.sent = [];
    this.handlers = {};
  }

  mid() {
    return this._mid;
  }

  onOpen(cb) {
    this.handlers.open = cb;
  }

  onMessage(cb) {
    this.handlers.message = cb;
  }

  setMediaHandler() {}

  sendMessageBinary(buf) {
    if (!this.open) throw new Error('Track is not open');
    this.sent.push(Buffer.from(buf));
    return true;
  }
}

class FakePeerConnection {
  constructor(name, config) {
    this.name = name;
    this.config = config;
    this.closed = false;
    this._state = 'new';
    this.tracks = new Map();
    this.remoteDescriptions = [];
    this.handlers = {};
    reg.pcs.push(this);
  }

  state() {
    return this._state;
  }

  onStateChange(cb) {
    this.handlers.state = cb;
  }

  onIceStateChange() {}

  onLocalDescription(cb) {
    this.handlers.local = cb;
  }

  onTrack(cb) {
    this.handlers.track = cb;
  }

  addTrack(audio) {
    this.sendTrack = new FakeTrack(audio.mid);
    this.sendAudio = audio;
    return this.sendTrack;
  }

  setLocalDescription(type) {
    setTimeout(() => {
      if (!this.closed) this.handlers.local?.(`v=0\r\na=fingerprint:sha-256 AA:BB:CC\r\n`, type);
    }, 1);
  }

  setRemoteDescription(sdp, type) {
    this.remoteDescriptions.push({ sdp, type });
    setTimeout(() => {
      if (this.closed) return;
      if (type === 'offer') {
        for (const [, port, mid] of sdp.matchAll(/^m=audio (\d+) [^\r\n]*\r\n(?:[^m][^\r\n]*\r\n)*?a=mid:(\S+)/gm)) {
          if (port === '0' || this.tracks.has(mid)) continue;
          const track = new FakeTrack(mid);
          this.tracks.set(mid, track);
          this.handlers.track?.(track);
        }
      }
      if (this._state !== 'connected') {
        this._state = 'connected';
        this.handlers.state?.('connected');
        if (this.sendTrack) {
          this.sendTrack.open = true;
          this.sendTrack.handlers.open?.();
        }
      }
    }, 1);
  }

  close() {
    if (this.closed) return;
    this.closed = true;
    this._state = 'closed';
    this.handlers.state?.('closed');
  }
}

class FakeAudio {
  constructor(mid) {
    this.mid = mid;
    this.ssrcs = [];
    this.lines = [];
  }

  addOpusCodec(pt, fmtp) {
    this.opus = { pt, fmtp };
  }

  addSSRC(...args) {
    this.ssrcs.push(args);
  }

  parseSdpLine(line) {
    this.lines.push(line);
  }
}

const fakes = {
  'node-datachannel': {
    PeerConnection: FakePeerConnection,
    Audio: FakeAudio,
    RtcpReceivingSession: class {},
    cleanup() {
      reg.cleanups++;
    },
  },
};

const originalLoad = Module._load;
Module._load = function load(request, ...rest) {
  return fakes[request] ?? originalLoad.call(this, request, ...rest);
};

const { VoiceConnection, joinVoiceChannel } = require('../src/client/voice/VoiceConnection');
const { Pacer } = require('../src/client/voice/media/Pacer');
const { createAudioPlayer } = require('../src/client/voice/AudioPlayer');
const { createAudioResource } = require('../src/client/voice/AudioResource');

VoiceConnection.kickGraceMs = 50;
const originalRecvThreshold = VoiceConnection.recvRebuildThreshold;

let transportCounter = 0;
function makeServer(name, { delays = {}, fail = {}, producers = [] } = {}) {
  const wss = new WebSocket.WebSocketServer({ port: 0, host: '127.0.0.1' });
  const server = { name, conns: [], producers: [], delays, fail, existing: producers, requests: [] };
  wss.on('connection', ws => {
    const conn = { ws, closed: false, consumers: 0 };
    server.conns.push(conn);
    ws.on('close', () => {
      conn.closed = true;
    });
    ws.on('message', raw => {
      const message = JSON.parse(raw.toString());
      server.requests.push({ method: message.method, data: message.data, conn });
      setTimeout(() => {
        if (ws.readyState !== WebSocket.OPEN) return;
        let data = {};
        let error;
        if (server.fail[message.method] || (server.failRecv && message.method === 'createWebRtcTransport' && message.data.direction === 'recv')) {
          error = `fail ${message.method}`;
        }
        else if (message.method === 'getRouterRtpCapabilities') data = fixture.routerRtpCapabilities;
        else if (message.method === 'createWebRtcTransport') {
          const base = message.data.direction === 'recv' ? fixture.recvTransport : fixture.sendTransport;
          data = { ...base, id: `${name}-T${++transportCounter}` };
        } else if (message.method === 'produce') {
          data = { id: `${name}-P${server.producers.length + 1}` };
          server.producers.push(data.id);
        } else if (message.method === 'getProducers') data = { producers: server.existing };
        else if (message.method === 'consume') {
          const n = conn.consumers++;
          data = {
            ...fixture.consumer,
            id: `C-${message.data.producerId}`,
            producerId: message.data.producerId,
            rtpParameters: {
              ...fixture.consumer.rtpParameters,
              mid: String(n),
              encodings: [{ ssrc: 5000 + n }],
              rtcp: { cname: `peer${n}`, reducedSize: true },
            },
          };
        }
        ws.send(JSON.stringify(error ? { id: message.id, response: true, error } : { id: message.id, response: true, data }));
      }, server.delays[message.method] ?? 0);
    });
  });
  server.notify = (conn, method, data = {}) => conn.ws.send(JSON.stringify({ notification: true, method, data }));
  server.methods = () => server.requests.map(r => r.method);
  server.close = () =>
    new Promise(resolve => {
      for (const client of wss.clients) client.terminate();
      wss.close(resolve);
    });
  return new Promise(resolve =>
    wss.on('listening', () => {
      server.url = `ws://127.0.0.1:${wss.address().port}`;
      resolve(server);
    }),
  );
}

let guildCounter = 0;
function makeConn({ guildId = `g${++guildCounter}`, join = false, owner, state = true, receive } = {}) {
  const sent = [];
  let methods;
  const adapterCreator = m => {
    methods = m;
    return {
      sendPayload: payload => {
        sent.push(payload);
        return true;
      },
      destroy: () => sent.push('adapter.destroy'),
    };
  };
  if (owner) adapterCreator.voiceManager = owner;
  const options = { channelId: '10', guildId, adapterCreator, receive };
  const connection = join ? joinVoiceChannel(options) : new VoiceConnection(options);
  connection.events = [];
  for (const event of ['ready', 'destroyed', 'playing', 'idle']) connection.on(event, () => connection.events.push(event));
  connection.on('error', () => {});
  if (state && methods) methods.onVoiceStateUpdate({ session_id: 's', channel_id: '10' });
  return { connection, sent, methods };
}

const livePcs = () => reg.pcs.filter(pc => !pc.closed);
const sendPcs = () => reg.pcs.filter(pc => pc.sendTrack);
const recvPcs = () => reg.pcs.filter(pc => !pc.sendTrack);

async function withServers(names, fn, options) {
  const servers = await Promise.all(names.map(name => makeServer(name, options)));
  reg.pcs.length = 0;
  try {
    await fn(...servers);
  } finally {
    await Promise.all(servers.map(server => server.close()));
  }
}

async function ready(server, options) {
  const made = makeConn(options);
  made.methods.onVoiceServerUpdate({ token: 't1', endpoint: server.url });
  await made.connection.awaitReady(2000);
  return made;
}

const rtpFromPeer = (ssrc, seq, byte = 7) =>
  buildRtp({ pt: 100, seq, timestamp: seq * 960, ssrc, mid: '0', midId: 1, levelId: 6, payload: Buffer.from([0xf8, byte, byte]) });

describe('VoiceConnection', () => {
  it('destroys and can be re-joined after a failed initial start', () =>
    withServers(['A'], async A => {
      A.fail.getRouterRtpCapabilities = true;
      const owner = {};
      const guildId = 'reuse-error';
      const first = makeConn({ guildId, join: true, owner });
      first.methods.onVoiceServerUpdate({ token: 't1', endpoint: A.url });
      await assert.rejects(first.connection.awaitReady(2000));
      assert.equal(first.connection.state, 'destroyed');
      assert.ok(first.sent.some(p => p.d?.channel_id === null));

      const second = makeConn({ guildId, join: true, owner, state: false });
      assert.notEqual(second.connection, first.connection);
      first.methods.onVoiceStateUpdate({ session_id: 's', channel_id: null });
      second.methods.onVoiceStateUpdate({ session_id: 's', channel_id: null });
      assert.equal(second.connection.state, 'connecting');
      second.connection.destroy();
    }));

  it('reuses a live connection per client and guild through rejoin', () =>
    withServers([], async () => {
      const owner = {};
      const other = {};
      const first = makeConn({ guildId: 'reuse', join: true, owner });
      const second = makeConn({ guildId: 'reuse', join: true, owner });
      assert.equal(second.connection, first.connection);
      assert.equal(first.sent.length, 2);
      assert.equal(first.sent[1].op, 4);
      const foreign = makeConn({ guildId: 'reuse', join: true, owner: other });
      assert.notEqual(foreign.connection, first.connection);
      first.connection.destroy();
      const again = makeConn({ guildId: 'reuse', join: true, owner });
      assert.notEqual(again.connection, first.connection);
      again.connection.destroy();
      foreign.connection.destroy();
    }));

  it('destroys after a kick with no move, and after an unexpected signaling close', () =>
    withServers(['A'], async A => {
      const kicked = makeConn();
      kicked.methods.onVoiceServerUpdate({ token: 't1', endpoint: A.url });
      await kicked.connection.awaitReady(2000);
      A.notify(A.conns[0], 'kicked');
      await sleep(20);
      assert.equal(kicked.connection.state, 'ready');
      await sleep(120);
      assert.equal(kicked.connection.state, 'destroyed');
      assert.ok(kicked.sent.some(p => p.d?.channel_id === null));

      const closed = makeConn();
      closed.methods.onVoiceServerUpdate({ token: 't2', endpoint: A.url });
      await closed.connection.awaitReady(2000);
      A.conns.at(-1).ws.terminate();
      await sleep(200);
      assert.equal(closed.connection.state, 'destroyed');
      assert.ok(closed.sent.some(p => p.d?.channel_id === null));
    }));

  it('ignores a token-only voice server update', () =>
    withServers(['A'], async A => {
      const { connection, methods } = makeConn();
      methods.onVoiceServerUpdate({ token: 't1', endpoint: A.url });
      await connection.awaitReady(2000);
      methods.onVoiceServerUpdate({ token: 't2', endpoint: A.url });
      await sleep(100);
      assert.equal(A.conns.length, 1);
      assert.equal(connection.state, 'ready');
      connection.destroy();
    }));

  it('migrates to another server keeping the playback going and emitting ready once', () =>
    withServers(['A', 'B'], async (A, B) => {
      const { connection, methods } = makeConn();
      methods.onVoiceServerUpdate({ token: 't1', endpoint: A.url });
      await connection.awaitReady(2000);
      connection.play(opusStream(1000), { inputType: 'opus' });
      await sleep(150);
      const first = sendPcs()[0];
      assert.ok(first.sendTrack.sent.length > 0);
      const playback = connection._playback;
      methods.onVoiceServerUpdate({ token: 't2', endpoint: B.url });
      await sleep(300);
      assert.equal(connection.state, 'ready');
      assert.equal(connection.events.filter(e => e === 'ready').length, 1);
      assert.equal(connection._playback, playback);
      assert.equal(B.producers.length, 1);
      assert.equal(first.closed, true);
      assert.equal(livePcs().length, 1);
      const second = sendPcs()[1];
      assert.ok(second.sendTrack.sent.length > 0, 'packets flow into the new track');
      // новая сессия — новый SSRC, seq у каждой сессии идёт подряд
      const ssrcs = [first, second].map(pc => parseRtp(pc.sendTrack.sent[0]).ssrc);
      assert.notEqual(ssrcs[0], ssrcs[1]);
      for (const pc of [first, second]) {
        const seqs = pc.sendTrack.sent.map(b => parseRtp(b).sequence);
        assert.ok(seqs.every((s, i) => i === 0 || s === ((seqs[i - 1] + 1) & 0xffff)));
      }
      connection.destroy();
      assert.equal(livePcs().length, 0);
    }));

  it('leaves no orphans when a second update arrives during start or migration', () =>
    withServers(['A', 'B'], async (A, B) => {
      B.delays.createWebRtcTransport = 40;
      const { connection, methods } = makeConn();
      methods.onVoiceServerUpdate({ token: 't1', endpoint: A.url });
      await connection.awaitReady(2000);
      methods.onVoiceServerUpdate({ token: 't2', endpoint: B.url });
      await sleep(10);
      methods.onVoiceServerUpdate({ token: 't3', endpoint: A.url });
      await sleep(400);
      assert.equal(connection.state, 'ready');
      assert.equal(livePcs().length, 1);
      assert.equal(livePcs()[0].sendTrack, connection._sendTransport.track);
      assert.equal(A.conns.filter(c => !c.closed).length, 1);
      assert.ok(B.conns.every(c => c.closed));
      connection.destroy();
    }));

  it('does not resurrect anything when destroyed during migration', () =>
    withServers(['A', 'B'], async (A, B) => {
      B.delays.createWebRtcTransport = 60;
      const { connection, methods } = makeConn();
      methods.onVoiceServerUpdate({ token: 't1', endpoint: A.url });
      await connection.awaitReady(2000);
      methods.onVoiceServerUpdate({ token: 't2', endpoint: B.url });
      await sleep(20);
      connection.destroy();
      await sleep(300);
      assert.equal(connection.state, 'destroyed');
      assert.equal(livePcs().length, 0);
      assert.equal(connection._playback, null);
      assert.throws(() => connection.play(opusStream(1), { inputType: 'opus' }), /not ready/);
    }));

  it('ignores kicked from the old signaling after a migration', () =>
    withServers(['A', 'B'], async (A, B) => {
      const { connection, methods, sent } = makeConn();
      methods.onVoiceServerUpdate({ token: 't1', endpoint: A.url });
      await connection.awaitReady(2000);
      const oldConn = A.conns[0];
      methods.onVoiceServerUpdate({ token: 't2', endpoint: B.url });
      await sleep(150);
      A.notify(oldConn, 'kicked');
      await sleep(50);
      assert.equal(connection.state, 'ready');
      assert.equal(sent.some(p => p.d?.channel_id === null), false);
      connection.destroy();
    }));

  it('destroys the connection when a migration fails', () =>
    withServers(['A', 'B'], async (A, B) => {
      B.fail.createWebRtcTransport = true;
      const { connection, methods, sent } = makeConn();
      methods.onVoiceServerUpdate({ token: 't1', endpoint: A.url });
      await connection.awaitReady(2000);
      methods.onVoiceServerUpdate({ token: 't2', endpoint: B.url });
      await sleep(200);
      assert.equal(connection.state, 'destroyed');
      assert.ok(sent.some(p => p.d?.channel_id === null));
      assert.equal(livePcs().length, 0);
    }));

  it('re-establishes the session on the same endpoint after the bot is moved to another channel', () =>
    withServers(['A'], async A => {
      const { connection, methods } = makeConn();
      methods.onVoiceServerUpdate({ token: 't1', endpoint: A.url });
      await connection.awaitReady(2000);
      A.notify(A.conns[0], 'kicked');
      await sleep(30);
      methods.onVoiceStateUpdate({ session_id: 's', channel_id: '20' });
      methods.onVoiceServerUpdate({ token: 't-room20', endpoint: A.url });
      await sleep(200);
      assert.equal(connection.state, 'ready');
      assert.equal(connection.channelId, '20');
      assert.equal(A.conns.length, 2);
      connection.destroy();
    }));

  it('rejoin sends op 4 with the new channel', () =>
    withServers([], async () => {
      const { connection, sent } = makeConn();
      connection.rejoin({ channelId: '30', selfMute: true });
      assert.deepEqual(sent.at(-1), {
        op: 4,
        d: { guild_id: connection.guildId, channel_id: '30', self_mute: true, self_deaf: false },
      });
      connection.destroy();
    }));

  it('adapter destroy during play tears down without crashing', () =>
    withServers(['A'], async A => {
      const { connection, methods, sent } = makeConn();
      methods.onVoiceServerUpdate({ token: 't1', endpoint: A.url });
      await connection.awaitReady(2000);
      connection.play(opusStream(1000), { inputType: 'opus' });
      await sleep(150);
      methods.destroy();
      await sleep(100);
      assert.equal(connection.state, 'destroyed');
      assert.equal(connection._playback, null);
      assert.equal(Pacer.shared.size, 0);
      assert.deepEqual(sent.filter(p => p === 'adapter.destroy' || p.d?.channel_id === null), []);
      assert.equal(livePcs().length, 0);
    }));
});

describe('VoiceConnection sending', () => {
  it('declares stereo, DTX and the router extension ids in produce, and asks for bwe: false', () =>
    withServers(['A'], async A => {
      const { connection } = await ready(A);
      const create = A.requests.find(r => r.method === 'createWebRtcTransport');
      assert.deepEqual(create.data, { direction: 'send', bwe: false });
      const produce = A.requests.find(r => r.method === 'produce').data;
      assert.equal(produce.kind, 'audio');
      assert.deepEqual(produce.appData, { source: 'mic' });
      const rtp = produce.rtpParameters;
      const opus = rtp.codecs[0];
      assert.equal(opus.mimeType, 'audio/opus');
      assert.equal(opus.payloadType, 100);
      for (const key of ['sprop-stereo', 'stereo', 'usedtx', 'useinbandfec']) assert.strictEqual(opus.parameters[key], 1);
      assert.deepEqual(rtp.headerExtensions.map(e => [e.uri, e.id]), [
        ['urn:ietf:params:rtp-hdrext:sdes:mid', 1],
        ['urn:ietf:params:rtp-hdrext:ssrc-audio-level', 6],
      ]);
      assert.equal(rtp.encodings.length, 1);
      const pc = sendPcs()[0];
      assert.deepEqual(pc.config, { iceServers: [], disableAutoNegotiation: true, forceMediaTransport: true });
      assert.equal(pc.sendAudio.ssrcs[0][0], rtp.encodings[0].ssrc);
      assert.equal(pc.remoteDescriptions[0].type, 'answer');
      connection.destroy();
    }));

  it('connects the transport once, with role client and the local fingerprint', () =>
    withServers(['A'], async A => {
      const { connection } = await ready(A);
      const connects = A.requests.filter(r => r.method === 'connectTransport');
      assert.equal(connects.length, 1);
      assert.deepEqual(connects[0].data.dtlsParameters, {
        role: 'client',
        fingerprints: [{ algorithm: 'sha-256', value: 'AA:BB:CC' }],
      });
      connection.destroy();
    }));

  it('sends RTP with mid and audio level, nothing while paused, resumes afterwards', () =>
    withServers(['A'], async A => {
      const { connection } = await ready(A);
      connection.play(opusStream(2000, { silent: n => n % 10 === 9 }), { inputType: 'opus' });
      await sleep(300);
      const track = sendPcs()[0].sendTrack;
      const first = parseRtp(track.sent[0]);
      assert.equal(first.pt, 100);
      assert.equal(first.extensions.get(1).toString(), '0');
      assert.ok([30, 127].includes(first.extensions.get(6)[0]));
      assert.equal(first.marker, true);
      assert.equal(connection.paused, false);
      assert.equal(connection.pause(), true);
      assert.equal(connection.paused, true);
      await sleep(250);
      const atPause = track.sent.length;
      const tailLevels = track.sent.slice(-5).map(b => parseRtp(b).extensions.get(6)[0]);
      assert.deepEqual(tailLevels, [127, 127, 127, 127, 127], 'silence tail after the pause');
      await sleep(300);
      assert.equal(track.sent.length, atPause, 'no packets after the tail while paused');
      assert.equal(connection.stats().paused, true);
      assert.equal(connection.unpause(), true);
      await sleep(200);
      assert.ok(track.sent.length > atPause);
      const tsGap = parseRtp(track.sent[atPause]).timestamp - parseRtp(track.sent[atPause - 1]).timestamp;
      assert.ok(tsGap > 960 * 10, `timestamp jumps over the pause, gap ${tsGap}`);
      assert.equal(parseRtp(track.sent[atPause]).sequence, (parseRtp(track.sent[atPause - 1]).sequence + 1) & 0xffff);
      connection.stop();
      await sleep(250);
      assert.equal(Pacer.shared.size, 0, 'pacer is free once the tail has gone out');
      connection.destroy();
    }));

  it('emits playing and idle, and idle stops the pacer', () =>
    withServers(['A'], async A => {
      const { connection } = await ready(A);
      connection.play(opusStream(5), { inputType: 'opus' });
      await sleep(500);
      assert.deepEqual(connection.events.filter(e => e === 'playing' || e === 'idle'), ['playing', 'idle']);
      assert.equal(Pacer.shared.size, 0);
      assert.equal(connection.stats().playing, false);
      assert.equal(connection.stats().packetsSent, 10, '5 frames + 5 silent tail packets');
      connection.destroy();
    }));

  it('a source error is reported as error and followed by idle (as in 0.4.4)', () =>
    withServers(['A'], async A => {
      const { connection } = await ready(A);
      const log = [];
      connection.on('error', error => log.push(`error:${error.message}`));
      connection.on('idle', () => log.push('idle'));
      const stream = opusStream(1000);
      connection.play(stream, { inputType: 'opus' });
      await sleep(80);
      stream.emit('error', new Error('boom'));
      await sleep(60);
      assert.deepEqual(log, ['error:boom', 'idle']);
      assert.equal(connection._playback, null);
      connection.destroy();
    }));

  it('exposes stats counters', () =>
    withServers(['A'], async A => {
      const { connection } = await ready(A);
      const stats = connection.stats();
      for (const key of ['packetsSent', 'bytesSent', 'underruns', 'lateTicks', 'bursts', 'resyncs', 'silentSkipped', 'drops']) {
        assert.equal(stats[key], 0, key);
      }
      assert.equal(stats.receiving, false);
      assert.equal(stats.consumers, 0);
      assert.equal(stats.transportState, 'connected');
      connection.destroy();
    }));

  it('closes the last PeerConnection and runs the native cleanup()', () =>
    withServers(['A'], async A => {
      const before = reg.cleanups;
      const { connection } = await ready(A);
      connection.destroy();
      await sleep(450);
      assert.equal(reg.cleanups, before + 1);
    }));
});

describe('VoiceConnection receiving', () => {
  it('has no recv transport, getProducers or consume until receiving is requested', () =>
    withServers(['A'], async A => {
      A.existing = [{ producerId: 'p-other', userId: '5', kind: 'audio' }];
      const { connection } = await ready(A);
      A.notify(A.conns[0], 'newProducer', { producerId: 'p-new', userId: '6', kind: 'audio' });
      await sleep(80);
      assert.deepEqual(A.methods().filter(m => ['getProducers', 'consume', 'resumeConsumer'].includes(m)), []);
      assert.equal(A.requests.filter(r => r.method === 'createWebRtcTransport').length, 1);
      assert.equal(connection.stats().receiving, false);
      assert.equal(recvPcs().length, 0);
      connection.destroy();
    }));

  it('receive: true consumes the existing producers during start', () =>
    withServers(['A'], async A => {
      A.existing = [{ producerId: 'p1', userId: '5', kind: 'audio' }, { producerId: 'pv', userId: '5', kind: 'video' }];
      const made = makeConn({ receive: true });
      const tracks = [];
      made.connection.on('track', (track, userId, producerId) => tracks.push([track.constructor.name, userId, producerId]));
      made.methods.onVoiceServerUpdate({ token: 't1', endpoint: A.url });
      await made.connection.awaitReady(2000);
      assert.deepEqual(tracks, [['RemoteAudioTrack', '5', 'p1']]);
      const consume = A.requests.find(r => r.method === 'consume').data;
      assert.equal(consume.producerId, 'p1');
      assert.equal(consume.rtpCapabilities.codecs[0].mimeType, 'audio/opus');
      assert.equal(A.requests.find(r => r.method === 'createWebRtcTransport' && r.data.direction === 'recv').data.bwe, false);
      assert.ok(A.methods().includes('resumeConsumer'));
      assert.equal(made.connection.stats().receiving, true);
      assert.equal(made.connection.stats().consumers, 1);
      made.connection.destroy();
      assert.equal(livePcs().length, 0);
    }));

  it("a 'track' listener added after ready enables receiving and hands over participants already in the channel", () =>
    withServers(['A'], async A => {
      A.existing = [{ producerId: 'p1', userId: '5', kind: 'audio' }];
      const { connection } = await ready(A);
      assert.equal(recvPcs().length, 0);
      const tracks = [];
      connection.on('track', (track, userId) => tracks.push([track.userId, userId]));
      await sleep(150);
      assert.deepEqual(tracks, [['5', '5']]);
      assert.equal(A.methods().filter(m => m === 'getProducers').length, 1);
      connection.on('track', () => {});
      await sleep(50);
      assert.equal(A.requests.filter(r => r.method === 'createWebRtcTransport' && r.data.direction === 'recv').length, 1, 'idempotent');
      connection.destroy();
    }));

  it('two producers: renegotiates with a second m-section, connects once, delivers RTP by consumer SSRC', () =>
    withServers(['A'], async A => {
      const { connection } = await ready(A, { receive: true });
      const tracks = [];
      connection.on('track', track => tracks.push(track));
      A.notify(A.conns[0], 'newProducer', { producerId: 'p1', userId: '5', kind: 'audio' });
      await sleep(80);
      A.notify(A.conns[0], 'newProducer', { producerId: 'p2', userId: '6', kind: 'audio' });
      await sleep(80);
      assert.equal(tracks.length, 2);
      const pc = recvPcs()[0];
      assert.deepEqual(pc.remoteDescriptions.map(d => d.type), ['offer', 'offer']);
      assert.equal((pc.remoteDescriptions[0].sdp.match(/^m=audio /gm) ?? []).length, 1);
      assert.equal((pc.remoteDescriptions[1].sdp.match(/^m=audio /gm) ?? []).length, 2);
      assert.equal(A.requests.filter(r => r.method === 'connectTransport' && r.data.transportId === connection._recv._transport.params.id).length, 1);
      assert.equal(A.requests.filter(r => r.method === 'resumeConsumer').length, 2);

      const got = { 5: [], 6: [] };
      tracks[0].on('packet', (opus, info) => got[tracks[0].userId].push([opus[1], info.sequence]));
      tracks[1].on('packet', (opus, info) => got[tracks[1].userId].push([opus[1], info.sequence]));
      const [t0, t1] = [pc.tracks.get('0'), pc.tracks.get('1')];
      t0.handlers.message(rtpFromPeer(5000, 1, 11));
      t1.handlers.message(rtpFromPeer(5001, 2, 22));
      t1.handlers.message(rtpFromPeer(9999, 3, 33)); // чужой SSRC
      assert.deepEqual(got, { 5: [[11, 1]], 6: [[22, 2]] });
      connection.destroy();
    }));

  it('subscribe(userId) enables receiving, streams Opus packets and ends when the producer closes', () =>
    withServers(['A'], async A => {
      A.existing = [{ producerId: 'p1', userId: '5', kind: 'audio' }];
      const { connection } = await ready(A);
      const stream = connection.receiver.subscribe(5);
      const other = connection.receiver.subscribe('7');
      await sleep(150);
      assert.equal(connection.stats().receiving, true);
      const pc = recvPcs()[0];
      pc.tracks.get('0').handlers.message(rtpFromPeer(5000, 1, 11));
      pc.tracks.get('0').handlers.message(rtpFromPeer(5000, 2, 12));
      assert.equal(stream.readableObjectMode, true);
      assert.deepEqual([stream.read()[1], stream.read()[1]], [11, 12]);
      assert.equal(other.read(), null);
      let ended = false;
      stream.on('end', () => (ended = true));
      stream.resume();
      A.notify(A.conns[0], 'producerClosed', { producerId: 'p1' });
      await sleep(50);
      assert.equal(ended, true);
      assert.equal(connection.stats().consumers, 0);
      connection.destroy();
    }));

  it('track events end when the producer closes, and track.stop() stops delivery', () =>
    withServers(['A'], async A => {
      A.existing = [{ producerId: 'p1', userId: '5', kind: 'audio' }, { producerId: 'p2', userId: '6', kind: 'audio' }];
      const { connection } = await ready(A, { receive: true });
      const [one, two] = [...connection.receiver.tracks.values()];
      const stream = one.createReadStream();
      const log = [];
      one.on('ended', () => log.push('one ended'));
      two.on('ended', () => log.push('two ended'));
      A.notify(A.conns[0], 'producerClosed', { producerId: 'p1' });
      await sleep(50);
      assert.deepEqual(log, ['one ended']);
      assert.equal(one.readyState, 'ended');
      assert.equal(stream.readableEnded || stream.read() === null, true);
      two.stop();
      assert.deepEqual(log, ['one ended', 'two ended']);
      connection.destroy();
    }));

  it('subscriptions survive a migration and attach to the new tracks', () =>
    withServers(['A', 'B'], async (A, B) => {
      A.existing = [{ producerId: 'p1', userId: '5', kind: 'audio' }];
      B.existing = [{ producerId: 'p1b', userId: '5', kind: 'audio' }];
      const { connection, methods } = await ready(A);
      const stream = connection.receiver.subscribe('5');
      await sleep(150);
      let tracks = 0;
      connection.on('track', () => tracks++);
      methods.onVoiceServerUpdate({ token: 't2', endpoint: B.url });
      await sleep(400);
      assert.equal(tracks, 1);
      const pc = recvPcs().at(-1);
      pc.tracks.get('0').handlers.message(rtpFromPeer(5000, 1, 44));
      assert.equal(stream.read()[1], 44);
      assert.equal(stream.readableEnded, false);
      connection.destroy();
      await sleep(20);
      assert.equal(stream.readableEnded || stream.read() === null, true);
    }));

  it('destroy ends all subscriptions', () =>
    withServers(['A'], async A => {
      const { connection } = await ready(A);
      const stream = connection.receiver.subscribe('5');
      let ended = false;
      stream.on('end', () => (ended = true));
      stream.resume();
      await sleep(100);
      connection.destroy();
      await sleep(20);
      assert.equal(ended, true);
    }));
});

describe('VoiceConnection receiving: robustness', () => {
  const uncaught = [];
  const onUncaught = error => uncaught.push(error);

  it('a participant who rejoins before the old stream is read does not crash the process', () =>
    withServers(['A'], async A => {
      process.on('uncaughtException', onUncaught);
      try {
        A.existing = [{ producerId: 'p1', userId: '5', kind: 'audio' }];
        const { connection } = await ready(A);
        const stream = connection.receiver.subscribe('5');
        await sleep(120);
        const pc = recvPcs()[0];
        pc.tracks.get('0').handlers.message(rtpFromPeer(5000, 1, 11));
        A.notify(A.conns[0], 'producerClosed', { producerId: 'p1' });
        await sleep(40);
        assert.equal(connection.receiver._subscriptions.size, 0, 'finished streams are unlinked');
        A.notify(A.conns[0], 'newProducer', { producerId: 'p1b', userId: '5', kind: 'audio' });
        await sleep(100);
        const track = [...connection.receiver.tracks.values()].find(t => t.producerId === 'p1b');
        assert.ok(track);
        pc.tracks.get('1').handlers.message(rtpFromPeer(5001, 2, 22));
        await sleep(20);
        assert.deepEqual(uncaught, []);
        const chunks = [];
        stream.on('data', c => chunks.push(c[1]));
        await sleep(20);
        assert.deepEqual(chunks, [11]);
        connection.destroy();
      } finally {
        process.off('uncaughtException', onUncaught);
      }
    }));

  it('subscribe() after destroy() returns an already closed stream', () =>
    withServers(['A'], async A => {
      const { connection } = await ready(A);
      connection.destroy();
      const stream = connection.receiver.subscribe('5');
      let ended = false;
      stream.on('end', () => (ended = true));
      stream.resume();
      await sleep(20);
      assert.equal(ended, true);
      assert.equal(connection.stats().receiving, false);
    }));

  it('a producer closed while consume is in flight emits no track and no error', () =>
    withServers(['A'], async A => {
      A.delays.consume = 60;
      A.delays.resumeConsumer = 60;
      const { connection } = await ready(A, { receive: true });
      const errors = [];
      const tracks = [];
      connection.on('error', error => errors.push(error.message));
      connection.on('track', track => tracks.push(track));
      A.notify(A.conns[0], 'newProducer', { producerId: 'pX', userId: '8', kind: 'audio' });
      await sleep(20);
      A.notify(A.conns[0], 'producerClosed', { producerId: 'pX' });
      await sleep(250);
      assert.deepEqual(tracks, []);
      assert.deepEqual(errors, []);
      assert.equal(connection.receiver.tracks.size, 0);
      // закрытие между consume и resumeConsumer, который к тому же падает
      A.fail.resumeConsumer = true;
      A.notify(A.conns[0], 'newProducer', { producerId: 'pY', userId: '8', kind: 'audio' });
      await sleep(100);
      A.notify(A.conns[0], 'producerClosed', { producerId: 'pY' });
      await sleep(250);
      assert.deepEqual(tracks, []);
      assert.deepEqual(errors, []);
      connection.destroy();
    }));

  it('a failed receive start is reported once, resets, and the next request retries', () =>
    withServers(['A'], async A => {
      A.existing = [{ producerId: 'p1', userId: '5', kind: 'audio' }];
      const { connection } = await ready(A);
      A.failRecv = true;
      const errors = [];
      connection.on('error', error => errors.push(error.message));
      connection.receiver.subscribe('5');
      await sleep(100);
      assert.equal(errors.length, 1);
      assert.equal(connection.stats().receiving, false);
      A.failRecv = false;
      connection.receiver.subscribe('5');
      await sleep(200);
      assert.equal(connection.stats().receiving, true);
      assert.equal(connection.stats().consumers, 1);
      assert.equal(errors.length, 1);
      connection.destroy();
    }));

  it('a receive failure during start destroys the connection with one error event', () =>
    withServers(['A'], async A => {
      A.failRecv = true;
      const made = makeConn({ receive: true });
      const errors = [];
      made.connection.on('error', error => errors.push(error.message));
      made.methods.onVoiceServerUpdate({ token: 't1', endpoint: A.url });
      await assert.rejects(made.connection.awaitReady(2000));
      await sleep(50);
      assert.equal(errors.length, 1);
      assert.equal(made.connection.state, 'destroyed');
    }));

  it('closing a consumer renegotiates it as m=audio 0 and a closed-section limit rebuilds the recv side', () =>
    withServers(['A'], async A => {
      VoiceConnection.recvRebuildThreshold = 3;
      try {
        A.existing = [{ producerId: 'keep', userId: '9', kind: 'audio' }];
        A.fail.closeTransport = true; // как старый SFU: «неизвестный метод» не должен стать error
        const { connection } = await ready(A, { receive: true });
        const errors = [];
        connection.on('error', error => errors.push(error.message));
        const stream = connection.receiver.subscribe('9');
        const kept = connection.receiver.tracks.get('keep');
        assert.ok(kept);
        const oldPc = recvPcs()[0];
        const oldSsrc = kept.ssrc;
        const oldTransportId = connection._recv.transport.params.id;
        for (let i = 0; i < 3; i++) {
          A.notify(A.conns[0], 'newProducer', { producerId: `tmp${i}`, userId: '7', kind: 'audio' });
          await sleep(60);
          A.notify(A.conns[0], 'producerClosed', { producerId: `tmp${i}` });
          await sleep(60);
        }
        const lastOffer = oldPc.remoteDescriptions.at(-1).sdp;
        assert.ok(/^m=audio 0 /m.test(lastOffer) && /^a=inactive/m.test(lastOffer), 'closed sections are m=audio 0 + a=inactive');
        assert.equal(oldPc.closed, false);
        assert.equal(connection._recv.rebuilds, 0);
        A.notify(A.conns[0], 'newProducer', { producerId: 'tmp3', userId: '7', kind: 'audio' });
        await sleep(60);
        A.notify(A.conns[0], 'producerClosed', { producerId: 'tmp3' });
        await sleep(400);
        assert.equal(connection._recv.rebuilds, 1);
        assert.equal(oldPc.closed, true);
        assert.equal(A.requests.filter(r => r.method === 'createWebRtcTransport' && r.data.direction === 'recv').length, 2);
        const freshPc = recvPcs().find(pc => !pc.closed);
        assert.ok(freshPc && freshPc !== oldPc);
        assert.equal((freshPc.remoteDescriptions.at(-1).sdp.match(/^m=audio /gm) ?? []).length, 1, 'only the active consumer is carried over');
        assert.equal(connection.receiver.tracks.get('keep'), kept, 'the track object survives');
        assert.equal(kept.readyState, 'live');
        assert.notEqual(kept.ssrc, oldSsrc);
        const [track] = [...freshPc.tracks.values()];
        track.handlers.message(rtpFromPeer(kept.ssrc, 5, 55));
        assert.equal(stream.read()[1], 55, 'the subscription keeps working');
        assert.equal(connection.stats().consumers, 1);
        const closes = A.requests.filter(r => r.method === 'closeTransport');
        assert.deepEqual(closes.map(r => r.data), [{ transportId: oldTransportId }], 'the old recv transport is closed on the SFU');
        assert.deepEqual(errors, [], 'a failing closeTransport is not an error');
        connection.destroy();
      } finally {
        VoiceConnection.recvRebuildThreshold = originalRecvThreshold;
      }
    }));

  it('peerClosed (a participant leaves without producerClosed) drops live tracks and cancels consumes in flight', () =>
    withServers(['A'], async A => {
      A.existing = [{ producerId: 'p1', peerId: 'peer-1', userId: '5', kind: 'audio' }];
      const { connection } = await ready(A, { receive: true });
      const errors = [];
      const tracks = [];
      connection.on('error', error => errors.push(error.message));
      connection.on('track', track => tracks.push(track));
      const live = connection.receiver.tracks.get('p1');
      assert.equal(live.readyState, 'live');
      A.delays.consume = 60;
      A.notify(A.conns[0], 'newProducer', { producerId: 'p2', peerId: 'peer-2', userId: '6', kind: 'audio' });
      await sleep(20);
      A.notify(A.conns[0], 'peerClosed', { peerId: 'peer-2', userId: '6' });
      A.notify(A.conns[0], 'peerClosed', { peerId: 'peer-1', userId: '5' });
      await sleep(250);
      assert.equal(live.readyState, 'ended');
      assert.deepEqual(tracks, []);
      assert.deepEqual(errors, []);
      assert.equal(connection.receiver.tracks.size, 0);
      connection.destroy();
    }));

  it('a failed renegotiation leaves no timer that later rejects unhandled', () =>
    withServers([], async () => {
      const { NativeRecvTransport } = require('../src/client/voice/media/NativeTransport');
      const unhandled = [];
      const onUnhandled = reason => unhandled.push(reason);
      process.on('unhandledRejection', onUnhandled);
      const realSetTimeout = global.setTimeout;
      const timers = [];
      global.setTimeout = (fn, ms, ...rest) => {
        if (ms === 10000) {
          timers.push(fn);
          return { unref() {}, ref() {} };
        }
        return realSetTimeout(fn, ms, ...rest);
      };
      try {
        const transport = new NativeRecvTransport({ name: 'broken', params: fixture.recvTransport, onRtp() {} });
        await assert.rejects(transport.addConsumer({ id: 'x', producerId: 'p', rtpParameters: {} }, async () => ({})));
        for (const fn of timers) fn(); // «через 10 с»: таймаут уже снят, отказа быть не должно
        await sleep(30);
        assert.deepEqual(unhandled, []);
        transport.close();
      } finally {
        global.setTimeout = realSetTimeout;
        process.off('unhandledRejection', onUnhandled);
      }
    }));
});

describe('VoiceConnection broadcast', () => {
  const noSubscriberPlay = { behaviors: { noSubscriber: 'play' } };
  const newResource = (count = 3000, options) => createAudioResource(opusStream(count, options), { inputType: 'opus' });
  const parsed = pc => pc.sendTrack.sent.map(b => parseRtp(b));
  const voicedOf = pc => parsed(pc).filter(p => p.extensions.get(6)[0] !== 127);
  const players = [];
  const makePlayer = options => {
    const player = createAudioPlayer(options);
    player.on('error', () => {});
    players.push(player);
    return player;
  };
  const cleanup = () => {
    for (const player of players.splice(0)) player.stop();
  };

  it('two connections on one player: the same payloads, different SSRC, independent seq', () =>
    withServers(['A', 'B'], async (A, B) => {
      const player = makePlayer();
      const a = await ready(A);
      const b = await ready(B);
      const subA = a.connection.subscribe(player);
      const subB = b.connection.subscribe(player);
      assert.ok(subA && subB && subA !== subB);
      player.play(newResource());
      await sleep(600);
      const [pcA, pcB] = sendPcs();
      const frames = [voicedOf(pcA), voicedOf(pcB)];
      assert.ok(frames[0].length >= 20 && frames[1].length >= 20);
      assert.notEqual(frames[0][0].ssrc, frames[1][0].ssrc);
      const shared = frames[0].filter(p => frames[1].some(q => q.payload.equals(p.payload)));
      assert.ok(shared.length >= 20, 'payloads of the two rooms match');
      for (const list of frames) {
        assert.ok(list.every((p, i) => i === 0 || p.sequence === ((list[i - 1].sequence + 1) & 0xffff)), 'seq is consecutive');
        assert.ok(list.every((p, i) => i === 0 || p.timestamp - list[i - 1].timestamp === 960), 'timestamp step is 960');
      }
      assert.equal(frames[0][0].marker, true);
      assert.equal(a.connection.stats().subscribed, true);
      assert.equal(a.connection.stats().drops, 0);
      a.connection.destroy();
      b.connection.destroy();
    }).finally(cleanup));

  it('subscribe returns the same subscription for the same player, replaces the old one for another player, and is undefined after destroy', () =>
    withServers(['A'], async A => {
      const first = makePlayer();
      const second = makePlayer();
      const { connection } = await ready(A);
      const subscription = connection.subscribe(first);
      assert.equal(connection.subscribe(first), subscription);
      assert.equal(connection.subscription, subscription);
      assert.equal(subscription.connection, connection);
      assert.equal(subscription.player, first);
      const unsubscribed = [];
      first.on('unsubscribe', () => unsubscribed.push('first'));
      const replacement = connection.subscribe(second);
      assert.notEqual(replacement, subscription);
      assert.deepEqual(unsubscribed, ['first']);
      assert.equal(first.subscribers.length, 0);
      assert.equal(second.subscribers.length, 1);
      assert.equal(connection.subscription, replacement);
      connection.destroy();
      assert.equal(second.subscribers.length, 0, 'destroy removes the subscription');
      assert.equal(connection.subscription, undefined);
      assert.equal(connection.subscribe(first), undefined);
    }).finally(cleanup));

  it('subscribe() validates its argument before touching anything', () =>
    withServers(['A'], async A => {
      const { connection } = await ready(A);
      connection.play(opusStream(1000), { inputType: 'opus' });
      assert.throws(() => connection.subscribe({}), TypeError);
      assert.throws(() => connection.subscribe(null), TypeError);
      assert.ok(connection._playback, 'the own playback is untouched');
      connection.destroy();
    }));

  it('stop() and play() remove the subscription; subscribe() stops the own playback without idle', () =>
    withServers(['A'], async A => {
      const player = makePlayer();
      const { connection } = await ready(A);
      connection.play(opusStream(1000), { inputType: 'opus' });
      await sleep(80);
      connection.subscribe(player);
      assert.equal(connection._playback, null);
      assert.deepEqual(connection.events.filter(e => e === 'playing' || e === 'idle'), ['playing'], 'no idle for the own playback');
      assert.equal(connection.stats().playing, false);
      connection.stop();
      assert.equal(connection.subscription, undefined);
      assert.equal(player.subscribers.length, 0);
      connection.subscribe(player);
      connection.play(opusStream(1000), { inputType: 'opus' });
      assert.equal(connection.subscription, undefined, 'play() removes the subscription');
      assert.equal(player.subscribers.length, 0);
      await sleep(150);
      assert.ok(voicedOf(sendPcs()[0]).length > 0);
      connection.destroy();
    }).finally(cleanup));

  it('unsubscribe sends a tail of 5 silent packets and then nothing, while the other connection keeps playing', () =>
    withServers(['A', 'B'], async (A, B) => {
      const player = makePlayer();
      const a = await ready(A);
      const b = await ready(B);
      const subA = a.connection.subscribe(player);
      b.connection.subscribe(player);
      player.play(newResource());
      await sleep(400);
      const [pcA, pcB] = sendPcs();
      subA.unsubscribe();
      const atLeave = pcA.sendTrack.sent.length;
      const bAtLeave = voicedOf(pcB).length;
      await sleep(500);
      const tail = parsed(pcA).slice(atLeave);
      assert.equal(tail.length, 5);
      assert.ok(tail.every(p => p.extensions.get(6)[0] === 127));
      assert.ok(voicedOf(pcB).length - bAtLeave >= 20, 'the other room plays on');
      assert.equal(a.connection.subscription, undefined);
      a.connection.destroy();
      b.connection.destroy();
    }).finally(cleanup));

  it('a connection that is not ready does not hold the other one back', () =>
    withServers(['A'], async A => {
      const player = makePlayer();
      const live = await ready(A);
      const waiting = makeConn();
      live.connection.subscribe(player);
      assert.ok(waiting.connection.subscribe(player));
      player.play(newResource());
      await sleep(400);
      assert.ok(voicedOf(sendPcs()[0]).length >= 15);
      assert.equal(player.playable.length, 1);
      assert.equal(player.state.status, 'playing');
      waiting.connection.destroy();
      live.connection.destroy();
    }).finally(cleanup));

  it('keeps the subscription through a move to another voice server and keeps playing', () =>
    withServers(['A', 'B'], async (A, B) => {
      const player = makePlayer(noSubscriberPlay);
      const { connection, methods } = makeConn();
      methods.onVoiceServerUpdate({ token: 't1', endpoint: A.url });
      await connection.awaitReady(2000);
      const subscription = connection.subscribe(player);
      player.play(newResource());
      await sleep(250);
      const first = sendPcs()[0];
      assert.ok(voicedOf(first).length > 0);
      methods.onVoiceServerUpdate({ token: 't2', endpoint: B.url });
      await sleep(500);
      assert.equal(connection.subscription, subscription);
      const second = sendPcs()[1];
      assert.ok(voicedOf(second).length >= 10, 'packets flow into the new track');
      assert.notEqual(parseRtp(first.sendTrack.sent[0]).ssrc, parseRtp(second.sendTrack.sent[0]).ssrc);
      assert.equal(second.sendTrack.sent.length > 0 && parseRtp(second.sendTrack.sent[0]).marker, true);
      connection.destroy();
    }).finally(cleanup));

  it('connection.pause() pauses only this connection and resume plays from the current place of the player', () =>
    withServers(['A', 'B'], async (A, B) => {
      const player = makePlayer();
      const a = await ready(A);
      const b = await ready(B);
      a.connection.subscribe(player);
      b.connection.subscribe(player);
      player.play(newResource());
      await sleep(300);
      const [pcA, pcB] = sendPcs();
      assert.equal(a.connection.pause(), true);
      assert.equal(a.connection.paused, true);
      const atPause = pcA.sendTrack.sent.length;
      await sleep(500);
      assert.equal(pcA.sendTrack.sent.length - atPause <= 5, true, 'only the tail');
      assert.ok(voicedOf(pcB).length >= 25);
      assert.equal(a.connection.resume(), true);
      await sleep(200);
      const after = parsed(pcA).slice(atPause + 5);
      assert.ok(after.length > 0);
      const lastBefore = parsed(pcA)[atPause - 1];
      assert.ok(after[0].timestamp - lastBefore.timestamp > 960 * 10, 'timestamp jumps over the pause');
      assert.equal(after[0].sequence, (parsed(pcA)[atPause + 4].sequence + 1) & 0xffff);
      a.connection.destroy();
      b.connection.destroy();
    }).finally(cleanup));

  it('the source ends: subscriptions stay, every room gets a tail, the next resource plays everywhere without resubscribing', () =>
    withServers(['A', 'B'], async (A, B) => {
      const player = makePlayer();
      const a = await ready(A);
      const b = await ready(B);
      a.connection.subscribe(player);
      b.connection.subscribe(player);
      player.play(newResource(20));
      await sleep(900);
      assert.equal(player.state.status, 'idle');
      for (const pc of sendPcs()) assert.equal(voicedOf(pc).length, 20);
      assert.equal(player.subscribers.length, 2);
      assert.equal(Pacer.shared.size + Pacer.shared.producerCount, 0);
      player.play(newResource(20));
      await sleep(900);
      for (const pc of sendPcs()) assert.equal(voicedOf(pc).length, 40);
      a.connection.destroy();
      b.connection.destroy();
    }).finally(cleanup));
});
