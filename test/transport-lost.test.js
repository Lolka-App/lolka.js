'use strict';

// Потеря поднятого транспорта при живом сигналинге (UDP до голосового сервера пропал): транспорт сообщает об этом
// один раз, сессия закрывается как при обрыве сигналинга. Нативное ядро подменено фейковым Peer: состояния
// приходят через настоящий EventRouter, как от ядра. Таймеры – mock.timers, 20 с не ждём.

const assert = require('node:assert/strict');
const { describe, it, afterEach, mock } = require('node:test');
const { WebSocketServer } = require('ws');
const { EventRouter } = require('../src/client/voice/_lolka_voice/events');
const { SendTransport, RecvTransport, DISCONNECTED_GRACE_MS } = require('../src/client/voice/_lolka_voice/transport');
const { RecvSession } = require('../src/client/voice/_lolka_voice/receive');
const { VoiceSession } = require('../src/client/voice/_lolka_voice/session');
const { URI_MID, URI_LEVEL } = require('../src/client/voice/_lolka_voice/caps');

const OPUS = { pt: 111, midId: 4, levelId: 1 };
const SDP = 'v=0\r\na=fingerprint:sha-256 AA:BB\r\n';

class FakePeer {
  static counter = 0;
  static all = [];
  static router = null;

  constructor() {
    this.id = ++FakePeer.counter;
    this.closedByUs = false;
    FakePeer.all.push(this);
  }

  addSendAudio() {
    return { isOpen: true };
  }

  async createOffer() {
    return SDP;
  }

  async setRemoteDescription() {
    this.emit('connected');
  }

  async answerOffer() {
    this.emit('connected');
    return SDP;
  }

  addConsumer() {}
  removeConsumer() {}
  setConsumerMode() {}
  async releaseTracks() {}

  async close() {
    this.closedByUs = true;
  }

  emit(state) {
    setImmediate(() => FakePeer.router.dispatch([['state', this.id, state]]));
  }
}

function makeRuntime() {
  const router = new EventRouter();
  FakePeer.router = router;
  return { core: { Peer: FakePeer }, router };
}

const push = (runtime, peer, state) => runtime.router.dispatch([['state', peer.id, state]]);

function sendTransport(runtime, onLost) {
  return new SendTransport(runtime, { name: 't', params: { id: 'x' }, opus: OPUS, ssrc: 1, cname: 'c', onLost });
}

afterEach(() => {
  mock.timers.reset();
  FakePeer.all.length = 0;
});

describe('PeerTransport loss detection', () => {
  for (const state of ['failed', 'closed']) {
    it(`connected -> ${state} (not by our close) reports the loss once, at once`, () => {
      const runtime = makeRuntime();
      const lost = [];
      const transport = sendTransport(runtime, s => lost.push(s));
      push(runtime, transport.peer, 'connected');
      assert.deepEqual(lost, []);
      push(runtime, transport.peer, state);
      push(runtime, transport.peer, state);
      push(runtime, transport.peer, 'failed');
      assert.deepEqual(lost, [state]);
      return transport.close();
    });
  }

  it('a transport that never connected does not report a loss', () => {
    const runtime = makeRuntime();
    const lost = [];
    const transport = sendTransport(runtime, s => lost.push(s));
    push(runtime, transport.peer, 'connecting');
    push(runtime, transport.peer, 'failed');
    push(runtime, transport.peer, 'disconnected');
    assert.deepEqual(lost, []);
    return transport.close();
  });

  it('connected -> disconnected -> connected within the grace period: no loss, timer cleared', () => {
    mock.timers.enable({ apis: ['setTimeout'] });
    const runtime = makeRuntime();
    const lost = [];
    const transport = sendTransport(runtime, s => lost.push(s));
    push(runtime, transport.peer, 'connected');
    push(runtime, transport.peer, 'disconnected');
    mock.timers.tick(DISCONNECTED_GRACE_MS - 1);
    push(runtime, transport.peer, 'connected');
    mock.timers.tick(DISCONNECTED_GRACE_MS * 2);
    assert.deepEqual(lost, []);
    return transport.close();
  });

  it('connected -> disconnected for longer than the grace period reports the loss once', () => {
    mock.timers.enable({ apis: ['setTimeout'] });
    const runtime = makeRuntime();
    const lost = [];
    const transport = sendTransport(runtime, s => lost.push(s));
    push(runtime, transport.peer, 'connected');
    push(runtime, transport.peer, 'disconnected');
    mock.timers.tick(DISCONNECTED_GRACE_MS - 1);
    assert.deepEqual(lost, []);
    mock.timers.tick(1);
    assert.deepEqual(lost, ['disconnected']);
    push(runtime, transport.peer, 'failed');
    mock.timers.tick(DISCONNECTED_GRACE_MS);
    assert.deepEqual(lost, ['disconnected']);
    return transport.close();
  });

  it('disconnected -> failed inside the grace period reports failed once and drops the timer', () => {
    mock.timers.enable({ apis: ['setTimeout'] });
    const runtime = makeRuntime();
    const lost = [];
    const transport = sendTransport(runtime, s => lost.push(s));
    push(runtime, transport.peer, 'connected');
    push(runtime, transport.peer, 'disconnected');
    push(runtime, transport.peer, 'failed');
    mock.timers.tick(DISCONNECTED_GRACE_MS * 2);
    assert.deepEqual(lost, ['failed']);
    return transport.close();
  });

  it('our close() reports nothing and stops the grace timer', async () => {
    mock.timers.enable({ apis: ['setTimeout'] });
    const runtime = makeRuntime();
    const lost = [];
    const transport = sendTransport(runtime, s => lost.push(s));
    push(runtime, transport.peer, 'connected');
    push(runtime, transport.peer, 'disconnected');
    await transport.close();
    push(runtime, transport.peer, 'closed');
    mock.timers.tick(DISCONNECTED_GRACE_MS * 2);
    assert.deepEqual(lost, []);

    const other = sendTransport(runtime, s => lost.push(s));
    push(runtime, other.peer, 'connected');
    await other.close();
    push(runtime, other.peer, 'closed');
    assert.deepEqual(lost, []);
  });

  it('the recv transport reports the loss the same way', () => {
    const runtime = makeRuntime();
    const lost = [];
    const transport = new RecvTransport(runtime, { name: 'r', params: { id: 'x' }, onLost: s => lost.push(s) });
    push(runtime, transport.peer, 'connected');
    push(runtime, transport.peer, 'failed');
    assert.deepEqual(lost, ['failed']);
    return transport.close();
  });
});

const consumerOf = n => ({
  id: `c${n}`,
  producerId: `p${n}`,
  rtpParameters: {
    mid: String(n),
    codecs: [{ payloadType: 111, parameters: {} }],
    headerExtensions: [],
    encodings: [{ ssrc: 100 + n }],
    rtcp: { cname: 'x' },
  },
});

const opusCaps = {
  codecs: [{ mimeType: 'audio/opus', preferredPayloadType: 111, clockRate: 48000, channels: 2 }],
  headerExtensions: [
    { kind: 'audio', uri: URI_MID, preferredId: 4 },
    { kind: 'audio', uri: URI_LEVEL, preferredId: 1 },
  ],
};
const transportParams = n => ({
  id: `t${n}`,
  iceParameters: { usernameFragment: 'u', password: 'p' },
  iceCandidates: [{ protocol: 'udp', ip: '1.2.3.4', port: 1, foundation: 'f', priority: 1, type: 'host' }],
  dtlsParameters: { fingerprints: [{ algorithm: 'sha-256', value: 'AA' }] },
});

describe('RecvSession transport loss', () => {
  function recvRig(runtime, extra = {}) {
    let transports = 0;
    let consumers = 0;
    const lost = [];
    const session = new RecvSession({
      runtime,
      opus: { ...OPUS, codec: opusCaps.codecs[0], midExt: opusCaps.headerExtensions[0], levelExt: opusCaps.headerExtensions[1] },
      name: 'r',
      onTrack: () => {},
      onTransportLost: (state, transport) => lost.push([state, transport.peer.id]),
      request: async method => {
        if (method === 'createWebRtcTransport') return transportParams(++transports);
        if (method === 'consume') return consumerOf(++consumers);
        return {};
      },
      ...extra,
    });
    return { session, lost };
  }

  it('a lost recv transport is reported with its peer id', async () => {
    const runtime = makeRuntime();
    const { session, lost } = recvRig(runtime);
    await session.start();
    await session.consume('p1', '7');
    const peer = session.transport.peer;
    push(runtime, peer, 'connected');
    push(runtime, peer, 'failed');
    assert.deepEqual(lost, [['failed', peer.id]]);
    await session.close();
  });

  it('planned rebuild and close() of the session do not report a loss', async () => {
    const runtime = makeRuntime();
    const { session, lost } = recvRig(runtime, { maxClosedSections: 0 });
    await session.start();
    await session.consume('p1', '7');
    await session.consume('p2', '8');
    const first = session.transport.peer;
    push(runtime, first, 'connected');
    session.producerClosed('p1');
    while (session.rebuilds === 0) await new Promise(resolve => setImmediate(resolve));
    const second = session.transport.peer;
    assert.notEqual(second, first);
    assert.equal(first.closedByUs, true);
    push(runtime, first, 'closed');
    push(runtime, first, 'failed');
    assert.deepEqual(lost, []);

    push(runtime, second, 'connected');
    await session.close();
    push(runtime, second, 'closed');
    assert.deepEqual(lost, []);
  });
});

describe('VoiceSession transport loss', () => {
  let server;
  let session;

  afterEach(async () => {
    await session?.close();
    session = null;
    await new Promise(resolve => {
      for (const client of server.clients) client.terminate();
      server.close(resolve);
    });
  });

  async function startSession(runtime, options = {}) {
    server = new WebSocketServer({ port: 0, host: '127.0.0.1' });
    await new Promise(resolve => server.once('listening', resolve));
    let transports = 0;
    server.on('connection', ws => {
      ws.on('message', raw => {
        const { id, method } = JSON.parse(raw.toString());
        let data = {};
        if (method === 'getRouterRtpCapabilities') data = opusCaps;
        else if (method === 'createWebRtcTransport') data = transportParams(++transports);
        else if (method === 'getProducers') data = { producers: [] };
        ws.send(JSON.stringify({ id, response: true, data }));
      });
    });
    const closed = [];
    session = new VoiceSession({
      endpoint: `ws://127.0.0.1:${server.address().port}`,
      token: 't',
      runtime,
      player: { attach() {}, detach() {}, close() {} },
      onClosed: reason => closed.push(reason),
      ...options,
    });
    await session.start();
    return closed;
  }

  const settle = () => new Promise(resolve => setTimeout(resolve, 20));

  it('send transport failed: onClosed("disconnected") exactly once, signaling stays up', async () => {
    const runtime = makeRuntime();
    const closed = await startSession(runtime);
    const peer = session.sendTransport.peer;
    await settle();
    assert.equal(session.transportState, 'connected');
    push(runtime, peer, 'failed');
    push(runtime, peer, 'closed');
    await settle();
    assert.deepEqual(closed, ['disconnected']);
    assert.ok(session.signaling, 'the owner closes the session, not the transport loss itself');
  });

  it('send transport stuck in disconnected longer than the grace period closes the session', async () => {
    const runtime = makeRuntime();
    const closed = await startSession(runtime, { disconnectedGraceMs: 40 });
    const peer = session.sendTransport.peer;
    await settle();
    push(runtime, peer, 'disconnected');
    await new Promise(resolve => setTimeout(resolve, 20));
    assert.deepEqual(closed, []);
    await new Promise(resolve => setTimeout(resolve, 60));
    assert.deepEqual(closed, ['disconnected']);
  });

  it('send transport back to connected within the grace period keeps the session', async () => {
    const runtime = makeRuntime();
    const closed = await startSession(runtime, { disconnectedGraceMs: 60 });
    const peer = session.sendTransport.peer;
    await settle();
    push(runtime, peer, 'disconnected');
    await new Promise(resolve => setTimeout(resolve, 20));
    push(runtime, peer, 'connected');
    await new Promise(resolve => setTimeout(resolve, 100));
    assert.deepEqual(closed, []);
  });

  it('recv transport failed closes the session', async () => {
    const runtime = makeRuntime();
    const closed = await startSession(runtime, { receive: true });
    await settle();
    const recvPeer = session._recv.transport.peer;
    assert.notEqual(recvPeer, session.sendTransport.peer);
    push(runtime, recvPeer, 'connected');
    push(runtime, recvPeer, 'failed');
    await settle();
    assert.deepEqual(closed, ['disconnected']);
  });

  it('close() by the owner reports nothing, even if the core then sends closed', async () => {
    const runtime = makeRuntime();
    const closed = await startSession(runtime, { receive: true });
    await settle();
    const peers = [session.sendTransport.peer, session._recv.transport.peer];
    await session.close();
    for (const peer of peers) push(runtime, peer, 'closed');
    await settle();
    assert.deepEqual(closed, []);
  });
});
