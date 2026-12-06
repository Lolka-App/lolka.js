'use strict';

// Общее для тестов голоса: настоящее нативное ядро (`core.node` вложенного слоя) с ручными часами и подменой
// только сети. `FakeSession` повторяет контракт `VoiceSession` слоя поверх настоящего `SendPlayer` и
// `testing.FakeSink`: пейсинг, RTP, трансляция и автопауза – всё настоящее, нет только сигналинга и WebRTC.

const { Readable } = require('node:stream');
const { VoiceConnection, joinVoiceChannel } = require('../src/client/voice/VoiceConnection');
const { ensureVoiceDeps } = require('../src/client/voice/media/deps');

const { voice } = ensureVoiceDeps();
const runtime = voice.getRuntime();
const { core, router } = runtime;
const clock = new core.testing.ManualClock();
core.testing.useManualClock(clock);

const RTP = { pt: 111, mid: '0', midExt: 4, levelExt: 1 };
const flush = () => core.testing.barrier();
const settle = () => new Promise(resolve => setImmediate(resolve));
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));

// Один шаг пейсера (20 мс) и доставка всех событий ядра, накопленных к его концу.
async function tick(n = 1) {
  for (let i = 0; i < n; i++) {
    clock.advance(20);
    await flush();
    await settle();
  }
}

async function tickUntil(cond, max = 600) {
  for (let i = 0; i < max; i++) {
    if (cond()) return true;
    await tick();
  }
  return cond();
}

async function waitFor(cond, timeoutMs = 3000) {
  const end = Date.now() + timeoutMs;
  while (Date.now() < end) {
    if (cond()) return true;
    await sleep(10);
  }
  return Boolean(cond());
}

// Opus-пакет 20 мс (CELT) с номером в теле и «тихий» пакет (DTX).
const opusFrame = n => Buffer.concat([Buffer.from([0xf8]), Buffer.alloc(30, n & 0xff)]);
const silentFrame = () => Buffer.from([0xf8, 0xff, 0xfe]);
const isSilent = p => p.length === 3 && p[0] === 0xf8;

// Объектный поток Opus-пакетов; `end: false` оставляет его открытым.
function opusStream(count, { end = true, silent = () => false } = {}) {
  const stream = new Readable({ objectMode: true, read() {} });
  for (let i = 0; i < count; i++) stream.push(silent(i) ? silentFrame() : opusFrame(i));
  if (end) stream.push(null);
  return stream;
}

const payloads = sink => sink.take().map(p => core.testing.parseRtp(p).payload);
const speech = sink => payloads(sink).filter(p => !isSilent(p));

let ssrcCounter = 0x1000;

/**
 * Подмена `VoiceSession`: тот же конструктор, `start`/`close`/`requestReceive` и свойства, что использует
 * `VoiceConnection`. Управление из теста: `startGate`, `startError`, `kick()`, `addRemote()`.
 */
class FakeSession {
  static instances = [];
  static onCreate = null; // колбэк теста: настроить сессию до start()

  constructor(options) {
    this.options = options;
    this.player = options.player;
    this.sink = new core.testing.FakeSink();
    this.ssrc = ++ssrcCounter;
    this.closed = false;
    this.started = false;
    this.startGate = null;
    this.startError = null;
    this.receiveRequests = 0;
    this.transportState = null;
    this.consumers = new Map();
    this._receiving = Boolean(options.receive);
    FakeSession.instances.push(this);
    FakeSession.onCreate?.(this);
  }

  get endpoint() {
    return this.options.endpoint;
  }

  get token() {
    return this.options.token;
  }

  get receiving() {
    return this._receiving;
  }

  async start() {
    if (this.startGate) await this.startGate;
    if (this.closed) throw new Error('voice connection was closed while starting');
    if (this.startError) {
      this.closed = true;
      throw this.startError;
    }
    this.player.attach(this.sink, { ...RTP, ssrc: this.ssrc });
    this.transportState = 'connected';
    this.started = true;
  }

  requestReceive() {
    this.receiveRequests++;
    this._receiving = true;
  }

  async close() {
    if (this.closed) return;
    this.closed = true;
    this.player.detach(this.sink);
  }

  // сервер кикнул пира или оборвался сигналинг
  kick(reason = 'kicked') {
    this.options.onClosed?.(reason);
  }

  speaking(userId, on) {
    this.options.onSpeaking?.(userId, on);
  }

  // Настоящий RemoteAudio слоя: режимы и пачки приходят так же, как от ядра.
  addRemote({ userId = '7', producerId = `p${this.consumers.size + 1}`, ssrc = 9000 + this.consumers.size } = {}) {
    const remote = new voice.RemoteAudio({ userId, producerId, consumerId: `c-${producerId}`, ssrc, peerId: `peer-${userId}` });
    remote.modes = [];
    remote._applyMode = (_, mode) => remote.modes.push(mode);
    remote.announced = true;
    this.consumers.set(producerId, remote);
    this.options.onTrack?.(remote);
    return remote;
  }

  endRemote(remote) {
    this.consumers.delete(remote.producerId);
    remote._end();
    this.options.onTrackEnded?.(remote);
  }
}

// Пачка пакетов так, как её отдаёт ядро: payload склеен, meta = [len, seq, ts] на пакет.
function batch(remote, packets) {
  const payload = Buffer.concat(packets.map(p => p.payload));
  const meta = new Uint32Array(packets.flatMap(p => [p.payload.length, p.sequence, p.sequence * 960]));
  remote._receive(payload, meta, 0, remote.ssrc);
}

const RealVoiceSession = voice.VoiceSession;

/** Подставить FakeSession вместо настоящей сессии слоя (`voice` – объект экспорта слоя); возвращает откат. */
function useFakeSessions() {
  FakeSession.instances.length = 0;
  FakeSession.onCreate = null;
  voice.VoiceSession = FakeSession;
  return () => {
    voice.VoiceSession = RealVoiceSession;
  };
}

const live = { connections: [], players: [] };
let guildCounter = 0;

/** Соединение с поддельным адаптером; `methods` – то, что получил бы шард (onVoiceStateUpdate/onVoiceServerUpdate). */
function makeConn({ guildId = `g${++guildCounter}`, join = false, owner, state = true, receive, errorListener = true } = {}) {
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
  live.connections.push(connection);
  connection.events = [];
  for (const event of ['ready', 'destroyed', 'playing', 'idle']) connection.on(event, () => connection.events.push(event));
  if (errorListener) connection.on('error', () => {});
  if (state && methods) methods.onVoiceStateUpdate({ session_id: 's', channel_id: '10' });
  return { connection, sent, methods };
}

/** Поднятое соединение на поддельной сессии: `session` – её FakeSession. Нужен useFakeSessions(). */
async function readyConn(options) {
  const made = makeConn(options);
  made.methods.onVoiceServerUpdate({ token: 't1', endpoint: 'ws://a' });
  await made.connection.awaitReady(2000);
  made.session = FakeSession.instances.at(-1);
  made.sink = made.session.sink;
  return made;
}

function makePlayer(createAudioPlayer, options) {
  const player = createAudioPlayer(options);
  live.players.push(player);
  return player;
}

/** Снять всё, что создал тест: плееры остановлены, соединения уничтожены, ядро ничего не держит. */
async function cleanup() {
  for (const player of live.players.splice(0)) player.stop();
  for (const connection of live.connections.splice(0)) connection.destroy();
  await settle();
  await flush();
  FakeSession.instances.length = 0;
}

module.exports = {
  voice,
  core,
  router,
  clock,
  RTP,
  flush,
  settle,
  sleep,
  tick,
  tickUntil,
  waitFor,
  opusFrame,
  silentFrame,
  isSilent,
  opusStream,
  payloads,
  speech,
  FakeSession,
  batch,
  useFakeSessions,
  makeConn,
  readyConn,
  makePlayer,
  cleanup,
  RealVoiceSession,
  VoiceConnection,
  joinVoiceChannel,
};
