'use strict';

// Запускается test/gc.test.js в подпроцессе с --expose-gc: объекты без ссылок пользователя доигрывают.

const f = require('../fakes');
const { createAudioPlayer } = require('../../src/client/voice/AudioPlayer');
const { createAudioResource } = require('../../src/client/voice/AudioResource');
const { joinVoiceChannel } = require('../../src/client/voice/VoiceConnection');

const scenario = process.argv[2];
const restore = f.useFakeSessions();
const result = {};

// Соединение без чьих-либо ссылок, кроме FakeSink (его читает скрипт) и счётчика событий.
async function detachedConnection() {
  let methods;
  const adapterCreator = m => {
    methods = m;
    return { sendPayload: () => true, destroy() {} };
  };
  adapterCreator.voiceManager = {};
  const connection = joinVoiceChannel({ channelId: '10', guildId: `gc-${scenario}`, adapterCreator });
  const counters = { idle: 0 };
  connection.on('idle', () => counters.idle++);
  connection.on('error', () => {});
  methods.onVoiceStateUpdate({ session_id: 's', channel_id: '10' });
  methods.onVoiceServerUpdate({ token: 't', endpoint: 'ws://a' });
  await connection.awaitReady(2000);
  const sink = f.FakeSession.instances.at(-1).sink;
  f.FakeSession.instances.length = 0;
  return { sink, counters, connection };
}

async function playing() {
  let { sink, counters, connection } = await detachedConnection();
  connection.play(f.opusStream(100), { inputType: 'opus' });
  connection = null;
  await f.tick(10);
  global.gc();
  await f.tick(5);
  global.gc();
  await f.tickUntil(() => counters.idle === 1, 300);
  const voiced = sink.take().map(p => f.core.testing.parseRtp(p)).filter(p => !f.isSilent(p.payload));
  result.idle = counters.idle;
  result.frames = voiced.length;
}

async function broadcast() {
  const { sink, counters, connection } = await detachedConnection();
  const states = [];
  (() => {
    const player = createAudioPlayer();
    player.on('stateChange', (o, n) => states.push(n.status));
    connection.subscribe(player);
    player.play(createAudioResource(f.opusStream(100), { inputType: 'opus' }));
  })();
  await f.tick(10);
  global.gc();
  await f.tick(5);
  global.gc();
  await f.tickUntil(() => states.includes('idle'), 300);
  const voiced = sink.take().map(p => f.core.testing.parseRtp(p)).filter(p => !f.isSilent(p.payload));
  result.states = states;
  result.frames = voiced.length;
  result.idle = counters.idle;
  connection.destroy();
}

(async () => {
  await { playing, broadcast }[scenario]();
  restore();
  f.core.testing.useManualClock(null);
  await f.core.shutdown(3000);
  console.log(JSON.stringify(result));
})().catch(error => {
  console.error(error);
  process.exit(1);
});
