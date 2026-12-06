'use strict';

// AudioPlayer и AudioResource на настоящем нативном ядре: комнаты – настоящие VoiceConnection на FakeSession
// (настоящий SendPlayer + FakeSink), время – ManualClock, события приходят через настоящий поток событий ядра.

const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const path = require('node:path');
const { Readable } = require('node:stream');
const { describe, it, before, after, afterEach } = require('node:test');
const { createAudioPlayer, AudioPlayerStatus, NoSubscriberBehavior } = require('../src/client/voice/AudioPlayer');
const { createAudioResource, StreamType } = require('../src/client/voice/AudioResource');
const f = require('./fakes');

const FIXTURE = path.join(__dirname, 'fixtures', 'tone-2s.opus');
const hasFfmpeg = (() => {
  try {
    execFileSync('ffmpeg', ['-version'], { stdio: 'ignore' });
    return true;
  } catch {
    return false;
  }
})();

let restore;
before(() => {
  restore = f.useFakeSessions();
});
afterEach(async () => {
  await f.cleanup();
  assert.equal(f.router.holds, 0, 'a test leaked a loop hold');
  assert.equal(f.router.routeCount, 0, 'a test leaked a route');
});
after(async () => {
  restore();
  f.core.testing.useManualClock(null);
  await f.core.shutdown(3000);
});

const resourceOf = (count, options, resourceOptions) =>
  createAudioResource(f.opusStream(count, options), { inputType: StreamType.Opus, ...resourceOptions });

function rig(options) {
  const player = f.makePlayer(createAudioPlayer, options);
  const log = [];
  player.on('stateChange', (oldState, newState) => log.push(`${oldState.status}>${newState.status}`));
  return { player, log };
}

// Комната: соединение на поддельной сессии, подписанное на плеер; `got()` – разобранные RTP-пакеты с начала.
async function addRoom(r) {
  const made = await f.readyConn();
  const room = { ...made, all: [], subscription: made.connection.subscribe(r.player) };
  room.got = () => {
    for (const p of room.sink.take()) room.all.push(f.core.testing.parseRtp(p));
    return room.all;
  };
  room.voiced = () => room.got().filter(p => !f.isSilent(p.payload));
  room.silent = () => room.got().filter(p => f.isSilent(p.payload));
  return room;
}

const idx = packet => packet.payload[1];

async function start(r, count = 300, options) {
  const resource = resourceOf(count, options);
  r.player.play(resource);
  await f.tick(2);
  return resource;
}

describe('AudioPlayer broadcast to several rooms', () => {
  it('sends the same frames in order to every room with a 960-sample step and its own timestamps', async () => {
    const r = rig();
    const rooms = [await addRoom(r), await addRoom(r), await addRoom(r)];
    await start(r, 200);
    await f.tick(50);
    const [a, b, c] = rooms.map(room => room.voiced());
    assert.ok(a.length >= 49 && a.length <= 56, `frames ${a.length}`);
    assert.equal(b.length, a.length);
    assert.equal(c.length, a.length);
    for (let i = 0; i < a.length; i++) {
      assert.equal(idx(a[i]), i);
      assert.ok(a[i].payload.equals(b[i].payload) && a[i].payload.equals(c[i].payload));
    }
    for (const frames of [a, b, c]) {
      assert.equal(frames[0].marker, true);
      for (let i = 1; i < frames.length; i++) assert.equal(frames[i].timestamp - frames[i - 1].timestamp, 960);
    }
    assert.notEqual(a[0].ssrc, b[0].ssrc, 'every room has its own SSRC');
    const stats = r.player.stats();
    assert.equal(stats.subscribers, 3);
    assert.equal(stats.activeSubscribers, 3);
    assert.ok(stats.framesPublished >= a.length);
  });

  it('a late room gets the current place, not the beginning, and its timestamps never go back', async () => {
    const r = rig();
    const early = await addRoom(r);
    await start(r);
    await f.tick(50);
    const late = await addRoom(r);
    await f.tick(25);
    const lateFrames = late.voiced();
    assert.ok(idx(lateFrames[0]) >= 50, `first frame ${idx(lateFrames[0])}`);
    assert.equal(lateFrames[0].marker, true);
    for (let i = 1; i < lateFrames.length; i++) assert.equal(lateFrames[i].timestamp - lateFrames[i - 1].timestamp, 960);
    assert.ok(early.voiced().length > lateFrames.length);
  });

  it('unsubscribing one room sends it at most 5 silent packets; the others play on without gaps', async () => {
    const r = rig();
    const leaving = await addRoom(r);
    const staying = await addRoom(r);
    const events = [];
    r.player.on('unsubscribe', subscription => events.push(subscription));
    await start(r);
    await f.tick(25);
    leaving.subscription.unsubscribe();
    assert.equal(events.length, 1, 'unsubscribe is synchronous');
    assert.equal(r.player.subscribers.length, 1);
    leaving.got();
    const atLeave = leaving.all.length;
    await f.tick(50);
    const tail = leaving.got().slice(atLeave);
    assert.ok(tail.length <= 5 && tail.length > 0, `tail ${tail.length}`);
    assert.ok(tail.every(p => f.isSilent(p.payload)));
    const stayed = staying.voiced();
    for (let i = 0; i < stayed.length; i++) assert.equal(idx(stayed[i]), i, 'no gaps');
    assert.ok(stayed.length >= 70);
    assert.equal(r.player.state.status, AudioPlayerStatus.Playing);
  });

  it('pausing the player silences every room after a tail; unpause continues with the next packet and a timestamp gap', async () => {
    const r = rig();
    const rooms = [await addRoom(r), await addRoom(r)];
    await start(r);
    await f.tick(20);
    const before = rooms.map(room => room.got().length);
    assert.equal(r.player.pause(), true);
    assert.equal(r.player.state.status, AudioPlayerStatus.Paused);
    await f.tick(50);
    rooms.forEach((room, i) => {
      const tail = room.got().slice(before[i]);
      assert.ok(tail.length <= 5 + 2, `tail ${tail.length}`);
      assert.ok(tail.filter(p => f.isSilent(p.payload)).length >= 3);
    });
    const framesAtPause = r.player.stats().framesPublished;
    await f.tick(10);
    assert.equal(r.player.stats().framesPublished, framesAtPause, 'a paused player publishes nothing');
    const lastVoiced = rooms.map(room => idx(room.voiced().at(-1)));
    const afterPause = rooms.map(room => room.all.length);
    assert.equal(r.player.unpause(), true);
    await f.tick(10);
    rooms.forEach((room, i) => {
      const after = room.got().slice(afterPause[i]);
      assert.ok(after.length >= 5);
      assert.equal(after[0].marker, true);
      assert.equal(idx(after[0]), lastVoiced[i] + 1, 'the next packet of the source');
    });
  });

  it('pausing one room leaves the others alone; after resume it plays from the current place', async () => {
    const r = rig();
    const paused = await addRoom(r);
    const other = await addRoom(r);
    await start(r);
    await f.tick(20);
    const lastBefore = idx(paused.voiced().at(-1));
    assert.equal(paused.connection.pause(), true);
    assert.equal(paused.connection.paused, true);
    const otherAtPause = other.voiced().length;
    await f.tick(50);
    assert.ok(other.voiced().length - otherAtPause >= 49);
    assert.equal(r.player.stats().activeSubscribers, 1);
    const pausedFrames = paused.voiced().length;
    assert.equal(paused.connection.resume(), true);
    await f.tick(10);
    const after = paused.voiced();
    assert.ok(after.length > pausedFrames);
    assert.ok(idx(after[pausedFrames]) - lastBefore >= 40, `skipped ahead ${idx(after[pausedFrames]) - lastBefore}`);
  });

  it('end of source: idle, a tail in every room, the subscriptions stay and the next resource plays in all rooms', async () => {
    const r = rig();
    const rooms = [await addRoom(r), await addRoom(r)];
    await start(r, 30);
    await f.tickUntil(() => r.player.state.status === AudioPlayerStatus.Idle, 200);
    assert.deepEqual(r.log, ['idle>buffering', 'buffering>playing', 'playing>idle']);
    await f.tick(10);
    for (const room of rooms) {
      assert.equal(room.voiced().length, 30);
      assert.ok(room.silent().length >= 1 && room.silent().length <= 5);
    }
    assert.equal(r.player.subscribers.length, 2);
    r.player.play(resourceOf(30));
    await f.tickUntil(() => r.player.state.status === AudioPlayerStatus.Idle && r.log.length > 3, 200);
    for (const room of rooms) assert.equal(room.voiced().length, 60);
  });

  it('a source error: error with the resource after the ready frames, then idle; the subscription stays', async () => {
    const r = rig();
    const room = await addRoom(r);
    const stream = f.opusStream(300, { end: false });
    const resource = createAudioResource(stream, { inputType: 'opus', metadata: { title: 'x' } });
    const errors = [];
    r.player.on('error', error => errors.push(error));
    r.player.play(resource);
    await f.tick(15);
    stream.emit('error', new Error('boom'));
    await f.tickUntil(() => r.player.state.status === AudioPlayerStatus.Idle, 400);
    assert.equal(errors.length, 1);
    assert.equal(errors[0].resource, resource);
    assert.deepEqual(errors[0].resource.metadata, { title: 'x' });
    assert.equal(errors[0].message, 'boom');
    assert.ok(room.voiced().length >= 50, 'the ready frames were played out before the error');
    assert.equal(r.player.subscribers.length, 1);
  });

  it('a room whose transport is not open does not hold the others back and joins at the current place when it opens', async () => {
    const r = rig();
    const open = await addRoom(r);
    const closed = await addRoom(r);
    closed.sink.open = false;
    await start(r);
    await f.tick(25);
    assert.equal(closed.got().length, 0);
    assert.equal(r.player.stats().activeSubscribers, 1);
    assert.ok(open.voiced().length >= 24);
    closed.sink.open = true;
    await f.tick(10);
    assert.ok(idx(closed.voiced()[0]) >= 20, `joined at ${idx(closed.voiced()[0])}`);
  });

  it('keeps the RTP clock of a room monotonic over a hole in the source and marks the talkspurt start', async () => {
    const r = rig({ behaviors: { maxMissedFrames: 0 } });
    const room = await addRoom(r);
    const stream = new Readable({ objectMode: true, read() {} });
    for (let i = 0; i < 20; i++) stream.push(f.opusFrame(i));
    r.player.play(createAudioResource(stream, { inputType: 'opus' }));
    await f.tick(40);
    for (let i = 20; i < 60; i++) stream.push(f.opusFrame(i));
    stream.push(null);
    await f.tickUntil(() => r.player.state.status === AudioPlayerStatus.Idle, 300);
    const frames = room.voiced();
    assert.equal(frames.length, 60);
    for (let i = 1; i < frames.length; i++) assert.ok(frames[i].timestamp > frames[i - 1].timestamp);
    const jump = frames.findIndex((p, i) => i > 0 && p.timestamp - frames[i - 1].timestamp > 960);
    assert.ok(jump > 0, 'a timestamp gap where the source had a hole');
    assert.equal(frames[jump].marker, true);
  });
});

describe('AudioPlayer noSubscriber and maxMissedFrames', () => {
  it("'pause' (default): without active rooms the player sits in autopaused and does not read ahead; a room wakes it", async () => {
    const r = rig();
    r.player.play(resourceOf(1000, { end: false }));
    await f.tick(25);
    assert.equal(r.player.state.status, AudioPlayerStatus.AutoPaused);
    assert.equal(r.player.stats().framesPublished, 0);
    const room = await addRoom(r);
    await f.tick(25);
    assert.equal(r.player.state.status, AudioPlayerStatus.Playing);
    assert.ok(room.voiced().length >= 20);
    assert.equal(idx(room.voiced()[0]), 0, 'the file did not move on while nobody listened');
  });

  it("'pause': when every room is paused the player autopauses and resumes with the first resumed room", async () => {
    const r = rig();
    const a = await addRoom(r);
    const b = await addRoom(r);
    await start(r);
    await f.tick(15);
    a.connection.pause();
    b.connection.pause();
    await f.tick(10);
    assert.equal(r.player.state.status, AudioPlayerStatus.AutoPaused);
    const published = r.player.stats().framesPublished;
    await f.tick(25);
    assert.equal(r.player.stats().framesPublished, published);
    b.connection.resume();
    await f.tick(5);
    assert.equal(r.player.state.status, AudioPlayerStatus.Playing);
    assert.ok(r.player.stats().framesPublished > published);
  });

  it("'play': the clock runs without rooms, a joining room hears the live position", async () => {
    const r = rig({ behaviors: { noSubscriber: NoSubscriberBehavior.Play } });
    await start(r);
    await f.tick(50);
    assert.equal(r.player.state.status, AudioPlayerStatus.Playing);
    assert.ok(r.player.stats().framesPublished >= 49);
    const room = await addRoom(r);
    await f.tick(10);
    assert.ok(idx(room.voiced()[0]) >= 45, `heard ${idx(room.voiced()[0])}`);
  });

  it("'stop': no playable rooms stops the player", async () => {
    const r = rig({ behaviors: { noSubscriber: NoSubscriberBehavior.Stop } });
    await start(r);
    await f.tick(5);
    assert.equal(r.player.state.status, AudioPlayerStatus.Idle);
    assert.deepEqual(r.log, ['idle>buffering', 'buffering>playing', 'playing>idle']);
  });

  it("'stop': the last playable room pausing stops a playing player", async () => {
    const r = rig({ behaviors: { noSubscriber: NoSubscriberBehavior.Stop } });
    const room = await addRoom(r);
    await start(r);
    await f.tick(10);
    assert.equal(r.player.state.status, AudioPlayerStatus.Playing);
    room.connection.pause();
    await f.tick(3);
    assert.equal(r.player.state.status, AudioPlayerStatus.Idle);
  });

  it('maxMissedFrames: a stalled source stops the player after that many missed frames (default 5)', async () => {
    const r = rig();
    await addRoom(r);
    r.player.play(resourceOf(10, { end: false }));
    await f.tickUntil(() => r.player.state.status === AudioPlayerStatus.Idle, 100);
    assert.equal(r.player.state.status, AudioPlayerStatus.Idle);
    assert.equal(r.player.stats().underruns, 5);
  });

  it('maxMissedFrames is configurable and the state reads the live counter', async () => {
    const r = rig({ behaviors: { maxMissedFrames: 250 } });
    await addRoom(r);
    r.player.play(resourceOf(10, { end: false }));
    await f.tick(60);
    assert.equal(r.player.state.status, AudioPlayerStatus.Playing);
    assert.ok(r.player.stats().underruns >= 40);
    assert.ok(r.player.state.missedFrames >= 40);
  });

  it('defaults apply for undefined behavior values', () => {
    const { player } = rig({ behaviors: { noSubscriber: undefined, maxMissedFrames: undefined } });
    assert.equal(player.behaviors.noSubscriber, NoSubscriberBehavior.Pause);
    assert.equal(player.behaviors.maxMissedFrames, 5);
  });
});

describe('AudioPlayer parity with @discordjs/voice', () => {
  it('goes idle -> buffering -> playing -> idle and emits stateChange plus an event per status', async () => {
    const r = rig();
    await addRoom(r);
    const events = [];
    for (const status of Object.values(AudioPlayerStatus)) {
      r.player.on(status, (oldState, newState) => events.push([status, oldState.status, newState.status]));
    }
    const resource = resourceOf(25);
    r.player.play(resource);
    assert.equal(r.player.state.status, AudioPlayerStatus.Buffering);
    assert.equal(r.player.state.resource, resource);
    assert.equal(resource.audioPlayer, r.player);
    await f.tick(2);
    assert.equal(r.player.state.status, AudioPlayerStatus.Playing);
    assert.equal(r.player.state.missedFrames, 0);
    await f.tickUntil(() => r.player.state.status === AudioPlayerStatus.Idle, 200);
    assert.deepEqual(r.log, ['idle>buffering', 'buffering>playing', 'playing>idle']);
    assert.deepEqual(events, [
      ['buffering', 'idle', 'buffering'],
      ['playing', 'buffering', 'playing'],
      ['idle', 'playing', 'idle'],
    ]);
    assert.equal(resource.audioPlayer, undefined);
    assert.equal(resource.ended, true);
  });

  it('an empty resource goes buffering -> idle without playing', async () => {
    const r = rig();
    await addRoom(r);
    r.player.play(resourceOf(0));
    await f.tickUntil(() => r.player.state.status === AudioPlayerStatus.Idle, 50);
    assert.deepEqual(r.log, ['idle>buffering', 'buffering>idle']);
  });

  it('subscribe is emitted asynchronously, unsubscribe synchronously', async () => {
    const r = rig();
    const events = [];
    r.player.on('subscribe', () => events.push('subscribe'));
    r.player.on('unsubscribe', () => events.push('unsubscribe'));
    const room = await addRoom(r);
    assert.deepEqual(events, []);
    await f.settle();
    assert.deepEqual(events, ['subscribe']);
    room.subscription.unsubscribe();
    assert.deepEqual(events, ['subscribe', 'unsubscribe']);
    room.subscription.unsubscribe();
    assert.deepEqual(events, ['subscribe', 'unsubscribe'], 'a second unsubscribe is a no-op');
  });

  it('subscribing the same connection twice returns the same subscription; a new player replaces the old one', async () => {
    const r = rig();
    const other = rig();
    const room = await addRoom(r);
    assert.equal(room.connection.subscribe(r.player), room.subscription);
    assert.equal(r.player.subscribers.length, 1);
    assert.deepEqual(r.player.playable, [room.connection]);
    const second = room.connection.subscribe(other.player);
    assert.equal(r.player.subscribers.length, 0);
    assert.equal(second.player, other.player);
    assert.equal(room.connection.subscription, second);
  });

  it('throws for a resource that has ended and for a resource played by another player', async () => {
    const r = rig();
    const other = rig();
    await addRoom(r);
    const resource = resourceOf(10);
    r.player.play(resource);
    assert.throws(() => other.player.play(resource), { message: 'Resource is already being played by another audio player.' });
    assert.doesNotThrow(() => r.player.play(resource), 'the same player: no-op');
    await f.tickUntil(() => r.player.state.status === AudioPlayerStatus.Idle, 100);
    assert.throws(() => r.player.play(resource), { message: 'Cannot play a resource that has already ended.' });
  });

  it('replacing the playing resource does not pass through idle and destroys the old resource', async () => {
    const r = rig();
    await addRoom(r);
    const first = await start(r);
    await f.tick(25);
    const second = resourceOf(100);
    r.player.play(second);
    await f.tick(10);
    assert.ok(!r.log.some(entry => entry.endsWith('>idle')), r.log.join(','));
    assert.ok(first.playbackDuration >= 400, `the replaced resource keeps what it played (${first.playbackDuration} ms)`);
    assert.equal(first.ended, true);
    assert.equal(first.audioPlayer, undefined);
    assert.equal(r.player.state.resource, second);
    assert.equal(r.player.state.status, AudioPlayerStatus.Playing);
  });

  it('pause() and unpause() return as in discord.js: autopaused cannot be unpaused, idle cannot be paused', async () => {
    const r = rig();
    assert.equal(r.player.pause(), false);
    assert.equal(r.player.unpause(), false);
    await start(r);
    await f.tick(5);
    assert.equal(r.player.state.status, AudioPlayerStatus.AutoPaused);
    assert.equal(r.player.pause(), false);
    assert.equal(r.player.unpause(), false);
    await addRoom(r);
    await f.tick(5);
    assert.equal(r.player.pause(false), true);
    assert.equal(r.player.pause(), false, 'already paused');
    assert.equal(r.player.unpause(), true);
    assert.equal(r.player.state.status, AudioPlayerStatus.Playing);
  });

  it('stop() from idle returns false; otherwise true and the player goes idle at once, force or not', async () => {
    const r = rig();
    assert.equal(r.player.stop(), false);
    const first = await start(r);
    assert.equal(r.player.stop(), true);
    assert.equal(r.player.state.status, AudioPlayerStatus.Idle);
    assert.equal(first.ended, true);
    await start(r);
    assert.equal(r.player.stop(true), true);
    assert.equal(r.player.stop(), false);
  });

  it('checkPlayable reports false for idle and buffering and idles a resource that cannot be read', async () => {
    const r = rig();
    assert.equal(r.player.checkPlayable(), false);
    const resource = resourceOf(100);
    r.player.play(resource);
    assert.equal(r.player.checkPlayable(), false);
    await f.tick(2);
    assert.equal(r.player.checkPlayable(), true);
    resource._destroy();
    assert.equal(r.player.checkPlayable(), false);
    assert.equal(r.player.state.status, AudioPlayerStatus.Idle);
  });

  it('counts playbackDuration on the resource and the state, 20 ms per frame, and freezes it on release', async () => {
    const r = rig({ behaviors: { noSubscriber: NoSubscriberBehavior.Play } });
    const resource = await start(r);
    await f.tick(25);
    assert.ok(resource.playbackDuration >= 480 && resource.playbackDuration <= 560, `${resource.playbackDuration}`);
    assert.equal(r.player.state.playbackDuration, resource.playbackDuration);
    r.player.stop();
    const frozen = resource.playbackDuration;
    await f.tick(10);
    assert.equal(resource.playbackDuration, frozen);
  });

  it('the state of a paused player keeps live counters, not a copy', async () => {
    const r = rig({ behaviors: { noSubscriber: NoSubscriberBehavior.Play } });
    const resource = await start(r);
    await f.tick(10);
    r.player.pause();
    const state = r.player.state;
    const at = state.playbackDuration;
    assert.equal(at, resource.playbackDuration);
    r.player.unpause();
    await f.tick(10);
    assert.ok(r.player.state.playbackDuration > at);
  });

  it('debug events are emitted unless debug is false', async () => {
    const withDebug = rig();
    const messages = [];
    withDebug.player.on('debug', message => messages.push(message));
    await start(withDebug);
    assert.ok(messages.length >= 2 && messages[0].includes('state change'));
    const without = rig({ debug: false });
    without.player.on('debug', () => assert.fail('no debug expected'));
    await start(without);
  });

  it('rejects an unknown noSubscriber behavior', () => {
    assert.throws(() => createAudioPlayer({ behaviors: { noSubscriber: 'sing' } }), TypeError);
  });

  it('stats() of a fresh player is all zeros and the status', () => {
    const { player } = rig();
    assert.deepEqual(player.stats(), {
      status: 'idle',
      subscribers: 0,
      activeSubscribers: 0,
      queuedFrames: 0,
      framesPublished: 0,
      underruns: 0,
      resyncs: 0,
    });
  });
});

describe('AudioPlayer order of events in the facade', () => {
  it('play(next) in the idle handler after stop() plays the next resource to the end', async () => {
    const r = rig();
    await addRoom(r);
    await start(r);
    await f.tick(5);
    const next = resourceOf(25);
    r.player.once('idle', () => r.player.play(next));
    assert.equal(r.player.stop(), true);
    assert.equal(r.player.state.resource, next, 'the handler started the next resource inside stop()');
    await f.tickUntil(() => r.player.state.status === AudioPlayerStatus.Idle, 200);
    assert.equal(next.ended, true);
    assert.ok(next.playbackDuration >= 400, `the next resource played (${next.playbackDuration} ms)`);
  });

  it('play(next) in the idle handler after the source starved plays the next resource', async () => {
    const r = rig({ behaviors: { maxMissedFrames: 3 } });
    const room = await addRoom(r);
    r.player.play(resourceOf(10, { end: false }));
    const next = resourceOf(25);
    r.player.once('idle', () => r.player.play(next));
    assert.ok(await f.tickUntil(() => r.player.state.resource === next, 100), 'the handler ran');
    await f.tickUntil(() => next.ended, 200);
    assert.equal(room.voiced().length, 35, 'ten frames of the starved source and all of the next one');
  });

  it("play(next) in the idle handler after the 'stop' behavior stopped the player plays the next resource", async () => {
    const r = rig({ behaviors: { noSubscriber: NoSubscriberBehavior.Stop } });
    const room = await addRoom(r);
    await start(r);
    await f.tick(10);
    const next = resourceOf(25);
    r.player.once('idle', () => {
      room.connection.resume();
      r.player.play(next);
    });
    room.connection.pause();
    await f.tick(3);
    assert.equal(r.player.state.resource, next, 'the handler started the next resource');
    assert.notEqual(r.player.state.status, AudioPlayerStatus.Idle);
    await f.tickUntil(() => next.ended, 200);
    assert.ok(next.playbackDuration >= 400, `the next resource played (${next.playbackDuration} ms)`);
  });

  it('a resource that ended before play() goes buffering -> idle', async () => {
    const r = rig();
    await addRoom(r);
    const resource = resourceOf(0);
    await f.settle();
    await f.settle();
    r.player.play(resource);
    await f.tickUntil(() => r.player.state.status === AudioPlayerStatus.Idle, 50);
    assert.deepEqual(r.log, ['idle>buffering', 'buffering>idle']);
  });

  it("a resource that is already buffered goes straight to autopaused without rooms ('pause')", async () => {
    const r = rig();
    const resource = resourceOf(20, { end: false });
    await f.settle();
    await f.settle();
    r.player.play(resource);
    assert.equal(r.player.state.status, AudioPlayerStatus.AutoPaused, 'synchronously, not after the first event');
    assert.deepEqual(r.log, ['idle>playing', 'playing>autopaused']);
  });

  it("a resource that is already buffered goes straight to idle without rooms ('stop')", async () => {
    const r = rig({ behaviors: { noSubscriber: NoSubscriberBehavior.Stop } });
    const resource = resourceOf(20, { end: false });
    await f.settle();
    await f.settle();
    r.player.play(resource);
    assert.equal(r.player.state.status, AudioPlayerStatus.Idle);
    assert.equal(resource.ended, true);
  });

  it('a paused player stays paused when its rooms leave; unpause() then autopauses', async () => {
    const r = rig();
    const room = await addRoom(r);
    await start(r);
    await f.tick(10);
    assert.equal(r.player.pause(), true);
    room.subscription.unsubscribe();
    await f.tick(5);
    assert.equal(r.player.state.status, AudioPlayerStatus.Paused, 'feed events do not touch a manual pause');
    assert.equal(r.player.unpause(), true);
    assert.equal(r.player.state.status, AudioPlayerStatus.AutoPaused, 'no room can receive');
    const again = await addRoom(r);
    await f.tick(10);
    assert.equal(r.player.state.status, AudioPlayerStatus.Playing);
    assert.ok(again.voiced().length > 0);
  });
});

describe('createAudioResource', () => {
  it('rejects inlineVolume with a hint to use ffmpeg and an unknown inputType', () => {
    assert.throws(() => createAudioResource(f.opusStream(1), { inputType: StreamType.Opus, inlineVolume: true }), {
      name: 'TypeError',
      message: /-af volume/,
    });
    assert.throws(() => createAudioResource(f.opusStream(1), { inputType: 'mp3' }), TypeError);
  });

  it('exposes the discord.js fields; volume and encoder are always undefined', () => {
    const stream = f.opusStream(5);
    const resource = createAudioResource(stream, { inputType: 'opus', metadata: { id: 7 } });
    assert.deepEqual(resource.metadata, { id: 7 });
    assert.equal(resource.silencePaddingFrames, 5);
    assert.equal(resource.volume, undefined);
    assert.equal(resource.encoder, undefined);
    assert.equal(resource.audioPlayer, undefined);
    assert.equal(resource.playbackDuration, 0);
    assert.equal(resource.readable, true);
    assert.equal(resource.playStream, stream, 'an opus input is its own play stream');
    assert.equal(createAudioResource(f.opusStream(1), { inputType: 'opus' }).metadata, null);
    assert.equal(createAudioResource(f.opusStream(1), { inputType: 'opus', silencePaddingFrames: 0 }).silencePaddingFrames, 0);
  });

  it('plays an ogg/opus path without ffmpeg and ends after the file', async () => {
    const r = rig();
    const room = await addRoom(r);
    const resource = createAudioResource(FIXTURE, { inputType: StreamType.OggOpus });
    r.player.play(resource);
    await f.waitFor(() => resource.started);
    await f.tickUntil(() => r.player.state.status === AudioPlayerStatus.Idle, 300);
    assert.ok(room.voiced().length >= 100);
    assert.equal(r.player.state.status, AudioPlayerStatus.Idle);
    assert.equal(resource.ended, true);
  });

  it('infers opus for a prism demuxer stream', () => {
    const prism = require('prism-media');
    const demuxer = new prism.opus.OggDemuxer();
    const resource = createAudioResource(demuxer);
    assert.equal(resource.playStream, demuxer);
    resource._destroy();
  });

  it('an ogg/opus string path is demuxed without ffmpeg', async () => {
    const prism = require('prism-media');
    const ogg = createAudioResource(FIXTURE, { inputType: StreamType.OggOpus });
    assert.ok(ogg.playStream instanceof prism.opus.OggDemuxer);
    ogg._destroy();
    await f.sleep(50);
  });

  it('a string path is read by ffmpeg whatever the inputType says, except ogg/opus and webm/opus', { skip: !hasFfmpeg && 'ffmpeg is not installed' }, async () => {
    const { createSource } = require('../src/client/voice/media/OpusPlayback');
    assert.equal(typeof createSource, 'undefined', 'the chain builder is private');
    const wrong = createAudioResource('/nonexistent/a.mp3', { inputType: 'opus' });
    const raw = createAudioResource('/nonexistent/a.raw', { inputType: StreamType.Raw });
    const prism = require('prism-media');
    assert.ok(wrong.playStream instanceof prism.opus.OggDemuxer, "'opus' with a string falls back to ffmpeg -> ogg");
    assert.ok(raw.playStream instanceof prism.opus.OggDemuxer, "'raw' with a string falls back to ffmpeg like in discord.js");
    for (const resource of [wrong, raw]) resource._destroy();
    await f.sleep(50);
  });
});

const pcm = seconds => {
  const samples = Math.round(48000 * seconds);
  const buffer = Buffer.alloc(samples * 4);
  for (let i = 0; i < samples; i++) {
    const value = Math.round(8000 * Math.sin((2 * Math.PI * 440 * i) / 48000));
    buffer.writeInt16LE(value, i * 4);
    buffer.writeInt16LE(value, i * 4 + 2);
  }
  return buffer;
};

describe('createAudioResource with ffmpeg', { skip: !hasFfmpeg && 'ffmpeg is not installed' }, () => {
  async function playToEnd(resource) {
    const r = rig();
    const room = await addRoom(r);
    r.player.play(resource);
    await f.waitFor(() => resource.started);
    await f.tickUntil(() => r.player.state.status === AudioPlayerStatus.Idle, 300);
    await f.tick(10);
    return { r, room };
  }

  it('StreamType.Raw: one second of s16le PCM goes through ffmpeg into about one second of Opus frames', async () => {
    const resource = createAudioResource(Readable.from([pcm(1)]), { inputType: StreamType.Raw });
    const { r, room } = await playToEnd(resource);
    const frames = room.voiced().length;
    assert.ok(frames >= 49 && frames <= 52, `frames ${frames}`);
    assert.equal(r.player.state.status, AudioPlayerStatus.Idle);
  });

  it('a prism VolumeTransformer is raw by its class and goes through the same path', async () => {
    const prism = require('prism-media');
    const volume = new prism.VolumeTransformer({ type: 's16le', volume: 0.5 });
    volume.end(pcm(1));
    const { room } = await playToEnd(createAudioResource(volume));
    const frames = room.voiced().length;
    assert.ok(frames >= 49 && frames <= 52, `frames ${frames}`);
  });

  it('an ffmpeg that cannot read the input is an error with the real reason, not a silent end', async () => {
    const r = rig();
    await addRoom(r);
    const errors = [];
    r.player.on('error', error => errors.push(error));
    const resource = createAudioResource('/nonexistent/lolka-missing.mp3', { metadata: 'm' });
    r.player.play(resource);
    await f.waitFor(() => errors.length > 0 || r.player.state.status === AudioPlayerStatus.Idle, 5000);
    await f.tick(5);
    assert.equal(errors.length, 1);
    assert.match(errors[0].message, /ffmpeg exited with code/);
    assert.equal(errors[0].resource, resource);
    assert.equal(r.player.state.status, AudioPlayerStatus.Idle);
  });

  it('an ffmpeg killed in the middle of a track makes the player emit error once, then idle; the subscription stays', async () => {
    const r = rig();
    await addRoom(r);
    const errors = [];
    r.player.on('error', error => errors.push(error));
    const endless = new Readable({
      read() {
        this.push(pcm(0.2));
      },
    });
    const resource = createAudioResource(endless, { inputType: StreamType.Raw });
    r.player.play(resource);
    await f.waitFor(() => resource.started);
    await f.tick(10);
    assert.equal(r.player.state.status, AudioPlayerStatus.Playing);
    resource._playback.stream.destroy(new Error('ffmpeg pipe broke'));
    await f.tickUntil(() => r.player.state.status === AudioPlayerStatus.Idle, 400);
    assert.equal(errors.length, 1);
    assert.match(errors[0].message, /ffmpeg pipe broke/);
    assert.equal(r.player.subscribers.length, 1);
    endless.destroy();
  });
});
