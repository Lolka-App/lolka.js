'use strict';

const assert = require('node:assert/strict');
const path = require('node:path');
const { execFileSync } = require('node:child_process');
const { Readable } = require('node:stream');
const { describe, it } = require('node:test');
const { createAudioPlayer, AudioPlayerStatus, NoSubscriberBehavior } = require('../src/client/voice/AudioPlayer');
const { createAudioResource, StreamType } = require('../src/client/voice/AudioResource');
const { OpusPlayback } = require('../src/client/voice/media/OpusPlayback');
const { Pacer } = require('../src/client/voice/media/Pacer');
const { Sender } = require('../src/client/voice/media/Sender');
const { createClock, createSink, run, sleep } = require('./helpers');

const FIXTURE = path.join(__dirname, 'fixtures', 'tone-2s.opus');
const hasFfmpeg = (() => {
  try {
    execFileSync('ffmpeg', ['-version'], { stdio: 'ignore' });
    return true;
  } catch {
    return false;
  }
})();
const TAIL = Buffer.from([0xf8, 0xff, 0xfe]);

const payloadOf = n => Buffer.concat([Buffer.from([0xf8]), Buffer.alloc(30, n & 0xff)]);

// Объектный поток Opus-пакетов со счётчиком выданных пакетов; после `count` кадров завершается
// (`end: true`) или молчит (`end: false`).
function source(count, { silent = () => false, end = true } = {}) {
  let i = 0;
  const stream = new Readable({
    objectMode: true,
    read() {
      if (i >= count) {
        if (end) this.push(null);
        return;
      }
      const n = i++;
      stream.pushed = i;
      this.push(silent(n) ? TAIL : payloadOf(n));
    },
  });
  stream.pushed = 0;
  return stream;
}

const resourceOf = (count, options, resourceOptions) =>
  createAudioResource(source(count, options), { inputType: StreamType.Opus, ...resourceOptions });

function rig(options = {}) {
  const clock = createClock();
  const pacer = new Pacer(clock);
  const player = createAudioPlayer({ ...options, pacer, now: clock.now });
  const log = [];
  player.on('stateChange', (oldState, newState) => log.push(`${oldState.status}>${newState.status}`));
  player.on('error', error => log.push(`error:${error.message}`));
  return { clock, pacer, player, log };
}

// Соединение-заглушка: у него есть отправитель с настоящим Sender и подписка через player._subscribe.
function addRoom({ clock, pacer, player }) {
  const sender = new Sender({ pacer, now: clock.now });
  const sink = createSink();
  const connection = {
    _sender: sender,
    _subscription: null,
    _onSubscriptionRemoved(subscription) {
      if (this._subscription !== subscription) return;
      this._subscription = null;
      sender.detachTap();
    },
  };
  const subscription = player._subscribe(connection);
  connection._subscription = subscription;
  sender.attachTap(subscription.tap);
  sender.setSink(sink);
  return { sender, sink, connection, subscription };
}

const voiced = sink => sink.sent.filter(p => !p.silent);
const idx = packet => packet.payload[1];
const settle = () => sleep(30);

async function start(r, count = 300, options) {
  const resource = resourceOf(count, options);
  r.player.play(resource);
  await settle();
  return resource;
}

describe('AudioPlayer broadcast to several rooms', () => {
  it('reads the source once and sends the same payload object to every room with a 960-sample step', async () => {
    const r = rig();
    const rooms = [addRoom(r), addRoom(r), addRoom(r)];
    const stream = source(200);
    r.player.play(createAudioResource(stream, { inputType: 'opus' }));
    await settle();
    await run(r.clock, 1000);
    const [a, b, c] = rooms.map(room => voiced(room.sink));
    assert.ok(a.length >= 49 && a.length <= 52, `frames ${a.length}`);
    assert.equal(b.length, a.length);
    assert.equal(c.length, a.length);
    for (let i = 0; i < a.length; i++) {
      assert.equal(idx(a[i]), i);
      assert.equal(a[i].payload, b[i].payload, 'same Buffer object');
      assert.equal(a[i].payload, c[i].payload, 'same Buffer object');
    }
    for (const frames of [a, b, c]) {
      assert.equal(frames[0].marker, true);
      for (let i = 1; i < frames.length; i++) assert.equal(frames[i].samples - frames[i - 1].samples, 960);
    }
    const stats = r.player.stats();
    assert.equal(stats.framesPublished, a.length);
    assert.equal(stats.subscribers, 3);
    assert.equal(stats.activeSubscribers, 3);
    assert.ok(stream.pushed <= a.length + 70, `the source was read once per frame (${stream.pushed} read, ${a.length} sent)`);
  });

  it('a late room gets the current place, not the beginning, and its timestamps never go back', async () => {
    const r = rig();
    const early = addRoom(r);
    await start(r);
    await run(r.clock, 1000);
    const late = addRoom(r);
    await run(r.clock, 500);
    const first = voiced(late.sink)[0];
    assert.ok(idx(first) >= 50, `first frame ${idx(first)}`);
    assert.equal(first.marker, true);
    const lateFrames = voiced(late.sink);
    for (let i = 1; i < lateFrames.length; i++) assert.equal(lateFrames[i].samples - lateFrames[i - 1].samples, 960);
    assert.equal(idx(lateFrames[0]), idx(voiced(early.sink)[idx(lateFrames[0])]), 'the same frame the early room got');
  });

  it('unsubscribing one room sends it at most 5 silent packets; the others play on without gaps', async () => {
    const r = rig();
    const leaving = addRoom(r);
    const staying = addRoom(r);
    const events = [];
    r.player.on('unsubscribe', subscription => events.push(subscription));
    await start(r);
    await run(r.clock, 500);
    leaving.subscription.unsubscribe();
    assert.equal(events.length, 1, 'unsubscribe is synchronous');
    assert.equal(r.player.subscribers.length, 1);
    const atLeave = leaving.sink.sent.length;
    await run(r.clock, 1000);
    const tail = leaving.sink.sent.slice(atLeave);
    assert.equal(tail.length, 5);
    assert.ok(tail.every(p => p.silent && p.payload.equals(TAIL)));
    const stayed = voiced(staying.sink);
    for (let i = 0; i < stayed.length; i++) assert.equal(idx(stayed[i]), i, 'no gaps');
    assert.ok(stayed.length >= 70);
    assert.equal(r.player.state.status, AudioPlayerStatus.Playing);
  });

  it('pausing the player silences every room after a tail; unpause continues with the next packet and a timestamp gap', async () => {
    const r = rig();
    const rooms = [addRoom(r), addRoom(r)];
    await start(r);
    await run(r.clock, 400);
    const before = rooms.map(room => room.sink.sent.length);
    assert.equal(r.player.pause(), true);
    assert.equal(r.player.state.status, AudioPlayerStatus.Paused);
    await run(r.clock, 1000);
    rooms.forEach((room, i) => {
      const tail = room.sink.sent.slice(before[i]);
      assert.equal(tail.length, 5);
      assert.ok(tail.every(p => p.silent));
    });
    assert.equal(r.pacer.size, 0);
    assert.equal(r.pacer.producerCount, 0, 'a paused player frees the pacer');
    assert.equal(r.player.unpause(), true);
    await run(r.clock, 200);
    rooms.forEach((room, i) => {
      const after = room.sink.sent.slice(before[i] + 5);
      assert.ok(after.length >= 9);
      assert.equal(after[0].marker, true);
      assert.equal(idx(after[0]), idx(room.sink.sent[before[i] - 1]) + 1, 'the next packet of the source');
      const gap = after[0].samples - room.sink.sent[before[i] + 4].samples;
      assert.ok(gap >= 48000 - 7 * 960 && gap <= 48000, `gap ${gap}`);
      assert.equal(room.sender.counters.skipped, 0);
    });
  });

  it('pausing one room leaves the others alone; after resume it plays from the current place', async () => {
    const r = rig();
    const paused = addRoom(r);
    const other = addRoom(r);
    await start(r);
    await run(r.clock, 400);
    const atPause = paused.sink.sent.length;
    assert.equal(paused.sender.pause(), true);
    const otherAtPause = voiced(other.sink).length;
    await run(r.clock, 1000);
    assert.equal(paused.sink.sent.length - atPause, 5, 'only the tail');
    assert.ok(voiced(other.sink).length - otherAtPause >= 49);
    assert.equal(r.player.stats().activeSubscribers, 1);
    assert.equal(paused.sender.resume(), true);
    await run(r.clock, 200);
    const after = paused.sink.sent.slice(atPause + 5);
    const lastBefore = idx(paused.sink.sent[atPause - 1]);
    assert.ok(idx(after[0]) - lastBefore >= 40, `skipped ahead ${idx(after[0]) - lastBefore}`);
    const gap = after[0].samples - paused.sink.sent[atPause + 4].samples;
    assert.ok(gap >= 48000 - 7 * 960, `timestamp jumped, gap ${gap}`);
    assert.equal(paused.sender.counters.skipped, 0, 'resume seeks to the head, nothing is counted as lag');
  });

  it('end of source: idle, a tail in every room, the subscriptions stay and the next resource plays in all rooms', async () => {
    const r = rig();
    const rooms = [addRoom(r), addRoom(r)];
    await start(r, 30);
    await run(r.clock, 1500);
    assert.deepEqual(r.log, ['idle>buffering', 'buffering>playing', 'playing>idle']);
    for (const room of rooms) {
      assert.equal(voiced(room.sink).length, 30);
      assert.equal(room.sink.sent.filter(p => p.silent).length, 5);
    }
    assert.equal(r.player.subscribers.length, 2);
    assert.equal(r.pacer.size + r.pacer.producerCount, 0);
    r.player.play(resourceOf(30));
    await settle();
    await run(r.clock, 1500);
    for (const room of rooms) assert.equal(voiced(room.sink).length, 60);
  });

  it('a source error: error with the resource, then idle, tails, subscriptions stay', async () => {
    const r = rig();
    const room = addRoom(r);
    const stream = source(300);
    const resource = createAudioResource(stream, { inputType: 'opus', metadata: { title: 'x' } });
    const errors = [];
    r.player.on('error', error => errors.push(error));
    r.player.play(resource);
    await settle();
    await run(r.clock, 300);
    stream.emit('error', new Error('boom'));
    await run(r.clock, 400);
    assert.equal(errors.length, 1);
    assert.equal(errors[0].resource, resource);
    assert.deepEqual(errors[0].resource.metadata, { title: 'x' });
    assert.equal(errors[0].message, 'boom');
    assert.equal(r.player.state.status, AudioPlayerStatus.Idle);
    assert.deepEqual(r.log.filter(e => e.startsWith('error')), ['error:boom']);
    assert.equal(r.player.subscribers.length, 1);
    assert.equal(room.sink.sent.slice(-5).every(p => p.silent), true);
    assert.equal(r.pacer.size, 0);
  });

  it('a slow room falls behind, skips to the current place and never takes more than 3 frames per wake-up; the others keep 50 pkt/s', async () => {
    const r = rig();
    const fast = [addRoom(r), addRoom(r)];
    const slow = addRoom(r);
    const original = slow.sender.onTick.bind(slow.sender);
    let held = 0;
    let hold = false;
    const wakes = [];
    slow.sender.onTick = (ticks, late) => {
      if (hold) {
        held += ticks;
        return;
      }
      const before = slow.sink.sent.length;
      original(ticks + held, late);
      if (held > 0) wakes.push(slow.sink.sent.length - before);
      held = 0;
    };
    await start(r, 400);
    await run(r.clock, 200);
    hold = true;
    await run(r.clock, 300);
    hold = false;
    const fastAt = voiced(fast[0].sink).length;
    await run(r.clock, 1000);
    for (const room of fast) {
      const n = voiced(room.sink).length - fastAt;
      assert.ok(n >= 49 && n <= 51, `fast room got ${n}`);
    }
    assert.ok(slow.sender.counters.skipped > 0, 'the slow room skipped frames');
    assert.ok(wakes[0] <= 3, `first wake-up sent ${wakes[0]}`);
    assert.equal(r.player.stats().underruns, 0);
    const lastFast = idx(voiced(fast[0].sink).at(-1));
    const lastSlow = idx(voiced(slow.sink).at(-1));
    assert.ok(Math.abs(lastFast - lastSlow) <= 3, 'it caught up with the current place');
  });

  it('a room whose transport is not open does not hold the others back and joins at the current place when it opens', async () => {
    const r = rig();
    const open = addRoom(r);
    const closed = addRoom(r);
    closed.sink.ready = false;
    await start(r);
    await run(r.clock, 500);
    assert.equal(closed.sink.sent.length, 0);
    assert.equal(r.player.stats().activeSubscribers, 1);
    assert.ok(voiced(open.sink).length >= 24);
    closed.sink.ready = true;
    await run(r.clock, 200);
    assert.ok(idx(voiced(closed.sink)[0]) >= 25, `joined at ${idx(voiced(closed.sink)[0])}`);
    assert.equal(closed.sender.counters.skipped, 0);
  });

  it('keeps the RTP clock of a room monotonic over a hole in the source and marks the talkspurt start', async () => {
    const r = rig({ behaviors: { maxMissedFrames: 100 } });
    const room = addRoom(r);
    let release;
    const stream = new Readable({
      objectMode: true,
      read() {
        if (this.n === undefined) this.n = 0;
        if (this.n < 20) return this.push(payloadOf(this.n++));
        if (this.n === 20) {
          this.n++;
          release = () => {
            for (let i = 20; i < 60; i++) this.push(payloadOf(i));
            this.push(null);
          };
        }
      },
    });
    r.player.play(createAudioResource(stream, { inputType: 'opus' }));
    await settle();
    await run(r.clock, 800);
    assert.ok(r.player.stats().underruns > 0);
    release();
    await settle();
    await run(r.clock, 1500);
    const frames = voiced(room.sink);
    for (let i = 1; i < frames.length; i++) assert.ok(frames[i].samples > frames[i - 1].samples);
    const jump = frames.findIndex((p, i) => i > 0 && p.samples - frames[i - 1].samples > 960);
    assert.ok(jump > 0, 'a timestamp gap where the source had a hole');
    assert.equal(frames[jump].marker, true);
    assert.equal(frames.length, 60);
  });

  it('each room skips silence and keeps its own tail from the shared silent flag', async () => {
    const r = rig();
    const a = addRoom(r);
    const b = addRoom(r);
    await start(r, 60, { silent: n => n >= 10 && n < 40 });
    await run(r.clock, 2000);
    for (const room of [a, b]) {
      const silent = room.sink.sent.filter(p => p.silent).length;
      assert.equal(silent, 5 + 5, 'one tail after the first voiced run, another at the end');
      assert.equal(room.sender.counters.silentSkipped, 25 + 0);
    }
  });
});

describe('AudioPlayer noSubscriber and maxMissedFrames', () => {
  it("'pause' (default): without active rooms the player sits in autopaused and does not read ahead; a room wakes it", async () => {
    const r = rig();
    const stream = source(1000);
    r.player.play(createAudioResource(stream, { inputType: 'opus' }));
    await settle();
    await run(r.clock, 500);
    assert.equal(r.player.state.status, AudioPlayerStatus.AutoPaused);
    assert.equal(r.player.stats().framesPublished, 0);
    assert.ok(stream.pushed <= 70, `read ahead ${stream.pushed}`);
    const room = addRoom(r);
    await run(r.clock, 500);
    assert.equal(r.player.state.status, AudioPlayerStatus.Playing);
    assert.ok(voiced(room.sink).length >= 24);
    assert.equal(idx(voiced(room.sink)[0]), 0, 'the file did not move on while nobody listened');
  });

  it("'pause': when every room is paused the player autopauses and resumes with the first resumed room", async () => {
    const r = rig();
    const a = addRoom(r);
    const b = addRoom(r);
    await start(r);
    await run(r.clock, 300);
    a.sender.pause();
    b.sender.pause();
    await run(r.clock, 200);
    assert.equal(r.player.state.status, AudioPlayerStatus.AutoPaused);
    const published = r.player.stats().framesPublished;
    await run(r.clock, 500);
    assert.equal(r.player.stats().framesPublished, published);
    b.sender.resume();
    await run(r.clock, 100);
    assert.equal(r.player.state.status, AudioPlayerStatus.Playing);
    assert.ok(r.player.stats().framesPublished > published);
    assert.ok(voiced(b.sink).length > 0);
  });

  it("'play': the clock runs without rooms, a joining room hears the live position", async () => {
    const r = rig({ behaviors: { noSubscriber: NoSubscriberBehavior.Play } });
    await start(r);
    await run(r.clock, 1000);
    assert.equal(r.player.state.status, AudioPlayerStatus.Playing);
    assert.ok(r.player.stats().framesPublished >= 49);
    const room = addRoom(r);
    await run(r.clock, 200);
    assert.ok(idx(voiced(room.sink)[0]) >= 49, `heard ${idx(voiced(room.sink)[0])}`);
  });

  it("'stop': a tick without playable rooms stops the player", async () => {
    const r = rig({ behaviors: { noSubscriber: NoSubscriberBehavior.Stop } });
    await start(r);
    await run(r.clock, 60);
    assert.equal(r.player.state.status, AudioPlayerStatus.Idle);
    assert.deepEqual(r.log, ['idle>buffering', 'buffering>playing', 'playing>idle']);
    assert.equal(r.pacer.producerCount, 0);
  });

  it('maxMissedFrames: a stalled source stops the player after that many missed frames (default 5)', async () => {
    const r = rig();
    addRoom(r);
    r.player.play(resourceOf(10, { end: false }));
    await settle();
    await run(r.clock, 1000);
    assert.equal(r.player.state.status, AudioPlayerStatus.Idle);
    assert.equal(r.player.stats().underruns, 5);
  });

  it('maxMissedFrames is configurable and a recovered source resets the counter', async () => {
    const r = rig({ behaviors: { maxMissedFrames: 250 } });
    addRoom(r);
    r.player.play(resourceOf(10, { end: false }));
    await settle();
    await run(r.clock, 1000);
    assert.equal(r.player.state.status, AudioPlayerStatus.Playing);
    assert.ok(r.player.stats().underruns >= 40);
    assert.ok(r.player.state.missedFrames >= 40);
    r.player.stop();
  });
});

describe('AudioPlayer parity with @discordjs/voice', () => {
  it('goes idle -> buffering -> playing -> idle and emits stateChange plus an event per status', async () => {
    const r = rig();
    addRoom(r);
    const events = [];
    for (const status of Object.values(AudioPlayerStatus)) {
      r.player.on(status, (oldState, newState) => events.push([status, oldState.status, newState.status]));
    }
    const resource = resourceOf(25);
    r.player.play(resource);
    assert.equal(r.player.state.status, AudioPlayerStatus.Buffering);
    assert.equal(r.player.state.resource, resource);
    assert.equal(resource.audioPlayer, r.player);
    await settle();
    assert.equal(r.player.state.status, AudioPlayerStatus.Playing);
    assert.equal(r.player.state.missedFrames, 0);
    await run(r.clock, 1000);
    assert.deepEqual(r.log, ['idle>buffering', 'buffering>playing', 'playing>idle']);
    assert.deepEqual(events, [
      ['buffering', 'idle', 'buffering'],
      ['playing', 'buffering', 'playing'],
      ['idle', 'playing', 'idle'],
    ]);
    assert.equal(resource.audioPlayer, undefined);
    assert.equal(resource.ended, true);
  });

  it('subscribe is emitted asynchronously, unsubscribe synchronously', async () => {
    const r = rig();
    const events = [];
    r.player.on('subscribe', () => events.push('subscribe'));
    r.player.on('unsubscribe', () => events.push('unsubscribe'));
    const room = addRoom(r);
    assert.deepEqual(events, []);
    await new Promise(resolve => setImmediate(resolve));
    assert.deepEqual(events, ['subscribe']);
    room.subscription.unsubscribe();
    assert.deepEqual(events, ['subscribe', 'unsubscribe']);
    room.subscription.unsubscribe();
    assert.deepEqual(events, ['subscribe', 'unsubscribe'], 'a second unsubscribe is a no-op');
  });

  it('subscribing the same connection twice returns the same subscription', () => {
    const r = rig();
    const room = addRoom(r);
    assert.equal(r.player._subscribe(room.connection), room.subscription);
    assert.equal(r.player.subscribers.length, 1);
    assert.deepEqual(r.player.playable, [room.connection]);
  });

  it('throws for a resource that has ended and for a resource played by another player', async () => {
    const r = rig();
    const other = rig();
    addRoom(r);
    const resource = resourceOf(10);
    r.player.play(resource);
    assert.throws(() => other.player.play(resource), { message: 'Resource is already being played by another audio player.' });
    assert.doesNotThrow(() => r.player.play(resource), 'the same player: no-op');
    await settle();
    await run(r.clock, 700);
    assert.equal(r.player.state.status, AudioPlayerStatus.Idle);
    assert.throws(() => r.player.play(resource), { message: 'Cannot play a resource that has already ended.' });
  });

  it('replacing the playing resource does not pass through idle and destroys the old resource', async () => {
    const r = rig();
    addRoom(r);
    const first = await start(r);
    await run(r.clock, 200);
    const second = resourceOf(100);
    r.player.play(second);
    await settle();
    await run(r.clock, 200);
    assert.ok(!r.log.some(entry => entry.endsWith('>idle')), r.log.join(','));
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
    await run(r.clock, 100);
    assert.equal(r.player.state.status, AudioPlayerStatus.AutoPaused);
    assert.equal(r.player.pause(), false);
    assert.equal(r.player.unpause(), false);
    addRoom(r);
    await run(r.clock, 100);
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
    await settle();
    assert.equal(r.player.checkPlayable(), true);
    resource._destroy();
    assert.equal(r.player.checkPlayable(), false);
    assert.equal(r.player.state.status, AudioPlayerStatus.Idle);
  });

  it('counts playbackDuration on the resource and the state, 20 ms per published frame', async () => {
    const r = rig({ behaviors: { noSubscriber: NoSubscriberBehavior.Play } });
    const resource = await start(r);
    await run(r.clock, 500);
    assert.ok(resource.playbackDuration >= 480 && resource.playbackDuration <= 520, `${resource.playbackDuration}`);
    assert.equal(r.player.state.playbackDuration, resource.playbackDuration);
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
});

describe('createAudioResource', () => {
  it('rejects inlineVolume with a hint to use ffmpeg and an unknown inputType', () => {
    assert.throws(() => createAudioResource(source(1), { inputType: StreamType.Opus, inlineVolume: true }), {
      name: 'TypeError',
      message: /-af volume/,
    });
    assert.throws(() => createAudioResource(source(1), { inputType: 'mp3' }), TypeError);
  });

  it('exposes the discord.js fields; volume and encoder are always undefined', () => {
    const stream = source(5);
    const resource = createAudioResource(stream, { inputType: 'opus', metadata: { id: 7 } });
    assert.deepEqual(resource.metadata, { id: 7 });
    assert.equal(resource.silencePaddingFrames, 5);
    assert.equal(resource.volume, undefined);
    assert.equal(resource.encoder, undefined);
    assert.equal(resource.audioPlayer, undefined);
    assert.equal(resource.playbackDuration, 0);
    assert.equal(resource.started, false);
    assert.equal(resource.ended, false);
    assert.equal(resource.readable, true);
    assert.equal(resource.playStream, stream, 'an opus input is its own play stream');
    assert.equal(createAudioResource(source(1), { inputType: 'opus' }).metadata, null);
    assert.equal(createAudioResource(source(1), { inputType: 'opus', silencePaddingFrames: 0 }).silencePaddingFrames, 0);
  });

  it('plays an ogg/opus path without ffmpeg and ends after the file', async () => {
    const r = rig();
    const room = addRoom(r);
    const resource = createAudioResource(FIXTURE, { inputType: StreamType.OggOpus });
    r.player.play(resource);
    await settle();
    await run(r.clock, 2600);
    assert.ok(voiced(room.sink).length >= 100);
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

  it('a string path is read by ffmpeg whatever the inputType says, except ogg/opus and webm/opus', async () => {
    const wrong = createAudioResource('/nonexistent/a.mp3', { inputType: 'opus' });
    assert.ok(wrong._playback._source.child, "'opus' with a string falls back to ffmpeg");
    const raw = createAudioResource('/nonexistent/a.raw', { inputType: StreamType.Raw });
    assert.ok(raw._playback._source.child, "'raw' with a string falls back to ffmpeg like in discord.js");
    const ogg = createAudioResource(FIXTURE, { inputType: StreamType.OggOpus });
    assert.equal(ogg._playback._source.child, null, 'ogg/opus is read without ffmpeg');
    for (const resource of [wrong, raw, ogg]) resource._destroy();
    await sleep(50);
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
    const room = addRoom(r);
    r.player.play(resource);
    await sleep(500);
    await run(r.clock, 2000);
    return { r, room };
  }

  it('StreamType.Raw: one second of s16le PCM goes through ffmpeg into about one second of Opus frames', async () => {
    const resource = createAudioResource(Readable.from([pcm(1)]), { inputType: StreamType.Raw });
    const { r, room } = await playToEnd(resource);
    const frames = voiced(room.sink).length;
    assert.ok(frames >= 49 && frames <= 52, `frames ${frames}`);
    assert.ok(resource.playbackDuration >= 980 && resource.playbackDuration <= 1040, `${resource.playbackDuration} ms`);
    assert.equal(r.player.state.status, AudioPlayerStatus.Idle);
  });

  it('a prism VolumeTransformer is raw by its class and goes through the same path', async () => {
    const prism = require('prism-media');
    const volume = new prism.VolumeTransformer({ type: 's16le', volume: 0.5 });
    volume.end(pcm(1));
    const resource = createAudioResource(volume);
    assert.ok(resource._playback._source.child, 'ffmpeg encodes it');
    const { room } = await playToEnd(resource);
    const frames = voiced(room.sink).length;
    assert.ok(frames >= 49 && frames <= 52, `frames ${frames}`);
  });

  it('an ffmpeg that cannot read the input is an error with the real reason, not a silent end', async () => {
    const r = rig();
    addRoom(r);
    const errors = [];
    r.player.on('error', error => errors.push(error));
    const resource = createAudioResource('/nonexistent/lolka-missing.mp3', { metadata: 'm' });
    r.player.play(resource);
    await sleep(800);
    await run(r.clock, 100);
    assert.equal(errors.length, 1);
    assert.match(errors[0].message, /ffmpeg exited with code/);
    assert.equal(errors[0].resource, resource);
    assert.equal(r.player.state.status, AudioPlayerStatus.Idle);
  });

  it('an ffmpeg killed in the middle of a track makes the player emit error once, then idle; the subscription stays', async () => {
    const r = rig();
    const room = addRoom(r);
    const errors = [];
    r.player.on('error', error => errors.push(error));
    const endless = new Readable({ read() { this.push(pcm(0.2)); } });
    const resource = createAudioResource(endless, { inputType: StreamType.Raw });
    r.player.play(resource);
    await sleep(500);
    await run(r.clock, 200);
    assert.equal(r.player.state.status, AudioPlayerStatus.Playing);
    resource._playback._source.child.kill('SIGKILL');
    await sleep(300);
    await run(r.clock, 400);
    assert.equal(errors.length, 1);
    assert.match(errors[0].message, /EPIPE|ffmpeg was killed by signal SIGKILL/, 'a real reason, not an empty end');
    assert.equal(r.player.state.status, AudioPlayerStatus.Idle);
    assert.equal(r.player.subscribers.length, 1);
    assert.equal(room.sink.sent.slice(-5).every(p => p.silent), true);
    endless.destroy();
  });
});

const frame5ms = n => Buffer.concat([Buffer.from([0xe8]), Buffer.alloc(30, n & 0xff)]);

function stream5ms(count) {
  let i = 0;
  return new Readable({
    objectMode: true,
    read() {
      this.push(i >= count ? null : frame5ms(i++));
    },
  });
}

describe('AudioPlayer robustness', () => {
  it('5 ms frames: the player and the rooms keep the real time, no resyncs (2000 ms of audio in 2000 ms)', async () => {
    const r = rig();
    const room = addRoom(r);
    const resource = createAudioResource(stream5ms(800), { inputType: 'opus' });
    r.player.play(resource);
    await settle();
    await run(r.clock, 2000);
    assert.ok(resource.playbackDuration >= 1960 && resource.playbackDuration <= 2040, `${resource.playbackDuration} ms`);
    assert.equal(r.player.stats().resyncs, 0);
    assert.equal(room.sender.counters.resyncs, 0);
    assert.equal(r.player.stats().underruns, 0);
    assert.ok(voiced(room.sink).length >= 390);
  });

  it('5 ms frames and one 60 ms delay of the loop: nothing is skipped and no frame is lost', async () => {
    const r = rig();
    const room = addRoom(r);
    r.player.play(createAudioResource(stream5ms(800), { inputType: 'opus' }));
    await settle();
    await run(r.clock, 500);
    r.clock.stall(60);
    await run(r.clock, 500);
    assert.equal(room.sender.counters.skipped, 0);
    const frames = voiced(room.sink);
    for (let i = 1; i < frames.length; i++) assert.equal(idx(frames[i]), (idx(frames[i - 1]) + 1) & 0xff, 'no frame lost');
    assert.ok(frames.length >= 190);
  });

  it('a stop() or pause() in a playing handler after an autopause does not break the tick', async () => {
    for (const action of ['stop', 'pause']) {
      const r = rig();
      await start(r);
      await run(r.clock, 100);
      assert.equal(r.player.state.status, AudioPlayerStatus.AutoPaused);
      r.player.on(AudioPlayerStatus.Playing, () => r.player[action]());
      const errors = [];
      process.once('uncaughtException', error => errors.push(error));
      const room = addRoom(r);
      await run(r.clock, 300);
      process.removeAllListeners('uncaughtException');
      assert.deepEqual(errors, []);
      assert.equal(r.player.state.status, action === 'stop' ? AudioPlayerStatus.Idle : AudioPlayerStatus.Paused);
      assert.ok(room.sink.sent.length < 20);
      r.player.stop();
    }
  });

  it('state events from a tick are emitted after the tick, so a slow handler does not delay the rooms', async () => {
    const r = rig();
    const order = [];
    const room = addRoom(r);
    const send = room.sink.send;
    room.sink.send = (...args) => (order.push('send'), send(...args));
    r.player.on(AudioPlayerStatus.Idle, () => order.push('idle'));
    await start(r, 15);
    await run(r.clock, 600);
    assert.equal(r.player.state.status, AudioPlayerStatus.Idle);
    const lastSend = order.lastIndexOf('send');
    assert.ok(order.indexOf('idle') > order.indexOf('send'));
    assert.equal(order.filter(entry => entry === 'idle').length, 1);
    assert.ok(lastSend >= 0);
  });

  it('events from a tick are delivered in the same pacer callback: after clock.advance() the idle handler has run and play(next) is not replaced', async () => {
    const r = rig();
    addRoom(r);
    let idleCount = 0;
    const next = resourceOf(100);
    r.player.on(AudioPlayerStatus.Idle, () => idleCount++);
    await start(r, 10);
    for (let i = 0; i < 30; i++) {
      r.clock.advance(20);
      if (r.player.state.status === AudioPlayerStatus.Idle) assert.equal(idleCount, 1, 'the handler already ran');
    }
    assert.equal(r.player.state.status, AudioPlayerStatus.Idle);
    assert.equal(idleCount, 1);
    r.player.play(next);
    await settle();
    await run(r.clock, 200);
    assert.equal(r.player.state.resource, next, 'a stale idle handler did not replace the track');
    assert.equal(idleCount, 1);
    r.player.stop();
  });

  it('a handler that stops the player on the autopause exit still lets the tick packets reach the rooms', async () => {
    const r = rig();
    await start(r);
    await run(r.clock, 100);
    assert.equal(r.player.state.status, AudioPlayerStatus.AutoPaused);
    r.player.on(AudioPlayerStatus.Playing, () => r.player.stop());
    const room = addRoom(r);
    r.clock.advance(60);
    assert.ok(room.sink.sent.length >= 1, 'the frame published in the tick was sent before the handler ran');
    assert.equal(r.player.state.status, AudioPlayerStatus.Idle);
  });

  it('after an ffmpeg failure the ready frames are played out, then the error arrives (not a truncated silent end)', async () => {
    const playback = new OpusPlayback(source(20), { inputType: 'opus' });
    playback._source.afterExit = callback => setImmediate(() => callback(new Error('ffmpeg exited with code 1')));
    const errors = [];
    playback.on('error', error => errors.push(error.message));
    await sleep(40);
    assert.deepEqual(errors, [], 'no error while frames are queued');
    assert.equal(playback.ended, false);
    let taken = 0;
    while (playback.take()) taken++;
    assert.equal(taken, 20);
    assert.deepEqual(errors, []);
    await new Promise(resolve => process.nextTick(resolve));
    await sleep(5);
    assert.deepEqual(errors, ['ffmpeg exited with code 1']);
    assert.equal(playback.ended, false);
    assert.equal(playback.finished, true);
  });

  it('a tick error reports AudioPlayerError with the last real resource and idles the player', async () => {
    const r = rig();
    addRoom(r);
    const resource = await start(r);
    const errors = [];
    r.player.on('error', error => errors.push(error));
    resource._read = () => {
      throw new Error('read failed');
    };
    await run(r.clock, 100);
    assert.equal(r.player.state.status, AudioPlayerStatus.Idle);
    assert.equal(errors.length, 1);
    assert.equal(errors[0].message, 'read failed');
    assert.equal(errors[0].resource, resource);
  });

  it('defaults apply for undefined behavior values', () => {
    const player = createAudioPlayer({ behaviors: { noSubscriber: undefined, maxMissedFrames: undefined } });
    assert.equal(player.behaviors.noSubscriber, 'pause');
    assert.equal(player.behaviors.maxMissedFrames, 5);
    assert.equal(createAudioPlayer({ behaviors: { maxMissedFrames: 0 } }).behaviors.maxMissedFrames, 0);
  });

  it('the RTP timestamps of a room never go back when a track is replaced inside a tick', async () => {
    const r = rig({ behaviors: { noSubscriber: NoSubscriberBehavior.Play } });
    const room = addRoom(r);
    const open = () => {
      const stream = new Readable({ objectMode: true, read() {} });
      stream.feed = (from, to) => {
        for (let i = from; i < to; i++) stream.push(payloadOf(i));
      };
      return stream;
    };
    const first = open();
    r.player.play(createAudioResource(first, { inputType: 'opus' }));
    first.feed(0, 30);
    await settle();
    await run(r.clock, 400);
    r.clock.advance(19);
    r.player.stop();
    const second = open();
    r.player.play(createAudioResource(second, { inputType: 'opus' }));
    r.clock.advance(2);
    second.feed(100, 130);
    await settle();
    await run(r.clock, 600);
    // со всеми пакетами, включая хвост тишины между треками
    const frames = room.sink.sent;
    assert.ok(voiced(room.sink).length >= 40);
    assert.ok(frames.some(p => p.silent));
    for (let i = 1; i < frames.length; i++) {
      assert.ok(frames[i].samples >= frames[i - 1].samples + 960, `packet ${i}: ${frames[i].samples - frames[i - 1].samples}`);
    }
  });
});
