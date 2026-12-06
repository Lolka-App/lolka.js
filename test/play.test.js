'use strict';

// connection.play() на настоящем ядре: OpusPlayback -> SourcePump -> SendPlayer -> FakeSink с ручными часами.

const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const path = require('node:path');
const { Readable } = require('node:stream');
const { describe, it, before, after, afterEach } = require('node:test');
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

const parsed = sink => sink.take().map(p => f.core.testing.parseRtp(p));
const idleOf = made => () => made.connection.events.includes('idle');

describe('connection.play', () => {
  it('plays a 2 s Ogg/Opus fixture frame by frame, then a short silent tail, then goes idle', async () => {
    const made = await f.readyConn();
    made.connection.play(FIXTURE, { inputType: 'ogg/opus' });
    assert.deepEqual(made.connection.events, ['ready', 'playing']);
    await f.waitFor(() => made.connection.stats().queuedFrames > 0);
    assert.ok(await f.tickUntil(idleOf(made), 300));
    await f.tick(3);
    const packets = parsed(made.sink);
    const voiced = packets.filter(p => !f.isSilent(p.payload));
    const tail = packets.filter(p => f.isSilent(p.payload));
    assert.ok(voiced.length >= 100, `voiced ${voiced.length}`);
    assert.ok(tail.length >= 1 && tail.length <= 5);
    assert.equal(voiced[0].marker, true);
    assert.deepEqual(made.connection.events, ['ready', 'playing', 'idle']);
    assert.equal(made.connection.stats().playing, false);
  });

  it('backpressure: a long stream is paused and resumed, nothing is lost and the order holds', async () => {
    const made = await f.readyConn();
    made.connection.play(f.opusStream(300), { inputType: 'opus' });
    assert.ok(await f.tickUntil(idleOf(made), 600));
    const voiced = parsed(made.sink).filter(p => !f.isSilent(p.payload));
    assert.equal(voiced.length, 300);
    voiced.forEach((p, i) => assert.equal(p.payload[1], i & 0xff));
    for (let i = 1; i < voiced.length; i++) assert.equal(voiced[i].sequence - voiced[i - 1].sequence, 1);
  });

  it('pause() and resume() stop and continue the packets; stats show the state', async () => {
    const made = await f.readyConn();
    const { connection } = made;
    assert.equal(connection.pause(), true, 'pausing an idle sender reports a change');
    assert.equal(connection.resume(), true);
    connection.play(f.opusStream(200), { inputType: 'opus' });
    await f.tick(20);
    assert.equal(connection.pause(), true);
    assert.equal(connection.paused, true);
    assert.equal(connection.stats().paused, true);
    made.sink.take();
    await f.tick(10);
    const during = parsed(made.sink);
    assert.ok(during.every(p => f.isSilent(p.payload)), 'after the tail only silence');
    assert.equal(connection.resume(), true);
    await f.tick(10);
    const after = parsed(made.sink).filter(p => !f.isSilent(p.payload));
    assert.ok(after.length >= 9);
    assert.equal(connection.resume(), false);
  });

  it('stop() ends the source without idle and the next play() gets monotonic timestamps', async () => {
    const made = await f.readyConn();
    const { connection } = made;
    connection.play(f.opusStream(300), { inputType: 'opus' });
    await f.tick(20);
    const first = parsed(made.sink);
    connection.stop();
    await f.tick(10);
    assert.equal(connection.events.includes('idle'), false);
    connection.play(f.opusStream(40), { inputType: 'opus' });
    assert.ok(await f.tickUntil(idleOf(made), 300));
    const rest = parsed(made.sink);
    const lastTs = first.at(-1).timestamp;
    const next = rest.find(p => !f.isSilent(p.payload) && p.timestamp > lastTs);
    assert.ok(next, 'timestamps keep growing across play()');
    for (let i = 1; i < rest.length; i++) assert.ok(rest[i].timestamp >= rest[i - 1].timestamp);
  });

  it('playing again replaces the source without idle between', async () => {
    const made = await f.readyConn();
    made.connection.play(f.opusStream(300), { inputType: 'opus' });
    await f.tick(10);
    made.connection.play(f.opusStream(30), { inputType: 'opus' });
    assert.ok(await f.tickUntil(idleOf(made), 300));
    assert.equal(made.connection.events.filter(e => e === 'idle').length, 1);
    assert.equal(made.connection.events.filter(e => e === 'playing').length, 2);
  });

  it('an error of a user Readable: the ready frames are played out, then error, then idle', async () => {
    const made = await f.readyConn();
    const errors = [];
    made.connection.on('error', error => errors.push([error, made.connection.events.length]));
    const stream = f.opusStream(60, { end: false });
    made.connection.play(stream, { inputType: 'opus' });
    await f.tick(10);
    stream.emit('error', new Error('boom'));
    assert.ok(await f.tickUntil(idleOf(made), 300));
    assert.equal(errors.length, 1);
    assert.equal(errors[0][0].message, 'boom');
    assert.ok(parsed(made.sink).filter(p => !f.isSilent(p.payload)).length >= 50);
    assert.deepEqual(made.connection.events.slice(-2), ['playing', 'idle']);
  });

  it("a source error with no 'error' listener on the connection is a quiet idle, not an exception", async () => {
    const uncaught = [];
    const onUncaught = error => uncaught.push(error);
    process.on('uncaughtException', onUncaught);
    try {
      const made = await f.readyConn({ errorListener: false });
      assert.equal(made.connection.listenerCount('error'), 0);
      const stream = f.opusStream(30, { end: false });
      made.connection.play(stream, { inputType: 'opus' });
      await f.tick(5);
      stream.emit('error', new Error('boom'));
      assert.ok(await f.tickUntil(idleOf(made), 200));
      await f.tick(3);
      assert.deepEqual(uncaught, []);
      assert.deepEqual(made.connection.events.slice(-2), ['playing', 'idle']);
    } finally {
      process.off('uncaughtException', onUncaught);
    }
  });

  it('an empty source is a quiet idle: no error, no packets', async () => {
    const made = await f.readyConn();
    made.connection.play(f.opusStream(0), { inputType: 'opus' });
    assert.ok(await f.tickUntil(idleOf(made), 50));
    assert.equal(parsed(made.sink).filter(p => !f.isSilent(p.payload)).length, 0);
  });

  it('play() before the connection is ready or after destroy throws', async () => {
    const early = f.makeConn();
    assert.throws(() => early.connection.play(f.opusStream(1), { inputType: 'opus' }), /not ready/);
    const made = await f.readyConn();
    made.connection.destroy();
    assert.throws(() => made.connection.play(f.opusStream(1), { inputType: 'opus' }), /not ready/);
    assert.equal(made.connection.pause(), false);
    assert.equal(made.connection.paused, false);
    assert.equal(made.connection.stats().packetsSent, 0);
  });

  it('rejects bad input synchronously', async () => {
    const made = await f.readyConn();
    assert.throws(() => made.connection.play(42), TypeError);
    assert.throws(() => made.connection.play(f.opusStream(1), { inputType: 'mp3' }), TypeError);
    assert.throws(() => made.connection.play('/a.opus', { inputType: 'opus' }), /needs|requires|Readable/i);
  });

  it('stats() carries the sender counters and the session state', async () => {
    const made = await f.readyConn();
    made.connection.play(f.opusStream(40), { inputType: 'opus' });
    await f.tick(30);
    const stats = made.connection.stats();
    assert.equal(stats.state, 'ready');
    assert.equal(stats.transportState, 'connected');
    assert.equal(stats.receiving, false);
    assert.equal(stats.consumers, 0);
    assert.ok(stats.packetsSent >= 25);
    assert.ok(stats.bytesSent > 0);
    for (const key of ['underruns', 'lateTicks', 'bursts', 'resyncs', 'silentSkipped', 'drops', 'skipped', 'queuedFrames']) {
      assert.equal(typeof stats[key], 'number', key);
    }
  });
});

describe('connection.play with ffmpeg', { skip: !hasFfmpeg && 'ffmpeg is not installed' }, () => {
  it('a missing file is an error with the real reason, then idle', async () => {
    const made = await f.readyConn();
    const errors = [];
    made.connection.on('error', error => errors.push(error));
    made.connection.play('/nonexistent/lolka-missing.mp3');
    await f.waitFor(() => made.connection.stats().queuedFrames === 0 && made.connection._playback?.pump.ended, 5000);
    assert.ok(await f.tickUntil(idleOf(made), 50));
    assert.match(errors[0].message, /ffmpeg exited with code/);
  });

  it('a raw PCM stream is encoded by ffmpeg into about its own duration', async () => {
    const made = await f.readyConn();
    const samples = 48000;
    const pcm = Buffer.alloc(samples * 4);
    for (let i = 0; i < samples; i++) {
      const value = Math.round(8000 * Math.sin((2 * Math.PI * 440 * i) / 48000));
      pcm.writeInt16LE(value, i * 4);
      pcm.writeInt16LE(value, i * 4 + 2);
    }
    made.connection.play(Readable.from([pcm]), { inputType: 'raw' });
    await f.waitFor(() => made.connection.stats().queuedFrames > 0, 5000);
    assert.ok(await f.tickUntil(idleOf(made), 300));
    const voiced = parsed(made.sink).filter(p => !f.isSilent(p.payload)).length;
    assert.ok(voiced >= 49 && voiced <= 52, `frames ${voiced}`);
  });
});
