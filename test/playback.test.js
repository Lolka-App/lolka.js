'use strict';

const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const { createReadStream } = require('node:fs');
const path = require('node:path');
const { describe, it } = require('node:test');
const prism = require('prism-media');
const { opusPacketInfo } = require('../src/client/voice/media/opus');
const { OpusPlayback } = require('../src/client/voice/media/OpusPlayback');
const { Pacer } = require('../src/client/voice/media/Pacer');
const { createClock, createSink, opusStream, run, sleep } = require('./helpers');

const FIXTURE = path.join(__dirname, 'fixtures', 'tone-2s.opus');

function rig(input, options = {}) {
  const clock = createClock();
  const pacer = new Pacer(clock);
  const sink = createSink();
  const playback = new OpusPlayback(input, { inputType: 'opus', pacer, now: clock.now, ...options });
  playback.setSink(sink);
  playback.events = [];
  playback.on('idle', () => playback.events.push('idle'));
  playback.on('error', error => playback.events.push(`error:${error.message}`));
  return { clock, pacer, sink, playback };
}

async function settle(ms = 30) {
  await sleep(ms);
}

function fixturePacketCount() {
  return new Promise((resolve, reject) => {
    let n = 0;
    const demuxer = new prism.opus.OggDemuxer();
    demuxer.on('data', () => n++);
    demuxer.on('end', () => resolve(n));
    demuxer.on('error', reject);
    createReadStream(FIXTURE).pipe(demuxer);
  });
}

const hasFfmpeg = (() => {
  try {
    execFileSync('ffmpeg', ['-version'], { stdio: 'ignore' });
    return true;
  } catch {
    return false;
  }
})();

describe('OpusPlayback', () => {
  it('plays a 2 s Ogg/Opus fixture as one packet per 20 ms frame, 960 samples apart, then goes idle', async () => {
    const expected = await fixturePacketCount();
    assert.ok(expected >= 100 && expected <= 101);
    const { clock, pacer, sink, playback } = rig(FIXTURE, { inputType: 'ogg/opus' });
    await settle();
    await run(clock, 2400);
    assert.equal(sink.sent.length, expected);
    assert.deepEqual(sink.sent.slice(0, 4).map(p => p.samples), [0, 960, 1920, 2880]);
    assert.ok(sink.sent.every((p, i) => p.samples === i * 960));
    assert.equal(sink.sent[0].marker, true);
    assert.equal(sink.sent[1].marker, false);
    assert.deepEqual(playback.events, ['idle']);
    assert.equal(pacer.size, 0);
    assert.equal(playback.counters.packetsSent, expected);
    assert.equal(playback.counters.drops, 0);
  });

  it('starts only after 5 buffered frames (100 ms)', async () => {
    const { clock, sink, playback } = rig(opusStream(4, { delay: 5 }));
    await settle(10);
    clock.advance(200);
    assert.ok(sink.sent.length <= 4);
    playback.stop();
  });

  it('applies backpressure: the source is paused while the buffer is full and drains as frames are sent', async () => {
    const stream = opusStream(500);
    const { clock, sink, playback } = rig(stream);
    await settle();
    assert.ok(playback.queued >= 50 && playback.queued <= 60, `queued ${playback.queued}`);
    assert.equal(stream.isPaused(), true);
    clock.advance(1000);
    await settle();
    assert.ok(playback.queued <= 60);
    assert.ok(sink.sent.length >= 49);
    await run(clock, 10000);
    assert.equal(sink.sent.length, 500);
  });

  it('sends nothing while paused, resumes from the same place with a timestamp gap and no burst', async () => {
    const { clock, sink, playback } = rig(opusStream(300));
    await settle();
    clock.advance(400);
    const before = sink.sent.length;
    assert.ok(before >= 19 && before <= 21);
    assert.equal(playback.pause(), true);
    assert.equal(playback.paused, true);
    clock.advance(1000);
    assert.equal(sink.sent.length, before);
    assert.equal(playback.resume(), true);
    clock.advance(200);
    const after = sink.sent.slice(before);
    assert.ok(after.length >= 9 && after.length <= 11);
    assert.equal(after[0].marker, true);
    // кадры идут подряд (ни один не потерян): payload продолжает счёт
    assert.equal(sink.sent[before].payload[1], sink.sent[before - 1].payload[1] + 1);
    // timestamp перескочил на время паузы
    const gap = after[0].samples - sink.sent[before - 1].samples;
    assert.ok(gap >= 960 + 48000 - 960 && gap <= 960 + 48000 + 1920, `gap ${gap}`);
    assert.equal(playback.counters.bursts, 0);
    playback.stop();
  });

  it('after pause the pacer has no senders', async () => {
    const { clock, pacer, playback } = rig(opusStream(300));
    await settle();
    clock.advance(100);
    assert.equal(pacer.size, 1);
    playback.pause();
    assert.equal(pacer.size, 0);
    assert.equal(pacer.running, false);
    playback.stop();
  });

  it('sends the first 5 silent packets and skips the rest, keeping the time gap', async () => {
    const { clock, sink, playback } = rig(opusStream(40, { silent: n => n >= 10 && n < 30 }));
    await settle();
    clock.advance(1000);
    const silent = sink.sent.filter(p => p.silent);
    assert.equal(silent.length, 5);
    assert.equal(playback.counters.silentSkipped, 15);
    const lastSilent = sink.sent.indexOf(silent.at(-1));
    const next = sink.sent[lastSilent + 1];
    assert.equal(next.silent, false);
    assert.equal(next.marker, true);
    assert.equal(next.samples - silent.at(-1).samples, 16 * 960); // 15 пропущенных + шаг самого пакета
  });

  it('counts underruns without losing frames or time', async () => {
    const { clock, sink, playback } = rig(opusStream(30, { delay: 30 }));
    await settle(200);
    clock.advance(1000);
    assert.ok(playback.counters.underruns > 0);
    await settle(1200);
    clock.advance(1000);
    await settle(100);
    clock.advance(1000);
    assert.equal(sink.sent.length, 30);
  });

  it('catches up at most 3 packets per wake-up and resyncs after more than 10 frames of lag', async () => {
    const { clock, sink, playback } = rig(opusStream(300));
    await settle();
    clock.advance(200);
    const before = sink.sent.length;
    clock.stall(100); // 5 тиков отставания
    clock.advance(0);
    assert.ok(sink.sent.length - before <= 3, `burst ${sink.sent.length - before}`);
    assert.ok(playback.counters.bursts >= 1);
    assert.equal(playback.counters.resyncs, 0);
    clock.advance(400);
    clock.stall(400); // 20 тиков: больше 10 кадров
    clock.advance(0);
    assert.equal(playback.counters.resyncs, 1);
    assert.ok(playback.counters.lateTicks >= 1);
    playback.stop();
  });

  it('keeps frames while the sink is not ready and drops nothing', async () => {
    const { clock, sink, playback } = rig(opusStream(100));
    await settle();
    sink.ready = false;
    clock.advance(400);
    assert.equal(sink.sent.length, 0);
    sink.ready = true;
    clock.advance(100);
    assert.ok(sink.sent.length >= 4);
    assert.equal(sink.sent[0].payload[1], 0);
    assert.equal(sink.sent[0].marker, true);
    playback.stop();
  });

  it('counts drops when the sink refuses a packet', async () => {
    const { clock, sink, playback } = rig(opusStream(10));
    await settle();
    sink.ok = false;
    clock.advance(100);
    assert.ok(playback.counters.drops >= 4);
    assert.equal(playback.counters.packetsSent, 0);
    playback.stop();
  });

  it('stop() ends silently, removes the pacer and tears the source down', async () => {
    const { clock, pacer, playback } = rig(opusStream(300));
    await settle();
    clock.advance(100);
    playback.stop();
    assert.equal(pacer.size, 0);
    clock.advance(200);
    assert.deepEqual(playback.events, []);
  });

  it('reports source errors', async () => {
    const stream = opusStream(300);
    const { playback } = rig(stream);
    await settle();
    // ошибка в Readable входе доходит до плеера
    playback.onError(new Error('input broke'));
    assert.deepEqual(playback.events, ['error:input broke']);
  });

  it('rejects bad arguments', () => {
    assert.throws(() => new OpusPlayback(opusStream(1), { inputType: 'mp3' }), TypeError);
    assert.throws(() => new OpusPlayback(opusStream(1), { inputType: 'opus', bitrate: 0 }), RangeError);
    assert.throws(() => new OpusPlayback('x.opus', { inputType: 'opus' }), TypeError);
    assert.throws(() => new OpusPlayback(42), TypeError);
  });

  it('re-encodes arbitrary input with ffmpeg into 20 ms Opus packets', { skip: !hasFfmpeg }, async () => {
    const { clock, sink, playback } = rig(FIXTURE, { inputType: 'arbitrary', bitrate: 64 });
    for (let i = 0; i < 100 && playback.queued < 50; i++) await sleep(50);
    await run(clock, 2600);
    assert.ok(sink.sent.length >= 95 && sink.sent.length <= 110, `packets ${sink.sent.length}`);
    assert.deepEqual(playback.events, ['idle']);
    assert.ok(sink.sent.every(p => opusPacketInfo(p.payload).frameSamples === 960));
  });
});
