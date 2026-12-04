'use strict';

const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const { createReadStream } = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { PassThrough } = require('node:stream');
const { describe, it } = require('node:test');
const prism = require('prism-media');
const { opusPacketInfo } = require('../src/client/voice/media/opus');
const { OpusPlayback } = require('../src/client/voice/media/OpusPlayback');
const { Sender } = require('../src/client/voice/media/Sender');
const { Pacer } = require('../src/client/voice/media/Pacer');
const { createClock, createSink, opusStream, run, sleep } = require('./helpers');

const FIXTURE = path.join(__dirname, 'fixtures', 'tone-2s.opus');

function rig(input, options = {}) {
  const clock = createClock();
  const pacer = new Pacer(clock);
  const sink = createSink();
  const sender = new Sender({ pacer, now: clock.now });
  const playback = new OpusPlayback(input, { inputType: 'opus', ...options });
  sender.events = [];
  sender.on('idle', () => sender.events.push('idle'));
  playback.on('error', error => sender.events.push(`error:${error.message}`));
  sender.attach(playback);
  sender.setSink(sink);
  return { clock, pacer, sink, sender, playback };
}

const silentOf = sink => sink.sent.filter(p => p.silent);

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

describe('Sender + OpusPlayback', () => {
  it('plays a 2 s Ogg/Opus fixture frame by frame, then a 5-packet silence tail, then goes idle', async () => {
    const expected = await fixturePacketCount();
    assert.ok(expected >= 100 && expected <= 101);
    const { clock, pacer, sink, sender } = rig(FIXTURE, { inputType: 'ogg/opus' });
    await settle();
    await run(clock, 2600);
    const voiced = sink.sent.filter(p => !p.silent);
    assert.equal(voiced.length, expected);
    assert.equal(silentOf(sink).length, 5);
    assert.ok(sink.sent.every((p, i) => p.samples === i * 960));
    assert.equal(sink.sent[0].marker, true);
    assert.equal(sink.sent[1].marker, false);
    assert.deepEqual(sender.events, ['idle']);
    assert.equal(pacer.size, 0);
    assert.equal(sender.counters.packetsSent, expected + 5);
    assert.equal(sender.counters.drops, 0);
  });

  it('starts only after 5 buffered frames (100 ms)', async () => {
    const { clock, sink, playback } = rig(opusStream(4, { delay: 5 }));
    await settle(10);
    await run(clock, 200);
    assert.ok(sink.sent.filter(p => !p.silent).length <= 4);
    playback.stop();
  });

  it('applies backpressure: the source is paused while the buffer is full and drains as frames are sent', async () => {
    const stream = opusStream(500);
    const { clock, sink, playback } = rig(stream);
    await settle();
    assert.ok(playback.queued >= 50 && playback.queued <= 60, `queued ${playback.queued}`);
    assert.equal(stream.isPaused(), true);
    await run(clock, 1000);
    assert.ok(playback.queued <= 60);
    await run(clock, 10000);
    assert.equal(sink.sent.filter(p => !p.silent).length, 500);
  });

  it('pause after a voiced frame sends exactly 5 silent packets, then nothing; resume continues from the same place', async () => {
    const { clock, sink, sender, pacer } = rig(opusStream(300));
    await settle();
    await run(clock, 400);
    const before = sink.sent.length;
    assert.ok(sink.sent.every(p => !p.silent));
    assert.equal(sender.pause(), true);
    assert.equal(sender.paused, true);
    await run(clock, 1000);
    const tail = sink.sent.slice(before);
    assert.equal(tail.length, 5);
    assert.ok(tail.every(p => p.silent && p.payload.equals(Buffer.from([0xf8, 0xff, 0xfe]))));
    assert.deepEqual(tail.map(p => p.samples - tail[0].samples), [0, 960, 1920, 2880, 3840]);
    assert.equal(pacer.size, 0, 'pacer is free after the tail');
    assert.equal(sender.resume(), true);
    await run(clock, 200);
    const after = sink.sent.slice(before + 5);
    assert.ok(after.length >= 9 && after.length <= 11);
    assert.equal(after[0].marker, true);
    assert.equal(after[0].payload[1], sink.sent[before - 1].payload[1] + 1, 'frames continue without loss');
    const gap = after[0].samples - tail.at(-1).samples;
    assert.ok(gap >= 48000 - 7 * 960 && gap <= 48000 - 3 * 960, `gap ${gap}`); // пауза 1 с минус время хвоста
    assert.equal(sender.counters.bursts, 0);
    sender.destroy();
  });

  it('sends only the missing part of the tail when silence was already on air', async () => {
    const { clock, sink, sender } = rig(opusStream(100, { silent: n => n >= 20 && n < 23 }));
    await settle();
    await run(clock, 20 * 20 + 3 * 20 + 10); // голос, 3 тихих кадра
    sender.pause();
    await run(clock, 500);
    assert.equal(silentOf(sink).length, 5, '3 from the stream + 2 of the tail');
    sender.destroy();
  });

  it('after stop() the tail goes out and no idle event follows', async () => {
    const { clock, sink, sender } = rig(opusStream(300));
    await settle();
    await run(clock, 200);
    const before = sink.sent.length;
    sender.detach();
    await run(clock, 500);
    assert.equal(sink.sent.length - before, 5);
    assert.deepEqual(sender.events, []);
  });

  it('a track skip with a 300 ms warm-up of the next source gets exactly 5 silent packets', async () => {
    const { clock, sink, sender } = rig(opusStream(300));
    await settle();
    await run(clock, 200);
    const before = sink.sent.length;
    const next = new PassThrough({ objectMode: true });
    sender.attach(new OpusPlayback(next, { inputType: 'opus' }));
    await run(clock, 300);
    assert.equal(sink.sent.length - before, 5);
    assert.ok(sink.sent.slice(before).every(p => p.silent));
    for (let i = 0; i < 40; i++) next.write(Buffer.concat([Buffer.from([0xf8]), Buffer.alloc(30, 9)]));
    await settle();
    await run(clock, 200);
    const resumed = sink.sent.slice(before + 5);
    assert.ok(resumed.length >= 9 && resumed.every(p => !p.silent));
    assert.ok(resumed[0].samples > sink.sent[before + 4].samples);
    sender.destroy();
  });

  it('RTP clock never goes back between two play() calls and the gap equals the idle time', async () => {
    const { clock, sink, sender } = rig(opusStream(10));
    await settle();
    await run(clock, 600);
    assert.deepEqual(sender.events, ['idle']);
    const lastSamples = sink.sent.at(-1).samples;
    await run(clock, 2000);
    const mark = sink.sent.length;
    const next = new OpusPlayback(opusStream(10), { inputType: 'opus' });
    sender.attach(next);
    await settle();
    await run(clock, 600);
    const second = sink.sent.slice(mark);
    assert.ok(second.length >= 10);
    assert.ok(second[0].samples > lastSamples);
    for (let i = 1; i < sink.sent.length; i++) assert.ok(sink.sent[i].samples > sink.sent[i - 1].samples, `ts at ${i}`);
    const gap = (second[0].samples - lastSamples) / 48; // мс
    assert.ok(gap > 1900 && gap < 2700, `gap ${gap} ms`);
    sender.destroy();
  });

  it('sends the first 5 silent packets of a silent stretch and skips the rest, keeping the time gap', async () => {
    const { clock, sink, sender } = rig(opusStream(40, { silent: n => n >= 10 && n < 30 }));
    await settle();
    await run(clock, 1200);
    const inStream = sink.sent.slice(0, sink.sent.findIndex((p, i) => i > 10 && !p.silent));
    assert.equal(inStream.filter(p => p.silent).length, 5);
    assert.equal(sender.counters.silentSkipped, 15);
    const lastSilent = sink.sent.findIndex((p, i) => i > 10 && !p.silent) - 1;
    const next = sink.sent[lastSilent + 1];
    assert.equal(next.marker, true);
    assert.equal(next.samples - sink.sent[lastSilent].samples, 16 * 960);
  });

  it('a short underrun in the middle of a stream is a hole in time: no silence tail, a timestamp gap', async () => {
    const source = new PassThrough({ objectMode: true });
    const frame = n => Buffer.concat([Buffer.from([0xf8]), Buffer.alloc(30, n)]);
    for (let i = 0; i < 10; i++) source.write(frame(i));
    const { clock, sink, sender } = rig(source);
    await settle();
    await run(clock, 200);
    const before = sink.sent.length;
    assert.equal(before, 10);
    await run(clock, 40); // дыра в 2 тика
    for (let i = 10; i < 20; i++) source.write(frame(i));
    await settle();
    await run(clock, 300);
    assert.equal(silentOf(sink).length, 0, 'no silence in a mid-stream underrun');
    const next = sink.sent[before];
    assert.equal(next.marker, true);
    assert.ok(next.samples - sink.sent[before - 1].samples >= 3 * 960, `gap ${next.samples - sink.sent[before - 1].samples}`);
    assert.ok(sender.counters.underruns >= 1);
    sender.destroy();
  });

  it('detach() clears the paused flag', async () => {
    const { sender } = rig(opusStream(100));
    sender.pause();
    assert.equal(sender.paused, true);
    sender.detach();
    assert.equal(sender.paused, false);
    sender.destroy();
  });

  it('counts underruns without losing frames or time', async () => {
    const { clock, sink, sender } = rig(opusStream(30, { delay: 30 }));
    await settle(200);
    await run(clock, 1000);
    assert.ok(sender.counters.underruns > 0);
    await settle(1200);
    await run(clock, 2000);
    assert.equal(sink.sent.filter(p => !p.silent).length, 30);
  });

  it('catches up at most 3 packets per wake-up (counting bursts once) and resyncs after more than 10 frames of lag', async () => {
    const { clock, sink, sender } = rig(opusStream(300));
    await settle();
    await run(clock, 200);
    const before = sink.sent.length;
    clock.stall(100);
    clock.advance(0);
    assert.ok(sink.sent.length - before <= 3, `burst ${sink.sent.length - before}`);
    assert.equal(sender.counters.bursts, 1);
    assert.equal(sender.counters.resyncs, 0);
    await run(clock, 400);
    clock.stall(400);
    clock.advance(0);
    assert.equal(sender.counters.resyncs, 1);
    assert.ok(sender.counters.lateTicks >= 1);
    sender.destroy();
  });

  it('keeps frames while the sink is not ready and drops nothing', async () => {
    const { clock, sink, sender } = rig(opusStream(100));
    await settle();
    sink.ready = false;
    await run(clock, 400);
    assert.equal(sink.sent.length, 0);
    sink.ready = true;
    await run(clock, 100);
    assert.ok(sink.sent.length >= 4);
    assert.equal(sink.sent[0].payload[1], 0);
    assert.equal(sink.sent[0].marker, true);
    sender.destroy();
  });

  it('counts drops when the sink refuses a packet', async () => {
    const { clock, sink, sender } = rig(opusStream(10));
    await settle();
    sink.ok = false;
    await run(clock, 100);
    assert.ok(sender.counters.drops >= 4);
    assert.equal(sender.counters.packetsSent, 0);
    sender.destroy();
  });

  it('reports errors of a user Readable of Opus packets instead of crashing', async () => {
    const stream = opusStream(300);
    const { sender } = rig(stream);
    await settle();
    stream.emit('error', new Error('input broke'));
    assert.deepEqual(sender.events, ['error:input broke']);
    sender.destroy();
  });

  it('rejects bad arguments', () => {
    assert.throws(() => new OpusPlayback(opusStream(1), { inputType: 'mp3' }), TypeError);
    assert.throws(() => new OpusPlayback(opusStream(1), { inputType: 'opus', bitrate: 0 }), RangeError);
    assert.throws(() => new OpusPlayback('x.opus', { inputType: 'opus' }), TypeError);
    assert.throws(() => new OpusPlayback(42), TypeError);
  });

  it('re-encodes arbitrary input with ffmpeg into 20 ms Opus packets', { skip: !hasFfmpeg }, async () => {
    const { clock, sink, sender, playback } = rig(FIXTURE, { inputType: 'arbitrary', bitrate: 64 });
    for (let i = 0; i < 100 && playback.queued < 50; i++) await sleep(50);
    await run(clock, 2800);
    const voiced = sink.sent.filter(p => !p.silent);
    assert.ok(voiced.length >= 95 && voiced.length <= 110, `packets ${voiced.length}`);
    assert.deepEqual(sender.events, ['idle']);
    assert.ok(voiced.every(p => opusPacketInfo(p.payload).frameSamples === 960));
  });

  it('lowers ffmpeg priority and survives a setPriority failure', { skip: !hasFfmpeg }, async t => {
    const calls = [];
    const real = os.setPriority;
    t.after(() => { os.setPriority = real; });
    os.setPriority = (pid, nice) => { calls.push([pid, nice]); };
    const a = new OpusPlayback(FIXTURE, { inputType: 'arbitrary', bitrate: 64 });
    a.on('error', () => {});
    assert.ok(calls.length >= 1);
    if (process.platform !== 'linux') assert.equal(calls.length, 1);
    assert.ok(Number.isInteger(calls[0][0]) && calls[0][0] > 0);
    assert.ok(calls.every(([, nice]) => nice === Math.min(19, os.getPriority() + 10)));
    a.stop();
    os.setPriority = () => { throw new Error('EPERM'); };
    const b = new OpusPlayback(FIXTURE, { inputType: 'arbitrary', bitrate: 64 });
    b.on('error', () => {});
    b.stop();
  });
});
