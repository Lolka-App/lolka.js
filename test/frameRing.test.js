'use strict';

const assert = require('node:assert/strict');
const { describe, it } = require('node:test');
const { FrameRing, RingTap, RING_FRAMES, TAP_MAX_LAG } = require('../src/client/voice/media/FrameRing');

const frame = n => ({ payload: Buffer.from([n]), samples: 960, silent: false, pos: n * 960 });

describe('FrameRing', () => {
  it('returns published frames by monotonic index and null for unpublished ones', () => {
    const ring = new FrameRing();
    assert.equal(ring.get(0), null);
    ring.publish(frame(0));
    ring.publish(frame(1));
    assert.equal(ring.head, 2);
    assert.equal(ring.get(1).pos, 960);
    assert.equal(ring.get(2), null);
  });

  it('forgets frames older than the ring size', () => {
    const ring = new FrameRing();
    for (let i = 0; i < RING_FRAMES + 5; i++) ring.publish(frame(i));
    assert.equal(ring.get(4), null);
    assert.equal(ring.get(5).pos, 5 * 960);
    assert.equal(ring.get(RING_FRAMES + 4).pos, (RING_FRAMES + 4) * 960);
  });

  it('shares the same frame object between taps', () => {
    const ring = new FrameRing();
    const a = new RingTap(ring);
    const b = new RingTap(ring);
    ring.publish(frame(0));
    assert.equal(a.take(), b.take());
  });
});

describe('RingTap', () => {
  it('starts at the head and reads frames in order', () => {
    const ring = new FrameRing();
    for (let i = 0; i < 20; i++) ring.publish(frame(i));
    const tap = new RingTap(ring);
    assert.equal(tap.pending, false);
    assert.equal(tap.take(), null);
    ring.publish(frame(20));
    ring.publish(frame(21));
    assert.equal(tap.pending, true);
    assert.equal(tap.take().pos, 20 * 960);
    assert.equal(tap.take().pos, 21 * 960);
    assert.equal(tap.take(), null);
    assert.equal(tap.skipped, 0);
  });

  it('catches up with a lag up to TAP_MAX_LAG without skipping', () => {
    const ring = new FrameRing();
    const tap = new RingTap(ring);
    for (let i = 0; i < TAP_MAX_LAG; i++) ring.publish(frame(i));
    for (let i = 0; i < TAP_MAX_LAG; i++) assert.equal(tap.take().pos, i * 960);
    assert.equal(tap.skipped, 0);
  });

  it('jumps to the newest frame when the lag exceeds TAP_MAX_LAG and counts what it skipped', () => {
    const ring = new FrameRing();
    const tap = new RingTap(ring);
    for (let i = 0; i < TAP_MAX_LAG + 1; i++) ring.publish(frame(i));
    const first = tap.take();
    assert.equal(first.pos, TAP_MAX_LAG * 960);
    assert.equal(tap.skipped, TAP_MAX_LAG);
    assert.equal(tap.take(), null);
  });

  it('survives an overwritten ring (lag of more than the ring size)', () => {
    const ring = new FrameRing();
    const tap = new RingTap(ring);
    for (let i = 0; i < RING_FRAMES * 3; i++) ring.publish(frame(i));
    assert.equal(tap.take().pos, (RING_FRAMES * 3 - 1) * 960);
    assert.equal(tap.skipped, RING_FRAMES * 3 - 1);
  });

  it('seekHead drops everything published before', () => {
    const ring = new FrameRing();
    const tap = new RingTap(ring);
    ring.publish(frame(0));
    ring.publish(frame(1));
    tap.seekHead();
    assert.equal(tap.pending, false);
    assert.equal(tap.take(), null);
    assert.equal(tap.skipped, 0);
  });

  it('measures the lag in time, not in frames: 5 ms frames are not skipped until 10 x 20 ms behind', () => {
    const ring = new FrameRing();
    const tap = new RingTap(ring);
    const small = n => ({ payload: Buffer.from([n]), samples: 240, silent: false, pos: n * 240 });
    for (let i = 0; i < 40; i++) ring.publish(small(i)); // 200 ms
    for (let i = 0; i < 40; i++) assert.equal(tap.take().pos, i * 240);
    assert.equal(tap.skipped, 0);
    for (let i = 40; i < 81; i++) ring.publish(small(i)); // 205 ms
    assert.equal(tap.take().pos, 80 * 240, 'jumps to the newest frame');
    assert.equal(tap.skipped, 40);
  });
});
