'use strict';

const assert = require('node:assert/strict');
const { describe, it } = require('node:test');
const { Pacer } = require('../src/client/voice/media/Pacer');
const { createClock } = require('./helpers');

function createSender() {
  return { calls: [], onTick(ticks, lateMs) { this.calls.push({ ticks, lateMs }); } };
}

describe('Pacer', () => {
  it('delivers exactly one tick per 20 ms to every sender with no drift', () => {
    const clock = createClock();
    const pacer = new Pacer(clock);
    const senders = [createSender(), createSender(), createSender()];
    senders.forEach(s => pacer.add(s));
    clock.advance(2000);
    for (const s of senders) {
      assert.equal(s.calls.length, 100);
      assert.ok(s.calls.every(c => c.ticks === 1 && c.lateMs === 0));
    }
    assert.equal(pacer.size, 3);
  });

  it('tolerates timers that fire late without accumulating drift', () => {
    const clock = createClock();
    const pacer = new Pacer({
      now: clock.now,
      clearTimer: clock.clearTimer,
      // таймер каждый раз опаздывает на 3 мс; расписание всё равно абсолютное
      setTimer: (fn, ms) => clock.setTimer(fn, ms + 3),
    });
    const sender = createSender();
    pacer.add(sender);
    clock.advance(2000);
    const total = sender.calls.reduce((a, c) => a + c.ticks, 0);
    assert.ok(total >= 98 && total <= 100, `ticks ${total}`);
  });

  it('reports skipped ticks after the loop was blocked', () => {
    const clock = createClock();
    const pacer = new Pacer(clock);
    const sender = createSender();
    pacer.add(sender);
    clock.advance(100);
    clock.stall(200);
    clock.advance(0);
    const last = sender.calls.at(-1);
    assert.equal(last.ticks, 10);
    assert.ok(last.lateMs >= 0);
    assert.equal(sender.calls.reduce((a, c) => a + c.ticks, 0), 15);
  });

  it('stops the timer when there are no senders and restarts on demand', () => {
    const clock = createClock();
    const pacer = new Pacer(clock);
    const sender = createSender();
    pacer.add(sender);
    assert.equal(pacer.running, true);
    pacer.remove(sender);
    assert.equal(pacer.running, false);
    assert.equal(clock.timers.length, 0);
    clock.advance(500);
    assert.equal(sender.calls.length, 0);
    pacer.add(sender);
    clock.advance(100);
    assert.equal(sender.calls.length, 5);
  });

  it('a throwing sender does not stop the others', () => {
    const clock = createClock();
    const pacer = new Pacer(clock);
    const errors = [];
    const bad = { onTick() { throw new Error('boom'); }, onError: e => errors.push(e.message) };
    const good = createSender();
    pacer.add(bad);
    pacer.add(good);
    clock.advance(100);
    assert.equal(good.calls.length, 5);
    assert.equal(errors.length, 5);
  });

  it('calls producers before senders on every tick', () => {
    const clock = createClock();
    const pacer = new Pacer(clock);
    const order = [];
    const producer = { onTick() { order.push('producer'); } };
    const sender = { onTick() { order.push('sender'); } };
    pacer.add(sender);
    pacer.addProducer(producer);
    clock.advance(60);
    assert.deepEqual(order, ['producer', 'sender', 'producer', 'sender', 'producer', 'sender']);
    assert.equal(pacer.size, 1);
    assert.equal(pacer.producerCount, 1);
  });

  it('keeps the timer while a producer exists and stops once both sets are empty', () => {
    const clock = createClock();
    const pacer = new Pacer(clock);
    const producer = createSender();
    pacer.addProducer(producer);
    assert.equal(pacer.running, true);
    clock.advance(100);
    assert.equal(producer.calls.length, 5);
    const sender = createSender();
    pacer.add(sender);
    pacer.remove(sender);
    assert.equal(pacer.running, true, 'a producer still needs the timer');
    pacer.removeProducer(producer);
    assert.equal(pacer.running, false);
    assert.equal(clock.timers.length, 0);
  });

  it('a throwing producer reports to its onError and does not stop the others', () => {
    const clock = createClock();
    const pacer = new Pacer(clock);
    const errors = [];
    const bad = { onTick() { throw new Error('boom'); }, onError: e => errors.push(e.message) };
    const good = createSender();
    const sender = createSender();
    pacer.addProducer(bad);
    pacer.addProducer(good);
    pacer.add(sender);
    clock.advance(60);
    assert.equal(good.calls.length, 3);
    assert.equal(sender.calls.length, 3);
    assert.equal(errors.length, 3);
  });

  it('a sender added by a producer in the same tick is visited in that tick and keeps the schedule', () => {
    const clock = createClock();
    const pacer = new Pacer(clock);
    const late = createSender();
    let added = false;
    const producer = {
      onTick() {
        if (added) return;
        added = true;
        pacer.add(late);
      },
    };
    pacer.addProducer(producer);
    clock.advance(20);
    assert.equal(late.calls.length, 1);
    clock.advance(40);
    assert.equal(late.calls.length, 3, 'no timer restart, one tick per 20 ms');
  });
});
