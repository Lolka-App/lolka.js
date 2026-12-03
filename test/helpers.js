'use strict';

const { Readable } = require('node:stream');

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));

// Ручные часы для Pacer (см. pacer.test.js): таймеры срабатывают ровно в назначенное время.
function createClock() {
  const clock = { time: 1000, timers: [], seq: 0 };
  clock.now = () => clock.time;
  clock.setTimer = (fn, ms) => {
    const timer = { at: clock.time + ms, fn, seq: clock.seq++ };
    clock.timers.push(timer);
    return timer;
  };
  clock.clearTimer = timer => {
    clock.timers = clock.timers.filter(t => t !== timer);
  };
  clock.advance = ms => {
    const end = clock.time + ms;
    for (;;) {
      clock.timers.sort((a, b) => a.at - b.at || a.seq - b.seq);
      const next = clock.timers[0];
      if (!next || next.at > end) break;
      clock.timers.shift();
      clock.time = Math.max(clock.time, next.at);
      next.fn();
    }
    clock.time = end;
  };
  clock.stall = ms => {
    clock.time += ms;
  };
  return clock;
}

// Двигает часы шагами по 20 мс и даёт потокам время подкачать буфер между шагами.
async function run(clock, ms) {
  for (let left = ms; left > 0; left -= 20) {
    clock.advance(Math.min(20, left));
    await new Promise(resolve => setImmediate(resolve));
  }
}

function createSink() {
  const sink = {
    ready: true,
    sent: [],
    ok: true,
    send(payload, samples, silent, marker) {
      sink.sent.push({ payload, samples, silent, marker });
      return sink.ok;
    },
  };
  return sink;
}

// Объектный поток Opus-пакетов: обычные (20 мс CELT) и «тихие».
function opusStream(count, { silent = () => false, delay = 0 } = {}) {
  let i = 0;
  return new Readable({
    objectMode: true,
    read() {
      const push = () => {
        if (i >= count) return this.push(null);
        const n = i++;
        this.push(silent(n) ? Buffer.from([0xf8, 0xff, 0xfe]) : Buffer.concat([Buffer.from([0xf8]), Buffer.alloc(30, n & 0xff)]));
      };
      if (delay) setTimeout(push, delay);
      else push();
    },
  });
}

module.exports = { sleep, createClock, createSink, opusStream, run };
