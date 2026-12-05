'use strict';

// Кольцо готовых Opus-кадров плеера и курсоры подписанных соединений.
//
// Плеер кладёт кадр в кольцо один раз (с позицией `pos` на своих часах в сэмплах), каждое соединение
// читает его своим курсором и само собирает RTP-пакет: payload общий, копируется только при сборке
// пакета. Кадры в кольце не меняются. Курсор отставшего соединения прыгает к самому новому кадру.

// Отставание считается во времени (сэмплы по `pos` кадров), а не в кадрах: кадры бывают 2.5, 5, 10 и
// 20 мс, а догонка идёт в сэмплах.

const FRAME_SAMPLES = 960;
const TAP_MAX_LAG = 10; // отставание в 20-мс кадрах, после которого курсор прыгает вперёд
const TAP_MAX_LAG_SAMPLES = TAP_MAX_LAG * FRAME_SAMPLES;
// 10 кадров по 20 мс – это 80 кадров по 2.5 мс; запас сверху
const RING_FRAMES = 128;

class FrameRing {
  constructor() {
    this._frames = new Array(RING_FRAMES).fill(null);
    this.head = 0; // индекс следующей публикации
  }

  publish(frame) {
    this._frames[this.head % RING_FRAMES] = frame;
    this.head++;
  }

  /** Кадр по индексу или null, если он ещё не опубликован или уже перезаписан. */
  get(index) {
    if (index >= this.head || index < this.head - RING_FRAMES || index < 0) return null;
    return this._frames[index % RING_FRAMES];
  }
}

class RingTap {
  /** @param {FrameRing} ring */
  constructor(ring) {
    this.ring = ring;
    this.cursor = ring.head;
    this.skipped = 0;
  }

  get pending() {
    return this.ring.head > this.cursor;
  }

  /** Следующий кадр курсора или null. Если соединение отстало больше `TAP_MAX_LAG` 20-мс кадров по времени, кадры пропускаются. */
  take() {
    const { ring } = this;
    if (ring.head <= this.cursor) return null;
    let frame = ring.get(this.cursor);
    const newest = ring.get(ring.head - 1);
    if (!frame || newest.pos + newest.samples - frame.pos > TAP_MAX_LAG_SAMPLES) {
      this.skipped += ring.head - 1 - this.cursor;
      this.cursor = ring.head - 1;
      frame = newest;
    }
    this.cursor++;
    return frame;
  }

  /** Перейти к текущему месту: всё опубликованное раньше не будет отдано. */
  seekHead() {
    this.cursor = this.ring.head;
  }
}

module.exports = { FrameRing, RingTap, RING_FRAMES, TAP_MAX_LAG };
