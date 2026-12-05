'use strict';

// Кольцо готовых Opus-кадров плеера и курсоры подписанных соединений.
//
// Плеер кладёт кадр в кольцо один раз (с позицией `pos` на своих часах в сэмплах), каждое соединение
// читает его своим курсором и само собирает RTP-пакет: payload общий, копируется только при сборке
// пакета. Кадры в кольце не меняются. Курсор отставшего соединения прыгает к самому новому кадру.

const RING_FRAMES = 32;
const TAP_MAX_LAG = 10; // отставание в кадрах, после которого курсор прыгает вперёд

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

  /** Следующий кадр курсора или null. Если соединение отстало больше `TAP_MAX_LAG`, кадры пропускаются. */
  take() {
    const { ring } = this;
    const lag = ring.head - this.cursor;
    if (lag > TAP_MAX_LAG) {
      this.skipped += lag - 1;
      this.cursor = ring.head - 1;
    }
    const frame = ring.get(this.cursor);
    if (!frame) return null;
    this.cursor++;
    return frame;
  }

  /** Перейти к текущему месту: всё опубликованное раньше не будет отдано. */
  seekHead() {
    this.cursor = this.ring.head;
  }
}

module.exports = { FrameRing, RingTap, RING_FRAMES, TAP_MAX_LAG };
