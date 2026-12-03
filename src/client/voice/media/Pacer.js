'use strict';

// Общий пейсер процесса: один таймер на все активные отправители, тик 20 мс по абсолютному
// расписанию `start + n * 20 мс` (без накопления дрейфа). Без отправителей таймер не висит.
//
// Отправитель — объект с методом `onTick(ticks, lateMs)`: за пробуждение пейсер сообщает,
// сколько тиков прошло (больше 1, если цикл событий был занят), и на сколько миллисекунд
// пробуждение опоздало. Исключение из `onTick` уходит в `onError` отправителя.

const TICK_MS = 20;

class Pacer {
  /**
   * @param {Object} [options]
   * @param {() => number} [options.now] Монотонные миллисекунды (для тестов)
   * @param {(fn: Function, ms: number) => any} [options.setTimer]
   * @param {(handle: any) => void} [options.clearTimer]
   */
  constructor({ now, setTimer, clearTimer } = {}) {
    this._now = now ?? (() => performance.now());
    this._setTimer = setTimer ?? ((fn, ms) => setTimeout(fn, ms));
    this._clearTimer = clearTimer ?? (handle => clearTimeout(handle));
    this._senders = new Set();
    this._timer = null;
    this._start = 0;
    this._tick = 0; // число уже доставленных тиков
  }

  static get shared() {
    if (!Pacer._shared) Pacer._shared = new Pacer();
    return Pacer._shared;
  }

  get size() {
    return this._senders.size;
  }

  get running() {
    return this._timer !== null;
  }

  add(sender) {
    if (this._senders.has(sender)) return;
    this._senders.add(sender);
    if (this._timer === null) {
      this._start = this._now();
      this._tick = 0;
      this._schedule();
    }
  }

  remove(sender) {
    this._senders.delete(sender);
    if (this._senders.size === 0 && this._timer !== null) {
      this._clearTimer(this._timer);
      this._timer = null;
    }
  }

  _schedule() {
    const target = this._start + (this._tick + 1) * TICK_MS;
    this._timer = this._setTimer(() => this._fire(), Math.max(0, target - this._now()));
  }

  _fire() {
    this._timer = null;
    const now = this._now();
    const lateMs = now - (this._start + (this._tick + 1) * TICK_MS);
    const dueTick = Math.max(this._tick + 1, Math.floor((now - this._start) / TICK_MS));
    const ticks = dueTick - this._tick;
    this._tick = dueTick;
    for (const sender of [...this._senders]) {
      if (!this._senders.has(sender)) continue;
      try {
        sender.onTick(ticks, Math.max(0, lateMs));
      } catch (error) {
        // ошибка одного отправителя не должна останавливать остальные
        sender.onError?.(error);
      }
    }
    if (this._senders.size > 0 && this._timer === null) this._schedule();
  }
}

module.exports = { Pacer, TICK_MS };
