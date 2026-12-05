'use strict';

// Общий пейсер процесса: один таймер на все активные отправители, тик 20 мс по абсолютному
// расписанию `start + n * 20 мс` (без накопления дрейфа). Без отправителей таймер не висит.
//
// Отправитель — объект с методом `onTick(ticks, lateMs)`: за пробуждение пейсер сообщает,
// сколько тиков прошло (больше 1, если цикл событий был занят), и на сколько миллисекунд
// пробуждение опоздало. Исключение из `onTick` уходит в `onError` отправителя.
//
// Вторая стадия — производители (плееры): у них тот же интерфейс, но в каждом тике они вызываются
// раньше отправителей, поэтому отправитель в тике N видит кадры, опубликованные в тике N.
// Таймер живёт, пока непусто хотя бы одно из множеств. После стадии отправителей у производителей
// тика вызывается `afterTick()` (снимок до тика, включая вышедших из пейсера во время тика).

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
    this._producers = new Set();
    this._firing = false;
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

  get producerCount() {
    return this._producers.size;
  }

  get running() {
    return this._timer !== null;
  }

  add(sender) {
    if (this._senders.has(sender)) return;
    this._senders.add(sender);
    this._ensureTimer();
  }

  remove(sender) {
    this._senders.delete(sender);
    this._stopIfIdle();
  }

  addProducer(producer) {
    if (this._producers.has(producer)) return;
    this._producers.add(producer);
    this._ensureTimer();
  }

  removeProducer(producer) {
    this._producers.delete(producer);
    this._stopIfIdle();
  }

  _ensureTimer() {
    // внутри _fire следующий тик планируется в конце
    if (this._timer !== null || this._firing) return;
    this._start = this._now();
    this._tick = 0;
    this._schedule();
  }

  _stopIfIdle() {
    if (this._senders.size === 0 && this._producers.size === 0 && this._timer !== null) {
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
    this._firing = true;
    const producers = [...this._producers];
    try {
      this._dispatch(this._producers, ticks, lateMs);
      this._dispatch(this._senders, ticks, lateMs);
      // события производителей – после отправителей, в этом же колбэке таймера
      for (const producer of producers) {
        try {
          producer.afterTick?.();
        } catch (failure) {
          process.nextTick(() => {
            throw failure;
          });
        }
      }
    } finally {
      this._firing = false;
    }
    if ((this._senders.size > 0 || this._producers.size > 0) && this._timer === null) this._schedule();
  }

  _dispatch(set, ticks, lateMs) {
    for (const member of [...set]) {
      if (!set.has(member)) continue;
      try {
        member.onTick(ticks, Math.max(0, lateMs));
      } catch (error) {
        // ошибка одного участника не должна останавливать остальные
        try {
          member.onError?.(error);
        } catch (failure) {
          // _fire обязан дойти до _schedule: ошибку обработчика отдаём наружу отдельно
          process.nextTick(() => {
            throw failure;
          });
        }
      }
    }
  }
}

module.exports = { Pacer, TICK_MS };
