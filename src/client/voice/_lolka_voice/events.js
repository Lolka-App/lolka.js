'use strict';

// Маршрутизация событий ядра. Ядро доставляет пачки одним обработчиком на env (`core.setEventHandler`);
// здесь пачка раскладывается по `вид + id` объекта-владельца. Маршрут держит обработчик сильной ссылкой:
// пока у источника идёт поколение (от play до события конца или stop), его маршрут держит объект живым,
// и играющий плеер без ссылок пользователя доигрывает до конца. Простаивающие объекты маршрутов не имеют,
// их собирает GC (незакрытые нативные объекты закрывает «кладбище» аддона).
//
// Каждое событие обрабатывается в try: исключение обработчика не теряет остаток пачки, а уходит
// через process.nextTick (uncaughtException).

const { debuglog } = require('node:util');
const { loadCore } = require('./_loader');

const debug = debuglog('lolkajs-voice');

// rtc::LogLevel: Debug = 5, None = 0; по умолчанию ядро молчит, как 0.5.0
const LOG_LEVEL = debug.enabled ? 5 : 0;

class Hold {
  constructor(router) {
    this._router = router;
    this._released = false;
  }

  /** Отпустить event loop (идемпотентно). */
  release() {
    if (this._released) return;
    this._released = true;
    this._router._unref();
  }
}

class EventRouter {
  /** @param {{ ref?: () => void, unref?: () => void }} [hooks] `core.ref`/`core.unref` этого env; без них – только счётчик */
  constructor({ ref, unref } = {}) {
    this._routes = new Map(); // kind -> Map(id -> handler)
    this._ref = ref ?? (() => {});
    this._unrefHook = unref ?? (() => {});
    this.holds = 0;
  }

  /**
   * Подписать обработчик на события вида `kind` объекта `id`; у пары один обработчик (новый заменяет прежний).
   * @returns {() => void} отписка; снимает только свой обработчик
   */
  route(kind, id, handler) {
    let byId = this._routes.get(kind);
    if (!byId) {
      byId = new Map();
      this._routes.set(kind, byId);
    }
    byId.set(id, handler);
    return () => {
      if (byId.get(id) === handler) byId.delete(id);
    };
  }

  /** Сколько маршрутов подписано (для тестов). */
  get routeCount() {
    let n = 0;
    for (const byId of this._routes.values()) n += byId.size;
    return n;
  }

  /**
   * Удержать event loop, пока объект ждёт событий ядра (открытый Peer, источник без события конца).
   * @returns {Hold}
   */
  hold() {
    this.holds++;
    this._ref();
    return new Hold(this);
  }

  _unref() {
    this.holds--;
    this._unrefHook();
  }

  /** Обработчик пачки ядра. */
  dispatch(batch) {
    for (const ev of batch) {
      const kind = ev[0];
      if (kind === 'log') {
        debug('[core] %s', ev[2]);
        continue;
      }
      const handler = this._routes.get(kind)?.get(ev[1]);
      if (!handler) continue;
      try {
        handler(ev);
      } catch (error) {
        process.nextTick(() => {
          throw error;
        });
      }
    }
  }
}

let shared = null;

/**
 * Ядро и маршрутизатор этого процесса. Первый вызов запускает ядро (`init`) и ставит обработчик событий:
 * до первого голосового объекта у бота нет ни нативных потоков, ни TSFN.
 * @returns {{ core: Object, router: EventRouter }}
 */
function getRuntime() {
  if (shared) return shared;
  const core = loadCore();
  core.init({ logLevel: LOG_LEVEL });
  const router = new EventRouter({ ref: () => core.ref(), unref: () => core.unref() });
  core.setEventHandler(batch => router.dispatch(batch));
  shared = { core, router };
  return shared;
}

module.exports = { EventRouter, getRuntime };
