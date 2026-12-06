'use strict';

// Воспроизведение: `SourcePump` (поток Opus-пакетов -> нативный источник), `SendPlayer` (отправитель
// соединения) и `FeedPlayer` (один источник на много соединений).
//
// Пейсинг, RTP и SRTP – в ядре, в нативном потоке; JS на пакет не выполняется. Главный поток только читает вход
// (ffmpeg, демуксеры) и кладёт пакеты в нативную очередь на 1 с. `write()` никогда не ждёт: на 50 кадрах ядро
// отвечает FULL, поток входа ставится на паузу до события `writable`.
//
// Каждое событие ядра сверяется с текущим поколением (`gen`) или `token` прогона: устаревшее игнорируется.
// Маршруты событий живут только пока идёт прогон (от play до события конца или stop) и держат объекты сильной
// ссылкой, поэтому играющий плеер без ссылок пользователя доигрывает до конца.

const { getRuntime } = require('./events');

const WRITE_FULL = 1;
const WRITE_STALE = 2;

const PRE_BUFFER_PACKETS = 50; // 1 с до подключения к источнику
const START_PACKETS = 5; // 100 мс: достаточно, чтобы начать

// Поколения и токены уникальны в процессе; у нового нативного источника поколение 1
let nextGeneration = 2;
let nextToken = 1;

const noop = () => {};

/**
 * Поток Opus-пакетов (Buffer = пакет) -> нативный источник.
 *
 * До `attach` держит предбуфер до 50 пакетов и на полном ставит поток на паузу. `attach` сливает буфер, дальше
 * пишет вживую: на FULL – пауза потока, на `writable` – продолжение. На конец потока (и после выхода ffmpeg)
 * пишет в источник маркер конца. Ошибка запоминается и уходит владельцу после события конца, то есть сначала
 * доигрываются готовые кадры.
 */
class SourcePump {
  /**
   * @param {import('node:stream').Readable} stream поток пакетов (читает сразу, как только есть слушатель 'data')
   * @param {Object} [options]
   * @param {(callback: (error: Error | null) => void) => void} [options.afterExit] вызвать `callback`, когда
   * источник целиком завершился (ffmpeg вышел); без неё поток считается законченным по 'end'
   * @param {() => void} [options.destroy] разобрать цепочку источника (процесс, демуксеры); чужой Readable не уничтожать
   */
  constructor(stream, { afterExit, destroy } = {}) {
    this._stream = stream;
    this._afterExit = afterExit ?? (callback => callback(null));
    this._destroy = destroy ?? noop;
    this._buffer = [];
    this._count = 0; // пакетов принято из потока
    this._ended = false; // новых пакетов не будет
    this._streamEnded = false;
    this._error = null;
    this._stopped = false;
    this._destroyed = false;
    this._paused = false; // поток поставлен на паузу нами
    this._waiting = false; // ждём 'writable' нативного источника
    this._endSent = false;
    this._target = null;
    this._gen = 0;
    this._token = 0;
    this._onData = chunk => this._data(chunk);
    this._onEnd = () => this._streamEnd();
    this._onError = error => this.fail(error);
    stream.on('data', this._onData);
    stream.once('end', this._onEnd);
    stream.once('close', this._onEnd);
    stream.on('error', this._onError);
  }

  /** Накоплено 5 пакетов или поток закончился: можно начинать играть. Не сбрасывается. */
  get started() {
    return this._count >= START_PACKETS || this._ended;
  }

  /** Новых пакетов не будет (конец потока, выход источника или ошибка). */
  get ended() {
    return this._ended;
  }

  get stopped() {
    return this._stopped;
  }

  /** Ошибка источника; читать в `onEnd`. */
  get error() {
    return this._error;
  }

  /** Пакетов принято из потока за всё время (пустой ресурс: 0, хотя `started` у закончившегося потока true). */
  get packets() {
    return this._count;
  }

  /** Pump уже подключён к источнику или остановлен: второй `play` с ним невозможен. */
  get used() {
    return this._target !== null || this._stopped;
  }

  /** Пакетов в предбуфере (ещё не в нативной очереди). */
  get queued() {
    return this._buffer.length;
  }

  /**
   * Подключить нативный источник и слить предбуфер.
   * @param {{ write(packet: Uint8Array, gen: number): number, end(gen: number, token: number): void }} target
   */
  attach(target, gen, token) {
    if (this._stopped || this._target) return;
    this._target = target;
    this._gen = gen;
    this._token = token;
    this._flush();
  }

  /** Событие `writable` своего поколения: можно писать дальше. */
  onWritable() {
    if (this._stopped || !this._waiting) return;
    this._waiting = false;
    this._flush();
  }

  /**
   * Источник сломался: больше данных не будет, готовые кадры доигрываются, потом `onEnd(error)`.
   * @param {Error} error
   */
  fail(error) {
    if (this._stopped || this._endSent) return;
    if (!this._error) this._error = error instanceof Error ? error : new Error(String(error));
    this._finishInput();
    this._flush();
  }

  /** Остановить и разобрать источник; события конца и ошибки больше не придут. Идемпотентно. */
  stop() {
    if (this._stopped) return;
    this._stopped = true;
    this._detachStream();
    this._buffer.length = 0;
    this._target = null;
    this._teardown();
  }

  _detachStream() {
    this._stream.off('data', this._onData);
    this._stream.off('end', this._onEnd);
    this._stream.off('close', this._onEnd);
    // после разбора цепочки поток может ещё выдать ошибку: она уже никому не нужна, но и процесс ронять не должна
    this._stream.off('error', this._onError);
    this._stream.on('error', noop);
  }

  _teardown() {
    if (this._destroyed) return;
    this._destroyed = true;
    try {
      this._destroy();
    } catch {
      // ignore
    }
  }

  _data(chunk) {
    if (this._stopped || this._ended) return;
    const packet = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    this._count++;
    if (this._target && !this._waiting && this._buffer.length === 0) {
      this._write(packet);
      return;
    }
    this._buffer.push(packet);
    if (this._buffer.length >= PRE_BUFFER_PACKETS) this._pause();
  }

  _streamEnd() {
    if (this._streamEnded) return;
    this._streamEnded = true;
    // конец потока при упавшем ffmpeg – ошибка источника, а не обычный конец
    this._afterExit(error => {
      if (this._stopped) return;
      if (error && !this._error) this._error = error;
      this._finishInput();
      this._flush();
    });
  }

  _finishInput() {
    if (this._ended) return;
    this._ended = true;
    this._detachInput();
  }

  // Вход закончился: слушатели данных больше не нужны, цепочку источника можно разбирать.
  _detachInput() {
    this._stream.off('data', this._onData);
    this._teardown();
  }

  _pause() {
    if (this._paused) return;
    this._paused = true;
    this._stream.pause();
  }

  _resume() {
    if (!this._paused || this._ended || this._stopped) return;
    this._paused = false;
    this._stream.resume();
  }

  // Записать пакет в источник; FULL ставит вход на паузу до 'writable', STALE – поколение уже сменили.
  _write(packet) {
    const result = this._target.write(packet, this._gen);
    if (result === WRITE_FULL) {
      this._waiting = true;
      this._pause();
    } else if (result === WRITE_STALE) {
      this.stop();
    }
  }

  _flush() {
    const target = this._target;
    if (!target || this._stopped) return;
    while (this._buffer.length > 0 && !this._waiting && !this._stopped) this._write(this._buffer.shift());
    if (this._stopped) return;
    if (this._buffer.length === 0) {
      if (this._ended) {
        if (!this._endSent) {
          this._endSent = true;
          target.end(this._gen, this._token);
        }
      } else if (!this._waiting) {
        this._resume();
      }
    }
  }
}

/**
 * Общее для отправителя и трансляции: прогон одного источника по поколениям.
 * @private
 */
class NativeSource {
  constructor(runtime, source, endKind) {
    this._runtime = runtime;
    this._source = source;
    this._endKind = endKind;
    this._run = null;
    this._gen = 1;
    this._frozenPlayed = 0;
    this._closed = false;
  }

  get id() {
    return this._source.id;
  }

  get closed() {
    return this._closed;
  }

  _check() {
    if (this._closed) throw new Error('the player is closed');
  }

  /** Идёт ли прогон: источник поставлен и событие его конца ещё не пришло. */
  get playing() {
    return this._run !== null;
  }

  /** Своя пауза источника (нативная). */
  get paused() {
    return this._source.paused;
  }

  pause() {
    this._check();
    return this._source.pause();
  }

  resume() {
    this._check();
    return this._source.resume();
  }

  /** Кадров в очереди: нативная очередь и предбуфер потока. */
  get queued() {
    if (this._closed) return 0;
    return this._source.queued() + (this._run ? this._run.pump.queued : 0);
  }

  /** Сколько сэмплов (48 кГц) взято из источника в поколении `gen` (по умолчанию текущее; после конца – зафиксированное). */
  playedSamples(gen) {
    if (this._closed) return this._frozenPlayed;
    if (gen === undefined) return this._run ? this._source.playedSamples(this._run.gen) : this._frozenPlayed;
    return this._source.playedSamples(gen);
  }

  /**
   * Поставить источник на новое поколение. Прежний прогон останавливается без колбэков.
   * @returns {number} поколение
   */
  _start(pump, handlers) {
    this._check();
    this._checkPump(pump);
    this._endRun();
    const gen = nextGeneration++;
    this._gen = gen;
    this._source.setGeneration(gen);
    const run = { gen, token: nextToken++, pump, handlers, started: false, starved: false, unroutes: [], hold: null };
    this._run = run;
    const { router } = this._runtime;
    const id = this._source.id;
    run.hold = router.hold();
    run.unroutes.push(
      router.route('started', id, ev => this._onStarted(run, ev)),
      router.route('writable', id, ev => this._onWritable(run, ev)),
      router.route(this._endKind, id, ev => this._onEnd(run, ev)),
      ...this._extraRoutes(router, id, run),
    );
    this._beforeAttach();
    pump.attach(this._source, gen, run.token);
    return gen;
  }

  // Один pump – один прогон: подключённый или остановленный pump молча не стартует и повесил бы прогон.
  _checkPump(pump) {
    if (!(pump instanceof SourcePump)) throw new TypeError('play() requires a SourcePump');
    if (pump.used) throw new Error('the SourcePump is already used: create a new one for every play()');
  }

  _extraRoutes() {
    return [];
  }

  // Перед подключением pump: состояние источника для нового прогона (автопауза Feed).
  _beforeAttach() {}

  // Снять прогон без колбэков: маршруты, удержание loop, поток входа.
  _endRun() {
    const run = this._run;
    if (!run) return null;
    this._run = null;
    this._frozenPlayed = this._source.playedSamples(run.gen);
    for (const unroute of run.unroutes) unroute();
    run.hold.release();
    run.pump.stop();
    return run;
  }

  /**
   * Остановить источник: очередь прежнего поколения сбрасывается, колбэки не вызываются.
   * @returns {boolean} шёл ли прогон
   */
  stop() {
    if (this._closed || !this._endRun()) return false;
    this._gen = nextGeneration++;
    this._source.setGeneration(this._gen);
    return true;
  }

  _onStarted(run, ev) {
    if (this._run !== run || ev[2] !== run.gen || run.started) return;
    // пустой ресурс: ядро шлёт started на маркер конца, но играть нечему (buffering -> idle, без playing)
    if (run.pump.packets === 0) return;
    run.started = true;
    run.handlers.onStarted?.();
  }

  _onWritable(run, ev) {
    if (this._run !== run || ev[2] !== run.gen) return;
    run.pump.onWritable();
  }

  _onEnd(run, ev) {
    if (this._run !== run || ev[2] !== run.token) return;
    const error = run.pump.error;
    this._endRun();
    run.handlers.onEnd?.(error);
  }

  close() {
    if (this._closed) return;
    this._endRun();
    this._closed = true;
    this._source.close();
  }
}

/** Отправитель соединения: один на VoiceConnection, переживает сессии и переезды. */
class SendPlayer extends NativeSource {
  /** @param {{ runtime?: { core: Object, router: Object } }} [options] */
  constructor({ runtime = getRuntime() } = {}) {
    super(runtime, new runtime.core.Sender(), 'sender_end');
    this._feed = null;
    this._track = null;
  }

  /**
   * Подключить send-трек новой сессии: часы отправки и RTP-состояние переживают смену сессии.
   * @param {Object} track `SendTrack` (или `testing.FakeSink`)
   * @param {{ pt: number, ssrc: number, mid: string, midExt: number, levelExt: number }} rtp
   */
  attach(track, rtp) {
    this._check();
    this._source.attach(track, rtp);
    this._track = track;
  }

  /** Отключить send-трек; с `track` – только если он всё ещё текущий (старая сессия не отключит новую). */
  detach(track) {
    if (this._closed) return;
    if (track !== undefined && this._track !== track) return;
    this._track = null;
    this._source.detach();
  }

  /**
   * Играть `pump` вместо трансляции или прежнего источника.
   * @param {SourcePump} pump
   * @param {(error: Error | null) => void} onEnd источник доигран (после хвоста) или сломался; не вызывается после `stop()`
   * @param {{ onStarted?: () => void }} [options] набралось 5 кадров, пейсер начал отдавать
   * @returns {number} поколение
   */
  play(pump, onEnd, { onStarted } = {}) {
    this._check();
    this._checkPump(pump);
    this.leave();
    return this._start(pump, { onEnd, onStarted });
  }

  /** Играть то, что играет `feed`, с текущего места, вместо своего источника или прежней трансляции. */
  follow(feed) {
    this._check();
    if (!(feed instanceof FeedPlayer)) throw new TypeError('follow() requires a FeedPlayer');
    if (feed.closed) throw new Error('the feed is closed');
    this.stop();
    this._feed = feed;
    this._source.follow(feed._source);
  }

  /** Выйти из трансляции: уйдёт хвост из 5 тихих пакетов. */
  leave() {
    if (this._closed || !this._feed) return false;
    this._feed = null;
    this._source.follow(null);
    return true;
  }

  /** Трансляция, за которой идёт отправитель. */
  get feed() {
    return this._feed;
  }

  /** Есть трансляция, нет своей паузы, трек открыт. */
  get playable() {
    return !this._closed && this._source.playable;
  }

  stats() {
    const data = this._source.stats();
    return { ...data, queuedFrames: data.queuedFrames + (this._run ? this._run.pump.queued : 0), broadcast: this._feed !== null };
  }

  close() {
    if (this._closed) return;
    this._feed = null;
    super.close();
  }
}

const NO_SUBSCRIBER = ['pause', 'play'];

/**
 * Один источник на много соединений: читается и кодируется один раз, кадры раздаёт ядро подписанным
 * `SendPlayer` (`sendPlayer.follow(feedPlayer)`).
 *
 * Автопауза (`noSubscriber: 'pause'`): без играбельных подписчиков (трек открыт, нет своей паузы) нативная
 * пауза Feed включена и источник не тратится. Оценка идёт при старте прогона и на каждом `feed_playable`,
 * берётся живое `feed.playable`, а не число из события, поэтому устаревшее событие не вредит.
 */
class FeedPlayer extends NativeSource {
  /**
   * @param {Object} [options]
   * @param {'pause' | 'play'} [options.noSubscriber]
   * @param {number} [options.maxMissedFrames] 0 – без события `starved`
   * @param {{ core: Object, router: Object }} [options.runtime]
   */
  constructor({ noSubscriber = 'pause', maxMissedFrames = 0, runtime = getRuntime() } = {}) {
    if (!NO_SUBSCRIBER.includes(noSubscriber)) throw new TypeError(`noSubscriber must be one of ${NO_SUBSCRIBER.join(', ')}`);
    super(runtime, new runtime.core.Feed({ maxMissedFrames }), 'feed_end');
    this.noSubscriber = noSubscriber;
    /**
     * Колбэк владельца: число играбельных подписчиков изменилось (после оценки автопаузы). Только во время прогона.
     * @type {((playable: number) => void) | null}
     */
    this.onPlayable = null;
    this._manualPaused = false;
    this._autoPaused = false;
  }

  /**
   * Играть `pump` на всех подписчиков. Прежний прогон останавливается без колбэков; пауза сбрасывается.
   * @param {SourcePump} pump
   * @param {{ onStarted?: () => void, onEnd?: (error: Error | null) => void, onStarved?: () => void }} [handlers]
   * @returns {number} поколение
   */
  play(pump, handlers = {}) {
    this._check();
    this._checkPump(pump);
    this._manualPaused = false;
    return this._start(pump, handlers);
  }

  _extraRoutes(router, id, run) {
    return [
      router.route('starved', id, ev => {
        if (this._run !== run || ev[2] !== run.gen || run.starved) return;
        run.starved = true;
        run.handlers.onStarved?.();
      }),
      router.route('feed_playable', id, () => {
        if (this._run !== run) return;
        this._evaluate();
        this.onPlayable?.(this.playable);
      }),
    ];
  }

  _beforeAttach() {
    this._evaluate();
  }

  // Нативная пауза = ручная пауза или автопауза без играбельных подписчиков.
  _evaluate() {
    if (this._closed) return;
    this._autoPaused = this.noSubscriber === 'pause' && this._run !== null && this._source.playable === 0;
    const pause = this._manualPaused || this._autoPaused;
    if (pause !== this._source.paused) {
      if (pause) this._source.pause();
      else this._source.resume();
    }
  }

  stop() {
    const stopped = super.stop();
    this._manualPaused = false;
    this._autoPaused = false;
    this._evaluate();
    return stopped;
  }

  _onEnd(run, ev) {
    if (this._run !== run || ev[2] !== run.token) return;
    this._autoPaused = false;
    super._onEnd(run, ev);
  }

  /** Ручная пауза для всех подписчиков. */
  setPaused(paused) {
    this._check();
    this._manualPaused = Boolean(paused);
    this._evaluate();
  }

  pause() {
    this.setPaused(true);
    return true;
  }

  resume() {
    this.setPaused(false);
    return true;
  }

  /** Ручная пауза. */
  get paused() {
    return this._manualPaused;
  }

  /** Автопауза: нет играбельных подписчиков. */
  get autoPaused() {
    return this._autoPaused;
  }

  /** Подписчиков, которым Feed сейчас раздаёт кадры: трек открыт и нет своей паузы. */
  get playable() {
    return this._closed ? 0 : this._source.playable;
  }

  get subscribers() {
    return this._closed ? 0 : this._source.subscribers;
  }

  missedFrames() {
    return this._closed ? 0 : this._source.missedFrames();
  }

  stats() {
    const data = this._source.stats();
    return { ...data, queuedFrames: data.queuedFrames + (this._run ? this._run.pump.queued : 0) };
  }
}

module.exports = { SourcePump, SendPlayer, FeedPlayer, PRE_BUFFER_PACKETS, START_PACKETS };
