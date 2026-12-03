'use strict';

// Модель отправителя соединения: именно она стоит в общем пейсере. Источник кадров (OpusPlayback)
// сменяется между play(), а часы отправки одни на соединение и не сбрасываются.
//
//   due       сколько сэмплов уже «положено» отправить (+960 за тик, идёт и в простое по часам)
//   sent      сколько сэмплов отправлено/пропущено; RTP timestamp = origin сессии + sent
//   silentRun сколько «тихих» кадров подряд ушло; на старте SILENT_RUN, то есть хвост не нужен
//
// Хвост тишины: когда звук прервался (пауза, stop, конец или смена источника, прогрев нового
// источника), после последнего нетихого кадра в эфир уходят ещё (5 − silentRun)
// кадров `F8 FF FE` с уровнем 127, чтобы декодер слушателя плавно ушёл в тишину. Потом пакетов нет.

const EventEmitter = require('node:events');
const { Pacer } = require('./Pacer');

const FRAME_SAMPLES = 960;
const MAX_BURST_SAMPLES = 3 * FRAME_SAMPLES; // догонка за одно пробуждение
const MAX_LAG_SAMPLES = 10 * FRAME_SAMPLES;
const SILENT_RUN = 5;
const LATE_MS = 5;
const SAMPLES_PER_MS = 48;
const TAIL_FRAME = Object.freeze({ payload: Buffer.from([0xf8, 0xff, 0xfe]), samples: FRAME_SAMPLES, silent: true });

function createCounters() {
  return { packetsSent: 0, bytesSent: 0, underruns: 0, lateTicks: 0, bursts: 0, resyncs: 0, silentSkipped: 0, drops: 0 };
}

/**
 * @extends {EventEmitter}
 * События: 'idle' `(playback)` — источник доигран (вне цикла пейсера), 'error' не используется.
 */
class Sender extends EventEmitter {
  /**
   * @param {Object} [options]
   * @param {Pacer} [options.pacer]
   * @param {() => number} [options.now]
   */
  constructor({ pacer = Pacer.shared, now } = {}) {
    super();
    this.counters = createCounters();
    this._pacer = pacer;
    this._now = now ?? (() => performance.now());
    this._playback = null;
    this._sink = null;
    this._paused = false;
    this._active = false;
    this._inactiveAt = null;
    this._due = 0;
    this._sent = 0;
    this._silentRun = SILENT_RUN;
    this._needMarker = true;
    this._destroyed = false;
  }

  get playback() {
    return this._playback;
  }

  get paused() {
    return this._paused;
  }

  /** Подключить получателя пакетов (сессию отправки); `null` — отключить. */
  setSink(sink) {
    this._sink = sink;
    this._needMarker = true;
    this._update();
  }

  /** Сделать источник текущим; предыдущий останавливается. Пауза снимается. */
  attach(playback) {
    this._playback?.stop();
    this._playback = playback;
    this._paused = false;
    playback.onChange = () => this._update();
    this._update();
  }

  /** Остановить текущий источник без события 'idle'. */
  detach() {
    this._paused = false;
    const playback = this._playback;
    if (!playback) {
      this._update();
      return;
    }
    this._playback = null;
    playback.onChange = null;
    playback.stop();
    this._update();
  }

  pause() {
    if (this._paused || !this._playback) return false;
    this._paused = true;
    this._update();
    return true;
  }

  resume() {
    if (!this._paused) return false;
    this._paused = false;
    this._update();
    return true;
  }

  destroy() {
    this._destroyed = true;
    this.detach();
    this._sink = null;
    this._silentRun = SILENT_RUN;
    this._update();
  }

  // В пейсере отправитель стоит, пока есть что слать: источник отдаёт кадры, источник прогревается
  // и нужен хвост, или хвост тишины ещё не дослан.
  _wants() {
    if (this._destroyed) return false;
    const tail = this._silentRun < SILENT_RUN;
    const playback = this._playback;
    if (playback && !this._paused) return playback.started || tail;
    return tail;
  }

  _update() {
    const run = this._wants();
    if (run === this._active) return;
    this._active = run;
    if (run) {
      // простой — разрыв в RTP timestamp по часам, а не пачка пакетов и не откат назад
      if (this._inactiveAt !== null) this._due += Math.round((this._now() - this._inactiveAt) * SAMPLES_PER_MS);
      this._sent = Math.max(this._sent, this._due);
      this._needMarker = true;
      this._inactiveAt = null;
      this._pacer.add(this);
    } else {
      this._inactiveAt = this._now();
      this._pacer.remove(this);
    }
  }

  onError(error) {
    // сбой sink/источника в тике: гасим источник, дальше соединение узнает по 'error' плеера
    const playback = this._playback;
    this.detach();
    process.nextTick(() => {
      if (playback) playback.emit('error', error);
      else throw error;
    });
  }

  onTick(ticks, lateMs) {
    this._due += ticks * FRAME_SAMPLES;
    const counters = this.counters;
    if (lateMs > LATE_MS) counters.lateTicks++;
    const sink = this._sink;
    if (!sink || !sink.ready) {
      // нет открытого трека: кадры не теряем, время пропускаем, хвост слать некуда
      this._sent = this._due;
      this._needMarker = true;
      if (!this._playback || this._paused) this._silentRun = SILENT_RUN;
      this._update();
      return;
    }
    if (this._due - this._sent > MAX_LAG_SAMPLES) {
      this._sent = this._due - FRAME_SAMPLES;
      counters.resyncs++;
    }
    let burst = 0; // сэмплов, реально ушедших за это пробуждение
    let underrun = false;
    while (this._sent < this._due && burst < MAX_BURST_SAMPLES) {
      const playback = this._playback && !this._paused ? this._playback : null;
      let frame = playback ? playback.take() : null;
      if (!frame && playback?.ended) {
        // источник доигран: событие вне цикла пейсера, дальше — хвост тишины
        this._playback = null;
        playback.onChange = null;
        playback.stop();
        setImmediate(() => this.emit('idle', playback));
        continue;
      }
      if (!frame && playback?.started) {
        // underrun играющего источника: дыра во времени, как в Python; жёсткая тишина вместо PLC слушателю ни к чему
        underrun = true;
        this._sent = this._due;
        this._needMarker = true;
        break;
      }
      if (!frame) {
        if (this._silentRun >= SILENT_RUN) {
          this._sent = this._due;
          this._needMarker = true;
          break;
        }
        frame = TAIL_FRAME;
      }
      const at = this._sent;
      this._sent += frame.samples;
      if (frame.silent) {
        if (this._silentRun >= SILENT_RUN) {
          counters.silentSkipped++;
          this._needMarker = true;
          continue;
        }
        this._silentRun++;
      } else {
        this._silentRun = 0;
      }
      const ok = sink.send(frame.payload, at, frame.silent, this._needMarker);
      this._needMarker = false;
      if (ok) {
        counters.packetsSent++;
        counters.bytesSent += frame.payload.length;
      } else {
        counters.drops++;
      }
      burst += frame.samples;
    }
    if (underrun) counters.underruns++;
    if (burst > FRAME_SAMPLES) counters.bursts++;
    this._update();
  }
}

module.exports = { Sender, createCounters, TAIL_FRAME, SILENT_RUN };
