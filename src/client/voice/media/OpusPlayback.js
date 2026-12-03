'use strict';

// Вход -> Opus-пакеты -> 20-мс кадры -> RTP через общий пейсер.
//
//   'arbitrary' (по умолчанию): путь или Readable любого формата, ffmpeg перекодирует в Ogg/Opus
//   'ogg/opus':  Ogg/Opus без ffmpeg (путь или Readable)
//   'webm/opus': WebM/Opus без ffmpeg (путь или Readable)
//   'opus':      объектный Readable с готовыми Opus-пакетами
//
// Плеер живёт отдельно от сессии отправки: при переезде на другой голосовой сервер к нему
// просто подключается новый sink, проигрывание не прерывается.

const EventEmitter = require('node:events');
const { createReadStream } = require('node:fs');
const { ensureVoiceDeps } = require('./deps');
const { toFrames } = require('./opus');
const { Pacer, TICK_MS } = require('./Pacer');

const FRAME_SAMPLES = 960;
const BUFFER_HIGH = 50; // 1 с: при полном буфере поток ставится на паузу
const BUFFER_LOW = 25;
const START_FRAMES = 5; // 100 мс вместо фиксированных 400 мс
const MAX_BURST = 3;
const MAX_LAG_FRAMES = 10;
const SILENT_RUN = 5; // столько «тихих» кадров подряд уходят в эфир, дальше пропускаем
const LATE_MS = 5;
const SAMPLES_PER_MS = 48;

const INPUT_TYPES = ['arbitrary', 'ogg/opus', 'webm/opus', 'opus'];

function createCounters() {
  return { packetsSent: 0, bytesSent: 0, underruns: 0, lateTicks: 0, bursts: 0, resyncs: 0, silentSkipped: 0, drops: 0 };
}

function ffmpegArgs(input, bitrate) {
  return [
    '-analyzeduration', '0', '-loglevel', '0',
    '-i', typeof input === 'string' ? input : 'pipe:0',
    '-vn', '-map_metadata', '-1',
    '-c:a', 'libopus', '-b:a', `${bitrate}k`, '-ar', '48000', '-ac', '2',
    '-application', 'audio', '-frame_duration', '20', '-vbr', 'on', '-fec', '1', '-packet_loss', '10',
    '-f', 'opus',
  ];
}

/**
 * Собрать цепочку потоков. Возвращает объект: `stream` отдаёт Buffer с Opus-пакетами,
 * `destroy()` разбирает цепочку (чужой Readable не уничтожается, только отсоединяется).
 */
function createSource(input, inputType, bitrate) {
  const { prism } = ensureVoiceDeps();
  const isPath = typeof input === 'string';
  if (!isPath && !(input && typeof input.pipe === 'function' && typeof input.on === 'function')) {
    throw new TypeError('play() input must be a file path or a Readable stream');
  }
  const owned = [];
  let unpipe = null;
  let stream;

  if (inputType === 'opus') {
    if (isPath) throw new TypeError("inputType 'opus' requires a Readable stream of Opus packets");
    stream = input;
  } else {
    let head;
    if (inputType === 'arbitrary') {
      head = new prism.FFmpeg({ args: ffmpegArgs(input, bitrate) });
      owned.push(head);
      if (!isPath) {
        input.pipe(head);
        unpipe = () => input.unpipe(head);
        input.on('error', onInputError);
      }
      const demuxer = new prism.opus.OggDemuxer();
      head.pipe(demuxer);
      owned.push(demuxer);
      stream = demuxer;
    } else {
      const demuxer = inputType === 'ogg/opus' ? new prism.opus.OggDemuxer() : new prism.opus.WebmDemuxer();
      owned.push(demuxer);
      if (isPath) {
        head = createReadStream(input);
        owned.push(head);
        head.on('error', onInputError);
      } else {
        head = input;
        input.on('error', onInputError);
      }
      head.pipe(demuxer);
      if (!isPath) unpipe = () => input.unpipe(demuxer);
      stream = demuxer;
    }
  }

  let errorHandler = null;
  function onInputError(error) {
    errorHandler?.(error);
  }
  return {
    stream,
    onError(handler) {
      errorHandler = handler;
      for (const s of owned) s.on('error', handler);
    },
    destroy() {
      try {
        unpipe?.();
      } catch {
        // ignore
      }
      input.off?.('error', onInputError);
      for (const s of owned) {
        try {
          s.destroy();
        } catch {
          // ignore
        }
      }
    },
  };
}

/**
 * @extends {EventEmitter}
 * События: 'idle' (источник доигран), 'error'.
 */
class OpusPlayback extends EventEmitter {
  /**
   * @param {string|import('node:stream').Readable} input
   * @param {Object} [options]
   * @param {'arbitrary'|'ogg/opus'|'webm/opus'|'opus'} [options.inputType]
   * @param {number} [options.bitrate] кбит/с, только для 'arbitrary'
   * @param {Object} [options.counters] общий объект счётчиков (переживает смену плеера)
   * @param {Pacer} [options.pacer]
   * @param {() => number} [options.now]
   */
  constructor(input, { inputType = 'arbitrary', bitrate = 128, counters = createCounters(), pacer = Pacer.shared, now } = {}) {
    super();
    if (!INPUT_TYPES.includes(inputType)) throw new TypeError(`unknown inputType: ${inputType}`);
    if (!Number.isFinite(bitrate) || bitrate < 6 || bitrate > 510) throw new RangeError('bitrate must be 6..510 kbit/s');
    this.counters = counters;
    this._pacer = pacer;
    this._now = now ?? (() => performance.now());
    this._frames = [];
    this._ended = false;
    this._started = false;
    this._paused = false;
    this._finished = false;
    this._active = false;
    this._inactiveAt = null;
    this._due = 0;
    this._sent = 0;
    this._silentRun = 0;
    this._needMarker = true;
    this._sinkPaused = false;
    this._sink = null;

    this._source = createSource(input, inputType, bitrate);
    this._source.onError(error => this._fail(error));
    const stream = this._source.stream;
    this._stream = stream;
    this._onData = chunk => this._onPacket(chunk);
    this._onClose = () => this._onEnd();
    stream.on('data', this._onData);
    stream.once('end', this._onClose);
    stream.once('close', this._onClose);
  }

  get paused() {
    return this._paused;
  }

  get finished() {
    return this._finished;
  }

  get queued() {
    return this._frames.length;
  }

  /** Подключить получателя пакетов (сессию отправки); `null` — отключить. */
  setSink(sink) {
    this._sink = sink;
    this._needMarker = true;
  }

  pause() {
    if (this._paused || this._finished) return false;
    this._paused = true;
    this._update();
    return true;
  }

  resume() {
    if (!this._paused || this._finished) return false;
    this._paused = false;
    this._update();
    return true;
  }

  /** Остановить без события 'idle'. */
  stop() {
    if (this._finished) return;
    this._finished = true;
    this._frames.length = 0;
    this._update();
    this._teardown();
  }

  _teardown() {
    this._stream.off('data', this._onData);
    this._stream.off('end', this._onClose);
    this._stream.off('close', this._onClose);
    this._source.destroy();
  }

  onError(error) {
    this._fail(error);
  }

  _fail(error) {
    if (this._finished) return;
    this.stop();
    this.emit('error', error);
  }

  _onPacket(chunk) {
    if (this._finished) return;
    for (const frame of toFrames(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk))) this._frames.push(frame);
    if (this._frames.length >= BUFFER_HIGH && !this._sinkPaused) {
      this._sinkPaused = true;
      this._stream.pause();
    }
    if (!this._started && this._frames.length >= START_FRAMES) this._begin();
  }

  _onEnd() {
    if (this._ended) return;
    this._ended = true;
    if (!this._started) this._begin();
  }

  _begin() {
    this._started = true;
    this._update();
  }

  // Плеер стоит в пейсере, пока играет: после начала буферизации, не на паузе и не закончен.
  _update() {
    const shouldRun = this._started && !this._paused && !this._finished;
    if (shouldRun === this._active) return;
    this._active = shouldRun;
    if (shouldRun) {
      // время паузы/простоя — разрыв в RTP timestamp, а не пачка пакетов
      if (this._inactiveAt !== null) this._due += Math.round((this._now() - this._inactiveAt) * SAMPLES_PER_MS);
      this._sent = this._due;
      this._needMarker = true;
      this._inactiveAt = null;
      this._pacer.add(this);
    } else {
      this._inactiveAt = this._now();
      this._pacer.remove(this);
    }
  }

  onTick(ticks, lateMs) {
    this._due += ticks * FRAME_SAMPLES;
    const counters = this.counters;
    if (lateMs > LATE_MS) counters.lateTicks++;
    const sink = this._sink;
    if (!sink || !sink.ready) {
      // нет открытого трека: кадры не теряем, время пропускаем
      this._sent = this._due;
      this._needMarker = true;
      return;
    }
    if (this._due - this._sent > FRAME_SAMPLES * MAX_LAG_FRAMES) {
      this._sent = this._due - FRAME_SAMPLES;
      counters.resyncs++;
    }
    let burst = 0;
    while (this._sent < this._due && burst < MAX_BURST) {
      const frame = this._frames.shift();
      if (!frame) {
        if (this._ended) {
          this._finish();
          return;
        }
        counters.underruns++;
        this._sent = this._due;
        this._needMarker = true;
        break;
      }
      if (this._sinkPaused && this._frames.length <= BUFFER_LOW) {
        this._sinkPaused = false;
        this._stream.resume();
      }
      const at = this._sent;
      this._sent += frame.samples;
      if (frame.silent) {
        this._silentRun++;
        if (this._silentRun > SILENT_RUN) {
          counters.silentSkipped++;
          this._needMarker = true;
          continue;
        }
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
      burst++;
    }
    if (burst > 1) counters.bursts++;
    if (this._ended && this._frames.length === 0 && this._sent >= this._due) this._finish();
  }

  _finish() {
    if (this._finished) return;
    this._finished = true;
    this._update();
    this._teardown();
    this.emit('idle');
  }
}

module.exports = { OpusPlayback, createCounters, TICK_MS, INPUT_TYPES };
