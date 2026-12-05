'use strict';

// Вход -> Opus-пакеты -> 20-мс кадры. Источник кадров для Sender (отправка в пейсере — там).
//
//   'arbitrary' (по умолчанию): путь или Readable любого формата, ffmpeg перекодирует в Ogg/Opus
//   'raw':       путь или Readable с PCM s16le 48 кГц стерео без заголовка; ffmpeg кодирует в Opus
//   'ogg/opus':  Ogg/Opus без ffmpeg (путь или Readable)
//   'webm/opus': WebM/Opus без ffmpeg (путь или Readable)
//   'opus':      объектный Readable с готовыми Opus-пакетами
//

const EventEmitter = require('node:events');
const { createReadStream, readdirSync } = require('node:fs');
const os = require('node:os');
const { debuglog } = require('node:util');
const { ensureVoiceDeps } = require('./deps');
const { toFrames } = require('./opus');

const BUFFER_HIGH = 50; // 1 с: при полном буфере поток ставится на паузу
const BUFFER_LOW = 25;
const START_FRAMES = 5; // 100 мс вместо фиксированных 400 мс

const debug = debuglog('lolkajs-voice');

// ffmpeg ниже приоритета бота: при нехватке ядер он не отнимает время у отправки пакетов
const FFMPEG_NICE = 10;

const INPUT_TYPES = ['arbitrary', 'raw', 'ogg/opus', 'webm/opus', 'opus'];

function lowerPriority(child) {
  const pid = child && child.pid;
  if (!pid) return;
  let nice;
  try {
    nice = Math.min(19, os.getPriority() + FFMPEG_NICE);
    os.setPriority(pid, nice);
  } catch (error) {
    debug('ffmpeg priority not lowered: %s', error.message);
    return;
  }
  if (process.platform !== 'linux') return;
  // на Linux nice поштоковый: потоки, которые ffmpeg уже успел создать, остаются со старым значением
  let tids;
  try {
    tids = readdirSync(`/proc/${pid}/task`);
  } catch {
    return;
  }
  for (const tid of tids) {
    try {
      os.setPriority(Number(tid), nice);
    } catch {
      // поток мог завершиться
    }
  }
}

function ffmpegArgs(input, bitrate, raw) {
  return [
    '-analyzeduration', '0', '-loglevel', '0',
    ...(raw ? ['-f', 's16le', '-ar', '48000', '-ac', '2'] : []),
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
  let ffmpeg = null; // потомок ffmpeg: его неудачный выход – ошибка источника, а не тихий конец
  let exit = null;
  let destroyed = false;
  const exitWaiters = [];

  if (inputType === 'opus') {
    if (isPath) throw new TypeError("inputType 'opus' requires a Readable stream of Opus packets");
    stream = input;
    input.on('error', onInputError);
  } else {
    let head;
    if (inputType === 'arbitrary' || inputType === 'raw') {
      head = new prism.FFmpeg({ args: ffmpegArgs(input, bitrate, inputType === 'raw') });
      ffmpeg = head.process;
      ffmpeg.once('close', (code, signal) => {
        exit = { code, signal };
        for (const waiter of exitWaiters.splice(0)) waiter();
      });
      lowerPriority(head.process);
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
  const exitError = () => {
    if (exit.code === 0) return null;
    return new Error(exit.signal ? `ffmpeg was killed by signal ${exit.signal}` : `ffmpeg exited with code ${exit.code}`);
  };
  return {
    stream,
    child: ffmpeg,
    // Вызвать `callback(error|null)`, когда ffmpeg завершился (сразу, если ffmpeg не используется).
    afterExit(callback) {
      if (!ffmpeg) callback(null);
      else if (exit) callback(exitError());
      else exitWaiters.push(() => !destroyed && callback(exitError()));
    },
    onError(handler) {
      errorHandler = handler;
      for (const s of owned) s.on('error', handler);
    },
    destroy() {
      destroyed = true;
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
 * Источник кадров: буфер до 50 кадров, backpressure через pause() потока, старт после 5 кадров.
 * Время и отправку ведёт Sender; он вызывает `take()` на тиках пейсера.
 * @extends {EventEmitter}
 * События: 'error'. `onChange` вызывается, когда источник начал отдавать кадры или закончился.
 */
class OpusPlayback extends EventEmitter {
  /**
   * @param {string|import('node:stream').Readable} input
   * @param {Object} [options]
   * @param {'arbitrary'|'raw'|'ogg/opus'|'webm/opus'|'opus'} [options.inputType]
   * @param {number} [options.bitrate] кбит/с, только для 'arbitrary' и 'raw'
   */
  constructor(input, { inputType = 'arbitrary', bitrate = 128 } = {}) {
    super();
    if (!INPUT_TYPES.includes(inputType)) throw new TypeError(`unknown inputType: ${inputType}`);
    if (!Number.isFinite(bitrate) || bitrate < 6 || bitrate > 510) throw new RangeError('bitrate must be 6..510 kbit/s');
    this.onChange = null;
    this._frames = [];
    this._ended = false;
    this._started = false;
    this._finished = false;
    this._endPending = false;
    this._deferredError = null;
    this._failScheduled = false;
    this._sinkPaused = false;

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

  /** Набралось достаточно кадров (или источник уже закончился): можно отдавать. */
  get started() {
    return this._started;
  }

  get ended() {
    return this._ended;
  }

  get finished() {
    return this._finished;
  }

  /** Поток Opus-пакетов, из которого читает источник. */
  get stream() {
    return this._stream;
  }

  get queued() {
    return this._frames.length;
  }

  /** Следующий кадр или null (буфер пуст). При `ended && take() === null` источник доигран. */
  take() {
    const frame = this._frames.shift() ?? null;
    if (!frame && this._deferredError && !this._failScheduled) {
      // кадры доиграны, ffmpeg упал: ошибка вместо тихого конца (не изнутри тика)
      this._failScheduled = true;
      process.nextTick(() => this._fail(this._deferredError));
    }
    if (this._sinkPaused && this._frames.length <= BUFFER_LOW) {
      this._sinkPaused = false;
      this._stream.resume();
    }
    return frame;
  }

  /** Остановить и разобрать источник. */
  stop() {
    if (this._finished) return;
    this._finished = true;
    this._frames.length = 0;
    this._stream.off('data', this._onData);
    this._stream.off('end', this._onClose);
    this._stream.off('close', this._onClose);
    this._source.destroy();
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
    if (!this._started && this._frames.length >= START_FRAMES) {
      this._started = true;
      this.onChange?.();
    }
  }

  _onEnd() {
    if (this._ended || this._endPending) return;
    this._endPending = true;
    // конец потока при упавшем ffmpeg – ошибка источника, а не обычный конец
    this._source.afterExit(error => {
      if (this._finished) return;
      if (error) {
        // сначала доигрываем уже готовые кадры, ошибка уйдёт, когда очередь опустеет
        if (this._frames.length === 0) this._fail(error);
        else this._deferredError = error;
        return;
      }
      this._ended = true;
      this._started = true;
      this.onChange?.();
    });
  }
}

module.exports = { OpusPlayback, INPUT_TYPES };
