'use strict';

// Вход -> Opus-пакеты -> `SourcePump` вложенного слоя (поток пакетов -> нативный источник).
// Пейсинг, RTP и отправка – в нативном ядре; здесь только цепочка входа (ffmpeg, демуксеры).
//
//   'arbitrary' (по умолчанию): путь или Readable любого формата, ffmpeg перекодирует в Ogg/Opus
//   'raw':       путь или Readable с PCM s16le 48 кГц стерео без заголовка; ffmpeg кодирует в Opus
//   'ogg/opus':  Ogg/Opus без ffmpeg (путь или Readable)
//   'webm/opus': WebM/Opus без ffmpeg (путь или Readable)
//   'opus':      объектный Readable с готовыми Opus-пакетами
//

const { createReadStream, readdirSync } = require('node:fs');
const os = require('node:os');
const { debuglog } = require('node:util');
const { ensureVoiceDeps } = require('./deps');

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
 * Источник Opus-пакетов для плеера или соединения: цепочка входа и `SourcePump` на ней. Предбуфер до 50 пакетов,
 * backpressure и старт после 5 пакетов – в `SourcePump`, время и отправку ведёт ядро.
 *
 * Ошибка источника (ffmpeg, пользовательский Readable) не эмитится: она запоминается в `pump.error` и уходит
 * владельцу после доигрыша готовых кадров (событие конца источника).
 */
class OpusPlayback {
  /**
   * @param {string|import('node:stream').Readable} input
   * @param {Object} [options]
   * @param {'arbitrary'|'raw'|'ogg/opus'|'webm/opus'|'opus'} [options.inputType]
   * @param {number} [options.bitrate] кбит/с, только для 'arbitrary' и 'raw'
   */
  constructor(input, { inputType = 'arbitrary', bitrate = 128 } = {}) {
    if (!INPUT_TYPES.includes(inputType)) throw new TypeError(`unknown inputType: ${inputType}`);
    if (!Number.isFinite(bitrate) || bitrate < 6 || bitrate > 510) throw new RangeError('bitrate must be 6..510 kbit/s');
    const { voice } = ensureVoiceDeps();
    const source = createSource(input, inputType, bitrate);
    /** Поток Opus-пакетов, из которого читает источник. */
    this.stream = source.stream;
    /** @type {import('../_lolka_voice').SourcePump} */
    this.pump = new voice.SourcePump(source.stream, {
      afterExit: callback => source.afterExit(callback),
      destroy: () => source.destroy(),
    });
    source.onError(error => this.pump.fail(error));
  }

  /** Остановить и разобрать источник; события конца и ошибки больше не придут. */
  stop() {
    this.pump.stop();
  }
}

module.exports = { OpusPlayback, INPUT_TYPES };
