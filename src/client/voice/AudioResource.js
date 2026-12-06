'use strict';

// Ресурс плеера в духе @discordjs/voice: обёртка над OpusPlayback (ffmpeg и демуксеры уже внутри).
// Звук не декодируется и в процессе не кодируется: Opus уходит как есть, всё остальное (включая Raw,
// PCM s16le 48 кГц стерео) кодирует ffmpeg. Поэтому inlineVolume не поддержан.

const { ensureVoiceDeps } = require('./media/deps');
const { OpusPlayback } = require('./media/OpusPlayback');

const SAMPLES_PER_MS = 48;

/** @enum {string} */
const StreamType = Object.freeze({
  Arbitrary: 'arbitrary',
  OggOpus: 'ogg/opus',
  Opus: 'opus',
  Raw: 'raw',
  WebmOpus: 'webm/opus',
});

const VOLUME_HINT = 'inlineVolume is not supported: change the volume in ffmpeg (for example with `-af volume=0.5`)';

// Тип входа по классу потока prism-media, как в @discordjs/voice (для строки всегда 'arbitrary').
function inferInputType(stream) {
  const { prism } = ensureVoiceDeps();
  if (
    stream instanceof prism.opus.Encoder ||
    stream instanceof prism.opus.OggDemuxer ||
    stream instanceof prism.opus.WebmDemuxer
  ) {
    return StreamType.Opus;
  }
  if (stream instanceof prism.opus.Decoder || stream instanceof prism.VolumeTransformer) {
    return StreamType.Raw;
  }
  return StreamType.Arbitrary;
}

class AudioResource {
  /**
   * @param {OpusPlayback} playback
   * @param {*} metadata
   * @param {number} silencePaddingFrames
   */
  constructor(playback, metadata, silencePaddingFrames) {
    /** Необязательные данные, по которым ресурс можно узнать (например, название трека). */
    this.metadata = metadata;
    /** Всегда `undefined`: громкость меняют в ffmpeg. */
    this.volume = undefined;
    /** Всегда `undefined`: кодирование в процессе не выполняется. */
    this.encoder = undefined;
    /** Плеер, который сейчас играет ресурс. */
    this.audioPlayer = undefined;
    /** Принимается для совместимости: хвост тишины у каждого канала свой, всегда 5 кадров. */
    this.silencePaddingFrames = silencePaddingFrames;
    this.edges = [];
    this._playback = playback;
    this._pump = playback.pump;
    this._played = null; // () => сэмплов 48 кГц, взятых ядром; ставит плеер при play()
    this._queued = null; // () => кадров в нативной очереди
    this._frozen = null; // миллисекунды на момент освобождения
    this._ended = false;
  }

  /** Сколько миллисекунд ресурса уже опубликовано плеером (20 мс на кадр). */
  get playbackDuration() {
    if (this._frozen !== null) return this._frozen;
    return this._played ? this._played() / SAMPLES_PER_MS : 0;
  }

  /** Поток Opus-пакетов, из которого читает ресурс. */
  get playStream() {
    return this._playback.stream;
  }

  /** Накопилось достаточно кадров (или источник уже закончился). */
  get started() {
    return this._pump.started;
  }

  get readable() {
    return !this._ended && !this._pump.stopped;
  }

  get ended() {
    return this._ended || this._pump.stopped;
  }

  /** Кадров в очереди: нативная очередь и предбуфер потока (нативный счётчик плеера уже включает предбуфер). */
  get queued() {
    return this._queued && !this._ended ? this._queued() : this._pump.queued;
  }

  /** Плеер взял ресурс: откуда читать позицию и очередь. @internal */
  _bind(played, queued) {
    this._played = played;
    this._queued = queued;
  }

  /** Зафиксировать позицию: после этого значение не меняется. @internal */
  _freeze() {
    if (this._frozen === null) this._frozen = this.playbackDuration;
  }

  /** Остановить чтение и разобрать источник. @internal */
  _destroy() {
    this._freeze();
    this._ended = true;
    this._playback.stop();
  }
}

/**
 * Создать ресурс для плеера.
 * @param {string|import('node:stream').Readable} input Путь к файлу или Readable-поток
 * @param {Object} [options]
 * @param {'arbitrary'|'raw'|'ogg/opus'|'webm/opus'|'opus'} [options.inputType] Тип входа. `'raw'` – PCM s16le
 * 48 кГц стерео без заголовка (кодирует ffmpeg). Для строки по
 * умолчанию `'arbitrary'`, для потока тип выводится по классу потока prism-media, иначе `'arbitrary'`
 * @param {*} [options.metadata] Любые данные для опознания ресурса
 * @param {number} [options.silencePaddingFrames=5] Принимается для совместимости
 * @param {number} [options.bitrate=128] Битрейт кодирования в кбит/с (только для `'arbitrary'`)
 * @returns {AudioResource}
 */
function createAudioResource(input, options = {}) {
  const { inputType: requested, metadata = null, silencePaddingFrames = 5, bitrate, inlineVolume } = options;
  if (inlineVolume) throw new TypeError(VOLUME_HINT);
  let inputType = requested;
  if (typeof input === 'string' && (inputType === undefined || inputType === StreamType.Opus || inputType === StreamType.Raw)) {
    // как в @discordjs/voice: строка – это путь, который читает ffmpeg
    inputType = StreamType.Arbitrary;
  } else if (inputType === undefined) inputType = inferInputType(input);
  const playback = new OpusPlayback(input, { inputType, bitrate });
  return new AudioResource(playback, metadata, silencePaddingFrames);
}

module.exports = { AudioResource, createAudioResource, StreamType };
