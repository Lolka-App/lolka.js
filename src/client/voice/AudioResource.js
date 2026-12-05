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
    /** Сколько миллисекунд ресурса уже опубликовано плеером. */
    this.playbackDuration = 0;
    /** Принимается для совместимости: хвост тишины у каждого канала свой, всегда 5 кадров. */
    this.silencePaddingFrames = silencePaddingFrames;
    this.edges = [];
    this._playback = playback;
    this._onChange = null;
    this._onError = null;
    playback.onChange = () => this._onChange?.();
    playback.on('error', error => this._onError?.(error));
  }

  /** Поток Opus-пакетов, из которого читает ресурс. */
  get playStream() {
    return this._playback.stream;
  }

  /** Накопилось достаточно кадров (или источник уже закончился). */
  get started() {
    return this._playback.started;
  }

  get readable() {
    return !this._playback.finished && (!this._playback.ended || this._playback.queued > 0);
  }

  get ended() {
    return this._playback.finished || (this._playback.ended && this._playback.queued === 0);
  }

  get queued() {
    return this._playback.queued;
  }

  /** Следующий кадр или null. @internal */
  _read() {
    const frame = this._playback.take();
    if (frame) this.playbackDuration += frame.samples / SAMPLES_PER_MS;
    return frame;
  }

  /** Источник доигран и в буфере пусто. @internal */
  get _drained() {
    return this._playback.ended && this._playback.queued === 0;
  }

  /** Остановить чтение и разобрать источник. @internal */
  _destroy() {
    this._onChange = null;
    this._playback.onChange = null;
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
