'use strict';

// Разбор Opus-пакетов по RFC 6716 §3.1–3.2: длительность кадра, число кадров, разрез на
// одиночные 20-мс пакеты без перекодирования, признак «тишины».

const SAMPLES_20MS = 960;
const MAX_SILENT_BYTES = 3;

function frameSamples(toc) {
  const config = toc >> 3;
  if (config < 12) return [480, 960, 1920, 2880][config & 3]; // SILK 10/20/40/60 мс
  if (config < 16) return [480, 960][config & 1]; // Hybrid 10/20 мс
  return [120, 240, 480, 960][config & 3]; // CELT 2.5/5/10/20 мс
}

// Длина кадра в 1–2 байтах (RFC 6716 §3.2.1); возвращает [длина, сколько байт заняла].
function readFrameLength(data, offset) {
  if (offset >= data.length) return null;
  const first = data[offset];
  if (first < 252) return [first, 1];
  if (offset + 1 >= data.length) return null;
  return [first + 4 * data[offset + 1], 2];
}

/**
 * Разобрать пакет на кадры. Возвращает null, если пакет не удалось разобрать.
 * @param {Buffer} data
 * @returns {{ toc: number, frameSamples: number, frames: Buffer[] } | null}
 */
function parseOpusPacket(data) {
  if (!data || data.length < 1) return null;
  const toc = data[0];
  const code = toc & 3;
  const samples = frameSamples(toc);
  if (code === 0) return { toc, frameSamples: samples, frames: [data.subarray(1)] };
  if (code === 1) {
    const rest = data.length - 1;
    if (rest % 2 !== 0) return null;
    return { toc, frameSamples: samples, frames: [data.subarray(1, 1 + rest / 2), data.subarray(1 + rest / 2)] };
  }
  if (code === 2) {
    const len = readFrameLength(data, 1);
    if (!len) return null;
    const start = 1 + len[1];
    if (start + len[0] > data.length) return null;
    return { toc, frameSamples: samples, frames: [data.subarray(start, start + len[0]), data.subarray(start + len[0])] };
  }
  // code 3: произвольное число кадров
  if (data.length < 2) return null;
  const count = data[1] & 0x3f;
  const vbr = Boolean(data[1] & 0x80);
  const hasPadding = Boolean(data[1] & 0x40);
  if (count === 0 || count * samples > 5760) return null;
  let offset = 2;
  let padding = 0;
  if (hasPadding) {
    for (;;) {
      if (offset >= data.length) return null;
      const b = data[offset++];
      padding += b === 255 ? 254 : b;
      if (b !== 255) break;
    }
  }
  const end = data.length - padding;
  if (end < offset) return null;
  const frames = [];
  if (vbr) {
    const lengths = [];
    for (let i = 0; i < count - 1; i++) {
      const len = readFrameLength(data, offset);
      if (!len) return null;
      lengths.push(len[0]);
      offset += len[1];
    }
    let used = 0;
    for (const len of lengths) used += len;
    if (offset + used > end) return null;
    for (const len of lengths) {
      frames.push(data.subarray(offset, offset + len));
      offset += len;
    }
    frames.push(data.subarray(offset, end));
  } else {
    const total = end - offset;
    if (total % count !== 0) return null;
    const size = total / count;
    for (let i = 0; i < count; i++) frames.push(data.subarray(offset + i * size, offset + (i + 1) * size));
  }
  return { toc, frameSamples: samples, frames };
}

/**
 * Длительность пакета.
 * @param {Buffer} data
 * @returns {{ frameSamples: number, frameCount: number } | null}
 */
function opusPacketInfo(data) {
  const parsed = parseOpusPacket(data);
  return parsed ? { frameSamples: parsed.frameSamples, frameCount: parsed.frames.length } : null;
}

/**
 * Разрезать пакет из нескольких 20-мс кадров на одиночные пакеты (TOC с code 0 + байты кадра).
 * Всё остальное (одиночные кадры, 10/40/60 мс, нераспознанное) возвращается одним элементом как есть.
 * @param {Buffer} data
 * @returns {Buffer[]}
 */
function splitOpusPacket(data) {
  const parsed = parseOpusPacket(data);
  if (!parsed || parsed.frames.length < 2 || parsed.frameSamples !== SAMPLES_20MS) return [data];
  const toc = parsed.toc & 0xfc;
  return parsed.frames.map(frame => Buffer.concat([Buffer.of(toc), frame]));
}

/** DTX-кадры (1–2 байта) и «цифровая тишина» libopus (`F8 FF FE`) — не больше 3 байт. */
function isSilentOpus(data) {
  return data.length <= MAX_SILENT_BYTES;
}

/** Служебные пакеты Ogg Opus. */
function isOpusHeader(data) {
  if (data.length < 8) return false;
  const head = data.toString('latin1', 0, 8);
  return head === 'OpusHead' || head === 'OpusTags';
}

/**
 * Пакет из источника -> кадры для отправки: { payload, samples, silent }.
 * @param {Buffer} data
 * @returns {{ payload: Buffer, samples: number, silent: boolean }[]}
 */
function toFrames(data) {
  if (isOpusHeader(data)) return [];
  return splitOpusPacket(data).map(payload => {
    const info = opusPacketInfo(payload);
    const samples = info ? info.frameSamples * info.frameCount : SAMPLES_20MS;
    return { payload, samples, silent: isSilentOpus(payload) };
  });
}

module.exports = { opusPacketInfo, parseOpusPacket, splitOpusPacket, isSilentOpus, isOpusHeader, toFrames, SAMPLES_20MS };
