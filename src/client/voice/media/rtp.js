'use strict';

// RTP: запись исходящих пакетов (V=2, one-byte расширения 0xBEDE: mid и ssrc-audio-level)
// и разбор входящих (CSRC, расширения, padding).

const EXT_PROFILE_ONE_BYTE = 0xbede;
const LEVEL_SPEAKING = 30; // −30 dBov: заведомо выше порога −50 у AudioLevelObserver
const LEVEL_SILENT = 127; // −127 dBov

const randomU16 = () => Math.floor(Math.random() * 0x10000);
const randomU32 = () => Math.floor(Math.random() * 0x100000000);

/**
 * Собрать RTP-пакет с расширениями mid и audio level.
 * @param {Object} p
 * @param {number} p.pt Payload type
 * @param {number} p.seq Sequence number (берётся по модулю 2^16)
 * @param {number} p.timestamp RTP timestamp (по модулю 2^32)
 * @param {number} p.ssrc
 * @param {boolean} [p.marker]
 * @param {string} p.mid
 * @param {number} p.midId id расширения mid
 * @param {number} p.levelId id расширения ssrc-audio-level
 * @param {boolean} [p.silent] Уровень 127 вместо 30
 * @param {Buffer} p.payload
 * @returns {Buffer}
 */
function buildRtp({ pt, seq, timestamp, ssrc, marker = false, mid, midId, levelId, silent = false, payload }) {
  const midBuf = Buffer.from(mid);
  const extLen = 1 + midBuf.length + 2;
  const extWords = Math.ceil(extLen / 4);
  const buf = Buffer.alloc(16 + extWords * 4 + payload.length);
  buf[0] = 0x90; // V=2, X=1
  buf[1] = (marker ? 0x80 : 0) | (pt & 0x7f);
  buf.writeUInt16BE(seq & 0xffff, 2);
  buf.writeUInt32BE(timestamp >>> 0, 4);
  buf.writeUInt32BE(ssrc >>> 0, 8);
  buf.writeUInt16BE(EXT_PROFILE_ONE_BYTE, 12);
  buf.writeUInt16BE(extWords, 14);
  let o = 16;
  buf[o++] = (midId << 4) | (midBuf.length - 1);
  midBuf.copy(buf, o);
  o += midBuf.length;
  buf[o++] = (levelId << 4) | 0; // длина 1 байт
  buf[o++] = silent ? LEVEL_SILENT : LEVEL_SPEAKING;
  payload.copy(buf, 16 + extWords * 4);
  return buf;
}

/**
 * Разобрать RTP-пакет.
 * @param {Buffer} buf
 * @returns {{ pt: number, marker: boolean, sequence: number, timestamp: number, ssrc: number,
 *   extensions: Map<number, Buffer>, payload: Buffer } | null}
 */
function parseRtp(buf) {
  if (!buf || buf.length < 12 || buf[0] >> 6 !== 2) return null;
  const hasPadding = (buf[0] >> 5) & 1;
  const hasExtension = (buf[0] >> 4) & 1;
  const csrcCount = buf[0] & 0xf;
  let offset = 12 + csrcCount * 4;
  const extensions = new Map();
  if (hasExtension) {
    if (buf.length < offset + 4) return null;
    const profile = buf.readUInt16BE(offset);
    const words = buf.readUInt16BE(offset + 2);
    const start = offset + 4;
    const end = start + words * 4;
    if (end > buf.length) return null;
    if (profile === EXT_PROFILE_ONE_BYTE) {
      let p = start;
      while (p < end) {
        if (buf[p] === 0) {
          p++;
          continue;
        }
        const id = buf[p] >> 4;
        if (id === 15) break;
        const len = (buf[p] & 0xf) + 1;
        if (p + 1 + len > end) break;
        extensions.set(id, buf.subarray(p + 1, p + 1 + len));
        p += 1 + len;
      }
    } else if ((profile & 0xfff0) === 0x1000) {
      let p = start;
      while (p + 1 < end) {
        if (buf[p] === 0) {
          p++;
          continue;
        }
        const id = buf[p];
        const len = buf[p + 1];
        if (p + 2 + len > end) break;
        extensions.set(id, buf.subarray(p + 2, p + 2 + len));
        p += 2 + len;
      }
    }
    offset = end;
  }
  let end = buf.length;
  if (hasPadding) {
    const pad = buf[buf.length - 1];
    if (pad === 0 || offset + pad > buf.length) return null;
    end -= pad;
  }
  if (offset > end) return null;
  return {
    pt: buf[1] & 0x7f,
    marker: Boolean(buf[1] & 0x80),
    sequence: buf.readUInt16BE(2),
    timestamp: buf.readUInt32BE(4),
    ssrc: buf.readUInt32BE(8),
    extensions,
    payload: buf.subarray(offset, end),
  };
}

/**
 * Исходящий RTP-поток одной сессии: случайные SSRC, seq и origin timestamp. seq идёт подряд без дыр
 * (при DTX/паузе потерь у получателя нет), timestamp — origin + число отыгранных сэмплов.
 */
class RtpStream {
  constructor({ pt, mid, midId, levelId, ssrc = randomU32(), seq = randomU16(), origin = randomU32() }) {
    this.pt = pt;
    this.mid = mid;
    this.midId = midId;
    this.levelId = levelId;
    this.ssrc = ssrc >>> 0;
    this.seq = seq & 0xffff;
    this.origin = origin >>> 0;
  }

  /** @param {Buffer} payload @param {number} samples Смещение от origin в сэмплах 48 кГц */
  packet(payload, samples, { silent = false, marker = false } = {}) {
    const buf = buildRtp({
      pt: this.pt,
      seq: this.seq,
      timestamp: (this.origin + samples) >>> 0,
      ssrc: this.ssrc,
      marker,
      mid: this.mid,
      midId: this.midId,
      levelId: this.levelId,
      silent,
      payload,
    });
    this.seq = (this.seq + 1) & 0xffff;
    return buf;
  }
}

module.exports = { buildRtp, parseRtp, RtpStream, randomU32, LEVEL_SPEAKING, LEVEL_SILENT };
