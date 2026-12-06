'use strict';

// Работа с routerRtpCapabilities голосового сервера: Opus и расширения заголовка берутся из них,
// PT и id расширений не хардкодятся (PT назначает сервер).

const URI_MID = 'urn:ietf:params:rtp-hdrext:sdes:mid';
const URI_LEVEL = 'urn:ietf:params:rtp-hdrext:ssrc-audio-level';

// Параметры Opus, которые продюсер объявляет серверу и пишет в SDP: stereo/sprop-stereo
// доходят до консьюмеров, usedtx нужен, потому что в паузе и тишине пакетов нет.
const OPUS_SEND_PARAMETERS = Object.freeze({ minptime: 10, useinbandfec: 1, usedtx: 1, 'sprop-stereo': 1, stereo: 1 });

/**
 * @param {Object} routerRtpCapabilities ответ getRouterRtpCapabilities
 * @returns {{ codec: Object, pt: number, midId: number, levelId: number, midExt: Object, levelExt: Object }}
 */
function opusFromCaps(routerRtpCapabilities) {
  const codecs = routerRtpCapabilities?.codecs ?? [];
  const extensions = routerRtpCapabilities?.headerExtensions ?? [];
  const codec = codecs.find(c => String(c.mimeType).toLowerCase() === 'audio/opus');
  if (!codec) throw new Error('voice server does not offer the Opus codec');
  const ext = uri => extensions.find(e => e.kind === 'audio' && e.uri === uri);
  const midExt = ext(URI_MID);
  const levelExt = ext(URI_LEVEL);
  if (!midExt || !levelExt) throw new Error('voice server does not offer the mid / ssrc-audio-level RTP extensions');
  return { codec, pt: codec.preferredPayloadType, midId: midExt.preferredId, levelId: levelExt.preferredId, midExt, levelExt };
}

/**
 * rtpCapabilities для `consume`: Opus как в router caps и расширения mid и ssrc-audio-level,
 * в том же виде, что шлёт клиент голоса (Rust-SFU валидирует строго).
 */
function recvCapabilities(opus) {
  return {
    codecs: [{ ...opus.codec, rtcpFeedback: [] }],
    headerExtensions: [opus.midExt, opus.levelExt],
  };
}

/** rtpParameters для `produce`. */
function produceRtpParameters({ opus, ssrc, cname, mid = '0', parameters = OPUS_SEND_PARAMETERS }) {
  return {
    mid,
    codecs: [
      { mimeType: 'audio/opus', payloadType: opus.pt, clockRate: 48000, channels: 2, parameters: { ...parameters }, rtcpFeedback: [] },
    ],
    headerExtensions: [
      { uri: URI_MID, id: opus.midId, encrypt: false, parameters: {} },
      { uri: URI_LEVEL, id: opus.levelId, encrypt: false, parameters: {} },
    ],
    encodings: [{ ssrc }],
    rtcp: { cname, reducedSize: true },
  };
}

module.exports = { URI_MID, URI_LEVEL, OPUS_SEND_PARAMETERS, opusFromCaps, recvCapabilities, produceRtpParameters };
