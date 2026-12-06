'use strict';

// Сборка remote SDP из ответов голосового сервера (SFU — ICE-lite). Образец логики — клиентская сборка remote SDP;
// здесь только аудио и Opus.

const { URI_MID, URI_LEVEL } = require('./caps');

function fmtpString(parameters) {
  return Object.entries(parameters)
    .map(([key, value]) => `${key}=${value}`)
    .join(';');
}

function udpCandidates(transport) {
  return (transport.iceCandidates ?? []).filter(c => String(c.protocol).toLowerCase() === 'udp');
}

function candidateAddress(c) {
  return c.ip ?? c.address;
}

function connectionLine(transport) {
  const first = udpCandidates(transport)[0];
  if (!first) throw new Error('voice server returned no UDP ICE candidates');
  const address = candidateAddress(first);
  return `c=IN ${address.includes(':') ? 'IP6' : 'IP4'} ${address}`;
}

function iceLines(transport) {
  const lines = [`a=ice-ufrag:${transport.iceParameters.usernameFragment}`, `a=ice-pwd:${transport.iceParameters.password}`];
  for (const c of udpCandidates(transport)) {
    lines.push(`a=candidate:${c.foundation} 1 udp ${c.priority} ${candidateAddress(c)} ${c.port} typ ${c.type}`);
  }
  lines.push('a=end-of-candidates', 'a=ice-options:renomination');
  return lines;
}

function fingerprintLine(transport) {
  const fingerprints = transport.dtlsParameters.fingerprints;
  const fp = fingerprints.find(f => f.algorithm === 'sha-256') ?? fingerprints[0];
  return `a=fingerprint:${fp.algorithm} ${fp.value}`;
}

/**
 * Remote answer для send-транспорта: одна m-секция recvonly, `setup:passive` — клиентом DTLS становимся мы.
 * @param {Object} transport ответ createWebRtcTransport
 * @param {{ pt: number, midId: number, levelId: number }} opus
 * @param {Object} parameters fmtp Opus
 */
function buildSendAnswer(transport, opus, parameters) {
  return (
    [
      'v=0',
      'o=lolka-voice 10000 1 IN IP4 0.0.0.0',
      's=-',
      't=0 0',
      'a=ice-lite',
      fingerprintLine(transport),
      'a=msid-semantic: WMS *',
      'a=group:BUNDLE 0',
      `m=audio 7 UDP/TLS/RTP/SAVPF ${opus.pt}`,
      connectionLine(transport),
      `a=rtpmap:${opus.pt} opus/48000/2`,
      `a=fmtp:${opus.pt} ${fmtpString(parameters)}`,
      `a=extmap:${opus.midId} ${URI_MID}`,
      `a=extmap:${opus.levelId} ${URI_LEVEL}`,
      'a=setup:passive',
      'a=mid:0',
      'a=recvonly',
      ...iceLines(transport),
      'a=rtcp-mux',
      'a=rtcp-rsize',
    ].join('\r\n') + '\r\n'
  );
}

/**
 * Remote offer для recv-транспорта: по m-секции на консьюмер (параметры — из ответа `consume`).
 * Секции только добавляются, порядок не меняется; закрытая секция остаётся как `m=audio 0` + `a=inactive`
 * и не входит в BUNDLE.
 * @param {Object} transport ответ createWebRtcTransport
 * @param {{ consumer: Object, closed: boolean }[]} sections
 * @param {number} version номер версии SDP (растёт с каждым пересогласованием)
 */
function buildRecvOffer(transport, sections, version) {
  const mids = sections.filter(section => !section.closed).map(section => section.consumer.rtpParameters.mid);
  const head = [
    'v=0',
    `o=lolka-voice 10000 ${version} IN IP4 0.0.0.0`,
    's=-',
    't=0 0',
    'a=ice-lite',
    fingerprintLine(transport),
    'a=msid-semantic: WMS *',
  ];
  if (mids.length > 0) head.push(`a=group:BUNDLE ${mids.join(' ')}`);
  const blocks = sections.map(({ consumer, closed }) => {
    const rp = consumer.rtpParameters;
    const codec = rp.codecs[0];
    if (closed) {
      return [
        `m=audio 0 UDP/TLS/RTP/SAVPF ${codec.payloadType}`,
        'c=IN IP4 0.0.0.0',
        `a=rtpmap:${codec.payloadType} opus/48000/2`,
        'a=inactive',
        `a=mid:${rp.mid}`,
        `a=ice-ufrag:${transport.iceParameters.usernameFragment}`,
        `a=ice-pwd:${transport.iceParameters.password}`,
        'a=setup:actpass',
        'a=rtcp-mux',
      ].join('\r\n');
    }
    const lines = [
      `m=audio 7 UDP/TLS/RTP/SAVPF ${codec.payloadType}`,
      connectionLine(transport),
      `a=rtpmap:${codec.payloadType} opus/48000/2`,
    ];
    if (codec.parameters && Object.keys(codec.parameters).length) {
      lines.push(`a=fmtp:${codec.payloadType} ${fmtpString(codec.parameters)}`);
    }
    for (const e of rp.headerExtensions ?? []) lines.push(`a=extmap:${e.id} ${e.uri}`);
    lines.push('a=setup:actpass', `a=mid:${rp.mid}`, 'a=sendonly', ...iceLines(transport), 'a=rtcp-mux', 'a=rtcp-rsize');
    lines.push(`a=msid:${consumer.producerId} ${consumer.id}`);
    lines.push(`a=ssrc:${rp.encodings[0].ssrc} cname:${rp.rtcp.cname}`);
    return lines.join('\r\n');
  });
  return [...head, ...blocks].join('\r\n') + '\r\n';
}

/** Отпечаток DTLS из локального SDP (для connectTransport). */
function fingerprintFromSdp(sdp) {
  const match = /a=fingerprint:(\S+) (\S+)/.exec(sdp);
  if (!match) throw new Error('local SDP has no DTLS fingerprint');
  return { algorithm: match[1].toLowerCase(), value: match[2].toUpperCase() };
}

module.exports = { buildSendAnswer, buildRecvOffer, fingerprintFromSdp, fmtpString };
