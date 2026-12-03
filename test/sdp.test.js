'use strict';

// SDP и capabilities по ответам, записанным с dev Node-SFU и Rust-SFU (test/fixtures/sfu-*.json).
// Снимки лежат рядом (sdp-<sfu>-*.txt); чтобы обновить их после осознанной правки SDP:
//   UPDATE_SNAPSHOTS=1 node --test test/sdp.test.js

const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { describe, it } = require('node:test');
const { OPUS_SEND_PARAMETERS, opusFromCaps, produceRtpParameters, recvCapabilities, URI_LEVEL, URI_MID } = require('../src/client/voice/media/caps');
const { buildRecvOffer, buildSendAnswer, fingerprintFromSdp } = require('../src/client/voice/media/sdp');

const dir = path.join(__dirname, 'fixtures');
const load = name => JSON.parse(fs.readFileSync(path.join(dir, `sfu-${name}.json`), 'utf8'));

function snapshot(name, actual) {
  const file = path.join(dir, name);
  if (process.env.UPDATE_SNAPSHOTS) fs.writeFileSync(file, actual);
  assert.equal(actual, fs.readFileSync(file, 'utf8'), `snapshot ${name} differs (UPDATE_SNAPSHOTS=1 to refresh)`);
}

for (const sfu of ['node', 'rust']) {
  describe(`SDP and caps from the ${sfu} SFU`, () => {
    const fixture = load(sfu);
    const opus = opusFromCaps(fixture.routerRtpCapabilities);

    it('takes Opus, payload type and extension ids from the router caps', () => {
      assert.equal(opus.pt, fixture.routerRtpCapabilities.codecs.find(c => c.mimeType === 'audio/opus').preferredPayloadType);
      assert.equal(opus.midExt.uri, URI_MID);
      assert.equal(opus.levelExt.uri, URI_LEVEL);
      assert.equal(typeof opus.midId, 'number');
      assert.equal(typeof opus.levelId, 'number');
    });

    it('builds the send answer', () => {
      const sdp = buildSendAnswer(fixture.sendTransport, opus, OPUS_SEND_PARAMETERS);
      snapshot(`sdp-${sfu}-send-answer.txt`, sdp);
      assert.match(sdp, /a=ice-lite/);
      assert.match(sdp, /a=setup:passive/);
      assert.match(sdp, /a=recvonly/);
      assert.match(sdp, /a=fmtp:\d+ minptime=10;useinbandfec=1;usedtx=1;sprop-stereo=1;stereo=1/);
      assert.doesNotMatch(sdp, /a=candidate:\S+ \d+ tcp/i);
      assert.match(sdp, /a=end-of-candidates/);
    });

    it('builds the recv offer with one m-section per consumer and keeps older sections first', () => {
      const first = fixture.consumer;
      const second = {
        ...first,
        id: 'consumer-2',
        producerId: 'producer-2',
        rtpParameters: { ...first.rtpParameters, mid: '1', encodings: [{ ssrc: 4242 }], rtcp: { cname: 'other', reducedSize: true } },
      };
      const section = consumer => ({ consumer, closed: false });
      const one = buildRecvOffer(fixture.recvTransport, [section(first)], 1);
      const two = buildRecvOffer(fixture.recvTransport, [section(first), section(second)], 2);
      const closed = buildRecvOffer(fixture.recvTransport, [{ consumer: first, closed: true }, section(second)], 3);
      assert.match(closed, /a=group:BUNDLE 1\r\n/);
      assert.match(closed, /m=audio 0 UDP\/TLS\/RTP\/SAVPF \d+\r\nc=IN IP4 0\.0\.0\.0\r\na=rtpmap:\d+ opus\/48000\/2\r\na=inactive\r\na=mid:0\r\n/);
      assert.equal((closed.match(/^m=audio /gm) ?? []).length, 2);
      assert.doesNotMatch(buildRecvOffer(fixture.recvTransport, [{ consumer: first, closed: true }], 4), /BUNDLE/);
      snapshot(`sdp-${sfu}-recv-offer.txt`, two);
      assert.match(one, /a=group:BUNDLE 0\r\n/);
      assert.match(two, /a=group:BUNDLE 0 1\r\n/);
      assert.equal((two.match(/^m=audio /gm) ?? []).length, 2);
      assert.match(two, /a=setup:actpass/);
      assert.match(two, /a=sendonly/);
      assert.match(two, new RegExp(`a=ssrc:${first.rtpParameters.encodings[0].ssrc} cname:`));
      assert.ok(two.indexOf(`a=ssrc:${first.rtpParameters.encodings[0].ssrc}`) < two.indexOf('a=ssrc:4242'));
    });

    it('produces consume capabilities in the shape mediasoup-client sends', () => {
      const caps = recvCapabilities(opus);
      assert.equal(caps.codecs.length, 1);
      assert.equal(caps.codecs[0].mimeType, 'audio/opus');
      assert.deepEqual(caps.codecs[0].rtcpFeedback, []);
      assert.deepEqual(caps.headerExtensions.map(e => e.uri), [URI_MID, URI_LEVEL]);
    });

    it('produces rtpParameters with stereo, DTX and the router ids', () => {
      const rtp = produceRtpParameters({ opus, ssrc: 99, cname: 'c' });
      const codec = rtp.codecs[0];
      assert.equal(codec.payloadType, opus.pt);
      assert.equal(codec.channels, 2);
      for (const key of ['sprop-stereo', 'stereo', 'usedtx', 'useinbandfec']) assert.strictEqual(codec.parameters[key], 1);
      assert.deepEqual(rtp.headerExtensions.map(e => [e.uri, e.id]), [[URI_MID, opus.midId], [URI_LEVEL, opus.levelId]]);
      assert.deepEqual(rtp.encodings, [{ ssrc: 99 }]);
      assert.equal(rtp.mid, '0');
    });
  });
}

describe('SDP helpers', () => {
  it('reads the DTLS fingerprint from a local SDP', () => {
    assert.deepEqual(fingerprintFromSdp('v=0\r\na=fingerprint:sha-256 ab:cd:ef\r\n'), { algorithm: 'sha-256', value: 'AB:CD:EF' });
    assert.throws(() => fingerprintFromSdp('v=0\r\n'));
  });

  it('fails clearly when router caps lack Opus or the extensions', () => {
    assert.throws(() => opusFromCaps({ codecs: [], headerExtensions: [] }), /Opus/);
    assert.throws(() => opusFromCaps({ codecs: [{ mimeType: 'audio/opus', preferredPayloadType: 100 }], headerExtensions: [] }), /extensions/);
  });
});
