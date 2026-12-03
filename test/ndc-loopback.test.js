'use strict';

// Два настоящих PeerConnection node-datachannel в одном процессе: наш RTP проходит SRTP и приходит
// байт-в-байт. Заодно проверка, что нативный модуль загружается на платформе CI.

const assert = require('node:assert/strict');
const { after, describe, it } = require('node:test');
const ndc = require('node-datachannel');
const { RtpStream, parseRtp } = require('../src/client/voice/media/rtp');

const waitFor = (predicate, ms, what) =>
  new Promise((resolve, reject) => {
    const started = Date.now();
    const timer = setInterval(() => {
      if (predicate()) {
        clearInterval(timer);
        resolve();
      } else if (Date.now() - started > ms) {
        clearInterval(timer);
        reject(new Error(`timeout waiting for ${what}`));
      }
    }, 10);
  });

describe('node-datachannel loopback', () => {
  after(() => ndc.cleanup());

  it('delivers our RTP byte-for-byte through SRTP', async () => {
    const a = new ndc.PeerConnection('a', { iceServers: [] });
    const b = new ndc.PeerConnection('b', { iceServers: [] });
    a.onLocalDescription((sdp, type) => b.setRemoteDescription(sdp, type));
    b.onLocalDescription((sdp, type) => a.setRemoteDescription(sdp, type));
    a.onLocalCandidate((candidate, mid) => b.addRemoteCandidate(candidate, mid));
    b.onLocalCandidate((candidate, mid) => a.addRemoteCandidate(candidate, mid));

    const ssrc = 1234;
    const audio = new ndc.Audio('0', 'SendOnly');
    audio.addOpusCodec(100);
    audio.addSSRC(ssrc, 'loopback');
    audio.parseSdpLine('a=extmap:1 urn:ietf:params:rtp-hdrext:sdes:mid');
    audio.parseSdpLine('a=extmap:6 urn:ietf:params:rtp-hdrext:ssrc-audio-level');
    const track = a.addTrack(audio);
    const received = [];
    const remotes = []; // обёртки Track надо держать: собранный GC Track перестаёт доставлять onMessage
    b.onTrack(remote => {
      remotes.push(remote);
      remote.onMessage(message => received.push(Buffer.from(message)));
    });
    a.setLocalDescription('offer');

    await waitFor(() => a.state() === 'connected' && b.state() === 'connected' && track.isOpen(), 15000, 'connection');

    const stream = new RtpStream({ pt: 100, mid: '0', midId: 1, levelId: 6, ssrc });
    const sent = [];
    for (let i = 0; i < 50; i++) {
      const packet = stream.packet(Buffer.alloc(60 + i, i), i * 960, { silent: i % 7 === 0 });
      sent.push(packet);
      track.sendMessageBinary(packet); // потеря под нагрузкой видна по счёту принятых ниже
      await new Promise(resolve => setTimeout(resolve, 5));
    }
    await waitFor(() => received.length >= 50, 5000, 'all packets');

    assert.equal(received.length, 50);
    received.forEach((packet, i) => {
      assert.deepEqual(packet, sent[i]);
      const parsed = parseRtp(packet);
      assert.equal(parsed.ssrc, ssrc);
      assert.equal(parsed.extensions.get(6)[0], i % 7 === 0 ? 127 : 30);
    });
    assert.equal(remotes.length, 1);
    a.close();
    b.close();
  });
});
