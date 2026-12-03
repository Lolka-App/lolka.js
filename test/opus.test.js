'use strict';

const assert = require('node:assert/strict');
const { describe, it } = require('node:test');
const { opusPacketInfo, parseOpusPacket, splitOpusPacket, isSilentOpus, isOpusHeader, toFrames } = require('../src/client/voice/media/opus');

const toc = (config, code) => (config << 3) | code;
const bytes = (n, fill = 1) => Buffer.alloc(n, fill);

describe('opus TOC', () => {
  it('maps every config to its frame duration', () => {
    const expected = [
      ...[480, 960, 1920, 2880, 480, 960, 1920, 2880, 480, 960, 1920, 2880], // SILK
      ...[480, 960, 480, 960], // Hybrid
      ...[120, 240, 480, 960, 120, 240, 480, 960, 120, 240, 480, 960, 120, 240, 480, 960], // CELT
    ];
    for (let config = 0; config < 32; config++) {
      assert.equal(opusPacketInfo(Buffer.from([toc(config, 0), 1, 2]))?.frameSamples, expected[config], `config ${config}`);
    }
  });

  it('counts frames for code 0, 1, 2 and 3', () => {
    assert.equal(opusPacketInfo(Buffer.concat([Buffer.from([toc(31, 0)]), bytes(10)])).frameCount, 1);
    assert.equal(opusPacketInfo(Buffer.concat([Buffer.from([toc(31, 1)]), bytes(10)])).frameCount, 2);
    assert.equal(opusPacketInfo(Buffer.concat([Buffer.from([toc(31, 2), 4]), bytes(10)])).frameCount, 2);
    assert.equal(opusPacketInfo(Buffer.concat([Buffer.from([toc(31, 3), 3]), bytes(9)])).frameCount, 3);
  });

  it('returns null for malformed packets', () => {
    assert.equal(opusPacketInfo(Buffer.alloc(0)), null);
    assert.equal(opusPacketInfo(Buffer.concat([Buffer.from([toc(31, 1)]), bytes(9)])), null); // нечётный размер
    assert.equal(opusPacketInfo(Buffer.from([toc(31, 3)])), null);
    assert.equal(opusPacketInfo(Buffer.concat([Buffer.from([toc(31, 2), 200]), bytes(10)])), null); // длина больше пакета
  });

  it('splits 3x20 ms CELT (code 3, CBR) into single code-0 packets with the original frame bytes', () => {
    const frames = [bytes(5, 1), bytes(5, 2), bytes(5, 3)];
    const packet = Buffer.concat([Buffer.from([toc(31, 3), 3]), ...frames]);
    const parts = splitOpusPacket(packet);
    assert.equal(parts.length, 3);
    parts.forEach((part, i) => {
      assert.equal(part[0], toc(31, 0));
      assert.deepEqual(part.subarray(1), frames[i]);
    });
  });

  it('splits VBR code 3 with padding and drops the padding', () => {
    const frames = [bytes(3, 1), bytes(7, 2), bytes(4, 3)];
    // M=3, VBR, padding: байт длины паддинга 2, длины двух первых кадров, кадры, 2 байта паддинга
    const packet = Buffer.concat([Buffer.from([toc(31, 3), 0x80 | 0x40 | 3, 2, 3, 7]), ...frames, Buffer.alloc(2)]);
    const parts = splitOpusPacket(packet);
    assert.equal(parts.length, 3);
    assert.deepEqual(parts.map(p => p.length - 1), [3, 7, 4]);
    assert.deepEqual(parts[1].subarray(1), frames[1]);
  });

  it('splits code 1 and code 2 packets of 20 ms frames', () => {
    const c1 = splitOpusPacket(Buffer.concat([Buffer.from([toc(31, 1)]), bytes(4, 1), bytes(4, 2)]));
    assert.deepEqual(c1.map(p => [...p]), [[toc(31, 0), 1, 1, 1, 1], [toc(31, 0), 2, 2, 2, 2]]);
    const c2 = splitOpusPacket(Buffer.concat([Buffer.from([toc(31, 2), 2]), bytes(2, 1), bytes(6, 2)]));
    assert.deepEqual(c2.map(p => p.length), [3, 7]);
  });

  it('does not split a single SILK 60 ms packet or 10 ms frames', () => {
    const silk60 = Buffer.concat([Buffer.from([toc(3, 0)]), bytes(40)]);
    assert.deepEqual(splitOpusPacket(silk60), [silk60]);
    assert.equal(opusPacketInfo(silk60).frameSamples, 2880);
    const celt10 = Buffer.concat([Buffer.from([toc(30, 1)]), bytes(8)]);
    assert.deepEqual(splitOpusPacket(celt10), [celt10]);
  });

  it('keeps unparseable packets as one 20 ms frame', () => {
    const broken = Buffer.concat([Buffer.from([toc(31, 1)]), bytes(9)]);
    assert.deepEqual(toFrames(broken), [{ payload: broken, samples: 960, silent: false }]);
  });

  it('recognises silence', () => {
    assert.equal(isSilentOpus(Buffer.from([0xf8, 0xff, 0xfe])), true);
    assert.equal(isSilentOpus(Buffer.from([0xf8])), true);
    assert.equal(isSilentOpus(Buffer.from([0xf8, 0xff, 0xfe, 0x00])), false);
    assert.equal(toFrames(Buffer.from([0xf8, 0xff, 0xfe]))[0].silent, true);
  });

  it('skips OpusHead and OpusTags', () => {
    const head = Buffer.concat([Buffer.from('OpusHead'), bytes(11)]);
    const tags = Buffer.concat([Buffer.from('OpusTags'), bytes(20)]);
    assert.equal(isOpusHeader(head), true);
    assert.deepEqual(toFrames(head), []);
    assert.deepEqual(toFrames(tags), []);
    assert.equal(parseOpusPacket(Buffer.from([toc(31, 0), 1])) !== null, true);
  });
});
