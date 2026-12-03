'use strict';

const assert = require('node:assert/strict');
const { describe, it } = require('node:test');
const { buildRtp, parseRtp, RtpStream } = require('../src/client/voice/media/rtp');

const base = { pt: 100, seq: 7, timestamp: 960, ssrc: 0xdeadbeef, mid: '0', midId: 1, levelId: 6, payload: Buffer.from([1, 2, 3, 4, 5]) };

describe('rtp', () => {
  it('writes a header with one-byte extensions for mid and audio level', () => {
    const buf = buildRtp(base);
    assert.equal(buf[0], 0x90);
    assert.equal(buf[1], 100);
    assert.equal(buf.readUInt16BE(2), 7);
    assert.equal(buf.readUInt32BE(4), 960);
    assert.equal(buf.readUInt32BE(8), 0xdeadbeef);
    assert.equal(buf.readUInt16BE(12), 0xbede);
    assert.equal(buf.length % 4, 1); // 16 + 4 * words + 5 байт payload
    const parsed = parseRtp(buf);
    assert.equal(parsed.pt, 100);
    assert.equal(parsed.ssrc, 0xdeadbeef);
    assert.equal(parsed.extensions.get(1).toString(), '0');
    assert.equal(parsed.extensions.get(6)[0], 30);
    assert.deepEqual([...parsed.payload], [1, 2, 3, 4, 5]);
  });

  it('writes level 127 for silent packets and the marker bit', () => {
    const parsed = parseRtp(buildRtp({ ...base, silent: true, marker: true }));
    assert.equal(parsed.extensions.get(6)[0], 127);
    assert.equal(parsed.marker, true);
  });

  it('aligns the extension block to 4 bytes for a longer mid', () => {
    const buf = buildRtp({ ...base, mid: '12345' });
    const parsed = parseRtp(buf);
    assert.equal(parsed.extensions.get(1).toString(), '12345');
    assert.equal(parsed.extensions.get(6)[0], 30);
    assert.deepEqual([...parsed.payload], [1, 2, 3, 4, 5]);
  });

  it('wraps seq and timestamp', () => {
    const parsed = parseRtp(buildRtp({ ...base, seq: 0x10005, timestamp: 0x100000010 }));
    assert.equal(parsed.sequence, 5);
    assert.equal(parsed.timestamp, 0x10);
  });

  it('parses CSRC, two-byte extensions and padding', () => {
    const header = Buffer.alloc(12 + 8);
    header[0] = 0x80 | 0x20 | 0x10 | 2; // V=2, P, X, CC=2
    header[1] = 111;
    header.writeUInt16BE(9, 2);
    header.writeUInt32BE(48000, 4);
    header.writeUInt32BE(77, 8);
    const ext = Buffer.from([0x10, 0x00, 0x00, 0x01, 5, 2, 0xaa, 0xbb]);
    const payload = Buffer.from([9, 8, 7]);
    const padding = Buffer.from([0, 0, 3]);
    const parsed = parseRtp(Buffer.concat([header, ext, payload, padding]));
    assert.equal(parsed.ssrc, 77);
    assert.deepEqual([...parsed.extensions.get(5)], [0xaa, 0xbb]);
    assert.deepEqual([...parsed.payload], [9, 8, 7]);
  });

  it('rejects garbage', () => {
    assert.equal(parseRtp(Buffer.alloc(4)), null);
    assert.equal(parseRtp(Buffer.alloc(20)), null);
  });

  it('RtpStream keeps seq contiguous and derives timestamp from the origin', () => {
    const stream = new RtpStream({ pt: 100, mid: '0', midId: 1, levelId: 6, ssrc: 5, seq: 0xfffe, origin: 0xfffffc00 });
    const a = parseRtp(stream.packet(Buffer.from([1]), 0));
    const b = parseRtp(stream.packet(Buffer.from([1]), 960));
    const c = parseRtp(stream.packet(Buffer.from([1]), 2 * 960 + 5000));
    assert.deepEqual([a.sequence, b.sequence, c.sequence], [0xfffe, 0xffff, 0]);
    assert.equal(a.timestamp, 0xfffffc00);
    assert.equal(b.timestamp, (0xfffffc00 + 960) >>> 0);
    assert.equal(c.timestamp, (0xfffffc00 + 6920) >>> 0);
    assert.equal(a.ssrc, 5);
  });
});
