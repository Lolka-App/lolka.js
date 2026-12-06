'use strict';

// Публичный приём: RemoteAudioTrack и Receiver поверх настоящего RemoteAudio слоя.

const assert = require('node:assert/strict');
const { describe, it, before, after, afterEach } = require('node:test');
const f = require('./fakes');

let restore;
before(() => {
  restore = f.useFakeSessions();
});
afterEach(f.cleanup);
after(async () => {
  restore();
  f.core.testing.useManualClock(null);
  await f.core.shutdown(3000);
});

const pkt = (seq, byte = seq) => ({ payload: Buffer.from([byte, byte, byte]), sequence: seq });

describe('RemoteAudioTrack', () => {
  it("'track' carries the track, user id and producer id; the core is silent until somebody listens", async () => {
    const made = await f.readyConn();
    const seen = [];
    made.connection.on('track', (track, userId, producerId) => seen.push([track, userId, producerId]));
    const remote = made.session.addRemote({ userId: '7', producerId: 'p9' });
    assert.equal(seen.length, 1);
    assert.equal(seen[0][1], '7');
    assert.equal(seen[0][2], 'p9');
    const track = seen[0][0];
    assert.equal(track.readyState, 'live');
    assert.equal(made.connection.receiver.tracks.get('p9'), track);
    assert.deepEqual(remote.modes, [], 'no listener, no mode change: the core does not wake JS');
    assert.equal(remote.listening, false);
  });

  it("the mode is OPUS only while there is a 'packet' listener or a stream", async () => {
    const made = await f.readyConn();
    let track;
    made.connection.on('track', t => {
      track = t;
    });
    const remote = made.session.addRemote();
    const onPacket = () => {};
    track.on('packet', onPacket);
    assert.deepEqual(remote.modes, [3]);
    track.on('packet', () => {});
    assert.deepEqual(remote.modes, [3], 'a second listener changes nothing');
    track.off('packet', onPacket);
    assert.equal(remote.listening, true, 'one listener is left');
    track.removeAllListeners('packet');
    assert.equal(remote.listening, false);
    const stream = track.createReadStream();
    assert.equal(remote.listening, true);
    stream.destroy();
    assert.equal(remote.listening, false);
    assert.deepEqual(remote.modes, [3, 0, 3, 0]);
  });

  it("'packet' fires once per packet of a batch with sequence, timestamp and ssrc; payloads are slices of one buffer", async () => {
    const made = await f.readyConn();
    let track;
    made.connection.on('track', t => {
      track = t;
    });
    const remote = made.session.addRemote({ ssrc: 4242 });
    const got = [];
    track.on('packet', (opus, info) => got.push([opus, info]));
    f.batch(remote, [pkt(1), pkt(2), pkt(3)]);
    assert.equal(got.length, 3);
    assert.deepEqual(got.map(([opus]) => [...opus]), [[1, 1, 1], [2, 2, 2], [3, 3, 3]]);
    assert.deepEqual(got.map(([, info]) => info.sequence), [1, 2, 3]);
    assert.equal(got[0][1].ssrc, 4242);
    assert.equal(got[0][1].timestamp, 960);
    assert.equal(got[0][0].buffer, got[1][0].buffer, 'no copies');
  });

  it('a stream gets the packets, ends with the track and drops are counted on overflow', async () => {
    const made = await f.readyConn();
    let track;
    made.connection.on('track', t => {
      track = t;
    });
    const remote = made.session.addRemote();
    const stream = track.createReadStream();
    const chunks = Array.from({ length: 250 }, (_, i) => pkt(i + 1, i & 0xff));
    f.batch(remote, chunks);
    assert.equal(stream.readableLength, 200, 'the buffer holds twice the high-water mark');
    assert.equal(track.dropped, 50);
    remote.dropped = 7;
    assert.equal(track.dropped, 57, 'native drops add up');
    const ended = new Promise(resolve => stream.once('end', resolve));
    stream.resume();
    made.session.endRemote(remote);
    await ended;
    assert.equal(track.readyState, 'ended');
    assert.equal(track.createReadStream().readableEnded || track.readyState === 'ended', true);
  });

  it('stop() ends the track and switches the core off', async () => {
    const made = await f.readyConn();
    let track;
    made.connection.on('track', t => {
      track = t;
    });
    const remote = made.session.addRemote();
    track.on('packet', () => {});
    const ended = [];
    track.on('ended', () => ended.push(1));
    track.stop();
    assert.deepEqual(ended, [1]);
    assert.equal(remote.listening, false);
    track.stop();
    assert.deepEqual(ended, [1], 'idempotent');
    f.batch(remote, [pkt(1)]);
  });

  it('consumerId and ssrc follow the remote when the receive transport is rebuilt', async () => {
    const made = await f.readyConn();
    let track;
    made.connection.on('track', t => {
      track = t;
    });
    const remote = made.session.addRemote({ ssrc: 100 });
    assert.equal(track.ssrc, 100);
    remote.ssrc = 200;
    remote.consumerId = 'c-new';
    assert.equal(track.ssrc, 200);
    assert.equal(track.consumerId, 'c-new');
  });
});

describe('RemoteAudioTrack listeners', () => {
  it('removeAllListeners() keeps receiving switchable: the hooks come back and the mode follows the listeners', async () => {
    const made = await f.readyConn();
    let track;
    made.connection.on('track', t => {
      track = t;
    });
    const remote = made.session.addRemote();
    track.on('packet', () => {});
    assert.equal(remote.listening, true);
    track.removeAllListeners();
    assert.equal(remote.listening, false, 'no listener left');
    track.on('packet', () => {});
    assert.equal(remote.listening, true, 'a new listener switches the core on again');
    track.removeAllListeners('newListener');
    track.removeAllListeners('packet');
    assert.equal(remote.listening, false);
    track.on('packet', () => {});
    assert.equal(remote.listening, true, 'the hooks were reinstalled after removeAllListeners(newListener)');
    const stream = track.createReadStream();
    track.removeAllListeners();
    assert.equal(remote.listening, true, 'a stream still wants the packets');
    stream.destroy();
    assert.equal(remote.listening, false);
  });
});

describe('Receiver', () => {
  it('a participant who rejoins before the old stream is read does not crash the process', async () => {
    const uncaught = [];
    const onUncaught = error => uncaught.push(error);
    process.on('uncaughtException', onUncaught);
    try {
      const made = await f.readyConn();
      const stream = made.connection.receiver.subscribe('5');
      const first = made.session.addRemote({ userId: '5', producerId: 'p1' });
      f.batch(first, [{ payload: Buffer.from([11, 11, 11]), sequence: 1 }]);
      made.session.endRemote(first);
      await f.settle();
      assert.equal(made.connection.receiver._subscriptions.size, 0, 'finished streams are unlinked');
      const second = made.session.addRemote({ userId: '5', producerId: 'p1b' });
      f.batch(second, [{ payload: Buffer.from([22, 22, 22]), sequence: 2 }]);
      await f.settle();
      assert.deepEqual(uncaught, []);
      const chunks = [];
      stream.on('data', chunk => chunks.push(chunk[0]));
      await f.settle();
      assert.deepEqual(chunks, [11]);
    } finally {
      process.off('uncaughtException', onUncaught);
    }
  });

  it('subscribe(userId) turns receiving on and gets the packets of that user only', async () => {
    const made = await f.readyConn();
    const stream = made.connection.receiver.subscribe('7');
    assert.equal(made.session.receiveRequests, 1);
    const mine = made.session.addRemote({ userId: '7' });
    const other = made.session.addRemote({ userId: '8' });
    assert.deepEqual(mine.modes, [3]);
    assert.deepEqual(other.modes, []);
    f.batch(mine, [pkt(1), pkt(2)]);
    f.batch(other, [pkt(9)]);
    assert.equal(stream.readableLength, 2);
    assert.equal(stream.dropped, 0);
  });

  it('a subscription ends when the last live track of the user closes, not before', async () => {
    const made = await f.readyConn();
    const stream = made.connection.receiver.subscribe('7');
    const a = made.session.addRemote({ userId: '7', producerId: 'pa' });
    const b = made.session.addRemote({ userId: '7', producerId: 'pb' });
    stream.resume();
    made.session.endRemote(a);
    await f.settle();
    assert.equal(stream.readableEnded, false);
    made.session.endRemote(b);
    await f.settle();
    assert.equal(stream.readableEnded, true);
    assert.equal(made.connection.receiver.tracks.size, 0);
  });

  it('subscribe() after destroy gives a closed stream and does not ask for receiving', async () => {
    const made = await f.readyConn();
    made.connection.destroy();
    const before = made.session.receiveRequests;
    const stream = made.connection.receiver.subscribe('7');
    stream.resume();
    await f.settle();
    assert.equal(stream.readableEnded, true);
    assert.equal(made.session.receiveRequests, before);
  });

  it('destroy ends every track and every subscription', async () => {
    const made = await f.readyConn();
    const stream = made.connection.receiver.subscribe('7');
    const remote = made.session.addRemote({ userId: '7' });
    stream.resume();
    made.connection.destroy();
    await f.settle();
    assert.equal(stream.readableEnded, true);
    assert.equal(remote.listening, false);
    assert.equal(made.connection.receiver.tracks.size, 0);
  });

  it('a destroyed stream detaches from the track and the core stops listening', async () => {
    const made = await f.readyConn();
    const stream = made.connection.receiver.subscribe('7');
    const remote = made.session.addRemote({ userId: '7' });
    assert.equal(remote.listening, true);
    stream.destroy();
    assert.equal(remote.listening, false);
    assert.equal(made.connection.receiver._subscriptions.size, 0);
  });
});
