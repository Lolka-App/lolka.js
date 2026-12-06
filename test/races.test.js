'use strict';

// Гонки с асинхронными событиями ядра: событие приходит после того, как JS уже сменил состояние.
// Устаревшие события (прежнее поколение, чужой token) вбрасываются в маршрутизатор руками.

const assert = require('node:assert/strict');
const { describe, it, before, after, afterEach } = require('node:test');
const { createAudioPlayer, AudioPlayerStatus } = require('../src/client/voice/AudioPlayer');
const { createAudioResource } = require('../src/client/voice/AudioResource');
const f = require('./fakes');

let restore;
before(() => {
  restore = f.useFakeSessions();
});
afterEach(async () => {
  await f.cleanup();
  assert.equal(f.router.holds, 0, 'a test leaked a loop hold');
  assert.equal(f.router.routeCount, 0, 'a test leaked a route');
});
after(async () => {
  restore();
  f.core.testing.useManualClock(null);
  await f.core.shutdown(3000);
});

const resourceOf = (count, options) => createAudioResource(f.opusStream(count, options), { inputType: 'opus' });
const statusOf = player => player.state.status;

async function room(player) {
  const made = await f.readyConn();
  made.subscription = made.connection.subscribe(player);
  return made;
}

function rig(options) {
  const player = f.makePlayer(createAudioPlayer, options);
  const log = [];
  player.on('stateChange', (o, n) => log.push(`${o.status}>${n.status}`));
  return { player, log };
}

describe('races between native events and JS state', () => {
  it('play(next) in the idle handler starts the next resource and is not replaced by the previous end', async () => {
    const { player, log } = rig();
    await room(player);
    const second = resourceOf(40);
    let first = resourceOf(20);
    player.once('idle', () => player.play(second));
    player.play(first);
    await f.tickUntil(() => player.state.resource === second && statusOf(player) === AudioPlayerStatus.Playing, 100);
    assert.equal(player.state.resource, second);
    await f.tickUntil(() => log.filter(e => e.endsWith('>idle')).length === 2, 200);
    assert.equal(first.ended, true);
    assert.equal(second.ended, true);
  });

  it('stop() and play() between the tick and the delivery of the end event: the old end does not idle the new resource', async () => {
    const { player, log } = rig();
    await room(player);
    const first = resourceOf(25);
    player.play(first);
    await f.tick(2);
    // доиграть до конца в ядре, но событие ещё не доставлено: тик без barrier и settle
    for (let i = 0; i < 40; i++) f.clock.advance(20);
    const second = resourceOf(300);
    player.stop();
    player.play(second);
    await f.flush();
    await f.settle();
    assert.equal(player.state.resource, second);
    assert.notEqual(statusOf(player), AudioPlayerStatus.Idle);
    assert.equal(log.filter(e => e === 'playing>idle').length, 1, 'only the explicit stop');
  });

  it('replacing the resource between the tick and the delivery of started does not play the old one', async () => {
    const { player } = rig();
    await room(player);
    const first = createAudioResource(f.opusStream(300, { end: false }), { inputType: 'opus' });
    player.play(first);
    const second = resourceOf(100);
    player.play(second);
    await f.tick(3);
    assert.equal(player.state.resource, second);
    assert.equal(first.ended, true);
    assert.equal(statusOf(player), AudioPlayerStatus.Playing);
  });

  it('subscribe and unsubscribe with events in flight leave the player consistent', async () => {
    const { player } = rig();
    const a = await room(player);
    const b = await f.readyConn();
    player.play(resourceOf(300));
    await f.tick(5);
    for (let i = 0; i < 20; i++) f.clock.advance(20);
    const sub = b.connection.subscribe(player);
    sub.unsubscribe();
    b.connection.subscribe(player);
    await f.flush();
    await f.settle();
    await f.tick(10);
    assert.equal(player.subscribers.length, 2);
    assert.equal(statusOf(player), AudioPlayerStatus.Playing);
    a.connection.destroy();
    await f.tick(5);
    assert.equal(player.subscribers.length, 1);
    assert.equal(statusOf(player), AudioPlayerStatus.Playing);
  });

  it('feed_playable after stop() is ignored', async () => {
    const { player, log } = rig();
    const a = await room(player);
    player.play(resourceOf(300));
    await f.tick(5);
    a.connection.pause();
    player.stop();
    await f.flush();
    await f.settle();
    a.connection.resume();
    await f.tick(5);
    assert.equal(statusOf(player), AudioPlayerStatus.Idle);
    assert.deepEqual(log.slice(-1), ['playing>idle']);
  });

  it('a stale writable event of the old generation does not resume the new stream', async () => {
    const made = await f.readyConn();
    const first = made.connection;
    first.play(f.opusStream(300), { inputType: 'opus' });
    await f.tick(3);
    const oldGen = first._player._gen;
    first.play(f.opusStream(300), { inputType: 'opus' });
    await f.tick(3);
    const pump = first._playback.pump;
    const before = pump.queued;
    f.router.dispatch([['writable', first._player.id, oldGen]]);
    assert.equal(pump.queued, before, 'the event of another generation changed nothing');
    first.stop();
  });

  it('connection.play(next) in the idle handler works and the previous end does not idle the next', async () => {
    const made = await f.readyConn();
    let plays = 0;
    made.connection.on('idle', () => {
      if (++plays === 1) made.connection.play(f.opusStream(30), { inputType: 'opus' });
    });
    made.connection.play(f.opusStream(20), { inputType: 'opus' });
    assert.ok(await f.tickUntil(() => plays === 2, 300));
    assert.equal(made.connection.events.filter(e => e === 'playing').length, 2);
  });

  it('destroy() between the tick and the delivery of the end event is quiet', async () => {
    const made = await f.readyConn();
    made.connection.play(f.opusStream(10), { inputType: 'opus' });
    await f.tick(2);
    for (let i = 0; i < 30; i++) f.clock.advance(20);
    made.connection.destroy();
    await f.flush();
    await f.settle();
    assert.equal(made.connection.events.includes('idle'), false);
  });
});
