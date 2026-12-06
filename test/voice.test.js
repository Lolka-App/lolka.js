'use strict';

// Уровень соединения: VoiceConnection на поддельной сессии (FakeSession поверх настоящего SendPlayer).
// Здесь жизненный цикл: старт, rejoin, переезды, kick grace, destroy, приём через сессию.

const assert = require('node:assert/strict');
const { describe, it, before, after, afterEach } = require('node:test');
const { createAudioPlayer } = require('../src/client/voice/AudioPlayer');
const f = require('./fakes');

const { VoiceConnection } = f;
const GRACE = 50;
const originalGrace = VoiceConnection.kickGraceMs;

let restore;
before(() => {
  restore = f.useFakeSessions();
  VoiceConnection.kickGraceMs = GRACE;
});
afterEach(async () => {
  f.FakeSession.onCreate = null;
  await f.cleanup();
  assert.equal(f.router.holds, 0, 'a test leaked a loop hold');
  assert.equal(f.router.routeCount, 0, 'a test leaked a route');
});
after(async () => {
  restore();
  VoiceConnection.kickGraceMs = originalGrace;
  f.core.testing.useManualClock(null);
  await f.core.shutdown(3000);
});

const parsed = sink => sink.take().map(p => f.core.testing.parseRtp(p));
const voiced = sink => parsed(sink).filter(p => !f.isSilent(p.payload));
const sessions = () => f.FakeSession.instances;
const server = (made, endpoint, token = 't1') => made.methods.onVoiceServerUpdate({ token, endpoint });

describe('VoiceConnection lifecycle', () => {
  it('starts with the endpoint and token of the voice server update and announces ready once', async () => {
    const made = await f.readyConn();
    const [session] = sessions();
    assert.equal(session.options.endpoint, 'ws://a');
    assert.equal(session.options.token, 't1');
    assert.equal(session.options.player, made.connection._player);
    assert.equal(session.options.receive, false);
    assert.equal(made.connection.state, 'ready');
    assert.deepEqual(made.connection.events, ['ready']);
    assert.equal(made.sent[0].op, 4);
    assert.equal(made.sent[0].d.channel_id, '10');
  });

  it('destroys and can be re-joined after a failed initial start', async () => {
    f.FakeSession.onCreate = s => {
      s.startError = new Error('no sfu');
    };
    const owner = {};
    const guildId = 'reuse-error';
    const first = f.makeConn({ guildId, join: true, owner });
    server(first, 'ws://a');
    await assert.rejects(first.connection.awaitReady(2000), /no sfu/);
    assert.equal(first.connection.state, 'destroyed');
    assert.ok(first.sent.some(p => p.d?.channel_id === null));
    f.FakeSession.onCreate = null;
    const second = f.makeConn({ guildId, join: true, owner, state: false });
    assert.notEqual(second.connection, first.connection);
    assert.equal(second.connection.state, 'connecting');
  });

  it('reuses a live connection per client and guild through rejoin', () => {
    const owner = {};
    const first = f.makeConn({ guildId: 'reuse', join: true, owner });
    const second = f.makeConn({ guildId: 'reuse', join: true, owner });
    assert.equal(second.connection, first.connection);
    assert.equal(first.sent.length, 2);
    assert.equal(first.sent[1].op, 4);
    const foreign = f.makeConn({ guildId: 'reuse', join: true, owner: {} });
    assert.notEqual(foreign.connection, first.connection);
    first.connection.destroy();
    const again = f.makeConn({ guildId: 'reuse', join: true, owner });
    assert.notEqual(again.connection, first.connection);
  });

  it('rejoin updates mute and deaf and fails after destroy', async () => {
    const made = await f.readyConn();
    assert.equal(made.connection.rejoin({ selfMute: true, selfDeaf: true }), true);
    assert.deepEqual(made.sent.at(-1).d, { guild_id: made.connection.guildId, channel_id: '10', self_mute: true, self_deaf: true });
    made.connection.destroy();
    assert.throws(() => made.connection.rejoin(), /destroyed/);
  });

  it('destroys after a kick with no move, and after an unexpected session close', async () => {
    const kicked = await f.readyConn();
    kicked.session.kick('kicked');
    await f.sleep(10);
    assert.equal(kicked.connection.state, 'ready');
    await f.sleep(GRACE + 60);
    assert.equal(kicked.connection.state, 'destroyed');
    assert.ok(kicked.sent.some(p => p.d?.channel_id === null));

    const closed = await f.readyConn();
    closed.session.kick('disconnected');
    await f.sleep(GRACE + 60);
    assert.equal(closed.connection.state, 'destroyed');
  });

  it('a kick followed by a move to another server within the grace period keeps the connection', async () => {
    const made = await f.readyConn();
    const [old] = sessions();
    old.kick('kicked');
    server(made, 'ws://b');
    await f.waitFor(() => sessions().length === 2 && sessions()[1].started);
    await f.sleep(GRACE + 60);
    assert.equal(made.connection.state, 'ready');
    assert.equal(made.connection.events.filter(e => e === 'ready').length, 1);
  });

  it('a kick from the old session after a migration is ignored', async () => {
    const made = await f.readyConn();
    const [old] = sessions();
    server(made, 'ws://b');
    await f.waitFor(() => sessions().length === 2 && sessions()[1].started);
    old.kick('kicked');
    await f.sleep(GRACE + 60);
    assert.equal(made.connection.state, 'ready');
  });

  it('a token-only update does not restart the session; a new endpoint or a new room does', async () => {
    const made = await f.readyConn();
    server(made, undefined, 't2');
    await f.sleep(20);
    assert.equal(sessions().length, 1);
    assert.equal(made.connection.token, 't2');
    server(made, 'ws://a', 't2');
    await f.sleep(20);
    assert.equal(sessions().length, 1, 'the same endpoint');
    made.methods.onVoiceStateUpdate({ session_id: 's', channel_id: '11' });
    server(made, 'ws://a', 't3');
    await f.waitFor(() => sessions().length === 2);
    assert.equal(sessions()[1].options.token, 't3');
    assert.equal(made.connection.channelId, '11');
  });

  it('migrates to a new server: old session closed, one ready, sound continues in the new session', async () => {
    const made = await f.readyConn();
    const [old] = sessions();
    made.connection.play(f.opusStream(300), { inputType: 'opus' });
    await f.tick(10);
    assert.ok(voiced(old.sink).length >= 5);
    server(made, 'ws://b');
    await f.waitFor(() => sessions().length === 2 && sessions()[1].started);
    assert.equal(old.closed, true);
    await f.tick(15);
    assert.ok(voiced(sessions()[1].sink).length >= 5, 'the playback goes on through the new track');
    assert.equal(made.connection.events.filter(e => e === 'ready').length, 1);
    assert.equal(made.connection.events.includes('idle'), false);
    assert.equal(made.connection.state, 'ready');
  });

  it('a subscription to a player survives a migration', async () => {
    const made = await f.readyConn();
    const player = f.makePlayer(createAudioPlayer);
    made.connection.subscribe(player);
    player.play(require('../src/client/voice/AudioResource').createAudioResource(f.opusStream(400), { inputType: 'opus' }));
    await f.tick(10);
    server(made, 'ws://b');
    await f.waitFor(() => sessions().length === 2 && sessions()[1].started);
    await f.tick(15);
    assert.ok(voiced(sessions()[1].sink).length >= 5);
    assert.equal(made.connection.subscription.player, player);
    assert.equal(player.state.status, 'playing');
  });

  it('destroy during a migration closes the session that was starting', async () => {
    const made = await f.readyConn();
    let open;
    f.FakeSession.onCreate = s => {
      s.startGate = new Promise(resolve => {
        open = resolve;
      });
    };
    server(made, 'ws://b');
    await f.waitFor(() => sessions().length === 2);
    made.connection.destroy();
    open();
    await f.sleep(20);
    assert.equal(sessions()[1].closed, true);
    assert.equal(sessions()[1].started, false);
    assert.equal(made.connection.state, 'destroyed');
  });

  it('a second migration during the first start supersedes it and ready stays single', async () => {
    const made = await f.readyConn();
    const gates = [];
    f.FakeSession.onCreate = s => {
      s.startGate = new Promise(resolve => gates.push(resolve));
    };
    server(made, 'ws://b');
    await f.waitFor(() => sessions().length === 2);
    server(made, 'ws://c');
    await f.waitFor(() => sessions().length === 3);
    gates.forEach(open => open());
    await f.waitFor(() => sessions()[2].started);
    assert.equal(sessions()[1].closed, true);
    assert.equal(sessions()[1].started, false, 'the superseded session never took the sender');
    assert.equal(sessions()[2].options.endpoint, 'ws://c');
    assert.equal(made.connection.state, 'ready');
    assert.equal(made.connection.events.filter(e => e === 'ready').length, 1);
  });

  it('a server update during the very first start is a migration of that start', async () => {
    let open;
    f.FakeSession.onCreate = s => {
      if (sessions().length === 1) {
        s.startGate = new Promise(resolve => {
          open = resolve;
        });
      }
    };
    const made = f.makeConn();
    server(made, 'ws://a');
    await f.waitFor(() => sessions().length === 1);
    server(made, 'ws://b');
    open();
    await made.connection.awaitReady(2000);
    assert.equal(sessions().length, 2);
    assert.equal(sessions()[1].options.endpoint, 'ws://b');
    assert.equal(sessions()[0].started, false);
  });

  it('a failed migration destroys the connection', async () => {
    const made = await f.readyConn();
    f.FakeSession.onCreate = s => {
      s.startError = new Error('no sfu');
    };
    server(made, 'ws://b');
    await f.waitFor(() => made.connection.state === 'destroyed');
    assert.ok(made.sent.some(p => p.d?.channel_id === null));
  });

  it('a voice state with no channel destroys only after the connection has seen its own join', async () => {
    const made = f.makeConn({ state: false });
    made.methods.onVoiceStateUpdate({ session_id: 's', channel_id: null });
    assert.equal(made.connection.state, 'connecting');
    made.methods.onVoiceStateUpdate({ session_id: 's', channel_id: '10' });
    made.methods.onVoiceStateUpdate({ session_id: 's', channel_id: null });
    assert.equal(made.connection.state, 'destroyed');
  });

  it('a shard disconnect tears the connection down without op 4', async () => {
    const made = await f.readyConn();
    const before = made.sent.length;
    made.methods.destroy();
    assert.equal(made.connection.state, 'destroyed');
    assert.equal(made.sent.length, before);
    assert.equal(sessions()[0].closed, true);
    assert.deepEqual(made.connection.events.slice(-1), ['destroyed']);
  });

  it('destroy stops playback, unsubscribes the player and closes the sender', async () => {
    const made = await f.readyConn();
    const player = f.makePlayer(createAudioPlayer);
    made.connection.subscribe(player);
    assert.equal(player.subscribers.length, 1);
    made.connection.destroy();
    assert.equal(player.subscribers.length, 0);
    assert.equal(made.connection._player.closed, true);
    assert.equal(sessions()[0].closed, true);
    assert.equal(made.connection.subscribe(player), undefined);
  });

  it('session events become connection events: speaking, error with a listener only', async () => {
    const made = await f.readyConn();
    const speaking = [];
    made.connection.on('speaking', (userId, on) => speaking.push([userId, on]));
    made.session.speaking('7', true);
    made.session.speaking('7', false);
    assert.deepEqual(speaking, [['7', true], ['7', false]]);
    const errors = [];
    made.connection.on('error', e => errors.push(e));
    made.session.options.onError(new Error('x'));
    assert.equal(errors.length, 1);
  });
});

describe('VoiceConnection receive', () => {
  it('receive: true is handed to the session at start; a track listener asks an existing session', async () => {
    const eager = await f.readyConn({ receive: true });
    assert.equal(eager.session.options.receive, true);

    const lazy = await f.readyConn();
    assert.equal(lazy.session.options.receive, false);
    assert.equal(lazy.session.receiveRequests, 0);
    lazy.connection.on('track', () => {});
    assert.equal(lazy.session.receiveRequests, 1);
    lazy.connection.receiver.subscribe('7').destroy();
    assert.equal(lazy.session.receiveRequests, 2, 'idempotency is the session job');
  });

  it('a track listener added before the session exists makes the session start receiving', async () => {
    const made = f.makeConn();
    made.connection.on('track', () => {});
    server(made, 'ws://a');
    await made.connection.awaitReady(2000);
    assert.equal(sessions().at(-1).options.receive, true);
  });

  it('joinVoiceChannel with receive on a live connection enables receiving', async () => {
    const owner = {};
    const first = await f.readyConn({ join: true, owner, guildId: 'rx' });
    const again = f.makeConn({ join: true, owner, guildId: 'rx', receive: true });
    assert.equal(again.connection, first.connection);
    assert.equal(first.session.receiveRequests, 1);
  });

  it('subscriptions by userId survive a migration and attach to the new tracks', async () => {
    const made = await f.readyConn();
    const stream = made.connection.receiver.subscribe('7');
    const first = made.session.addRemote({ userId: '7' });
    assert.deepEqual(first.modes, [3], 'a subscription makes the track listen');
    f.batch(first, [{ payload: Buffer.from([1, 1, 1]), sequence: 1 }]);
    server(made, 'ws://b');
    await f.waitFor(() => sessions().length === 2 && sessions()[1].started);
    assert.equal(made.connection.receiver.tracks.size, 0, 'tracks of the old session are gone');
    assert.equal(stream.readableEnded, false, 'the subscription stays');
    const second = sessions()[1].addRemote({ userId: '7' });
    f.batch(second, [{ payload: Buffer.from([2, 2, 2]), sequence: 5 }]);
    const got = [];
    stream.on('data', d => got.push([...d]));
    await f.settle();
    assert.deepEqual(got, [[1, 1, 1], [2, 2, 2]]);
  });
});
