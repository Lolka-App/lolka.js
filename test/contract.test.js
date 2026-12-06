'use strict';

// Контракт между lolka.js и вложенным слоем против НАСТОЯЩИХ объектов слоя, а не против фейков:
// соединение создаёт настоящий VoiceSession с теми аргументами, у слоя есть всё, чем пользуется lolka.js,
// а FakeSession тестов не отстал от настоящей сессии.

const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { describe, it, before, after, afterEach } = require('node:test');
const f = require('./fakes');

const { voice } = f;

after(async () => {
  f.core.testing.useManualClock(null);
  await f.core.shutdown(3000);
});
afterEach(f.cleanup);

function sources(dir) {
  return fs.readdirSync(dir, { withFileTypes: true }).flatMap(entry => {
    const file = path.join(dir, entry.name);
    if (entry.isDirectory()) return entry.name === '_lolka_voice' ? [] : sources(file);
    return entry.name.endsWith('.js') ? [file] : [];
  });
}

describe('lolka.js against the real layer', () => {
  it('VoiceConnection creates a real VoiceSession with the arguments it passes', () => {
    const made = f.makeConn();
    const { connection } = made;
    connection.endpoint = 'ws://example.invalid:1/path';
    connection.token = 'tok';
    const session = connection._createSession();
    assert.ok(session instanceof voice.VoiceSession);
    assert.equal(session.endpoint, 'ws://example.invalid:1/path');
    assert.equal(session.token, 'tok');
    assert.equal(session.player, connection._player);
    assert.ok(connection._player instanceof voice.SendPlayer);
    assert.equal(session.receiving, false);
    assert.ok(session.consumers instanceof Map);
    assert.equal(session.transportState, null);
    for (const name of ['start', 'close', 'requestReceive']) assert.equal(typeof session[name], 'function', name);
    const eager = f.makeConn({ receive: true });
    eager.connection.endpoint = 'ws://example.invalid:1';
    eager.connection.token = 't';
    assert.equal(eager.connection._createSession()._receiveWanted, true);
  });

  it('every name lolka.js takes from the layer exists in it', () => {
    const root = path.join(__dirname, '..', 'src', 'client', 'voice');
    const used = new Set();
    for (const file of sources(root)) {
      const text = fs.readFileSync(file, 'utf8');
      for (const m of text.matchAll(/\bvoice\.(\w+)/g)) used.add(m[1]);
      for (const m of text.matchAll(/const \{([^}]+)\} = ensureVoiceDeps\(\)/g)) {
        for (const name of m[1].split(',')) assert.ok(['voice', 'prism', 'WebSocket'].includes(name.trim()), name);
      }
    }
    assert.ok(used.size >= 3, [...used].join());
    for (const name of used) assert.ok(name in voice, `layer has no ${name}`);
  });

  it('the players and the pump have every member the facade calls', () => {
    const sender = new voice.SendPlayer();
    const feed = new voice.FeedPlayer();
    try {
      for (const name of ['play', 'stop', 'follow', 'leave', 'pause', 'resume', 'attach', 'detach', 'stats', 'close']) {
        assert.equal(typeof sender[name], 'function', `SendPlayer.${name}`);
      }
      for (const name of ['closed', 'playing', 'paused', 'playable', 'feed']) assert.ok(name in sender, `SendPlayer.${name}`);
      for (const name of ['play', 'stop', 'setPaused', 'missedFrames', 'playedSamples', 'stats', 'close']) {
        assert.equal(typeof feed[name], 'function', `FeedPlayer.${name}`);
      }
      for (const name of ['playable', 'queued', 'onPlayable', 'autoPaused', 'closed']) assert.ok(name in feed, `FeedPlayer.${name}`);
      const remote = new voice.RemoteAudio({ userId: '1', producerId: 'p', consumerId: 'c', ssrc: 1 });
      for (const name of ['setListening', '_receive']) assert.equal(typeof remote[name], 'function', `RemoteAudio.${name}`);
      for (const name of ['onPackets', 'dropped', 'consumerId', 'ssrc', 'userId', 'producerId', 'announced']) {
        assert.ok(name in remote, `RemoteAudio.${name}`);
      }
      const pump = new voice.SourcePump(require('node:stream').Readable.from([]));
      for (const name of ['started', 'packets', 'queued', 'error', 'stopped', 'used', 'ended']) assert.ok(name in pump, `SourcePump.${name}`);
      pump.stop();
    } finally {
      sender.close();
      feed.close();
    }
  });

  it('FakeSession has every public member of the real VoiceSession that the connection uses', () => {
    const used = ['start', 'close', 'requestReceive', 'receiving', 'consumers', 'transportState', 'endpoint', 'token', 'player'];
    const real = new Set();
    for (let proto = voice.VoiceSession.prototype; proto && proto !== Object.prototype; proto = Object.getPrototypeOf(proto)) {
      for (const name of Object.getOwnPropertyNames(proto)) real.add(name);
    }
    const fakeProto = new Set(Object.getOwnPropertyNames(f.FakeSession.prototype));
    const fakeOwn = new Set(Object.keys(new f.FakeSession({ player: { attach() {}, detach() {} } })));
    for (const name of used) {
      if (name !== 'player') assert.ok(real.has(name), `the real VoiceSession lacks ${name}`);
      assert.ok(fakeProto.has(name) || fakeOwn.has(name), `FakeSession lacks ${name}`);
    }
    assert.ok('player' in new voice.VoiceSession({ endpoint: 'ws://x', token: 't' }), 'the real session exposes player');
  });

  it('require of the package does not load the native core', () => {
    const { spawnSync } = require('node:child_process');
    const out = spawnSync(
      process.execPath,
      ['-e', "require('./src'); const loaded = Object.keys(require.cache).filter(k => /core\\.node$|_lolka_voice/.test(k)); console.log(JSON.stringify(loaded))"],
      { cwd: path.join(__dirname, '..'), encoding: 'utf8' },
    );
    assert.equal(out.status, 0, out.stderr);
    assert.deepEqual(JSON.parse(out.stdout.trim()), []);
  });
});
