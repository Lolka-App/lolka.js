'use strict';

// На платформе без нативного бинаря `require('lolka.js')` и всё, кроме голоса, работает, а голос даёт понятную
// ошибку LOLKA_VOICE_UNSUPPORTED со списком платформ. Платформа подменяется в подпроцессе.

const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const path = require('node:path');
const { it } = require('node:test');

const SCRIPT = `
Object.defineProperty(process, 'platform', { value: 'sunos' });
const lib = require('./src');
const out = {};
out.player = typeof lib.createAudioPlayer().play;
const attempt = (name, fn) => {
  try { fn(); out[name] = 'no error'; } catch (error) { out[name] = [error.code, error.message]; }
};
attempt('resource', () => lib.createAudioResource('/a.mp3'));
attempt('join', () => lib.joinVoiceChannel({ channelId: '1', guildId: '2', adapterCreator: () => ({ sendPayload() {}, destroy() {} }) }));
attempt('subscribe', () => lib.createAudioPlayer()._ensureFeed());
console.log(JSON.stringify(out));
`;

it('require works and every voice entry point fails with LOLKA_VOICE_UNSUPPORTED naming the platforms', () => {
  const run = spawnSync(process.execPath, ['-e', SCRIPT], { cwd: path.join(__dirname, '..'), encoding: 'utf8' });
  assert.equal(run.status, 0, run.stderr);
  const out = JSON.parse(run.stdout.trim());
  assert.equal(out.player, 'function');
  for (const name of ['resource', 'join', 'subscribe']) {
    assert.equal(out[name][0], 'LOLKA_VOICE_UNSUPPORTED', name);
    assert.match(out[name][1], /no native voice core for sunos-/, name);
    assert.match(out[name][1], /available platforms: [a-z0-9_-]+/, name);
  }
});
