'use strict';

// Сборка мусора: играющее соединение и плеер без ссылок пользователя доигрывают до конца.
// Сценарии идут в подпроцессе с --expose-gc (test/scripts/gc-run.js).

const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const path = require('node:path');
const { it } = require('node:test');

function run(scenario) {
  const out = spawnSync(process.execPath, ['--expose-gc', path.join(__dirname, 'scripts', 'gc-run.js'), scenario], {
    encoding: 'utf8',
    timeout: 60000,
  });
  assert.equal(out.status, 0, `${out.stderr}${out.stdout}`);
  return JSON.parse(out.stdout.trim().split('\n').at(-1));
}

it('a playing connection nobody references plays to the end and reports idle after gc()', () => {
  const result = run('playing');
  assert.equal(result.idle, 1);
  assert.equal(result.frames, 100);
});

it('a player nobody references, subscribed to a connection, plays out after gc()', () => {
  const result = run('broadcast');
  assert.equal(result.frames, 100);
  assert.deepEqual(result.states.slice(-1), ['idle']);
});
