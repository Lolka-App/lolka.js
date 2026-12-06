'use strict';

// Вложенный голосовой слой и бинари (src/client/voice/_lolka_voice) совпадают с MANIFEST.json.
// LOLKA_VENDORED_ROOT – проверить другой каталог (tools/check_pack.mjs запускает тест на распакованном пакете),
// LOLKA_RELEASE_CHECK=1 – требовать полный набор из 7 платформ (release.yml).

const assert = require('node:assert/strict');
const { createHash } = require('node:crypto');
const { execFileSync } = require('node:child_process');
const fs = require('node:fs');
const path = require('node:path');
const { describe, it } = require('node:test');

const REPO = path.join(__dirname, '..');
const DEFAULT_ROOT = path.join(REPO, 'src', 'client', 'voice', '_lolka_voice');
const ROOT = process.env.LOLKA_VENDORED_ROOT || DEFAULT_ROOT;
const IN_REPO = ROOT === DEFAULT_ROOT;
const RELEASE = process.env.LOLKA_RELEASE_CHECK === '1';
const PLATFORMS = ['linux-x86_64', 'linux-aarch64', 'linux-x86_64-musl', 'linux-aarch64-musl', 'macos-arm64', 'macos-x86_64', 'windows-x86_64'];
const MAX_CORE_BYTES = 12 * 1024 * 1024;
const IGNORED = new Set(['.DS_Store']);

const manifest = JSON.parse(fs.readFileSync(path.join(ROOT, 'MANIFEST.json'), 'utf8'));
const sha256 = file => createHash('sha256').update(fs.readFileSync(file)).digest('hex');

function walk(dir, base = '') {
  return fs.readdirSync(dir, { withFileTypes: true }).flatMap(entry => {
    if (IGNORED.has(entry.name)) return [];
    const rel = base ? `${base}/${entry.name}` : entry.name;
    return entry.isDirectory() ? walk(path.join(dir, entry.name), rel) : [rel];
  });
}

describe('vendored voice core', () => {
  it('every file of the manifest is there with the same sha256', () => {
    assert.ok(Object.keys(manifest.files).length > 0);
    for (const [rel, hash] of Object.entries(manifest.files)) {
      const file = path.join(ROOT, rel);
      assert.ok(fs.existsSync(file), `${rel} is missing`);
      assert.equal(sha256(file), hash, `${rel} differs from the manifest`);
    }
  });

  it('there are no files outside the manifest', () => {
    const actual = walk(ROOT).filter(rel => rel !== 'MANIFEST.json').sort();
    assert.deepEqual(actual, Object.keys(manifest.files).sort());
  });

  it('the manifest version is the layer version and the platforms are the binaries on disk', () => {
    const { VERSION } = require(path.join(ROOT, '_version.js'));
    assert.equal(manifest.version, VERSION);
    const onDisk = fs
      .readdirSync(path.join(ROOT, '_native'), { withFileTypes: true })
      .filter(entry => entry.isDirectory() && fs.existsSync(path.join(ROOT, '_native', entry.name, 'core.node')))
      .map(entry => entry.name)
      .sort();
    assert.deepEqual(onDisk, [...manifest.platforms].sort());
    assert.match(manifest.source_commit, /^[0-9a-f]{40}$/);
  });

  it('the license texts of the compiled-in components are vendored and in the manifest', () => {
    for (const name of ['openssl', 'libdatachannel', 'libjuice', 'libsrtp', 'usrsctp', 'plog', 'opus', 'node-addon-api']) {
      const rel = `LICENSES/LICENSE-${name}.txt`;
      assert.ok(rel in manifest.files, `${rel} is not in the manifest`);
      assert.ok(fs.statSync(path.join(ROOT, rel)).size > 100, `${rel} is empty`);
    }
    assert.ok('LICENSES/THIRD-PARTY.txt' in manifest.files);
    assert.equal('LICENSES/LICENSE-nanobind.txt' in manifest.files, false, 'nanobind is a Python-only component');
  });

  it('every core.node is within the size limit', () => {
    for (const key of manifest.platforms) {
      const size = fs.statSync(path.join(ROOT, '_native', key, 'core.node')).size;
      assert.ok(size > 0 && size <= MAX_CORE_BYTES, `${key}/core.node is ${size} bytes`);
    }
  });

  it('release: all 7 platforms are present', { skip: !RELEASE && 'LOLKA_RELEASE_CHECK is not set' }, () => {
    assert.deepEqual([...manifest.platforms].sort(), [...PLATFORMS].sort());
  });

  it('git tracks exactly the manifest files and MANIFEST.json (no global ignore hides a binary)', { skip: !IN_REPO && 'not the repository layer' }, () => {
    let tracked;
    try {
      tracked = execFileSync('git', ['-C', REPO, 'ls-files', '--', 'src/client/voice/_lolka_voice'], { encoding: 'utf8' });
    } catch {
      return;
    }
    const list = tracked
      .split('\n')
      .filter(Boolean)
      .map(rel => rel.slice('src/client/voice/_lolka_voice/'.length))
      .sort();
    if (list.length === 0) return; // распаковано из архива без .git
    assert.deepEqual(list, [...Object.keys(manifest.files), 'MANIFEST.json'].sort());
  });

  it('git attributes keep the layer byte for byte: -text for the directory, binary for *.node', { skip: !IN_REPO && 'not the repository layer' }, () => {
    let out;
    try {
      out = execFileSync('git', ['-C', REPO, 'check-attr', 'text', 'binary', '--', 'src/client/voice/_lolka_voice/index.js', 'src/client/voice/_lolka_voice/_native/macos-arm64/core.node'], {
        encoding: 'utf8',
      });
    } catch {
      return;
    }
    assert.match(out, /index\.js: text: unset/);
    assert.match(out, /core\.node: binary: set/);
  });

  it('the vendored layer loads the vendored core of this platform or says LOLKA_VOICE_UNSUPPORTED', () => {
    const loader = require(path.join(ROOT, '_loader.js'));
    const key = loader.platformKey();
    if (manifest.platforms.includes(key)) {
      assert.equal(loader.corePath({ base: ROOT }), path.join(ROOT, '_native', key, 'core.node'));
    } else {
      assert.throws(() => loader.corePath({ base: ROOT }), { code: 'LOLKA_VOICE_UNSUPPORTED' });
    }
  });
});
