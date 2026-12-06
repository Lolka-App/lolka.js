#!/usr/bin/env node
// Проверка собранного пакета: `npm pack` -> распаковка -> вложенный слой и бинари совпадают с MANIFEST.json,
// в пакете нет лишнего и нет install-скриптов, размеры в пределах, пакет ставится и ядро грузится.
//
//   node tools/check_pack.mjs [--release] [--out <файл.tgz>]
//
// --release требует бинари всех 7 платформ (release.yml); без флага допустим неполный набор (локальная
// отладка, PR). --out: сохранить проверенный tarball (release.yml публикует именно его).

import { execFileSync, spawnSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';

const require = createRequire(import.meta.url);

const ROOT = path.join(path.dirname(fileURLToPath(import.meta.url)), '..');
const RELEASE = process.argv.includes('--release');
const OUT = process.argv.includes('--out') ? path.resolve(process.argv[process.argv.indexOf('--out') + 1]) : null;
const LAYER = 'src/client/voice/_lolka_voice';
// на Windows npm – npm.cmd: без оболочки execFileSync его не найдёт
const NPM_SHELL = process.platform === 'win32';

// Пороги = замер на полном бандле CI 3061 (ядро 20ea263) + 15%: тарболл 26 364 821 Б, распаковано 64 043 756 Б,
// самый большой core.node (linux-x86_64-musl) 10 778 832 Б.
const MAX_TARBALL = 30_400_000;
const MAX_UNPACKED = 73_700_000;
const MAX_CORE = 12_400_000;

const TOP_LEVEL = new Set(['package.json', 'README.md', 'LICENSE', 'NOTICE', 'CHANGELOG.md', 'src', 'typings']);
const REMOVED = [
  'src/client/voice/media/NativeTransport.js',
  'src/client/voice/media/Pacer.js',
  'src/client/voice/media/Sender.js',
  'src/client/voice/media/FrameRing.js',
  'src/client/voice/media/rtp.js',
  'src/client/voice/media/opus.js',
  'src/client/voice/media/sdp.js',
  'src/client/voice/media/caps.js',
  'src/client/voice/VoiceSignaling.js',
];
const INSTALL_SCRIPTS = ['preinstall', 'install', 'postinstall'];

const problems = [];
const fail = message => problems.push(message);
const step = message => console.log(`== ${message}`);

function walk(dir, base = '') {
  return fs.readdirSync(dir, { withFileTypes: true }).flatMap(entry => {
    const rel = base ? `${base}/${entry.name}` : entry.name;
    return entry.isDirectory() ? walk(path.join(dir, entry.name), rel) : [rel];
  });
}

function dirSize(dir) {
  return walk(dir).reduce((sum, rel) => sum + fs.statSync(path.join(dir, rel)).size, 0);
}

const work = fs.mkdtempSync(path.join(os.tmpdir(), 'lolkajs-pack-'));
let keep = false;
try {
  step('npm pack');
  const packed = JSON.parse(execFileSync('npm', ['pack', '--json', '--pack-destination', work], { cwd: ROOT, encoding: 'utf8', stdio: ['ignore', 'pipe', 'inherit'], shell: NPM_SHELL }));
  // npm до 11 печатает массив, новее – объект с именем пакета в ключе; имя файла лежит в поле filename
  const packedEntry = Array.isArray(packed) ? packed[0] : Object.values(packed)[0];
  if (!packedEntry?.filename) throw new Error(`npm pack --json has no filename: ${JSON.stringify(packed).slice(0, 200)}`);
  const tarball = path.join(work, packedEntry.filename);
  const unpackedDir = path.join(work, 'unpacked');
  fs.mkdirSync(unpackedDir);
  execFileSync('tar', ['-xzf', tarball, '-C', unpackedDir]);
  const pkgDir = path.join(unpackedDir, 'package');
  const pkg = JSON.parse(fs.readFileSync(path.join(pkgDir, 'package.json'), 'utf8'));

  step('contents');
  for (const entry of fs.readdirSync(pkgDir)) if (!TOP_LEVEL.has(entry)) fail(`unexpected top-level entry in the package: ${entry}`);
  const files = walk(pkgDir);
  for (const rel of REMOVED) if (files.includes(rel)) fail(`removed module is in the package: ${rel}`);
  for (const rel of files) {
    if (rel.startsWith('test/') || rel.startsWith('tools/') || rel.startsWith('.github/')) fail(`must not be packed: ${rel}`);
    if (rel.endsWith('.DS_Store') || rel.endsWith('.tgz')) fail(`must not be packed: ${rel}`);
  }
  const all = JSON.stringify(pkg);
  if (/node-datachannel/.test(all)) fail('package.json still mentions node-datachannel');
  for (const name of INSTALL_SCRIPTS) if (pkg.scripts?.[name]) fail(`install script ${name} is forbidden: the package must work with --ignore-scripts and offline`);
  if (pkg.os || pkg.cpu) fail('package.json must not restrict os/cpu: one package with every binary');
  if (pkg.engines?.node !== '>=18.20') fail(`engines.node is ${pkg.engines?.node}`);

  step('relative requires resolve');
  for (const rel of files.filter(file => file.startsWith('src/') && file.endsWith('.js'))) {
    const dir = path.dirname(path.join(pkgDir, rel));
    const text = fs.readFileSync(path.join(pkgDir, rel), 'utf8');
    for (const m of text.matchAll(/require\('(\.{1,2}\/[^']+)'\)/g)) {
      const target = path.resolve(dir, m[1]);
      const ok = [target, `${target}.js`, `${target}.json`, path.join(target, 'index.js')].some(candidate => fs.existsSync(candidate) && fs.statSync(candidate).isFile());
      if (!ok) fail(`${rel} requires a missing file: ${m[1]}`);
    }
  }

  step('layer matches MANIFEST.json (sha256, no extras, platforms)');
  const layerDir = path.join(pkgDir, LAYER);
  if (!fs.existsSync(path.join(layerDir, 'MANIFEST.json'))) {
    fail(`${LAYER}/MANIFEST.json is missing from the package`);
  } else {
    const result = spawnSync(process.execPath, ['--test', path.join(ROOT, 'test', 'vendored-core.test.js')], {
      stdio: 'inherit',
      env: { ...process.env, LOLKA_VENDORED_ROOT: layerDir, ...(RELEASE ? { LOLKA_RELEASE_CHECK: '1' } : {}) },
    });
    if (result.status !== 0) fail('the vendored layer in the package does not match its manifest');
  }

  step('sizes');
  const tarballSize = fs.statSync(tarball).size;
  const unpackedSize = dirSize(pkgDir);
  console.log(`tarball ${(tarballSize / 1048576).toFixed(1)} MiB, unpacked ${(unpackedSize / 1048576).toFixed(1)} MiB`);
  if (tarballSize > MAX_TARBALL) fail(`the tarball is ${tarballSize} bytes (limit ${MAX_TARBALL})`);
  if (unpackedSize > MAX_UNPACKED) fail(`the unpacked package is ${unpackedSize} bytes (limit ${MAX_UNPACKED})`);
  for (const rel of files.filter(file => file.endsWith('/core.node'))) {
    const size = fs.statSync(path.join(pkgDir, rel)).size;
    if (size > MAX_CORE) fail(`${rel} is ${size} bytes (limit ${MAX_CORE})`);
  }

  step('install into a clean project with --ignore-scripts and load the core');
  const project = path.join(work, 'project');
  fs.mkdirSync(project);
  fs.writeFileSync(path.join(project, 'package.json'), JSON.stringify({ name: 'check-pack-project', version: '1.0.0', private: true }));
  execFileSync('npm', ['install', '--ignore-scripts', '--no-audit', '--no-fund', tarball], { cwd: project, stdio: ['ignore', 'inherit', 'inherit'], shell: NPM_SHELL });
  const installed = path.join(project, 'node_modules', 'lolka.js');
  const layerPath = path.join(installed, LAYER);
  const manifest = JSON.parse(fs.readFileSync(path.join(layerPath, 'MANIFEST.json'), 'utf8'));
  const probe = `
    const path = require('node:path');
    const out = {};
    require('lolka.js');
    out.coreLoadedByRequire = Object.keys(require.cache).some(key => /_lolka_voice|core\\.node$/.test(key));
    const layer = require(${JSON.stringify(layerPath)});
    const core = layer.loadCore();
    out.version = core.buildInfo().version;
    const { core: runtime } = layer.getRuntime();
    const clock = new runtime.testing.ManualClock();
    runtime.testing.useManualClock(clock);
    const sink = new runtime.testing.FakeSink();
    const sender = new runtime.Sender();
    sender.attach(sink, { pt: 111, ssrc: 1234, mid: '0', midExt: 4, levelExt: 1 });
    const frame = Buffer.concat([Buffer.from([0xf8]), Buffer.alloc(30, 7)]);
    for (let i = 0; i < 6; i++) sender.write(frame, 1);
    for (let i = 0; i < 10; i++) clock.advance(20);
    runtime.testing.barrier().then(async () => {
      out.packets = sink.take().length;
      runtime.testing.useManualClock(null);
      sender.close();
      await runtime.shutdown(3000);
      console.log(JSON.stringify(out));
    });
  `;
  const key = require(path.join(layerPath, '_loader.js')).platformKey();
  if (!manifest.platforms.includes(key)) {
    if (RELEASE) fail(`no binary for the host platform ${key}`);
    else console.log(`skipped: no binary for the host platform ${key} in this (partial) set`);
  } else {
    const run = spawnSync(process.execPath, ['-e', probe], { cwd: project, encoding: 'utf8', timeout: 60000 });
    if (run.status !== 0) {
      fail(`loading the core from the installed package failed:\n${run.stderr}${run.stdout}`);
    } else {
      const out = JSON.parse(run.stdout.trim().split('\n').at(-1));
      if (out.coreLoadedByRequire) fail("require('lolka.js') loaded the native core");
      if (out.version !== manifest.version) fail(`core version ${out.version} differs from the manifest ${manifest.version}`);
      if (!(out.packets >= 1)) fail(`Sender + FakeSink + ManualClock gave ${out.packets} packets`);
      console.log(`core ${out.version} loaded from the installed package, ${out.packets} packets from the probe`);
    }
  }

  if (problems.length === 0 && OUT) {
    fs.copyFileSync(tarball, OUT);
    console.log(`tarball: ${OUT}`);
  }
} catch (error) {
  keep = true;
  fail(`check_pack crashed: ${error?.stack ?? error}`);
} finally {
  if (!keep) fs.rmSync(work, { recursive: true, force: true });
}

if (problems.length > 0) {
  console.error(`\ncheck_pack failed${RELEASE ? ' (--release)' : ''}:`);
  for (const message of problems) console.error(`  - ${message}`);
  process.exit(1);
}
console.log(`check_pack ok${RELEASE ? ' (--release)' : ''}`);
