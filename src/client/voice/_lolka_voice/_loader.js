'use strict';

// Единственное место, которое грузит core.node (правило зависимостей: lolka.js бинарь напрямую не require-ит).
//
// Два режима:
//  - вложенный: рядом есть `_native/`, бинарь лежит в `_native/<платформа>/core.node`;
//  - разработка: `../build/core.node` (scripts/build-node.sh); здесь же работает LOLKA_VOICE_NODE – путь к другому
//    core.node (CI проверяет артефакт). Во вложенном режиме переменная игнорируется.
//
// Ядро в этом файле только загружается и проверяется; запускает его (`init`) слой лениво, при первом голосовом объекте.

const fs = require('node:fs');
const path = require('node:path');
const { VERSION } = require('./_version');
const { unsupported } = require('./errors');

const NATIVE_DIR = '_native';
const MIN_NAPI = 8;

let cached = null;

function isMusl() {
  let header;
  try {
    header = process.report.getReport().header;
  } catch {
    header = null;
  }
  // glibc – главный признак: файл загрузчика musl бывает и на glibc-системах
  if (header && header.glibcVersionRuntime) return false;
  return ['/lib', '/usr/lib'].some(dir => {
    try {
      return fs.readdirSync(dir).some(name => name.startsWith('ld-musl-'));
    } catch {
      return false;
    }
  });
}

/**
 * Имя каталога с ядром: `linux-x86_64`, `linux-aarch64-musl`, `macos-arm64`, `windows-x86_64`.
 * @param {{ platform?: string, arch?: string, musl?: () => boolean }} [env] подмена для тестов
 */
function platformKey({ platform = process.platform, arch = process.arch, musl = isMusl } = {}) {
  const cpu = arch === 'x64' ? 'x86_64' : arch;
  if (platform === 'linux') return `linux-${cpu === 'arm64' ? 'aarch64' : cpu}${musl() ? '-musl' : ''}`;
  if (platform === 'darwin') return `macos-${cpu}`;
  if (platform === 'win32') return `windows-${cpu}`;
  return `${platform}-${cpu}`;
}

/** Платформы, для которых во вложенном каталоге есть бинарь. */
function availablePlatforms(base = __dirname) {
  try {
    return fs
      .readdirSync(path.join(base, NATIVE_DIR), { withFileTypes: true })
      .filter(e => e.isDirectory() && fs.existsSync(path.join(base, NATIVE_DIR, e.name, 'core.node')))
      .map(e => e.name)
      .sort();
  } catch {
    return [];
  }
}

/** Путь к core.node для этой машины; `LOLKA_VOICE_UNSUPPORTED`, если бинаря нет. */
function corePath({ base = __dirname, key = platformKey(), env = process.env } = {}) {
  if (!fs.existsSync(path.join(base, NATIVE_DIR))) {
    const file = env.LOLKA_VOICE_NODE || path.join(base, '..', 'build', 'core.node');
    if (!fs.existsSync(file)) throw unsupported(`native voice core is not built (${file} not found); run scripts/build-node.sh`);
    return file;
  }
  const file = path.join(base, NATIVE_DIR, key, 'core.node');
  if (!fs.existsSync(file)) {
    const available = availablePlatforms(base);
    throw unsupported(`no native voice core for ${key}; available platforms: ${available.join(', ') || 'none'}`);
  }
  return file;
}

/**
 * Загрузить нативное ядро (один раз на процесс). Ошибки – `code = 'LOLKA_VOICE_UNSUPPORTED'`:
 * нет бинаря для платформы, Node-API старше 8, бинарь другой версии, чем слой.
 */
function loadCore() {
  if (cached) return cached;
  if (Number(process.versions.napi) < MIN_NAPI) {
    throw unsupported(`the native voice core needs Node-API ${MIN_NAPI} (Node 18.20+), this Node has ${process.versions.napi}`);
  }
  const file = corePath();
  let core;
  try {
    core = require(file);
  } catch (error) {
    throw unsupported(`cannot load the native voice core ${file}: ${error.message}`, error);
  }
  if (core.version !== VERSION) {
    throw unsupported(`stale native voice core ${core.version}: the layer expects ${VERSION}; re-vendor the binaries`);
  }
  cached = core;
  return core;
}

module.exports = { loadCore, platformKey, corePath, availablePlatforms, isMusl };
