'use strict';

// Зависимости голоса подгружаются лениво: `require('lolka.js')` не тянет ни нативное ядро, ни `ws`,
// ни `prism-media`, пока голос реально не используется. Ядро (`core.node`) грузит только вложенный слой
// `_lolka_voice`; ошибка загрузчика пробрасывается как есть (`code = 'LOLKA_VOICE_UNSUPPORTED'`).

let loaded = null;

/**
 * Загрузить зависимости голоса (один раз на процесс).
 * @returns {{ WebSocket: Function, prism: Object, voice: Object }} `voice` – вложенный слой, ядро загружено
 * (`loadCore()`), но не запущено: его запускает `getRuntime()` при первом голосовом объекте.
 * @throws {Error} `LOLKA_VOICE_UNSUPPORTED`, если для платформы нет бинаря
 */
function ensureVoiceDeps() {
  if (loaded) return loaded;
  const voice = require('../_lolka_voice');
  voice.loadCore();
  loaded = {
    voice,
    WebSocket: require('ws'),
    prism: require('prism-media'),
  };
  return loaded;
}

module.exports = { ensureVoiceDeps };
