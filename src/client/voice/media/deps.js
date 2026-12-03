'use strict';

// Зависимости голоса подгружаются лениво: `require('lolka.js')` не тянет node-datachannel,
// пока голос реально не используется.

let loaded = null;

function ensureVoiceDeps() {
  if (loaded) return loaded;
  loaded = {
    ndc: require('node-datachannel'),
    WebSocket: require('ws'),
    prism: require('prism-media'),
  };
  return loaded;
}

module.exports = { ensureVoiceDeps };
