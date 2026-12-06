'use strict';

// Внутренний голосовой слой lolka-voice поверх нативного ядра `core.node`.
//
// ВНУТРЕННИЙ API: предназначен только для lolka.js и меняется между minor-версиями. В lolka.js слой вкладывается
// исходниками (src/client/voice/_lolka_voice, руками не править), бинарь грузит только `_loader.js`.
// Слой не импортирует ничего из lolka.js, кроме `ws` (берётся из node_modules пакета-хозяина).

const { VERSION } = require('./_version');
const { loadCore } = require('./_loader');
const { isNativeError, isUnsupportedError } = require('./errors');
const { getRuntime, EventRouter } = require('./events');
const { SourcePump, SendPlayer, FeedPlayer } = require('./player');
const { RemoteAudio } = require('./receive');
const { VoiceSession } = require('./session');
const { Signaling } = require('./signaling');
const caps = require('./caps');
const sdp = require('./sdp');

module.exports = {
  version: VERSION,
  loadCore,
  getRuntime,
  EventRouter,
  VoiceSession,
  SendPlayer,
  FeedPlayer,
  SourcePump,
  RemoteAudio,
  isNativeError,
  isUnsupportedError,
  caps,
  sdp,
  Signaling,
};
