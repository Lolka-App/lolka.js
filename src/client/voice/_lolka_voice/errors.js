'use strict';

const NATIVE = 'LOLKA_VOICE_NATIVE';
const UNSUPPORTED = 'LOLKA_VOICE_UNSUPPORTED';

/** Ошибка ядра: Error с `code = 'LOLKA_VOICE_NATIVE'` (в том числе reject у Promise). */
function isNativeError(error) {
  return error instanceof Error && error.code === NATIVE;
}

/** Ошибка загрузки ядра (платформа, Node-API, версия бинаря): `code = 'LOLKA_VOICE_UNSUPPORTED'`. */
function isUnsupportedError(error) {
  return error instanceof Error && error.code === UNSUPPORTED;
}

function unsupported(message, cause) {
  const error = new Error(message, cause === undefined ? undefined : { cause });
  error.code = UNSUPPORTED;
  return error;
}

module.exports = { NATIVE, UNSUPPORTED, isNativeError, isUnsupportedError, unsupported };
