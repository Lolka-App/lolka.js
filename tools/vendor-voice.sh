#!/bin/sh
# Вложить голосовой слой и нативное ядро lolka-voice в src/client/voice/_lolka_voice одной командой.
#
#   tools/vendor-voice.sh <checkout lolka-voice> <каталог с бинарями> [--allow-missing] [--no-verify] [--allow-dirty]
#
# Каталог бинарей - раскладка артефактов CI lolka-voice (native-bundle): <os>-<arch>[-musl]/core.node.
# Без --allow-missing скрипт требует бинари всех 7 платформ и проверяет каждый (check_binary: экспорты, пути
# сборки). Слой берётся из <checkout>/node/lolka_voice, в MANIFEST.json пишутся версия, source_commit и sha256.
set -eu
VOICE="${1:?usage: vendor-voice.sh <lolka-voice checkout> <binaries dir> [vendor_into.py options]}"
BINARIES="${2:?usage: vendor-voice.sh <lolka-voice checkout> <binaries dir> [vendor_into.py options]}"
shift 2
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
exec "${PYTHON:-python3}" "$VOICE/scripts/vendor_into.py" "$ROOT" --js --binaries "$BINARIES" "$@"
