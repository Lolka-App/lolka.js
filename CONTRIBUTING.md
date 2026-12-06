# Разработка lolka.js

## Голосовое ядро

Голос работает на готовом ядре, которое поставляется собранным: JS-слой и бинарь `core.node` под каждую платформу лежат в
`src/client/voice/_lolka_voice/` (бинари – в `_native/<os>-<arch>[-musl]/core.node`). Пакет один (`lolka.js`) со всеми бинарями,
без install-скриптов и без пакетов по платформам. Содержимое `_lolka_voice/` обновляют мейнтейнеры, руками его не правят.

### Проверки

- `npm test` – все тесты (в том числе `test/vendored-core.test.js`). Нужны `ffmpeg` (тесты с ним пропускаются без него) и
  бинарь `core.node` твоей платформы; с `LOLKA_RELEASE_CHECK=1` (его включает `release.yml`) требуется полный набор платформ.
- `node tools/check_pack.mjs [--release]` – `npm pack`, распаковка, сверка с манифестом по sha256 (лишних файлов нет),
  лимиты размера, нет install-скриптов, установка в чистый проект с `--ignore-scripts` и загрузка `core.node`. С `--release`
  требуется полный набор платформ; `--out <файл>` сохраняет проверенный tarball (его и публикует `release.yml`).
- Версии Node на macOS: переносимые tar.xz 18.20.8 и 24.x с nodejs.org, системный Node не нужен.

### Публикация

Теги `v*` и `npm publish` – только по слову владельца. `release.yml` по тегу: `npm ci` → `npm test` с
`LOLKA_RELEASE_CHECK=1` → `check_pack.mjs --release` → публикация именно проверенного tarball.
