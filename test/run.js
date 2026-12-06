'use strict';

// Запуск тестов без глобов: cmd.exe не раскрывает `test/*.test.js`, а `node --test test/` на Node 18 запустил бы
// и вспомогательные файлы (fakes.js, scripts/gc-run.js). Список файлов работает везде.
const fs = require('node:fs');
const path = require('node:path');
const { spawnSync } = require('node:child_process');

const files = fs
  .readdirSync(__dirname)
  .filter(name => /\.test\.m?js$/.test(name))
  .sort()
  .map(name => path.join(__dirname, name));
const result = spawnSync(process.execPath, ['--test', ...files], { stdio: 'inherit' });
process.exit(result.status === null ? 1 : result.status);
