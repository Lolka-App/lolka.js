// e2e голоса lolka.js против настоящего mediasoup-SFU (Node или Rust). Не входит в `npm test` и в `files` пакета.
//
// Скрипт сам поднимает фейковый backend проверки токена (`u<id>` -> user <id>, комната `stand`) и либо
// запускает SFU командой, либо работает с уже запущенным:
//
//   node scripts/e2e-sfu.mjs --cmd "node src/index.js" --cwd ../mediasoup-server
//   node scripts/e2e-sfu.mjs --cmd ./mediasoup-server-rust --cwd ../mediasoup-server/rust/target/release
//   node scripts/e2e-sfu.mjs --sfu ws://127.0.0.1:8190 --backend-port 9999   # SFU уже запущен, его BACKEND_URL указывает на этот порт
//
// Флаги: --rtc-port 40100  --port 8190  --file <ogg/opus>  --backend-host 127.0.0.1
//
// Проверяет: produce работает; второй клиент на нашем Receiver получает пакеты; у консьюмера
// `sprop-stereo=1`; на паузе пакетов нет, после resume звук идёт; приём не создаёт лишних транспортов,
// пока его не запросили. Блок «трансляция»: два бота (`u1`, `u4`) на одном плеере, слушатель получает два
// трека с одинаковыми пакетами и разными SSRC, `unsubscribe()` у одного не трогает другого.

import { spawn } from 'node:child_process';
import { createRequire } from 'node:module';
import { createServer } from 'node:http';
import { existsSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join as pathJoin } from 'node:path';
import { execFileSync } from 'node:child_process';

const require = createRequire(import.meta.url);
const { joinVoiceChannel } = require('../src/client/voice/VoiceConnection');
const { createAudioPlayer } = require('../src/client/voice/AudioPlayer');
const { createAudioResource } = require('../src/client/voice/AudioResource');
const { parseRtp } = require('../src/client/voice/media/rtp');
const { VoiceSignaling } = require('../src/client/voice/VoiceSignaling');
const { opusFromCaps, recvCapabilities } = require('../src/client/voice/media/caps');

const args = parseArgs(process.argv.slice(2));
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
const log = (...a) => console.log(new Date().toISOString().slice(11, 23), ...a);
const failures = [];
const check = (ok, what) => {
  log(ok ? 'ok  ' : 'FAIL', what);
  if (!ok) failures.push(what);
};

function parseArgs(argv) {
  const out = {};
  for (let i = 0; i < argv.length; i++) {
    if (!argv[i].startsWith('--')) continue;
    const next = argv[i + 1];
    if (next === undefined || next.startsWith('--')) out[argv[i].slice(2)] = true;
    else out[argv[i].slice(2)] = argv[++i];
  }
  return out;
}

function startBackend(port) {
  return new Promise(resolve => {
    const server = createServer((req, res) => {
      let body = '';
      req.on('data', chunk => (body += chunk));
      req.on('end', () => {
        res.setHeader('Content-Type', 'application/json');
        if (req.url.includes('token/validate')) {
          const match = /^u(\d+)$/.exec(JSON.parse(body || '{}').token ?? '');
          res.end(JSON.stringify(match ? { valid: true, user_id: Number(match[1]), room_id: 'stand' } : { valid: false }));
        } else res.end('{}');
      });
    });
    server.listen(port, '0.0.0.0', () => resolve(server));
  });
}

async function waitForSfu(url) {
  const { WebSocket } = require('ws');
  for (let i = 0; i < 100; i++) {
    const ok = await new Promise(resolve => {
      const ws = new WebSocket(`${url}?token=u1`);
      ws.on('open', () => (ws.close(), resolve(true)));
      ws.on('error', () => resolve(false));
    });
    if (ok) return;
    await sleep(200);
  }
  throw new Error(`SFU ${url} did not come up`);
}

function adapter() {
  let methods;
  const creator = m => ((methods = m), { sendPayload: () => true, destroy() {} });
  return { creator, get methods() { return methods; } };
}

let guild = 0;
function join(endpoint, token, extra = {}) {
  const a = adapter();
  const connection = joinVoiceChannel({ channelId: '10', guildId: `e2e-${++guild}`, adapterCreator: a.creator, ...extra });
  connection.on('error', error => log('connection error', token, error.message));
  a.methods.onVoiceStateUpdate({ session_id: 's', channel_id: '10' });
  a.methods.onVoiceServerUpdate({ token, endpoint });
  return connection;
}

function makeSample(file) {
  if (file) return file;
  const out = pathJoin(tmpdir(), 'lolka-e2e-tone.opus');
  if (!existsSync(out)) {
    execFileSync('ffmpeg', ['-loglevel', 'error', '-y', '-f', 'lavfi', '-i', 'sine=frequency=440:duration=20:sample_rate=48000', '-ac', '2', '-c:a', 'libopus', '-b:a', '64k', '-frame_duration', '20', '-f', 'opus', out]);
  }
  return out;
}

async function main() {
  const backend = await startBackend(Number(args['backend-port'] ?? 9999));
  let sfu;
  let url = args.sfu;
  if (!url) {
    if (!args.cmd) throw new Error('pass --sfu <ws-url> or --cmd "<command to start the SFU>"');
    const port = String(args.port ?? 8190);
    const rtc = String(args['rtc-port'] ?? 40100);
    sfu = spawn(args.cmd, {
      shell: true,
      cwd: args.cwd,
      stdio: ['ignore', 'inherit', 'inherit'],
      env: {
        ...process.env,
        INSTANCE_ID: 'e2e', TYPE: 'any', PORT: port, PUBLIC_WS_URL: `ws://127.0.0.1:${port}`,
        BACKEND_URL: `http://${args['backend-host'] ?? '127.0.0.1'}:${backend.address().port}`,
        INTERNAL_API_KEY: 'k', ADMIN_API_KEY: 'k', ANNOUNCED_IP: '127.0.0.1', RTC_LISTEN_PORT: rtc, NUM_WORKERS: '1',
      },
    });
    url = `ws://127.0.0.1:${port}`;
  }
  const connections = [];
  try {
    await waitForSfu(url);
    const file = makeSample(args.file);
    log('SFU', url, 'file', file);

    const bot = join(url, 'u1');
    connections.push(bot);
    await bot.awaitReady(15000);
    check(bot.stats().transportState === 'connected', 'bot ready, send transport connected');
    check(bot.stats().receiving === false, 'receiving is off until requested');

    // консьюмер напрямую: у продюсера уходит stereo и sprop-stereo=1
    const raw = new VoiceSignaling(`${url}?token=u3`, () => {}, () => {});
    await raw.connect();
    const caps = await raw.request('getRouterRtpCapabilities', {});
    const recvTransport = await raw.request('createWebRtcTransport', { direction: 'recv', bwe: false });
    const { producers } = await raw.request('getProducers', {});
    const botProducer = producers.find(p => String(p.userId) === '1');
    check(Boolean(botProducer), 'the SFU lists the bot as a producer');
    const consumer = await raw.request('consume', {
      transportId: recvTransport.id,
      producerId: botProducer.producerId,
      rtpCapabilities: recvCapabilities(opusFromCaps(caps)),
    });
    const parameters = consumer.rtpParameters.codecs[0].parameters;
    check(parameters['sprop-stereo'] === 1 && parameters.stereo === 1, `consumer carries sprop-stereo=1 (${JSON.stringify(parameters)})`);
    raw.close();

    const listener = join(url, 'u2', { receive: true });
    connections.push(listener);
    const packets = new Map();
    listener.on('track', track => track.on('packet', () => packets.set(track.userId, (packets.get(track.userId) ?? 0) + 1)));
    await listener.awaitReady(15000);
    await sleep(500);
    check(listener.stats().receiving && [...listener.receiver.tracks.values()].some(t => t.userId === '1'), 'listener consumes the bot through our Receiver');

    bot.play(file, { inputType: 'ogg/opus' });
    await sleep(3000);
    const flowing = packets.get('1') ?? 0;
    check(flowing >= 120, `listener got ${flowing} packets in 3 s (expected about 150)`);

    bot.pause();
    await sleep(300);
    const atPause = packets.get('1');
    await sleep(2000);
    check(packets.get('1') === atPause, `no packets while paused (${atPause} -> ${packets.get('1')})`);
    bot.resume();
    await sleep(1000);
    check(packets.get('1') - atPause >= 40, `packets flow after resume (+${packets.get('1') - atPause})`);
    const stats = bot.stats();
    check(stats.drops === 0 && stats.bursts === 0, `no drops/bursts on the sender (${JSON.stringify(stats)})`);

    // трансляция: один плеер, два бота в разных комнатах-соединениях
    bot.stop();
    const payloads = new Map();
    const watch = track => {
      payloads.set(track.userId, []);
      track.on('packet', opus => payloads.get(track.userId).push(Buffer.from(opus)));
    };
    listener.receiver.tracks.forEach(watch);
    listener.on('track', watch);
    const bot2 = join(url, 'u4');
    connections.push(bot2);
    await bot2.awaitReady(15000);
    await sleep(500);
    const sentSsrc = new Map([[bot, new Set()], [bot2, new Set()]]);
    for (const connection of [bot, bot2]) {
      const transport = connection._sendTransport;
      const send = transport.send.bind(transport);
      transport.send = rtp => (sentSsrc.get(connection).add(parseRtp(rtp).ssrc), send(rtp));
    }
    const player = createAudioPlayer();
    player.on('error', error => log('player error', error.message));
    const subscription = bot.subscribe(player);
    bot2.subscribe(player);
    check(Boolean(subscription) && bot.subscription === subscription, 'connection.subscribe returns the subscription');
    player.play(createAudioResource(file, { inputType: 'ogg/opus' }));
    await sleep(500);
    const start1 = packets.get('1');
    const start4 = packets.get('4') ?? 0;
    payloads.get('4')?.splice(0);
    payloads.get('1')?.splice(0);
    await sleep(3000);
    const got1 = packets.get('1') - start1;
    const got4 = (packets.get('4') ?? 0) - start4;
    check(got1 >= 120 && got4 >= 120, `both rooms get about 50 pkt/s from one player (u1 ${got1}, u4 ${got4} in 3 s)`);
    const first = payloads.get('1') ?? [];
    const second = payloads.get('4') ?? [];
    const shift = first.findIndex(p => second[0] && p.equals(second[0]));
    let same = 0;
    for (let i = 0; shift >= 0 && i < 100 && shift + i < first.length && i < second.length; i++) {
      if (first[shift + i].equals(second[i])) same++;
    }
    check(same >= 90, `the listener got the same packets from both rooms (${same} equal after aligning by ${shift})`);
    const ssrc1 = [...sentSsrc.get(bot)];
    const ssrc4 = [...sentSsrc.get(bot2)];
    check(ssrc1.length === 1 && ssrc4.length === 1 && ssrc1[0] !== ssrc4[0], `every room sends with its own SSRC (${ssrc1}, ${ssrc4})`);
    const track1 = [...listener.receiver.tracks.values()].find(t => t.userId === '1');
    const track4 = [...listener.receiver.tracks.values()].find(t => t.userId === '4');
    check(Boolean(track1) && Boolean(track4) && track1.ssrc !== track4.ssrc, 'the listener has two separate tracks');

    subscription.unsubscribe();
    await sleep(300);
    const frozen1 = packets.get('1');
    const before4 = packets.get('4');
    await sleep(1500);
    check(packets.get('1') === frozen1, `no packets from the unsubscribed room (${frozen1} -> ${packets.get('1')})`);
    check(packets.get('4') - before4 >= 60, `the other room plays on (+${packets.get('4') - before4} in 1.5 s)`);
    const stats1 = bot.stats();
    const stats4 = bot2.stats();
    check(stats1.drops === 0 && stats4.drops === 0, `no drops on the broadcast senders (${stats1.drops}, ${stats4.drops})`);
    check(stats4.skipped === 0 && player.stats().underruns === 0, `nothing skipped, no player underruns (${JSON.stringify(player.stats())})`);
    player.stop();
  } finally {
    for (const connection of connections) connection.destroy();
    backend.close();
    sfu?.kill();
  }
  if (failures.length) {
    log(`${failures.length} check(s) failed`);
    process.exitCode = 1;
  } else log('all checks passed');
}

main()
  .catch(error => {
    console.error(error);
    process.exitCode = 1;
  })
  .finally(() => setTimeout(() => process.exit(process.exitCode ?? 0), 500));
