// Типы Node-API аддона core.node (аналог python/lolka_voice/_core.pyi). Загружает аддон только _loader.js слоя.
// Любое исключение ядра - Error с code = 'LOLKA_VOICE_NATIVE' (и reject у Promise); неверные аргументы - TypeError / RangeError.

export const version: string; // = _version.js; слой сверяет при загрузке
export const MODE_NONE: 0;
export const MODE_OPUS: 3;
export const WRITE_OK: 0;
export const WRITE_FULL: 1;
export const WRITE_STALE: 2;

export function buildInfo(): {
  version: string;
  commit: string;
  openssl: string;
  opus: string;
  libdatachannel: string;
  napiVersion: number;
};
// идемпотентно на процесс; запускает ядро, пейсер и поток событий. Классы без init() бросают Error LOLKA_VOICE_NATIVE.
export function init(o: { logLevel: number /* 0..6 */; threadPool?: number }): void;
// один обработчик на env; создаёт TSFN в состоянии unref (event loop он не держит). Вызывается одной пачкой на всё накопленное.
// Исключение обработчика уходит в uncaughtException (через setImmediate), следующие пачки продолжают приходить.
export function setEventHandler(fn: (batch: CoreEvent[]) => void): void;
// удержание loop этого env (счётчик): пока есть открытый Peer или источник с ещё не пришедшим событием конца
export function ref(): void;
export function unref(): void;
export function stats(): {
  pacer: {
    ticks: number;
    lateTicks: number;
    active: number;
    lateP99Ms: number;
    lateMaxMs: number;
    cpuS: number;
    tickWorkUs: { p50: number; p99: number; max: number };
  };
  peers: number; // живые объекты Peer в ядре (после gc незакрытые уходят в 0)
  eventWakeups: number;
  tsfnCalls: number;
  pendingEvents: number;
  envs: number;
  routes: number; // маршруты id -> env (Peer и источники)
  graveyardClosed: number; // закрыто «кладбищем» за всё время
};
export function resetStats(): void;
// только тесты: закрывает ядро и останавливает поток событий; после него снова init()
export function shutdown(timeoutMs?: number): Promise<void>;

export type CoreEvent =
  | ['state', number /* peerId */, 'new' | 'connecting' | 'connected' | 'disconnected' | 'failed' | 'closed']
  | ['track_open', number]
  | ['sender_end', number /* senderId */, number /* token */]
  | ['feed_end', number /* feedId */, number /* token */]
  | ['feed_playable', number /* feedId */, number /* count */]
  | ['started', number /* sourceId */, number /* gen */]
  | ['writable', number /* sourceId */, number /* gen */]
  | ['starved', number /* feedId */, number /* gen */]
  // payload всех пакетов пачки склеены; meta = [len, seq, ts] на пакет; dropped - выброшенные из очереди (приём и pending)
  | ['opus', number /* peerId */, number /* key */, Buffer, Uint32Array, number /* dropped */]
  | ['log', number /* rtc level */, string];

export class Peer {
  constructor(name: string);
  readonly id: number;
  readonly state: string;
  addSendAudio(o: { mid: string; pt: number; fmtp: string; ssrc: number; cname: string; midExt: number; levelExt: number }): SendTrack;
  createOffer(timeoutMs?: number, waitGathering?: boolean): Promise<string>;
  setRemoteDescription(sdp: string, type: 'offer' | 'answer'): Promise<void>;
  answerOffer(sdp: string, timeoutMs?: number, waitGathering?: boolean): Promise<string>;
  addConsumer(o: { ssrc: number; key: number; mode: 0 | 3 }): void;
  setConsumerMode(key: number, mode: 0 | 3): void;
  removeConsumer(key: number): void;
  consumerStats(key: number): { packetsReceived: number; packetsLost: number; droppedOverflow: number; emptyDropped: number };
  releaseTracks(mids: string[]): Promise<void>;
  trackCount(): number;
  stats(): { unknownDropped: number; invalidDropped: number; tracks: number };
  close(): Promise<void>; // идемпотентно
}

export class SendTrack {
  // только Peer.addSendAudio
  private constructor();
  readonly isOpen: boolean;
}

interface Source {
  readonly id: number;
  readonly paused: boolean;
  setGeneration(gen: number): void; // выбрасывает очередь старого поколения
  write(packet: Uint8Array, gen: number): 0 | 1 | 2; // копия; никогда не ждёт; FULL - пауза потока до 'writable'
  end(gen: number, token: number): void;
  playedSamples(gen: number): number;
  queued(): number;
  pause(): boolean;
  resume(): boolean;
  close(): void; // синхронно, идемпотентно
}

export class Sender implements Source {
  constructor();
  readonly id: number;
  readonly paused: boolean;
  setGeneration(gen: number): void;
  write(packet: Uint8Array, gen: number): 0 | 1 | 2;
  end(gen: number, token: number): void;
  playedSamples(gen: number): number;
  queued(): number;
  pause(): boolean;
  resume(): boolean;
  close(): void;
  // pt 0..127, ssrc uint32, mid 1..16 байт, midExt и levelExt 1..14
  attach(track: SendTrack | testing.FakeSink, o: { pt: number; ssrc: number; mid: string; midExt: number; levelExt: number }): void;
  detach(): void;
  follow(feed: Feed | null): void;
  readonly playable: boolean; // есть Feed, нет своей паузы, sink открыт
  stats(): {
    packetsSent: number;
    bytesSent: number;
    underruns: number;
    lateTicks: number;
    bursts: number;
    resyncs: number;
    silentSkipped: number;
    drops: number;
    skipped: number;
    queuedFrames: number;
  };
}

export class Feed implements Source {
  constructor(o?: { maxMissedFrames?: number }); // 0 - без 'starved'
  readonly id: number;
  readonly paused: boolean;
  setGeneration(gen: number): void;
  write(packet: Uint8Array, gen: number): 0 | 1 | 2;
  end(gen: number, token: number): void;
  playedSamples(gen: number): number;
  queued(): number;
  pause(): boolean;
  resume(): boolean;
  close(): void;
  readonly subscribers: number;
  readonly playable: number;
  missedFrames(): number;
  stats(): {
    framesPublished: number;
    underruns: number;
    resyncs: number;
    queuedFrames: number;
    ringFrames: number;
    headRefs: number;
    subscribers: number;
    playable: number;
    paused: boolean;
    publishing: boolean;
  };
}

// только тесты и замер, как у Python
export namespace testing {
  class ManualClock {
    constructor();
    advance(ms: number): void; // тики выполняются в вызывающем потоке
  }
  function useManualClock(clock: ManualClock | null): void;
  // меньший лимит пакетов opus на консьюмер в pending позволяет проверить переполнение без многосекундной паузы потока
  function setOpusPendingMax(n: number): void;
  // пауза в миллисекундах между остановкой ядра и join потока событий (окно гонки смены env)
  function setShutdownDelay(ms: number): void;
  class FakeSink {
    constructor();
    open: boolean;
    fail: boolean;
    take(): Buffer[];
  }
  class RxProbe {
    constructor(mode: 0 | 3);
    push(rtp: Uint8Array): void;
    drain(flush?: boolean): Array<[Buffer, Uint32Array, number /* dropped */]>;
    stats(): { packetsReceived: number; droppedOverflow: number; emptyDropped: number; decodedFrames: number };
  }
  // всё поставленное в очередь до вызова уже отдано обработчику; нужен setEventHandler
  function barrier(): Promise<void>;
  function splitOpus(p: Uint8Array): Buffer[];
  function opusInfo(p: Uint8Array): [number /* samples */, boolean /* silent */];
  function buildRtp(o: {
    pt: number;
    seq: number;
    timestamp: number;
    ssrc: number;
    marker: boolean;
    mid: string;
    midId: number;
    levelId: number;
    silent: boolean;
    payload: Uint8Array;
    level?: number;
  }): Buffer;
  function parseRtp(p: Uint8Array): { pt: number; marker: boolean; sequence: number; timestamp: number; ssrc: number; payload: Buffer } | null;
}
