// Типы внутреннего голосового слоя lolka-voice. ВНУТРЕННИЙ API: только для lolka.js, меняется между minor-версиями.
import type { Readable } from 'node:stream';
import type * as Core from './core';

export const version: string;

/** Загрузить нативное ядро (один раз на процесс). Ошибки: `code = 'LOLKA_VOICE_UNSUPPORTED'`. */
export function loadCore(): typeof Core;
export function isNativeError(error: unknown): error is Error & { code: 'LOLKA_VOICE_NATIVE' };
export function isUnsupportedError(error: unknown): error is Error & { code: 'LOLKA_VOICE_UNSUPPORTED' };

export interface Hold {
  release(): void;
}

/** Маршрутизатор событий ядра: `вид + id объекта -> обработчик`. */
export class EventRouter {
  constructor(hooks?: { ref?: () => void; unref?: () => void });
  route(kind: string, id: number, handler: (event: Core.CoreEvent) => void): () => void;
  readonly routeCount: number;
  readonly holds: number;
  hold(): Hold;
  dispatch(batch: Core.CoreEvent[]): void;
}

export interface Runtime {
  core: typeof Core;
  router: EventRouter;
}

/** Ядро и маршрутизатор процесса; первый вызов запускает ядро (`init`) и ставит обработчик событий. */
export function getRuntime(): Runtime;

export type PlayerEndHandler = (error: Error | null) => void;

/** Поток Opus-пакетов (Buffer = пакет) -> нативный источник. */
export class SourcePump {
  constructor(
    stream: Readable,
    options?: {
      /** вызвать `callback`, когда источник целиком завершился (ffmpeg вышел); без неё поток закончен по 'end' */
      afterExit?: (callback: (error: Error | null) => void) => void;
      /** разобрать цепочку источника; чужой Readable не уничтожать */
      destroy?: () => void;
    },
  );
  /** накоплено 5 пакетов или поток закончился; не сбрасывается */
  readonly started: boolean;
  readonly ended: boolean;
  readonly stopped: boolean;
  /** ошибка источника; читать в onEnd */
  readonly error: Error | null;
  /** принято пакетов из потока (пустой ресурс: 0, хотя `started` у закончившегося потока true) */
  readonly packets: number;
  /** уже подключён к источнику или остановлен: второй play с ним бросает ошибку */
  readonly used: boolean;
  /** пакетов в предбуфере */
  readonly queued: number;
  attach(target: { write(packet: Uint8Array, gen: number): number; end(gen: number, token: number): void }, gen: number, token: number): void;
  onWritable(): void;
  /** больше данных не будет; готовые кадры доигрываются, потом onEnd(error) */
  fail(error: Error): void;
  stop(): void;
}

interface SourcePlayer {
  readonly id: number;
  readonly closed: boolean;
  /** идёт прогон: источник поставлен и событие его конца не пришло */
  readonly playing: boolean;
  readonly paused: boolean;
  /** кадров в нативной очереди и предбуфере потока */
  readonly queued: number;
  pause(): boolean;
  resume(): boolean;
  /** сэмплов 48 кГц, взятых из источника; без gen – текущего прогона (после конца – зафиксированное значение) */
  playedSamples(gen?: number): number;
  /** остановить без колбэков; очередь прежнего поколения сбрасывается */
  stop(): boolean;
  close(): void;
}

export interface RuntimeOption {
  runtime?: Runtime;
}

/** Отправитель соединения: один на VoiceConnection, переживает сессии и переезды. */
export class SendPlayer implements SourcePlayer {
  constructor(options?: RuntimeOption);
  readonly id: number;
  readonly closed: boolean;
  readonly playing: boolean;
  readonly paused: boolean;
  readonly queued: number;
  readonly feed: FeedPlayer | null;
  /** есть трансляция, нет своей паузы, трек открыт */
  readonly playable: boolean;
  attach(track: Core.SendTrack | Core.testing.FakeSink, rtp: { pt: number; ssrc: number; mid: string; midExt: number; levelExt: number }): void;
  /** с `track` – только если он всё ещё текущий */
  detach(track?: unknown): void;
  /** играть pump; возвращает поколение. onEnd не вызывается после stop()/close() */
  play(pump: SourcePump, onEnd: PlayerEndHandler, options?: { onStarted?: () => void }): number;
  follow(feed: FeedPlayer): void;
  leave(): boolean;
  pause(): boolean;
  resume(): boolean;
  playedSamples(gen?: number): number;
  stop(): boolean;
  stats(): ReturnType<Core.Sender['stats']> & { broadcast: boolean };
  close(): void;
}

/** Один источник на много соединений (`sendPlayer.follow(feedPlayer)`). */
export class FeedPlayer implements SourcePlayer {
  constructor(options?: RuntimeOption & { noSubscriber?: 'pause' | 'play'; maxMissedFrames?: number });
  noSubscriber: 'pause' | 'play';
  /** число играбельных подписчиков изменилось (после оценки автопаузы); только во время прогона */
  onPlayable: ((playable: number) => void) | null;
  readonly id: number;
  readonly closed: boolean;
  readonly playing: boolean;
  /** ручная пауза */
  readonly paused: boolean;
  /** автопауза: нет играбельных подписчиков */
  readonly autoPaused: boolean;
  readonly queued: number;
  readonly playable: number;
  readonly subscribers: number;
  play(pump: SourcePump, handlers?: { onStarted?: () => void; onEnd?: PlayerEndHandler; onStarved?: () => void }): number;
  setPaused(paused: boolean): void;
  pause(): boolean;
  resume(): boolean;
  missedFrames(): number;
  playedSamples(gen?: number): number;
  stop(): boolean;
  stats(): ReturnType<Core.Feed['stats']>;
  close(): void;
}

export interface RemoteAudioPacket {
  /** subarray общей пачки, без копий */
  payload: Buffer;
  sequence: number;
  timestamp: number;
  ssrc: number;
}

/** Входящий звук одного продюсера: переживает пересоздание recv-транспорта (меняются consumerId и ssrc). */
export class RemoteAudio {
  userId: string | null;
  readonly producerId: string;
  consumerId: string;
  ssrc: number;
  peerId: string | null;
  readonly mode: 0 | 3;
  readonly listening: boolean;
  readonly ended: boolean;
  announced: boolean;
  /** нативные dropped: переполнение очереди ядра и накопленной пачки */
  dropped: number;
  onPackets: ((packets: RemoteAudioPacket[]) => void) | null;
  /** MODE_OPUS / MODE_NONE; без слушателя ядро не будит JS */
  setListening(on: boolean): void;
}

export interface VoiceSessionOptions {
  endpoint: string;
  token: string;
  name?: string;
  player?: SendPlayer;
  receive?: boolean;
  recvRebuildThreshold?: number;
  requestTimeoutMs?: number;
  /** Страховка: сколько уже поднятый транспорт может провисеть в `disconnected`, прежде чем сессия закроется (по умолчанию 20000). Обычно потерю сообщают `failed`/`closed` */
  disconnectedGraceMs?: number;
  onClosed?: (reason: 'kicked' | 'disconnected') => void;
  onTrack?: (remote: RemoteAudio) => void;
  onTrackEnded?: (remote: RemoteAudio) => void;
  onSpeaking?: (userId: string, speaking: boolean) => void;
  onError?: (error: Error) => void;
  runtime?: Runtime;
}

export class VoiceSession {
  constructor(options: VoiceSessionOptions);
  readonly player: SendPlayer;
  readonly endpoint: string;
  readonly token: string;
  readonly receiving: boolean;
  readonly consumers: Map<string, RemoteAudio>;
  readonly transportState: string | null;
  start(): Promise<void>;
  /** идемпотентно; вызывать из потока event loop */
  requestReceive(): void;
  /** закрыть сессию: снимает только свой send-трек с отправителя; идемпотентно */
  close(): Promise<void>;
}

export class Signaling {
  constructor(url: string, onNotification: (method: string, data: any) => unknown, onClose?: () => void, options?: { requestTimeoutMs?: number });
  connect(): Promise<void>;
  request(method: string, data?: object, timeout?: number): Promise<any>;
  close(): void;
}

export namespace caps {
  const URI_MID: string;
  const URI_LEVEL: string;
  const OPUS_SEND_PARAMETERS: Readonly<Record<string, number>>;
  interface Opus {
    codec: any;
    pt: number;
    midId: number;
    levelId: number;
    midExt: any;
    levelExt: any;
  }
  function opusFromCaps(routerRtpCapabilities: any): Opus;
  function recvCapabilities(opus: Opus): any;
  function produceRtpParameters(o: { opus: Opus; ssrc: number; cname: string; mid?: string; parameters?: Record<string, number> }): any;
}

export namespace sdp {
  function fmtpString(parameters: Record<string, string | number>): string;
  function buildSendAnswer(transport: any, opus: caps.Opus, parameters: Record<string, string | number>): string;
  function buildRecvOffer(transport: any, sections: Array<{ consumer: any; closed: boolean }>, version: number): string;
  function fingerprintFromSdp(sdp: string): { algorithm: string; value: string };
}
