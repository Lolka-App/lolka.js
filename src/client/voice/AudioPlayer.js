'use strict';

// Плеер в духе @discordjs/voice: одна сторона источника. Плеер держит ресурс, а подписанные соединения
// (`connection.subscribe(player)`) играют то, что играет плеер: ресурс читается и кодируется один раз, кадры
// раздаёт нативное ядро (`FeedPlayer` вложенного слоя), SSRC, seq и timestamp у каждого соединения свои.
//
// Статусы `@discordjs/voice` (buffering, playing, paused, autopaused, idle) – это машина состояний поверх
// событий ядра: `started`, конец источника, `starved` и число играбельных подписчиков. Каждое событие
// сверяется с поколением и токеном прогона в слое, здесь – ещё и с текущим ресурсом. События приходят
// асинхронно после нативного тика, поэтому обработчик (например, запуск ffmpeg на `idle`) не задерживает пакеты.

const EventEmitter = require('node:events');
const { ensureVoiceDeps } = require('./media/deps');

/** @enum {string} */
const NoSubscriberBehavior = Object.freeze({ Pause: 'pause', Play: 'play', Stop: 'stop' });

/** @enum {string} */
const AudioPlayerStatus = Object.freeze({
  AutoPaused: 'autopaused',
  Buffering: 'buffering',
  Idle: 'idle',
  Paused: 'paused',
  Playing: 'playing',
});

class AudioPlayerError extends Error {
  /**
   * @param {Error} error
   * @param {import('./AudioResource').AudioResource} resource Ресурс плеера на момент ошибки
   */
  constructor(error, resource) {
    super(error.message);
    this.resource = resource;
    this.name = error.name;
    this.stack = error.stack;
  }
}

class PlayerSubscription {
  /**
   * @param {import('./VoiceConnection').VoiceConnection} connection
   * @param {AudioPlayer} player
   */
  constructor(connection, player) {
    /** Соединение подписки. */
    this.connection = connection;
    /** Плеер подписки. */
    this.player = player;
  }

  /** Отписать соединение от плеера: плеер больше не шлёт ему звук, пока не будет новой подписки. */
  unsubscribe() {
    this.connection._onSubscriptionRemoved(this);
    this.player._unsubscribe(this);
  }
}

function stringifyState(state) {
  return JSON.stringify({ ...state, resource: Reflect.has(state, 'resource') });
}

// Состояние с живыми счётчиками: `missedFrames` и `playbackDuration` читаются из ядра при обращении, поэтому
// копировать такое состояние через spread нельзя (spread заморозил бы значения) – новое создаёт эта фабрика.
function activeState(status, resource, feed) {
  return {
    status,
    get missedFrames() {
      return feed.missedFrames();
    },
    get playbackDuration() {
      return resource.playbackDuration;
    },
    resource,
  };
}

/**
 * @extends {EventEmitter}
 * События: `stateChange` `(oldState, newState)`, событие по имени каждого статуса, `error`
 * `(AudioPlayerError)`, `subscribe` и `unsubscribe` `(subscription)`, `debug` `(message)`.
 */
class AudioPlayer extends EventEmitter {
  /**
   * @param {Object} [options]
   * @param {{ noSubscriber?: string, maxMissedFrames?: number }} [options.behaviors]
   * @param {boolean} [options.debug]
   */
  constructor(options = {}) {
    super();
    this._state = { status: AudioPlayerStatus.Idle };
    /** Подписки соединений на этот плеер. */
    this.subscribers = [];
    const behaviors = options.behaviors ?? {};
    this.behaviors = {
      ...behaviors,
      noSubscriber: behaviors.noSubscriber ?? NoSubscriberBehavior.Pause,
      maxMissedFrames: behaviors.maxMissedFrames ?? 5,
    };
    if (!Object.values(NoSubscriberBehavior).includes(this.behaviors.noSubscriber)) {
      throw new TypeError(`unknown noSubscriber behavior: ${this.behaviors.noSubscriber}`);
    }
    this.debug = options.debug === false ? null : message => this.emit('debug', message);
    this._feed = null; // нативная трансляция: создаётся при первом play() или подписке
  }

  /** Соединения, которым плеер может сейчас слать звук: открыт транспорт и нет паузы соединения. */
  get playable() {
    return this.subscribers.filter(({ connection }) => connection._canSend).map(({ connection }) => connection);
  }

  /** Состояние плеера. */
  get state() {
    return this._state;
  }

  /**
   * Нативная трансляция плеера. Создаётся лениво: на платформе без нативного ядра ошибка (`LOLKA_VOICE_UNSUPPORTED`)
   * возникает при попытке играть или подписаться.
   * @internal
   */
  _ensureFeed() {
    if (this._feed) return this._feed;
    const { voice } = ensureVoiceDeps();
    const { noSubscriber, maxMissedFrames } = this.behaviors;
    const feed = new voice.FeedPlayer({
      // 'stop' ядро не знает: источник не ставится на автопаузу, а плеер сам уходит в idle (см. _evaluate)
      noSubscriber: noSubscriber === NoSubscriberBehavior.Pause ? 'pause' : 'play',
      maxMissedFrames,
    });
    feed.onPlayable = () => this._evaluate();
    this._feed = feed;
    return feed;
  }

  /** @internal Вызывает `connection.subscribe()`. */
  _subscribe(connection) {
    const existing = this.subscribers.find(subscription => subscription.connection === connection);
    if (existing) return existing;
    const subscription = new PlayerSubscription(connection, this);
    this.subscribers.push(subscription);
    setImmediate(() => this.emit('subscribe', subscription));
    return subscription;
  }

  /** @internal Вызывает `PlayerSubscription#unsubscribe()`. */
  _unsubscribe(subscription) {
    const index = this.subscribers.indexOf(subscription);
    if (index === -1) return false;
    this.subscribers.splice(index, 1);
    this.emit('unsubscribe', subscription);
    return true;
  }

  _setState(newState) {
    const oldState = this._state;
    const newResource = newState.resource;
    if (oldState.status !== AudioPlayerStatus.Idle && oldState.resource !== newResource) this._release(oldState.resource);
    const didChangeResources =
      oldState.status !== AudioPlayerStatus.Idle &&
      newState.status === AudioPlayerStatus.Playing &&
      oldState.resource !== newResource;
    this._state = newState;
    this.emit('stateChange', oldState, newState);
    if (oldState.status !== newState.status || didChangeResources) this.emit(newState.status, oldState, newState);
    this.debug?.(`state change:\nfrom ${stringifyState(oldState)}\nto ${stringifyState(newState)}`);
  }

  _release(resource) {
    resource.audioPlayer = undefined;
    resource._destroy();
  }

  // Прогон ядра остановить, позицию ресурса зафиксировать (до остановки: после неё ядро её уже не отдаст).
  _endNative() {
    this._state.resource?._freeze();
    this._feed?.stop();
  }

  _toIdle() {
    this._endNative();
    this._setState({ status: AudioPlayerStatus.Idle });
  }

  /**
   * Играть ресурс. Играющий ресурс заменяется без статуса `idle` между ними и больше не годится.
   * @param {import('./AudioResource').AudioResource} resource
   * @throws если ресурс уже закончился или его играет другой плеер
   */
  play(resource) {
    if (resource.ended) throw new Error('Cannot play a resource that has already ended.');
    if (resource.audioPlayer) {
      if (resource.audioPlayer === this) return;
      throw new Error('Resource is already being played by another audio player.');
    }
    const feed = this._ensureFeed();
    // прежний ресурс замещается: его позицию фиксируем, пока прогон ядра ещё его
    this._state.resource?._freeze();
    const gen = feed.play(resource._pump, {
      onStarted: () => this._onStarted(resource),
      onEnd: error => this._onEnd(resource, error),
      onStarved: () => this._onStarved(resource),
    });
    resource._bind(
      () => feed.playedSamples(gen),
      () => feed.queued,
    );
    resource.audioPlayer = this;
    // пустой ресурс (поток кончился без пакетов) играть нечему: buffering -> idle по концу источника
    if (resource.started && resource._pump.packets > 0) {
      this._setState(activeState(AudioPlayerStatus.Playing, resource, feed));
      if (this._state.resource === resource) this._evaluate();
    } else {
      this._setState({ status: AudioPlayerStatus.Buffering, resource });
    }
  }

  _onStarted(resource) {
    const state = this._state;
    if (state.status !== AudioPlayerStatus.Buffering || state.resource !== resource) return;
    this._setState(activeState(AudioPlayerStatus.Playing, resource, this._feed));
    if (this._state.resource === resource) this._evaluate();
  }

  _onEnd(resource, error) {
    const state = this._state;
    if (state.status === AudioPlayerStatus.Idle || state.resource !== resource) return;
    resource._freeze();
    try {
      if (error) this.emit('error', new AudioPlayerError(error, resource));
    } finally {
      const current = this._state;
      if (current.status !== AudioPlayerStatus.Idle && current.resource === resource) {
        this._setState({ status: AudioPlayerStatus.Idle });
      }
    }
  }

  _onStarved(resource) {
    const state = this._state;
    if (state.status === AudioPlayerStatus.Idle || state.resource !== resource) return;
    this._toIdle();
  }

  // Автопауза по числу играбельных подписчиков. Берётся живое `feed.playable`, а не число из события, поэтому
  // запоздавшее событие не вредит. Нативная пауза трансляции ставится слоем; здесь – статусы.
  _evaluate() {
    const state = this._state;
    const feed = this._feed;
    if (!feed || (state.status !== AudioPlayerStatus.Playing && state.status !== AudioPlayerStatus.AutoPaused)) return;
    const playable = feed.playable;
    const { noSubscriber } = this.behaviors;
    if (state.status === AudioPlayerStatus.AutoPaused) {
      if (playable > 0) this._setState(activeState(AudioPlayerStatus.Playing, state.resource, feed));
    } else if (playable === 0) {
      if (noSubscriber === NoSubscriberBehavior.Pause) {
        this._setState(activeState(AudioPlayerStatus.AutoPaused, state.resource, feed));
      } else if (noSubscriber === NoSubscriberBehavior.Stop) {
        this._toIdle();
      }
    }
  }

  /**
   * Поставить на паузу: все подписанные каналы после короткого хвоста тишины замолкают.
   * @param {boolean} [interpolateSilence=true] Принимается для совместимости: хвост тишины в каждом канале всегда есть
   * @returns {boolean} `false`, если плеер не в статусе `playing`
   */
  pause(interpolateSilence = true) {
    void interpolateSilence;
    const state = this._state;
    if (state.status !== AudioPlayerStatus.Playing) return false;
    this._feed.setPaused(true);
    this._setState(activeState(AudioPlayerStatus.Paused, state.resource, this._feed));
    return true;
  }

  /**
   * Продолжить с того же места источника.
   * @returns {boolean} `false`, если плеер не в статусе `paused`
   */
  unpause() {
    const state = this._state;
    if (state.status !== AudioPlayerStatus.Paused) return false;
    this._feed.setPaused(false);
    this._setState(activeState(AudioPlayerStatus.Playing, state.resource, this._feed));
    if (this._state.resource === state.resource) this._evaluate();
    return true;
  }

  /**
   * Остановить и уничтожить ресурс. Хвост тишины у каждого канала свой, поэтому плеер уходит в `idle`
   * сразу, а `force` принимается для совместимости.
   * @param {boolean} [force=false]
   * @returns {boolean} `false`, если плеер уже `idle`
   */
  stop(force = false) {
    void force;
    if (this._state.status === AudioPlayerStatus.Idle) return false;
    this._toIdle();
    return true;
  }

  /**
   * Ресурс можно читать?
   * @returns {boolean}
   */
  checkPlayable() {
    const state = this._state;
    if (state.status === AudioPlayerStatus.Idle || state.status === AudioPlayerStatus.Buffering) return false;
    if (!state.resource.readable) {
      this._toIdle();
      return false;
    }
    return true;
  }

  /**
   * Счётчики плеера: status, subscribers, activeSubscribers, framesPublished, underruns, resyncs, queuedFrames
   * (нативная очередь и предбуфер потока).
   * @returns {Object}
   */
  stats() {
    const feed = this._feed;
    const native = feed ? feed.stats() : null;
    return {
      status: this._state.status,
      subscribers: this.subscribers.length,
      activeSubscribers: feed?.playable ?? 0,
      queuedFrames: native?.queuedFrames ?? 0,
      framesPublished: native?.framesPublished ?? 0,
      underruns: native?.underruns ?? 0,
      resyncs: native?.resyncs ?? 0,
    };
  }
}

/**
 * Создать плеер.
 * @param {Object} [options]
 * @param {{ noSubscriber?: 'pause'|'play'|'stop', maxMissedFrames?: number }} [options.behaviors]
 * `noSubscriber` – что делать, когда некому слать звук (по умолчанию `'pause'`), `maxMissedFrames` –
 * сколько кадров подряд плеер может не получить из источника, прежде чем остановиться (по умолчанию 5)
 * @param {boolean} [options.debug] `false` отключает событие `'debug'`
 * @returns {AudioPlayer}
 */
function createAudioPlayer(options) {
  return new AudioPlayer(options);
}

module.exports = {
  AudioPlayer,
  AudioPlayerError,
  AudioPlayerStatus,
  NoSubscriberBehavior,
  PlayerSubscription,
  createAudioPlayer,
};
