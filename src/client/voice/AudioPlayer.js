'use strict';

// Плеер в духе @discordjs/voice: одна сторона источника. Плеер держит ресурс и свои часы, а подписанные
// соединения (`connection.subscribe(player)`) берут его кадры и сами собирают RTP: payload общий,
// SSRC, seq и timestamp у каждого соединения свои. Ресурс читается и кодируется один раз.
//
// Плеер стоит в общем пейсере как производитель (в статусах playing и autopaused) и в каждом тике
// публикует до 3 кадров раньше, чем отправители соединений их заберут. Плеер никогда не ждёт
// соединения: медленное отстаёт и прыгает к текущему месту (см. media/FrameRing.js).

const EventEmitter = require('node:events');
const { FrameRing, RingTap } = require('./media/FrameRing');
const { Pacer } = require('./media/Pacer');

const FRAME_SAMPLES = 960;
const SAMPLES_PER_MS = 48;
const MAX_BURST_SAMPLES = 3 * FRAME_SAMPLES; // догонка за одно пробуждение
const MAX_LAG_SAMPLES = 10 * FRAME_SAMPLES;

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

/** Курсор подписки в кольце плеера. */
class PlayerTap extends RingTap {
  constructor(player) {
    super(player._ring);
    this.player = player;
    this.offset = null;
    this.onChange = null;
  }

  get playing() {
    return this.player._state.status === AudioPlayerStatus.Playing;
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
    /** @internal */
    this.tap = new PlayerTap(player);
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
   * @param {Pacer} [options.pacer] Только для тестов
   * @param {() => number} [options.now] Только для тестов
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
    this._pacer = options.pacer ?? Pacer.shared;
    this._now = options.now ?? (() => performance.now());
    this._ring = new FrameRing();
    this._events = []; // события смены состояния из тика: уходят в `afterTick`, после отправителей
    this._active = false;
    this._inactiveAt = null;
    this._due = 0;
    this._sent = 0;
    this._counters = { framesPublished: 0, underruns: 0, resyncs: 0 };
  }

  /** Соединения, которым плеер может сейчас слать звук: открыт транспорт и нет паузы соединения. */
  get playable() {
    return this.subscribers.filter(({ connection }) => connection._sender.canSend).map(({ connection }) => connection);
  }

  _playableCount() {
    let count = 0;
    for (const { connection } of this.subscribers) if (connection._sender.canSend) count++;
    return count;
  }

  /** Состояние плеера. */
  get state() {
    return this._state;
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

  // `inTick`: состояние меняется сразу, а события копятся и уходят из `afterTick` в конце того же тика
  // пейсера, после отправителей: обработчик (например, синхронный запуск ffmpeg на `idle`) не задерживает
  // пакеты тика, и между сменой состояния и событием не вклинивается чужой код. Синхронная смена
  // состояния вне тика сначала отдаёт накопленные события, чтобы порядок не нарушился.
  _setState(newState, inTick = false) {
    const oldState = this._state;
    const newResource = newState.resource;
    if (oldState.status !== AudioPlayerStatus.Idle && oldState.resource !== newResource) this._release(oldState.resource);
    if (oldState.status === AudioPlayerStatus.Buffering && oldState.resource === newResource) newResource._onChange = null;
    const didChangeResources =
      oldState.status !== AudioPlayerStatus.Idle &&
      newState.status === AudioPlayerStatus.Playing &&
      oldState.resource !== newResource;
    this._state = newState;
    this._syncPacer();
    this._notifyTaps();
    const emit = () => {
      this.emit('stateChange', oldState, newState);
      if (oldState.status !== newState.status || didChangeResources) this.emit(newState.status, oldState, newState);
      this.debug?.(`state change:\nfrom ${stringifyState(oldState)}\nto ${stringifyState(newState)}`);
    };
    if (inTick) {
      this._events.push(emit);
    } else {
      this._flushEvents();
      emit();
    }
  }

  /** Производитель тика пейсера: отдать события, накопленные в `onTick`. */
  afterTick() {
    this._flushEvents();
  }

  _flushEvents() {
    while (this._events.length > 0) {
      const emit = this._events.shift();
      try {
        emit();
      } catch (error) {
        process.nextTick(() => {
          throw error;
        });
      }
    }
  }

  _release(resource) {
    resource._onError = null;
    resource._onChange = null;
    resource.audioPlayer = undefined;
    resource._destroy();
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
    resource.audioPlayer = this;
    resource._onError = error => this._onResourceError(resource, error);
    if (resource.started) {
      this._setState({ status: AudioPlayerStatus.Playing, missedFrames: 0, playbackDuration: 0, resource });
    } else {
      resource._onChange = () => this._onResourceChange(resource);
      this._setState({ status: AudioPlayerStatus.Buffering, resource });
    }
  }

  _onResourceChange(resource) {
    const state = this._state;
    if (state.status !== AudioPlayerStatus.Buffering || state.resource !== resource) return;
    if (resource._drained) {
      this._setState({ status: AudioPlayerStatus.Idle });
      return;
    }
    this._setState({ status: AudioPlayerStatus.Playing, missedFrames: 0, playbackDuration: 0, resource });
  }

  _onResourceError(resource, error) {
    const state = this._state;
    try {
      if (state.status !== AudioPlayerStatus.Idle) this.emit('error', new AudioPlayerError(error, state.resource));
    } finally {
      const current = this._state;
      if (current.status !== AudioPlayerStatus.Idle && current.resource === resource) {
        this._setState({ status: AudioPlayerStatus.Idle });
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
    if (this._state.status !== AudioPlayerStatus.Playing) return false;
    this._setState({ ...this._state, status: AudioPlayerStatus.Paused });
    return true;
  }

  /**
   * Продолжить с того же места источника.
   * @returns {boolean} `false`, если плеер не в статусе `paused`
   */
  unpause() {
    if (this._state.status !== AudioPlayerStatus.Paused) return false;
    this._setState({ ...this._state, status: AudioPlayerStatus.Playing, missedFrames: 0 });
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
    this._setState({ status: AudioPlayerStatus.Idle });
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
      this._setState({ status: AudioPlayerStatus.Idle });
      return false;
    }
    return true;
  }

  /**
   * Счётчики плеера: status, subscribers, activeSubscribers, framesPublished, underruns, resyncs, queuedFrames.
   * @returns {Object}
   */
  stats() {
    const state = this._state;
    return {
      status: state.status,
      subscribers: this.subscribers.length,
      activeSubscribers: this._playableCount(),
      queuedFrames: state.resource?.queued ?? 0,
      ...this._counters,
    };
  }

  _notifyTaps() {
    for (const { tap } of [...this.subscribers]) tap.onChange?.();
  }

  // В пейсере плеер стоит в playing и autopaused. На входе часы догоняют время простоя, чтобы
  // разрыв в звуке стал разрывом в timestamp каждого канала.
  _syncPacer() {
    const { status } = this._state;
    const run = status === AudioPlayerStatus.Playing || status === AudioPlayerStatus.AutoPaused;
    if (run === this._active) return;
    this._active = run;
    if (run) {
      if (this._inactiveAt !== null) this._due += Math.round((this._now() - this._inactiveAt) * SAMPLES_PER_MS);
      this._sent = Math.max(this._sent, this._due);
      this._inactiveAt = null;
      this._pacer.addProducer(this);
    } else {
      this._inactiveAt = this._now();
      this._pacer.removeProducer(this);
    }
  }

  onError(error) {
    const resource = this._state.resource;
    if (this._state.status !== AudioPlayerStatus.Idle) this._setState({ status: AudioPlayerStatus.Idle }, true);
    process.nextTick(() => {
      if (this.listenerCount('error') > 0) this.emit('error', resource ? new AudioPlayerError(error, resource) : error);
      else throw error;
    });
  }

  onTick(ticks) {
    let state = this._state;
    if (state.status !== AudioPlayerStatus.Playing && state.status !== AudioPlayerStatus.AutoPaused) return;
    this._due += ticks * FRAME_SAMPLES;
    const active = this._playableCount();
    if (state.status === AudioPlayerStatus.AutoPaused) {
      if (active === 0) {
        this._sent = this._due;
        return;
      }
      this._sent = this._due - FRAME_SAMPLES;
      this._setState({ ...state, status: AudioPlayerStatus.Playing, missedFrames: 0 }, true);
      state = this._state;
      if (state.status !== AudioPlayerStatus.Playing) return;
    } else if (active === 0) {
      const { noSubscriber } = this.behaviors;
      if (noSubscriber === NoSubscriberBehavior.Pause) {
        this._sent = this._due;
        this._setState({ ...state, status: AudioPlayerStatus.AutoPaused }, true);
        return;
      }
      if (noSubscriber === NoSubscriberBehavior.Stop) {
        this._setState({ status: AudioPlayerStatus.Idle }, true);
        return;
      }
    }
    if (this._due - this._sent > MAX_LAG_SAMPLES) {
      this._sent = this._due - FRAME_SAMPLES;
      this._counters.resyncs++;
    }
    const resource = state.resource;
    let burst = 0;
    while (this._sent < this._due && burst < MAX_BURST_SAMPLES) {
      const frame = resource._read();
      if (!frame) {
        if (resource._drained) {
          this._setState({ status: AudioPlayerStatus.Idle }, true);
          return;
        }
        // underrun: дыра во времени, как у Sender; пропущенный кадр считается как в discord.js
        this._counters.underruns++;
        this._sent = this._due;
        state.missedFrames++;
        if (state.missedFrames >= this.behaviors.maxMissedFrames) this._setState({ status: AudioPlayerStatus.Idle }, true);
        return;
      }
      frame.pos = this._sent;
      this._sent += frame.samples;
      this._ring.publish(frame);
      this._counters.framesPublished++;
      state.playbackDuration += frame.samples / SAMPLES_PER_MS;
      state.missedFrames = 0;
      burst += frame.samples;
    }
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
