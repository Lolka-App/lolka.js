'use strict';

const { debuglog } = require('node:util');

const debug = debuglog('lolkajs-voice');

// JSON-RPC поверх WebSocket к голосовому серверу.
//   request:      { id, method, data }
//   response:     { id, response: true, data } | { id, response: true, error }
//   notification: { notification: true, method, data }
//
// `ws` берётся из node_modules пакета-хозяина и загружается лениво.
class Signaling {
  /**
   * @param {string} url
   * @param {(method: string, data: Object) => any} onNotification может вернуть Promise: его ошибка не роняет процесс
   * @param {() => void} [onClose] сокет оборвался не по `close()`
   * @param {{ requestTimeoutMs?: number }} [options]
   */
  constructor(url, onNotification, onClose, { requestTimeoutMs = 15000 } = {}) {
    this.url = url;
    this.onNotification = onNotification;
    this.onClose = onClose;
    this.requestTimeoutMs = requestTimeoutMs;
    this.closing = false;
    this.ws = null;
    this.pending = new Map();
    this.nextId = 1;
  }

  connect() {
    return new Promise((resolve, reject) => {
      const WebSocket = require('ws');
      this.ws = new WebSocket(this.url);
      this.ws.on('open', resolve);
      this.ws.on('error', reject);
      this.ws.on('close', () => {
        for (const [id, p] of this.pending) {
          this.pending.delete(id);
          p.reject(new Error('voice signaling closed'));
        }
        if (!this.closing) this.onClose?.();
      });
      this.ws.on('message', buffer => {
        let obj;
        try {
          obj = JSON.parse(buffer.toString());
        } catch {
          return;
        }
        if (obj.response) {
          const p = this.pending.get(obj.id);
          if (p) {
            this.pending.delete(obj.id);
            if (obj.error) p.reject(new Error(String(obj.error)));
            else p.resolve(obj.data ?? {});
          }
        } else if (obj.notification) {
          // обработчик вправе слать свои запросы: ответы читает тот же цикл сообщений
          let result;
          try {
            result = this.onNotification(obj.method, obj.data ?? {});
          } catch (error) {
            debug('notification %s failed: %s', obj.method, error?.message);
            return;
          }
          Promise.resolve(result).catch(error => debug('notification %s failed: %s', obj.method, error?.message));
        }
      });
    });
  }

  request(method, data = {}, timeout = this.requestTimeoutMs) {
    return new Promise((resolve, reject) => {
      if (!this.ws || this.closing) {
        reject(new Error('voice signaling closed'));
        return;
      }
      const id = this.nextId++;
      const timer = setTimeout(() => {
        if (this.pending.has(id)) {
          this.pending.delete(id);
          reject(new Error(`voice signaling timeout: ${method}`));
        }
      }, timeout);
      this.pending.set(id, {
        resolve: value => {
          clearTimeout(timer);
          resolve(value);
        },
        reject: error => {
          clearTimeout(timer);
          reject(error);
        },
      });
      try {
        this.ws.send(JSON.stringify({ id, method, data }));
      } catch (error) {
        this.pending.delete(id);
        clearTimeout(timer);
        reject(error);
      }
    });
  }

  close() {
    this.closing = true;
    try {
      this.ws?.close();
    } catch {
      // ignore
    }
    for (const [id, p] of this.pending) {
      this.pending.delete(id);
      p.reject(new Error('voice signaling closed'));
    }
  }
}

module.exports = { Signaling };
