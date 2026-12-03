'use strict';

const { ensureVoiceDeps } = require('./media/deps');

// JSON-RPC поверх WebSocket к голосовому серверу.
//   request:      { id, method, data }
//   response:     { id, response: true, data } | { id, response: true, error }
//   notification: { notification: true, method, data }
class VoiceSignaling {
  constructor(url, onNotification, onClose) {
    this.url = url;
    this.onNotification = onNotification;
    this.onClose = onClose;
    this.closing = false;
    this.ws = null;
    this.pending = new Map();
    this.nextId = 1;
  }

  connect() {
    return new Promise((resolve, reject) => {
      this.ws = new (ensureVoiceDeps().WebSocket)(this.url);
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
          Promise.resolve(this.onNotification(obj.method, obj.data ?? {})).catch(() => {});
        }
      });
    });
  }

  request(method, data = {}, timeout = 15000) {
    return new Promise((resolve, reject) => {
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
  }
}

module.exports = { VoiceSignaling };
