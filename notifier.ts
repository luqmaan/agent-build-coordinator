'use strict';

// =============================================================================
// Notification dispatch — pluggable notification backends
// =============================================================================
// Currently supports Telegram. Add Slack, Discord, webhooks, etc. as needed.
// All sends are best-effort (never throw, never block builds).
// =============================================================================

const https = require('https');

class Notifier {
  constructor(config = {}) {
    this.telegram = config.telegram || null;
  }

  /**
   * Send a notification to all configured backends.
   * Never throws — failures are silently ignored.
   */
  async send(message) {
    const promises = [];
    if (this.telegram?.token && this.telegram?.chatId) {
      promises.push(this._sendTelegram(message));
    }
    await Promise.allSettled(promises);
  }

  _sendTelegram(message) {
    return new Promise((resolve) => {
      const postData = `chat_id=${encodeURIComponent(this.telegram.chatId)}&text=${encodeURIComponent(message)}`;
      const req = https.request({
        hostname: 'api.telegram.org',
        path: `/bot${this.telegram.token}/sendMessage`,
        method: 'POST',
        headers: {
          'Content-Type': 'application/x-www-form-urlencoded',
          'Content-Length': Buffer.byteLength(postData),
        },
        timeout: 10000,
      }, (res) => {
        res.resume(); // Drain response
        resolve();
      });
      req.on('error', () => resolve());
      req.on('timeout', () => { req.destroy(); resolve(); });
      req.write(postData);
      req.end();
    });
  }
}

module.exports = { Notifier };
