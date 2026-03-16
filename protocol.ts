'use strict';

// =============================================================================
// Build Coordinator Protocol
// =============================================================================
// Newline-delimited JSON over Unix domain socket.
// All messages have a `type` field. Messages are one JSON object per line.
// =============================================================================

const MSG = {
  // ── Client → Server ─────────────────────────────────────────────────────
  REGISTER:       'register',        // { session, pid }
  BUILD_REQUEST:  'build-request',   // { session?, commit? }
  BUILD_CANCEL:   'build-cancel',    // {}
  STATUS:         'status',          // {}
  SESSIONS:       'sessions',        // {}
  PUSH_INTENT:    'push-intent',     // { files? }
  FILE_EDIT:      'file-edit',       // { file }
  HEARTBEAT:      'heartbeat',       // {}

  // ── Server → Client (responses) ─────────────────────────────────────────
  REGISTERED:         'registered',         // { sessionId, activeSessions, buildState, currentBuild? }
  STATUS_RESPONSE:    'status-response',    // { buildState, currentBuild?, lastBuild?, activeSessions, sessions }
  SESSIONS_RESPONSE:  'sessions-response',  // { sessions }
  OK:                 'ok',                 // {}
  ERROR:              'error',              // { message }

  // ── Server → Client (broadcasts) ────────────────────────────────────────
  BUILD_ALREADY_BUILT: 'build-already-built', // { commit, lastBuild } — sent to requester only
  BUILD_QUEUED:      'build-queued',      // { buildId, session, position }
  BUILD_STARTED:     'build-started',     // { buildId, session, commit?, estimates? }
  BUILD_STEP:        'build-step',        // { buildId, session, name, status, step, total, estimatedDuration? }
  BUILD_LOG:         'build-log',         // { buildId, line }
  BUILD_SUCCEEDED:   'build-succeeded',   // { buildId, session, duration, logFile }
  BUILD_FAILED:      'build-failed',      // { buildId, session, error, logFile }
  BUILD_CANCELLED:   'build-cancelled',   // { buildId, session, reason }
  SESSION_JOINED:    'session-joined',    // { session, activeSessions }
  SESSION_LEFT:      'session-left',      // { session, activeSessions }
  CONFLICT_WARNING:  'conflict-warning',  // { warnings: string[] }
  PUSH_ANNOUNCED:    'push-announced',    // { session, files }
};

/**
 * Encode a message object to a newline-terminated JSON string.
 */
function encode(msg) {
  return JSON.stringify(msg) + '\n';
}

/**
 * Create a streaming parser for newline-delimited JSON.
 * Handles partial reads, multiple messages per chunk, and Buffer input.
 *
 * @param {function} onMessage - Called with each parsed message object
 * @returns {{ feed: function, pending: boolean }}
 */
function createParser(onMessage) {
  let buffer = '';
  return {
    feed(data) {
      buffer += data.toString();
      let idx;
      while ((idx = buffer.indexOf('\n')) !== -1) {
        const line = buffer.slice(0, idx).trim();
        buffer = buffer.slice(idx + 1);
        if (line) {
          try {
            onMessage(JSON.parse(line));
          } catch {
            // Ignore malformed JSON — don't crash on garbage input
          }
        }
      }
    },
    get pending() {
      return buffer.length > 0;
    },
  };
}

module.exports = { MSG, encode, createParser };
