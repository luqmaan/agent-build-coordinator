'use strict';

const fs = require('fs');

class StateWriter {
  constructor({ store, statusFile, logger = console }) {
    this.store = store;
    this.statusFile = statusFile || null;
    this.logger = logger;
  }

  write({ buildState, currentBuild, lastBuild, pendingRequest, scheduledBuildStart, activeSessions, queueDepth }) {
    const status = {
      state: buildState === 'idle'
        ? (lastBuild?.state || 'idle')
        : buildState,
      build_id: currentBuild?.buildId || lastBuild?.buildId || '',
      session: currentBuild?.session || lastBuild?.session || '',
      log: lastBuild?.logFile || '',
      started_at: currentBuild?.startedAt
        ? new Date(currentBuild.startedAt).toISOString().replace('T', ' ').slice(0, 19)
        : '',
      finished_at: lastBuild?.finishedAt
        ? new Date(lastBuild.finishedAt).toISOString().replace('T', ' ').slice(0, 19)
        : '',
      error_summary: lastBuild?.error || '',
      step: currentBuild?.step || '',
      active_sessions: activeSessions,
      queue_depth: queueDepth,
      build_state: buildState,
    };

    let ok = true;

    try {
      this.store.saveState({
        version: 1,
        updatedAt: Date.now(),
        buildState,
        currentBuild,
        lastBuild,
        pendingRequest,
        scheduledBuildStart,
        activeSessions,
      });
    } catch (error) {
      ok = false;
      this._logError(`Failed to persist coordinator state: ${error.message}`);
    }

    if (!this.statusFile) return ok;

    try {
      fs.writeFileSync(this.statusFile, JSON.stringify(status, null, 2) + '\n');
    } catch (error) {
      ok = false;
      this._logError(`Failed to write coordinator status file ${this.statusFile}: ${error.message}`);
    }

    return ok;
  }

  _logError(message) {
    if (typeof this.logger?.error === 'function') {
      this.logger.error(message);
    }
  }
}

module.exports = { StateWriter };
