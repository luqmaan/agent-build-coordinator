'use strict';

const DEPLOYING_STEP_NAMES = new Set(['canary', 'deploy', 'health-check', 'restart']);

class BuildManager {
  constructor(restoredState = null) {
    this.buildState = 'idle';
    this.currentBuild = null;
    this.lastBuild = null;
    this.pendingRequest = null;
    this.scheduledBuildStart = null;

    if (restoredState?.lastBuild) {
      this.lastBuild = restoredState.lastBuild;
    }

    if (restoredState?.currentBuild && restoredState?.buildState && restoredState.buildState !== 'idle') {
      const startedAt = restoredState.currentBuild.startedAt || Date.now();
      this.lastBuild = {
        buildId: restoredState.currentBuild.buildId,
        session: restoredState.currentBuild.session,
        state: 'interrupted',
        resultReason: 'interrupted',
        commit: restoredState.currentBuild.commit || null,
        duration: Math.max(0, Math.round((Date.now() - startedAt) / 1000)),
        error: 'Coordinator restarted during an active build',
        finishedAt: Date.now(),
      };
      this.interruptedBuild = restoredState.currentBuild;
    } else {
      this.interruptedBuild = null;
    }
  }

  queueDepth() {
    let count = 0;
    if (this.pendingRequest) count++;
    if (this.scheduledBuildStart) count++;
    return count;
  }

  clearScheduledBuildStart() {
    this.scheduledBuildStart = null;
  }

  scheduleBuildStart(scheduledBuildStart) {
    this.scheduledBuildStart = scheduledBuildStart;
  }

  setPendingRequest(pendingRequest) {
    this.pendingRequest = pendingRequest;
  }

  takePendingRequest() {
    const pending = this.pendingRequest;
    this.pendingRequest = null;
    return pending;
  }

  startBuild({ buildId, session, commit, startedAt = Date.now() }) {
    this.buildState = 'building';
    this.currentBuild = {
      buildId,
      session,
      startedAt,
      step: null,
      commit,
      stepTimings: {},
      stepStartedAt: null,
    };
    return this.currentBuild;
  }

  markStepRunning(name, at = Date.now()) {
    if (!this.currentBuild) return;
    this.currentBuild.step = name;
    this.currentBuild.stepStartedAt = at;
    if (DEPLOYING_STEP_NAMES.has(name)) {
      this.buildState = 'deploying';
    }
  }

  markStepPassed(name, at = Date.now()) {
    if (!this.currentBuild || !this.currentBuild.stepStartedAt) return null;
    const elapsed = Math.round((at - this.currentBuild.stepStartedAt) / 1000);
    this.currentBuild.stepTimings[name] = elapsed;
    this.currentBuild.stepStartedAt = null;
    return elapsed;
  }

  cancelCurrent({ reason = 'cancelled', reasonCode = 'cancelled', finishedAt = Date.now() }) {
    if (!this.currentBuild) return null;
    this.lastBuild = {
      buildId: this.currentBuild.buildId,
      session: this.currentBuild.session,
      state: 'cancelled',
      resultReason: reasonCode,
      commit: this.currentBuild.commit || null,
      duration: Math.round((finishedAt - this.currentBuild.startedAt) / 1000),
      finishedAt,
      error: reason,
    };
    return this.lastBuild;
  }

  finishSuccess({ buildId, session, commit, duration, logFile, finishedAt = Date.now(), resultReason = 'none' }) {
    this.lastBuild = {
      buildId,
      session,
      state: 'success',
      resultReason,
      commit,
      duration,
      logFile,
      finishedAt,
    };
    return this.lastBuild;
  }

  finishFailure({ buildId, session, commit, duration, error, logFile, finishedAt = Date.now(), resultReason = 'failed' }) {
    this.lastBuild = {
      buildId,
      session,
      state: 'failed',
      resultReason,
      commit,
      duration,
      error,
      logFile,
      finishedAt,
    };
    return this.lastBuild;
  }

  finishCancelled({ buildId, session, commit, duration, logFile, finishedAt = Date.now(), resultReason = 'cancelled' }) {
    this.lastBuild = {
      buildId,
      session,
      state: 'cancelled',
      resultReason,
      commit,
      duration,
      logFile,
      finishedAt,
    };
    return this.lastBuild;
  }

  setIdle() {
    this.buildState = 'idle';
    this.currentBuild = null;
  }

  snapshot(activeSessions) {
    return {
      version: 1,
      updatedAt: Date.now(),
      buildState: this.buildState,
      currentBuild: this.currentBuild,
      lastBuild: this.lastBuild,
      pendingRequest: this.pendingRequest,
      scheduledBuildStart: this.scheduledBuildStart,
      activeSessions,
    };
  }
}

module.exports = { BuildManager, DEPLOYING_STEP_NAMES };
