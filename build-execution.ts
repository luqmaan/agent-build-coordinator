'use strict';

const { DEPLOYING_STEP_NAMES } = require('./build-manager.ts');

async function runBuildExecution({
  session,
  pipeline,
  buildManager,
  store,
  metrics,
  timingTracker,
  notifier,
  broadcast,
  updateMetrics,
  writeStatus,
  getCurrentHead,
}) {
  const buildId = new Date().toISOString().replace(/[-:T.Z]/g, '').slice(0, 15);
  const commit = getCurrentHead();
  const estimates = timingTracker.getEstimates();

  buildManager.startBuild({
    buildId,
    session,
    commit,
    startedAt: Date.now(),
  });

  store.appendEvent('build-started', {
    buildId,
    session,
    commit,
    startedAt: buildManager.currentBuild.startedAt,
  });
  updateMetrics();

  pipeline.on('step', (info) => {
    if (!buildManager.currentBuild || buildManager.currentBuild.buildId !== buildId) return;

    if (info.status === 'running') {
      buildManager.markStepRunning(info.name);
    } else if (info.status === 'passed') {
      const elapsed = buildManager.markStepPassed(info.name);
      if (elapsed != null) {
        metrics.observeStep(info.name, 'passed', elapsed);
      }
    } else if (DEPLOYING_STEP_NAMES.has(info.name)) {
      buildManager.buildState = 'deploying';
    }

    const stepMessage = {
      type: 'build-step',
      buildId,
      session,
      ...info,
    };
    if (info.status === 'running' && estimates?.steps?.[info.name]) {
      stepMessage.estimatedDuration = estimates.steps[info.name];
    }

    store.appendEvent('build-step', {
      buildId,
      session,
      name: info.name,
      status: info.status,
      step: info.step,
      total: info.total,
    });
    broadcast(stepMessage);
    updateMetrics();
    writeStatus();
  });

  pipeline.on('log', (line) => {
    if (buildManager.currentBuild && buildManager.currentBuild.buildId !== buildId) return;
    broadcast({ type: 'build-log', buildId, line });
  });

  pipeline.on('notify', (message) => {
    store.appendEvent('notification', { buildId, message });
    notifier.send(message).catch(() => {});
  });

  broadcast({ type: 'build-started', buildId, session, commit, estimates });
  writeStatus();

  const result = await pipeline.run(buildId, session);
  const isStillActive = buildManager.currentBuild?.buildId === buildId;
  const stepTimings = buildManager.currentBuild?.stepTimings || {};
  const buildStartedAt = buildManager.currentBuild?.startedAt || Date.now();
  const activeStep = buildManager.currentBuild?.step || null;
  const activeStepStartedAt = buildManager.currentBuild?.stepStartedAt || null;

  if (activeStep && activeStepStartedAt && result.reason !== 'cancelled') {
    const elapsed = Math.max(0, Math.round((Date.now() - activeStepStartedAt) / 1000));
    metrics.observeStep(activeStep, result.success ? 'passed' : 'failed', elapsed);
  }

  if (result.success) {
    buildManager.lastBuild = buildManager.finishSuccess({
      buildId,
      session,
      commit,
      duration: result.duration,
      logFile: result.logFile,
      finishedAt: Date.now(),
      resultReason: 'none',
    });
    store.appendEvent('build-succeeded', {
      buildId,
      session,
      commit,
      duration: result.duration,
      logFile: result.logFile,
    });
    broadcast({
      type: 'build-succeeded',
      buildId,
      session,
      commit,
      duration: result.duration,
      logFile: result.logFile,
    });
    store.appendBuild(buildManager.lastBuild);
    metrics.observeBuild('success', result.duration, 'none');
    timingTracker.recordBuild(buildId, commit, buildStartedAt, result.duration, stepTimings);
  } else if (result.reason === 'cancelled') {
    if (!buildManager.lastBuild || buildManager.lastBuild.buildId !== buildId) {
      buildManager.lastBuild = buildManager.finishCancelled({
        buildId,
        session,
        commit,
        duration: result.duration,
        logFile: result.logFile,
        finishedAt: Date.now(),
        resultReason: 'cancelled',
      });
      store.appendBuild(buildManager.lastBuild);
      metrics.observeBuild('cancelled', result.duration, 'cancelled');
    }
  } else {
    const failureReason = result.reason || 'failed';
    buildManager.lastBuild = buildManager.finishFailure({
      buildId,
      session,
      commit,
      duration: result.duration,
      error: result.error,
      logFile: result.logFile,
      finishedAt: Date.now(),
      resultReason: failureReason,
    });
    store.appendEvent('build-failed', {
      buildId,
      session,
      commit,
      duration: result.duration,
      error: result.error,
      reason: failureReason,
      logFile: result.logFile,
    });
    broadcast({
      type: 'build-failed',
      buildId,
      session,
      error: result.error,
      logFile: result.logFile,
    });
    store.appendBuild(buildManager.lastBuild);
    metrics.observeBuild('failed', result.duration, failureReason);
    notifier.send(`Build ${buildId} FAILED: ${result.error}`).catch(() => {});
  }

  if (isStillActive) {
    buildManager.setIdle();
  }
  updateMetrics();
  writeStatus();

  return {
    buildId,
    commit,
    isStillActive,
  };
}

module.exports = { runBuildExecution };
