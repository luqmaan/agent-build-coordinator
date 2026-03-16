'use strict';

const fs = require('fs');
const http = require('http');
const path = require('path');

let promClient = null;
try {
  promClient = require('prom-client');
} catch {}

class CoordinatorMetrics {
  constructor(config = {}, logger = console) {
    this.config = config;
    this.logger = logger;
    this.enabled = !!promClient;
    this.server = null;
    this.registry = null;
    this.metricsTextFile = config.textFile || null;
    this.boundPort = null;
    this.hydratedBuildKeys = new Set();
    this.hydratedLastCompletionSeconds = 0;
    this.hydratedLastSuccessSeconds = 0;

    if (!this.enabled) return;

    this.registry = new promClient.Registry();
    this.buildState = new promClient.Gauge({
      name: 'build_coordinator_build_state',
      help: 'Build state by state label',
      labelNames: ['state'],
      registers: [this.registry],
    });
    this.activeSessions = new promClient.Gauge({
      name: 'build_coordinator_active_sessions',
      help: 'Number of active client sessions',
      registers: [this.registry],
    });
    this.queueDepth = new promClient.Gauge({
      name: 'build_coordinator_queue_depth',
      help: 'Number of queued build requests',
      registers: [this.registry],
    });
    this.buildsTotal = new promClient.Counter({
      name: 'build_coordinator_builds_total',
      help: 'Completed build count',
      labelNames: ['result', 'reason'],
      registers: [this.registry],
    });
    this.buildDuration = new promClient.Histogram({
      name: 'build_coordinator_build_duration_seconds',
      help: 'Build duration in seconds',
      labelNames: ['result'],
      buckets: [5, 15, 30, 60, 90, 120, 180, 300, 600],
      registers: [this.registry],
    });
    this.stepDuration = new promClient.Histogram({
      name: 'build_coordinator_step_duration_seconds',
      help: 'Step duration in seconds',
      labelNames: ['step', 'result'],
      buckets: [0.1, 1, 5, 10, 30, 60, 120, 300],
      registers: [this.registry],
    });
    this.lastSuccess = new promClient.Gauge({
      name: 'build_coordinator_last_success_timestamp_seconds',
      help: 'Unix timestamp of the last successful build',
      registers: [this.registry],
    });
    this.lastCompletion = new promClient.Gauge({
      name: 'build_coordinator_last_completion_timestamp_seconds',
      help: 'Unix timestamp of the last completed build regardless of result',
      registers: [this.registry],
    });

    this.setBuildState('idle');
    this.setActiveSessions(0);
    this.setQueueDepth(0);
  }

  hydrateFromBuilds(builds = []) {
    if (!this.enabled || !Array.isArray(builds) || builds.length === 0) return;
    const completions = builds.filter((build) => build?.finishedAt);
    const successes = completions.filter((build) => build.state === 'success');
    for (const build of completions) {
      const buildKey = this._buildKey(build);
      if (this.hydratedBuildKeys.has(buildKey)) continue;
      this._recordBuildMetrics(build);
      this.hydratedBuildKeys.add(buildKey);
    }
    const lastCompletion = completions.reduce((max, build) => Math.max(max, Math.floor(build.finishedAt / 1000)), this.hydratedLastCompletionSeconds);
    const lastSuccess = successes.reduce((max, build) => Math.max(max, Math.floor(build.finishedAt / 1000)), this.hydratedLastSuccessSeconds);
    this.hydratedLastCompletionSeconds = lastCompletion;
    this.hydratedLastSuccessSeconds = lastSuccess;
    if (lastCompletion > 0) this.lastCompletion.set(lastCompletion);
    if (lastSuccess > 0) this.lastSuccess.set(lastSuccess);
    this._flushTextFile();
  }

  start() {
    if (!this.enabled || this.config.port == null || this.server) return Promise.resolve(false);

    const host = this.config.host || '127.0.0.1';
    const route = this.config.path || '/metrics';

    return new Promise((resolve, reject) => {
      let settled = false;
      this.server = http.createServer(async (req, res) => {
        if (!this.registry || req.url !== route) {
          res.statusCode = 404;
          res.end('not found');
          return;
        }

        try {
          res.statusCode = 200;
          res.setHeader('Content-Type', this.registry.contentType);
          res.end(await this.registry.metrics());
        } catch (error) {
          res.statusCode = 500;
          res.end('metrics unavailable');
          this.logger.error(`[coordinator-metrics] Failed to render metrics: ${error.message}`);
        }
      });
      this.server.on('error', (error) => {
        this.logger.error(`[coordinator-metrics] Failed to start metrics server on ${host}:${this.config.port}: ${error.message}`);
        this.server = null;
        this.boundPort = null;
        if (!settled) {
          settled = true;
          if (this.config.failOnError) {
            reject(error);
          } else {
            resolve(false);
          }
        }
      });
      this.server.listen(this.config.port, host, () => {
        this.boundPort = this.server?.address()?.port || this.config.port;
        settled = true;
        resolve(true);
      });
    });
  }

  stop() {
    if (this.server) {
      this.server.close();
      this.server = null;
      this.boundPort = null;
    }
  }

  setBuildState(state) {
    if (!this.enabled) return;
    for (const name of ['idle', 'building', 'deploying']) {
      this.buildState.set({ state: name }, name === state ? 1 : 0);
    }
    this._flushTextFile();
  }

  setActiveSessions(count) {
    if (!this.enabled) return;
    this.activeSessions.set(count);
    this._flushTextFile();
  }

  setQueueDepth(count) {
    if (!this.enabled) return;
    this.queueDepth.set(count);
    this._flushTextFile();
  }

  observeBuild(result, duration, reason) {
    if (!this.enabled) return;
    this._recordBuildMetrics({
      state: result,
      resultReason: reason || 'none',
      duration,
    });
    const nowSeconds = Math.floor(Date.now() / 1000);
    this.lastCompletion.set(nowSeconds);
    if (result === 'success') this.lastSuccess.set(nowSeconds);
    this._flushTextFile();
  }

  observeStep(step, result, duration) {
    if (!this.enabled || typeof duration !== 'number' || duration < 0) return;
    this.stepDuration.observe({ step, result }, duration);
    this._flushTextFile();
  }

  _flushTextFile() {
    if (!this.enabled || !this.metricsTextFile || !this.registry) return;
    this.registry.metrics()
      .then((metrics) => {
        fs.mkdirSync(path.dirname(this.metricsTextFile), { recursive: true });
        fs.writeFileSync(this.metricsTextFile, metrics);
      })
      .catch(() => {});
  }

  _recordBuildMetrics(build) {
    const labels = this._buildMetricLabels(build);
    if (!labels) return;

    this.buildsTotal.inc(labels);
    if (typeof build.duration === 'number' && build.duration >= 0) {
      this.buildDuration.observe({ result: labels.result }, build.duration);
    }
  }

  _buildMetricLabels(build) {
    if (!build || !build.state) return null;

    if (build.state === 'success') {
      return { result: 'success', reason: build.resultReason || 'none' };
    }

    if (build.state === 'failed') {
      return { result: 'failed', reason: build.resultReason || 'failed' };
    }

    if (build.state === 'cancelled') {
      return { result: 'cancelled', reason: build.resultReason || this._inferCancelledReason(build) };
    }

    if (build.state === 'interrupted') {
      return { result: 'cancelled', reason: build.resultReason || 'interrupted' };
    }

    return null;
  }

  _inferCancelledReason(build) {
    if (typeof build?.error === 'string' && build.error.includes('Superseded by')) {
      return 'superseded';
    }
    return 'cancelled';
  }

  _buildKey(build) {
    return [build?.buildId || 'unknown', build?.state || 'unknown', build?.finishedAt || '0'].join(':');
  }
}

module.exports = { CoordinatorMetrics };
