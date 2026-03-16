'use strict';

// =============================================================================
// Coordinator Server
// =============================================================================
// Unix domain socket server that coordinates multiple Claude Code sessions
// sharing a single build system. Handles:
//
//   - Session registration and lifecycle tracking
//   - Build queue (single build at a time, latest wins)
//   - File edit tracking and conflict detection
//   - Git push coordination and warnings
//   - Event broadcasting to all connected sessions
//   - Backward-compatible status file for legacy scripts
//
// Framework-agnostic — all build/deploy logic is in pipeline.ts.
// =============================================================================

const net = require('net');
const fs = require('fs');
const { execSync } = require('child_process');
const { EventEmitter } = require('events');
const { MSG, encode, createParser } = require('./protocol.ts');
const { Pipeline } = require('./pipeline.ts');
const { runBuildExecution } = require('./build-execution.ts');
const { Notifier } = require('./notifier.ts');
const { TimingTracker } = require('./timing.ts');
const { CoordinatorStore } = require('./store.ts');
const { CoordinatorMetrics } = require('./metrics.ts');
const { SessionRegistry } = require('./session-registry.ts');
const { BuildManager } = require('./build-manager.ts');
const { StateWriter } = require('./state-writer.ts');

class CoordinatorServer extends EventEmitter {
  constructor(config) {
    super();
    this.config = config;
    this.socketPath = config.socketPath;
    this.statusFile = config.statusFile || null;
    this.socketMode = config.socketMode ?? 0o660;

    // ── Session tracking ──────────────────────────────────────────────────
    this.sessionRegistry = new SessionRegistry();

    // ── Build state ───────────────────────────────────────────────────────
    this.pipeline = null;
    this.scheduledBuildTimer = null;

    // ── Commit attribution ────────────────────────────────────────────────
    this.recentCommits = []; // [{ hash, session, timestamp }] — last 50

    // ── Infra ─────────────────────────────────────────────────────────────
    this.server = null;
    this.notifier = new Notifier(config.notifications || {});
    this.store = new CoordinatorStore({
      ...(config.persistence || {}),
      logger: console,
    });
    this.metrics = new CoordinatorMetrics(config.metrics || {}, console);
    this.timingTracker = new TimingTracker(config.timingHistoryFile || config.persistence?.timingHistoryFile);
    this.stateWriter = new StateWriter({ store: this.store, statusFile: this.statusFile, logger: console });

    const restoredState = this.store.loadState();
    this.buildManager = new BuildManager(restoredState);
    if (this.buildManager.interruptedBuild) {
      this.store.appendEvent('build-interrupted', {
        buildId: this.buildManager.interruptedBuild.buildId,
        session: this.buildManager.interruptedBuild.session,
        commit: this.buildManager.interruptedBuild.commit || null,
      });
      this.store.appendBuild(this.buildManager.lastBuild);
    }
    this.metrics.hydrateFromBuilds(this.store.readRecentBuilds(5000));

    // Write initial idle status
    this._updateMetrics();
    this._writeStatus();
  }

  get sessions() {
    return this.sessionRegistry.sessions;
  }

  get buildState() {
    return this.buildManager.buildState;
  }

  set buildState(value) {
    this.buildManager.buildState = value;
  }

  get currentBuild() {
    return this.buildManager.currentBuild;
  }

  set currentBuild(value) {
    this.buildManager.currentBuild = value;
  }

  get lastBuild() {
    return this.buildManager.lastBuild;
  }

  set lastBuild(value) {
    this.buildManager.lastBuild = value;
  }

  get pendingRequest() {
    return this.buildManager.pendingRequest;
  }

  set pendingRequest(value) {
    this.buildManager.pendingRequest = value;
  }

  get scheduledBuildStart() {
    return this.buildManager.scheduledBuildStart;
  }

  set scheduledBuildStart(value) {
    this.buildManager.scheduledBuildStart = value;
  }

  // ── Lifecycle ─────────────────────────────────────────────────────────────

  start() {
    // Remove stale socket file from previous run
    try { fs.unlinkSync(this.socketPath); } catch {}

    this.server = net.createServer((socket) => this._onConnection(socket));

    this.server.on('error', (err) => {
      this.emit('error', err);
    });

    this.server.listen(this.socketPath, () => {
      try { fs.chmodSync(this.socketPath, this.socketMode); } catch {}
      this.metrics.start().catch((err) => this.emit('error', err));
      this.store.appendEvent('coordinator-started', {
        socketPath: this.socketPath,
        pid: process.pid,
      });
      this.emit('listening', this.socketPath);
    });
  }

  stop() {
    this._clearScheduledBuildStart();

    if (this.pipeline) {
      this.pipeline.abort();
      this.pipeline = null;
    }

    for (const [, sess] of this.sessionRegistry.entries()) {
      try { sess.socket.destroy(); } catch {}
    }

    this.sessionRegistry.clear();

    if (this.server) {
      this.server.close();
      try { fs.unlinkSync(this.socketPath); } catch {}
      this.server = null;
    }

    this.metrics.stop();
    this.store.appendEvent('coordinator-stopped', {
      pid: process.pid,
    });
  }

  // ── Connection handling ───────────────────────────────────────────────────

  _onConnection(socket) {
    const socketId = this.sessionRegistry.add(socket);
    const parser = createParser((msg) => this._onMessage(socketId, msg));

    socket.on('data', (data) => parser.feed(data));

    socket.on('close', () => {
      const sess = this.sessionRegistry.remove(socketId);
      if (sess?.session) {
        this._broadcast({
          type: MSG.SESSION_LEFT,
          session: sess.session,
          activeSessions: this._activeSessionCount(),
        }, socketId);
        this.store.appendEvent('session-left', {
          session: sess.session,
          pid: sess.pid,
          activeSessions: this._activeSessionCount(),
        });
        this._updateMetrics();
        this.emit('session-left', sess.session);
      } else if (sess) {
        this._updateMetrics();
      }
    });

    socket.on('error', () => {
      this.sessionRegistry.remove(socketId);
      this._updateMetrics();
    });
  }

  // ── Message dispatch ──────────────────────────────────────────────────────

  _onMessage(socketId, msg) {
    const sess = this.sessionRegistry.get(socketId);
    if (!sess) return;

    this.sessionRegistry.touch(socketId);

    switch (msg.type) {
      case MSG.REGISTER:       return this._handleRegister(socketId, sess, msg);
      case MSG.BUILD_REQUEST:  return this._handleBuildRequest(socketId, sess, msg);
      case MSG.BUILD_CANCEL:   return this._handleBuildCancel(socketId, sess);
      case MSG.STATUS:         return this._handleStatus(socketId);
      case MSG.SESSIONS:       return this._handleSessions(socketId);
      case MSG.PUSH_INTENT:    return this._handlePushIntent(socketId, sess, msg);
      case MSG.FILE_EDIT:      return this._handleFileEdit(socketId, sess, msg);
      case MSG.HEARTBEAT:      return this._send(socketId, { type: MSG.OK });
      default:                 return this._send(socketId, { type: MSG.ERROR, message: `Unknown type: ${msg.type}` });
    }
  }

  // ── Handlers ──────────────────────────────────────────────────────────────

  _handleRegister(socketId, sess, msg) {
    sess = this.sessionRegistry.register(socketId, msg) || sess;

    this._send(socketId, {
      type: MSG.REGISTERED,
      sessionId: sess.session,
      activeSessions: this._activeSessionCount(),
      buildState: this.buildManager.buildState,
      currentBuild: this.buildManager.currentBuild ? {
        buildId: this.buildManager.currentBuild.buildId,
        session: this.buildManager.currentBuild.session,
        startedAt: this.buildManager.currentBuild.startedAt,
        step: this.buildManager.currentBuild.step,
        commit: this.buildManager.currentBuild.commit,
      } : null,
      lastBuild: this.buildManager.lastBuild,
    });

    this._broadcast({
      type: MSG.SESSION_JOINED,
      session: sess.session,
      activeSessions: this._activeSessionCount(),
    }, socketId);
    this.store.appendEvent('session-joined', {
      session: sess.session,
      pid: sess.pid,
      activeSessions: this._activeSessionCount(),
    });
    this._updateMetrics();

    this.emit('session-joined', sess.session);
  }

  _handleBuildRequest(socketId, sess, msg) {
    const session = sess.session || msg.session || `anon-${socketId}`;
    const commit = msg.commit || null;
    const requestedAt = Date.now();

    // Track commit attribution
    if (commit) {
      this.recentCommits.unshift({ hash: commit, session, timestamp: Date.now() });
      if (this.recentCommits.length > 50) this.recentCommits.length = 50;
    }

    // Resolve the actual requested commit — prefer client-sent, fall back to HEAD
    const requestedCommit = commit || this._getCurrentHead();

    // Stale commit warning: if requester's commit differs from actual HEAD
    if (commit) {
      const actualHead = this._getCurrentHead();
      if (actualHead && commit !== actualHead) {
        this._send(socketId, {
          type: MSG.CONFLICT_WARNING,
          warnings: [`Your commit ${commit.slice(0, 7)} differs from HEAD ${actualHead.slice(0, 7)} — someone else may have pushed`],
        });
      }
    }

    // Already-built detection: if idle and last build succeeded with same commit
    if (this.buildState === 'idle' && requestedCommit &&
        this.lastBuild?.state === 'success' && this.lastBuild?.commit === requestedCommit) {
      this._send(socketId, {
        type: MSG.BUILD_ALREADY_BUILT,
        commit: requestedCommit,
        lastBuild: this.lastBuild,
      });
      this.store.appendEvent('build-skipped-already-built', {
        session,
        commit: requestedCommit,
        buildId: this.lastBuild?.buildId || null,
      });
      this._log(`Already built ${requestedCommit.slice(0, 7)} — skipping build for ${session}`);
      return;
    }

    // If a build is already running, check if there's new code to build.
    // Only supersede if git HEAD has changed; otherwise just attach as subscriber.
    if (this.buildState !== 'idle' && this.pipeline) {
      const currentHead = this._getCurrentHead();
      const headChanged = this.currentBuild?.commit && currentHead && currentHead !== this.currentBuild.commit;

      if (headChanged) {
        if (this.buildState === 'deploying') {
          // Deploy in progress — queue the request and let it finish
          this.buildManager.setPendingRequest({ session, requestedAt });
          this._send(socketId, {
            type: MSG.BUILD_QUEUED,
            session,
            reason: 'Deploy in progress, build queued',
          });
          this.store.appendEvent('build-queued', {
            session,
            commit: requestedCommit,
            reason: 'deploy-in-progress',
          });
          this._updateMetrics();
          this._log(`Build queued for ${session} — deploy in progress`);
          return;
        }
        // New commits since build started — cancel and rebuild
        this._log(`New commits detected, superseding build ${this.currentBuild?.buildId}`);
        this.pipeline.abort();
        this._broadcast({
          type: MSG.BUILD_CANCELLED,
          buildId: this.currentBuild?.buildId,
          session: this.currentBuild?.session,
          reason: `Superseded by ${session} (new commits)`,
        });
        this.lastBuild = this.buildManager.cancelCurrent({
          reason: `Superseded by ${session} (new commits)`,
          reasonCode: 'superseded',
          finishedAt: Date.now(),
        });
        this.store.appendEvent('build-cancelled', {
          buildId: this.currentBuild?.buildId || null,
          session: this.currentBuild?.session || null,
          reason: `Superseded by ${session} (new commits)`,
        });
        this.store.appendBuild(this.lastBuild);
        this.metrics.observeBuild('cancelled', this.lastBuild.duration, 'superseded');
        // Fall through to start new build
      } else {
        // Same code — just attach as subscriber
        const estimates = this.timingTracker.getEstimates();
        this._log(`Build already running (${this.currentBuild?.buildId}), ${session} attached as subscriber`);
        this._send(socketId, {
          type: MSG.BUILD_STARTED,
          buildId: this.currentBuild?.buildId,
          session: this.currentBuild?.session,
          commit: this.currentBuild?.commit,
          estimates,
        });
        if (this.currentBuild?.step) {
          const stepEstimate = estimates?.steps?.[this.currentBuild.step] ?? null;
          this._send(socketId, {
            type: MSG.BUILD_STEP,
            buildId: this.currentBuild.buildId,
            name: this.currentBuild.step,
            status: 'running',
            step: '?',
            total: '?',
            estimatedDuration: stepEstimate,
          });
        }
        this.store.appendEvent('build-attached', {
          buildId: this.currentBuild?.buildId || null,
          session,
          commit: this.currentBuild?.commit || null,
        });
        return;
      }
    }

    // Start new build (async — don't await)
    this._scheduleOrStartBuild(socketId, session);
  }

  _handleBuildCancel(socketId, sess) {
    if (this.scheduledBuildStart && this.buildState === 'idle' && !this.pipeline) {
      const scheduled = this.scheduledBuildStart;
      const reason = `Cancelled scheduled build by ${sess.session || 'unknown'}`;
      this._clearScheduledBuildStart();
      this._broadcast({
        type: MSG.BUILD_CANCELLED,
        buildId: null,
        session: scheduled.session,
        reason,
      });
      this.store.appendEvent('build-cancelled', {
        buildId: null,
        session: scheduled.session,
        reason,
      });
      return;
    }

    if (this.buildState === 'idle') {
      this._send(socketId, { type: MSG.ERROR, message: 'No build running' });
      return;
    }

    if (this.pipeline) {
      this.pipeline.abort();
    }

    this._broadcast({
      type: MSG.BUILD_CANCELLED,
      buildId: this.currentBuild?.buildId,
      session: this.currentBuild?.session,
      reason: `Cancelled by ${sess.session || 'unknown'}`,
    });
    this.store.appendEvent('build-cancelled', {
      buildId: this.currentBuild?.buildId || null,
      session: this.currentBuild?.session || null,
      reason: `Cancelled by ${sess.session || 'unknown'}`,
    });
  }

  _handleStatus(socketId) {
    const estimates = this.buildState !== 'idle' ? this.timingTracker.getEstimates() : null;
    this._send(socketId, {
      type: MSG.STATUS_RESPONSE,
      buildState: this.buildState,
      currentBuild: this.currentBuild ? {
        buildId: this.currentBuild.buildId,
        session: this.currentBuild.session,
        startedAt: this.currentBuild.startedAt,
        step: this.currentBuild.step,
        commit: this.currentBuild.commit,
        estimates,
      } : null,
      lastBuild: this.lastBuild,
      activeSessions: this._activeSessionCount(),
      sessions: this._getSessionList(),
    });
  }

  _handleSessions(socketId) {
    this._send(socketId, {
      type: MSG.SESSIONS_RESPONSE,
      sessions: this._getSessionList(),
    });
  }

  _handlePushIntent(socketId, sess, msg) {
    const warnings = [];

    // Warn if a build is running
    if (this.buildState !== 'idle') {
      warnings.push(
        `Build in progress (${this.currentBuild?.session}). ` +
        `Your push will trigger a new build and cancel the current one.`
      );
    }

    // Check for file conflicts with other sessions
    for (const conflict of this.sessionRegistry.conflictsForPush(socketId, msg.files || [])) {
      warnings.push(`${conflict.session} is also editing: ${conflict.files.join(', ')}`);
    }

    if (warnings.length > 0) {
      this._send(socketId, { type: MSG.CONFLICT_WARNING, warnings });
    } else {
      this._send(socketId, { type: MSG.OK });
    }

    // Notify other sessions about the push
    this._broadcast({
      type: MSG.PUSH_ANNOUNCED,
      session: sess.session,
      files: msg.files || [],
    }, socketId);
  }

  _handleFileEdit(socketId, sess, msg) {
    if (!msg.file) return;

    this.sessionRegistry.addFileEdit(socketId, msg.file);

    // Check for conflicts with other sessions
    for (const conflict of this.sessionRegistry.conflictsForFile(socketId, msg.file)) {
      this._send(socketId, {
        type: MSG.CONFLICT_WARNING,
        warnings: [`${conflict.session} is also editing ${msg.file}`],
      });
      this._send(conflict.socketId, {
        type: MSG.CONFLICT_WARNING,
        warnings: [`${sess.session} is also editing ${msg.file}`],
      });
    }
  }

  // ── Build orchestration ───────────────────────────────────────────────────

  _clearScheduledBuildStart() {
    if (this.scheduledBuildTimer) {
      clearTimeout(this.scheduledBuildTimer);
      this.scheduledBuildTimer = null;
    }
    this.buildManager.clearScheduledBuildStart();
    this._updateMetrics();
  }

  _buildStartDebounceMs() {
    const active = this._activeSessionCount();
    const highContentionSessions = this.config.buildStartDebounceHighContentionSessions ?? 3;
    const highContentionMs = this.config.buildStartDebounceHighContentionMs ?? 0;
    const baseMs = this.config.buildStartDebounceMs ?? 0;

    if (active >= highContentionSessions && highContentionMs > 0) return highContentionMs;
    return baseMs;
  }

  _scheduleOrStartBuild(socketId, session) {
    const debounceMs = Math.max(0, this._buildStartDebounceMs() | 0);

    if (debounceMs <= 0) {
      this._clearScheduledBuildStart();
      this.store.appendEvent('build-requested', {
        session,
        commit: this._getCurrentHead(),
        debounceMs: 0,
      });
      this._startBuild(session);
      return;
    }

    const now = Date.now();
    const dueAt = now + debounceMs;
    this.buildManager.scheduleBuildStart({ session, requestedAt: now, dueAt });
    this.store.appendEvent('build-requested', {
      session,
      commit: this._getCurrentHead(),
      debounceMs,
      dueAt,
    });

    if (this.scheduledBuildTimer) clearTimeout(this.scheduledBuildTimer);
    const tryStart = () => {
      const scheduled = this.scheduledBuildStart;
      if (!scheduled) {
        this.scheduledBuildTimer = null;
        return;
      }
      if (Date.now() < scheduled.dueAt) {
        this.scheduledBuildTimer = setTimeout(tryStart, Math.max(50, scheduled.dueAt - Date.now()));
        return;
      }
      if (this.buildState !== 'idle' || this.pipeline) {
        this.scheduledBuildTimer = setTimeout(tryStart, 250);
        return;
      }
      this._log(`Starting debounced build for ${scheduled.session} after quiet window`);
      this._clearScheduledBuildStart();
      this._startBuild(scheduled.session);
    };

    this.scheduledBuildTimer = setTimeout(tryStart, debounceMs);

    this._send(socketId, {
      type: MSG.BUILD_QUEUED,
      session,
      reason: `Waiting ${Math.round(debounceMs / 1000)}s quiet window to coalesce requests`,
    });

    this._updateMetrics();
    this._log(`Build request from ${session} scheduled in ${debounceMs}ms (active sessions: ${this._activeSessionCount()})`);
  }

  async _startBuild(session) {
    this._clearScheduledBuildStart();
    this.pipeline = new Pipeline(this.config);
    const execution = await runBuildExecution({
      session,
      pipeline: this.pipeline,
      buildManager: this.buildManager,
      store: this.store,
      metrics: this.metrics,
      timingTracker: this.timingTracker,
      notifier: this.notifier,
      broadcast: (msg) => this._broadcast(msg),
      updateMetrics: () => this._updateMetrics(),
      writeStatus: () => this._writeStatus(),
      getCurrentHead: () => this._getCurrentHead(),
    });

    if (execution.isStillActive) {
      this.pipeline = null;
    }

    // Process queued request if one exists
    if (this.pendingRequest && execution.isStillActive) {
      const pending = this.buildManager.takePendingRequest();

      const currentHead = this._getCurrentHead();

      if (!execution.commit || (currentHead && currentHead !== execution.commit)) {
        this._log(`Processing queued build from ${pending.session} (HEAD changed)`);
        this.store.appendEvent('build-queued-processed', {
          session: pending.session,
          previousBuildId: execution.buildId,
          currentHead,
          previousCommit: execution.commit,
        });
        this._startBuild(pending.session);
      } else {
        this._log(`Queued build from ${pending.session} skipped — same HEAD already deployed`);
        this.store.appendEvent('build-queued-skipped', {
          session: pending.session,
          previousBuildId: execution.buildId,
          currentHead,
          previousCommit: execution.commit,
        });
        this._updateMetrics();
      }
    }
  }

  // ── Messaging ─────────────────────────────────────────────────────────────

  _send(socketId, msg) {
    const sess = this.sessions.get(socketId);
    if (sess?.socket?.writable) {
      try { sess.socket.write(encode(msg)); } catch {}
    }
  }

  _broadcast(msg, excludeSocketId) {
    const data = encode(msg);
    for (const [id, sess] of this.sessions) {
      if (id === excludeSocketId) continue;
      if (sess.socket?.writable) {
        try { sess.socket.write(data); } catch {}
      }
    }
    this.emit('broadcast', msg);
  }

  // ── Helpers ───────────────────────────────────────────────────────────────

  _getCurrentHead() {
    try {
      return execSync('git rev-parse HEAD', {
        cwd: this.config.projectDir,
        encoding: 'utf8',
        stdio: ['ignore', 'pipe', 'ignore'],
      }).trim();
    } catch {
      return null;
    }
  }

  _log(message) {
    const ts = new Date().toISOString().slice(11, 19);
    console.log(`[coordinator] [${ts}] ${message}`);
  }

  _queueDepth() {
    return this.buildManager.queueDepth();
  }

  _updateMetrics() {
    this.metrics.setBuildState(this.buildState);
    this.metrics.setActiveSessions(this._activeSessionCount());
    this.metrics.setQueueDepth(this._queueDepth());
  }

  _activeSessionCount() {
    return this.sessionRegistry.activeCount();
  }

  _getSessionList() {
    return this.sessionRegistry.list();
  }

  _writeStatus() {
    this.stateWriter.write({
      buildState: this.buildState,
      currentBuild: this.currentBuild,
      lastBuild: this.lastBuild,
      pendingRequest: this.pendingRequest,
      scheduledBuildStart: this.scheduledBuildStart,
      activeSessions: this._activeSessionCount(),
      queueDepth: this._queueDepth(),
    });
  }
}

module.exports = { CoordinatorServer };
