#!/usr/bin/env node
'use strict';

// =============================================================================
// Agent Build Coordinator Daemon
// =============================================================================
// Service entry point. Loads config, starts the coordinator server, and
// handles graceful shutdown.
//
// Usage:
//   node daemon.ts [config-path]
//   sudo systemctl start agent-build-coordinator.service
//
// Config defaults to ./coordinator.config.ts in the current working directory.
// =============================================================================

const path = require('path');
const fs = require('fs');
const os = require('os');
const Sentry = require('@sentry/node');
const { CoordinatorServer } = require('./server.ts');

// ── Sentry init ─────────────────────────────────────────────────────────────
const SENTRY_DSN = process.env.NEXT_PUBLIC_SENTRY_DSN || process.env.SENTRY_DSN;
if (SENTRY_DSN) {
  Sentry.init({ dsn: SENTRY_DSN, environment: process.env.NODE_ENV || 'production' });
}

// ── Load config ─────────────────────────────────────────────────────────────

const configPath = process.argv[2] || path.join(process.cwd(), 'coordinator.config.ts');
let config;
try {
  config = require(path.resolve(configPath));
} catch (err) {
  console.error(`[coordinator] Failed to load config from ${configPath}`);
  console.error(`[coordinator] ${err.message}`);
  console.error('');
  console.error('Usage: node daemon.ts [path/to/coordinator.config.ts]');
  process.exit(1);
}

// ── Start server ────────────────────────────────────────────────────────────

const server = new CoordinatorServer(config);

server.on('listening', (socketPath) => {
  console.log(`[coordinator] Listening on ${socketPath}`);
  console.log(`[coordinator] Project: ${config.project || 'unnamed'}`);
  console.log(`[coordinator] PID: ${process.pid}`);
  if (config.metrics?.port) {
    console.log(`[coordinator] Metrics: http://${config.metrics.host || '127.0.0.1'}:${server.metrics.boundPort || config.metrics.port}${config.metrics.path || '/metrics'}`);
  }
});

server.on('error', (err) => {
  console.error(`[coordinator] Server error: ${err.message}`);
  Sentry.captureException(err);
});

server.on('session-joined', (session) => {
  console.log(`[coordinator] + ${session} (${server._activeSessionCount()} active)`);
});

server.on('session-left', (session) => {
  console.log(`[coordinator] - ${session} (${server._activeSessionCount()} active)`);
});

server.on('broadcast', (msg) => {
  if (msg.type === 'build-started') {
    console.log(`[coordinator] Build ${msg.buildId} started (${msg.session})`);
  } else if (msg.type === 'build-succeeded') {
    console.log(`[coordinator] Build ${msg.buildId} succeeded (${msg.duration}s)`);
  } else if (msg.type === 'build-failed') {
    console.log(`[coordinator] Build ${msg.buildId} FAILED: ${(msg.error || '').slice(0, 200)}`);
  } else if (msg.type === 'build-cancelled') {
    console.log(`[coordinator] Build ${msg.buildId} cancelled: ${msg.reason}`);
  }
});

// ── Graceful shutdown ───────────────────────────────────────────────────────

function shutdown(signal) {
  // During builds, ignore SIGINT to avoid accidental interruption.
  // Respect SIGTERM for explicit service stop/restart.
  if (signal === 'SIGINT' && server.buildState !== 'idle') {
    console.log(`[coordinator] Ignoring ${signal} during active build (${server.currentBuild?.buildId})`);
    return;
  }
  console.log(`[coordinator] Shutting down... (signal: ${signal})`);
  server.stop();
  process.exit(0);
}

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
process.on('uncaughtException', (err) => {
  console.error(`[coordinator] Uncaught exception: ${err.message}`);
  console.error(err.stack);
  Sentry.captureException(err);
  // Keep the process up so the service manager can decide whether to restart.
});

// ── Start ───────────────────────────────────────────────────────────────────

server.start();

// Clean up old build logs (keep last 10)
const logDir = config.logDir || os.tmpdir();
try {
  const logs = fs.readdirSync(logDir)
    .filter(f => f.startsWith('coordinator-build-') && f.endsWith('.log'))
    .sort()
    .reverse();
  for (const log of logs.slice(10)) {
    try { fs.unlinkSync(path.join(logDir, log)); } catch {}
  }
} catch {}
