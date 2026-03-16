#!/usr/bin/env node
'use strict';

// =============================================================================
// Agent Build Coordinator CLI
// =============================================================================
// Command-line interface for interacting with the coordinator daemon.
//
// Usage:
//   node cli.ts build [--wait]   Request a build
//   node cli.ts status           Show current status
//   node cli.ts sessions         List connected sessions
//   node cli.ts cancel           Cancel running build
//   node cli.ts subscribe        Stream all events
//
// Environment:
//   COORDINATOR_SOCKET   Socket path (default: XDG runtime dir or OS temp dir)
//   CLAUDE_SESSION_ID    Session identifier
// =============================================================================

const net = require('net');
const os = require('os');
const path = require('path');
const { execSync } = require('child_process');
const { MSG, encode, createParser } = require('./protocol.ts');
const { CoordinatorStore } = require('./store.ts');

// ── Config ──────────────────────────────────────────────────────────────────

// Try to load socket path from project config
let coordinatorConfig = null;
let socketPath = process.env.COORDINATOR_SOCKET;
try {
  coordinatorConfig = require(path.join(process.cwd(), 'coordinator.config.ts'));
  if (!socketPath) socketPath = coordinatorConfig.socketPath;
} catch {}
if (!coordinatorConfig) {
  coordinatorConfig = {};
}
socketPath = socketPath || path.join(process.env.XDG_RUNTIME_DIR || os.tmpdir(), 'agent-build-coordinator.sock');

const SESSION = process.env.CLAUDE_SESSION_ID || `cli-${process.pid}`;
const command = process.argv[2];
const args = process.argv.slice(3);

// ── Usage ───────────────────────────────────────────────────────────────────

const USAGE = `Agent Build Coordinator CLI

Usage: node cli.ts <command> [options]

Commands:
  build [--wait]     Request a build (--wait to block until complete)
  status             Show current build status and active sessions
  history            Show recent build history
  events             Show recent coordinator events
  sessions           List connected sessions with their edited files
  cancel             Cancel the current build
  subscribe          Stream all events in real-time (Ctrl+C to stop)

Environment:
  COORDINATOR_SOCKET   Socket path (default: auto-detect from config)
  CLAUDE_SESSION_ID    Session identifier (default: cli-<pid>)`;

if (!command || command === 'help' || command === '--help' || command === '-h') {
  console.log(USAGE);
  process.exit(0);
}

// ── Helpers ─────────────────────────────────────────────────────────────────

function connect() {
  return new Promise((resolve, reject) => {
    const socket = net.createConnection(socketPath, () => resolve(socket));
    socket.on('error', (err) => {
      if (err.code === 'ENOENT' || err.code === 'ECONNREFUSED') {
        reject(new Error(
          'Coordinator is not running.\n' +
          'Start it: node daemon.ts [path/to/coordinator.config.ts]'
        ));
      } else {
        reject(err);
      }
    });
  });
}

function sendAndWait(socket, msg, expectType, timeout = 10000) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('Timeout waiting for response')), timeout);
    const parser = createParser((response) => {
      if (response.type === expectType || response.type === MSG.ERROR) {
        clearTimeout(timer);
        resolve(response);
      }
    });
    socket.on('data', (data) => parser.feed(data));
    socket.write(encode(msg));
  });
}

function formatDuration(seconds) {
  if (seconds < 60) return `${seconds}s`;
  const m = Math.floor(seconds / 60);
  const s = seconds % 60;
  return `${m}m ${s}s`;
}

function formatAgo(timestamp) {
  const seconds = Math.round((Date.now() - timestamp) / 1000);
  if (seconds < 60) return `${seconds}s ago`;
  if (seconds < 3600) return `${Math.floor(seconds / 60)}m ago`;
  return `${Math.floor(seconds / 3600)}h ago`;
}

function parseNumberFlag(name, fallback) {
  const flag = args.find((arg) => arg.startsWith(`${name}=`));
  if (!flag) return fallback;
  const value = Number(flag.slice(name.length + 1));
  return Number.isFinite(value) && value > 0 ? value : fallback;
}

function wantsJson() {
  return args.includes('--json');
}

function getStore() {
  return new CoordinatorStore(coordinatorConfig.persistence || {});
}

// ── Colors ──────────────────────────────────────────────────────────────────
const isTTY = process.stdout.isTTY;
const c = {
  green:  (s) => isTTY ? `\x1b[32m${s}\x1b[0m` : s,
  red:    (s) => isTTY ? `\x1b[31m${s}\x1b[0m` : s,
  yellow: (s) => isTTY ? `\x1b[33m${s}\x1b[0m` : s,
  dim:    (s) => isTTY ? `\x1b[2m${s}\x1b[0m` : s,
  bold:   (s) => isTTY ? `\x1b[1m${s}\x1b[0m` : s,
  cyan:   (s) => isTTY ? `\x1b[36m${s}\x1b[0m` : s,
};

// ── Commands ────────────────────────────────────────────────────────────────

async function cmdBuild() {
  const wait = args.includes('--wait') || args.includes('-w');
  const socket = await connect();
  let finished = false;

  // Get current commit hash
  let commit = null;
  try { commit = execSync('git rev-parse HEAD', { encoding: 'utf8' }).trim(); } catch {}

  // Register
  socket.write(encode({ type: MSG.REGISTER, session: SESSION, pid: process.pid }));

  // Request build with commit
  socket.write(encode({ type: MSG.BUILD_REQUEST, session: SESSION, commit }));
  console.log('Build requested.');

  if (!wait) {
    socket.destroy();
    console.log('Check status: node cli.ts status');
    return;
  }

  console.log(c.dim('Waiting for build to complete...\n'));

  let stepStartTime = null;
  let hasActiveLine = false; // whether we have an in-progress line to overwrite
  let activeBuildId = null;  // only show events from our build
  let buildEstimates = null; // { steps: {}, total } from BUILD_STARTED
  let completedSteps = new Set(); // track completed step names for remaining ETA

  function clearLine() {
    if (isTTY && hasActiveLine) {
      process.stdout.clearLine(0);
      process.stdout.cursorTo(0);
    }
  }

  function formatEstimate(seconds) {
    if (seconds == null || seconds <= 0) return '';
    if (seconds < 60) return `~${seconds}s`;
    const m = Math.floor(seconds / 60);
    const s = seconds % 60;
    return s > 0 ? `~${m}m ${s}s` : `~${m}m`;
  }

  function getRemainingEstimate(currentStepName) {
    if (!buildEstimates?.steps) return null;
    let remaining = 0;
    // Add estimate for current step (minus time already spent)
    const currentEst = buildEstimates.steps[currentStepName];
    if (currentEst && stepStartTime) {
      const elapsed = Math.round((Date.now() - stepStartTime) / 1000);
      remaining += Math.max(0, currentEst - elapsed);
    }
    // Add estimates for future steps
    for (const [name, est] of Object.entries(buildEstimates.steps)) {
      if (name !== currentStepName && !completedSteps.has(name)) {
        remaining += est;
      }
    }
    return remaining > 0 ? remaining : null;
  }

  let waitingForQueuedBuild = false;

  function finish(code, message, stream = process.stderr) {
    if (finished) return;
    finished = true;
    if (message) stream.write(`${message}\n`);
    socket.destroy();
    process.exit(code);
  }

  const parser = createParser((msg) => {
    switch (msg.type) {
      case MSG.BUILD_ALREADY_BUILT:
        finish(0, `${c.green(c.bold('✓ Already built'))} — commit ${c.cyan(msg.commit?.slice(0, 7))} deployed ${c.dim(formatAgo(msg.lastBuild?.finishedAt))}`, process.stdout);
        break;
      case MSG.BUILD_QUEUED:
        waitingForQueuedBuild = true;
        console.log(c.yellow('⏳ Build queued — waiting for deploy to finish...'));
        break;
      case MSG.BUILD_STARTED: {
        waitingForQueuedBuild = false;
        activeBuildId = msg.buildId;
        buildEstimates = msg.estimates || null;
        const commitStr = msg.commit ? ` ${c.dim(`(${msg.commit.slice(0, 7)})`)}` : '';
        const etaStr = buildEstimates?.total ? ` ${c.dim(formatEstimate(buildEstimates.total))}` : '';
        console.log(c.cyan(c.bold(`Build ${msg.buildId}`)) + commitStr + etaStr);
        break;
      }
      case MSG.BUILD_STEP: {
        // Ignore events from a different build
        if (msg.buildId && activeBuildId && msg.buildId !== activeBuildId) break;
        if (msg.status === 'running') {
          stepStartTime = Date.now();
          const remainingEst = getRemainingEstimate(msg.name);
          const etaStr = remainingEst ? ` ${c.dim(formatEstimate(remainingEst) + ' remaining')}` : '';
          const line = `  ${c.yellow('⏳')} ${msg.name} ${c.dim(`(${msg.step}/${msg.total})`)}${etaStr}`;
          if (isTTY) {
            process.stdout.write(line);
            hasActiveLine = true;
          } else {
            console.log(line);
          }
        } else if (msg.status === 'passed') {
          clearLine();
          completedSteps.add(msg.name);
          const elapsed = stepStartTime ? ` ${c.dim(`${((Date.now() - stepStartTime) / 1000).toFixed(1)}s`)}` : '';
          console.log(`  ${c.green('✓')} ${msg.name} ${c.dim(`(${msg.step}/${msg.total})`)}${elapsed}`);
          hasActiveLine = false;
          stepStartTime = null;
        } else {
          clearLine();
          console.log(`  ${c.red('✗')} ${msg.name} ${c.dim(`(${msg.step}/${msg.total})`)}`);
          hasActiveLine = false;
          stepStartTime = null;
        }
        break;
      }
      case MSG.BUILD_SUCCEEDED:
        if (waitingForQueuedBuild) break; // Ignore current build's success — ours hasn't started yet
        if (msg.buildId && activeBuildId && msg.buildId !== activeBuildId) break;
        finish(0, `\n${c.green(c.bold('✓ Build succeeded'))} ${c.dim(`in ${formatDuration(msg.duration)}`)}`, process.stdout);
        break;
      case MSG.BUILD_FAILED:
        if (waitingForQueuedBuild) break;
        if (msg.buildId && activeBuildId && msg.buildId !== activeBuildId) break;
        clearLine();
        if (msg.logFile) {
          finish(1, `\n${c.red(c.bold('✗ Build FAILED'))}: ${msg.error}\n${c.dim(`  Log: ${msg.logFile}`)}`);
        } else {
          finish(1, `\n${c.red(c.bold('✗ Build FAILED'))}: ${msg.error}`);
        }
        break;
      case MSG.BUILD_CANCELLED:
        if (waitingForQueuedBuild) break;
        if (msg.buildId && activeBuildId && msg.buildId !== activeBuildId) break;
        clearLine();
        finish(2, `\n${c.yellow('⊘ Build cancelled')}: ${msg.reason}`, process.stdout);
        break;
      case MSG.CONFLICT_WARNING:
        if (msg.warnings) {
          for (const w of msg.warnings) console.log(c.yellow(`  ⚠ ${w}`));
        }
        break;
    }
  });

  socket.on('data', (data) => parser.feed(data));
  socket.on('close', () => {
    if (finished) return;
    finish(1, '\nCoordinator disconnected before the build completed.');
  });
}

async function cmdStatus() {
  const socket = await connect();
  const response = await sendAndWait(socket, { type: MSG.STATUS }, MSG.STATUS_RESPONSE);
  socket.destroy();

  if (wantsJson()) {
    console.log(JSON.stringify(response));
    return;
  }

  // Header
  const stateDisplay = {
    idle: c.green('idle'),
    building: c.yellow('BUILDING'),
    deploying: c.yellow('DEPLOYING'),
  }[response.buildState] || response.buildState;

  console.log(`${c.bold('Agent Build Coordinator')}  [${stateDisplay}]`);
  console.log('');

  // Current or last build
  if (response.currentBuild) {
    const elapsed = Math.round((Date.now() - response.currentBuild.startedAt) / 1000);
    const commitStr = response.currentBuild.commit ? `  ${c.dim(response.currentBuild.commit.slice(0, 7))}` : '';
    console.log(`${c.yellow('⏳')} Current Build: ${c.bold(response.currentBuild.buildId)}${commitStr}`);
    console.log(`  Session:  ${response.currentBuild.session}`);
    console.log(`  Step:     ${c.yellow(response.currentBuild.step || 'starting...')}`);
    console.log(`  Elapsed:  ${formatDuration(elapsed)}`);
    if (response.currentBuild.estimates?.total) {
      const remaining = Math.max(0, response.currentBuild.estimates.total - elapsed);
      console.log(`  ETA:      ${c.dim(`~${formatDuration(remaining)} remaining`)}`);
    }
  } else if (response.lastBuild) {
    const stateColor = { success: c.green, failed: c.red, cancelled: c.yellow, interrupted: c.yellow }[response.lastBuild.state] || ((s) => s);
    const stateIcon = { success: '✓', failed: '✗', cancelled: '⊘', interrupted: '!' }[response.lastBuild.state] || '?';
    const commitStr = response.lastBuild.commit ? `  ${c.dim(response.lastBuild.commit.slice(0, 7))}` : '';
    console.log(`${stateColor(stateIcon)} Last Build: ${c.bold(response.lastBuild.buildId)}  ${stateColor(response.lastBuild.state)}${commitStr}`);
    console.log(`  Session:  ${response.lastBuild.session}`);
    if (response.lastBuild.duration != null) {
      console.log(`  Duration: ${formatDuration(response.lastBuild.duration)}`);
    }
    if (response.lastBuild.finishedAt) {
      console.log(`  Finished: ${c.dim(formatAgo(response.lastBuild.finishedAt))}`);
    }
    if (response.lastBuild.error) {
      console.log(`  Error:    ${c.red(response.lastBuild.error.slice(0, 200))}`);
    }
  } else {
    console.log(c.dim('No builds yet.'));
  }

  // Sessions
  console.log('');
  console.log(`Active Sessions: ${response.activeSessions}`);
  if (response.sessions?.length) {
    for (const s of response.sessions) {
      const files = s.editingFiles?.length
        ? `  editing: ${s.editingFiles.slice(-3).map(f => path.basename(f)).join(', ')}`
        : '  idle';
      console.log(`  ${s.session}${files}`);
    }
  }
}

async function cmdHistory() {
  const limit = parseNumberFlag('--limit', 10);
  const rows = getStore().readRecentBuilds(limit);

  if (wantsJson()) {
    console.log(JSON.stringify(rows));
    return;
  }

  if (!rows.length) {
    console.log('No build history recorded yet.');
    return;
  }

  console.log(`Recent Builds (${rows.length}):\n`);
  for (const row of rows) {
    const icon = { success: c.green('✓'), failed: c.red('✗'), cancelled: c.yellow('⊘'), interrupted: c.yellow('!') }[row.state] || '?';
    const commit = row.commit ? ` ${c.dim(row.commit.slice(0, 7))}` : '';
    const when = row.finishedAt ? c.dim(formatAgo(row.finishedAt)) : '';
    const duration = typeof row.duration === 'number' ? formatDuration(row.duration) : '?';
    console.log(`  ${icon} ${row.buildId}  ${row.state}${commit}  ${duration}  ${when}`);
    if (row.session) console.log(`    session: ${row.session}`);
    if (row.error) console.log(`    error: ${row.error.slice(0, 180)}`);
  }
}

async function cmdEvents() {
  const limit = parseNumberFlag('--limit', 25);
  const rows = getStore().readRecentEvents(limit);

  if (wantsJson()) {
    console.log(JSON.stringify(rows));
    return;
  }

  if (!rows.length) {
    console.log('No coordinator events recorded yet.');
    return;
  }

  console.log(`Recent Events (${rows.length}):\n`);
  for (const row of rows) {
    const ts = row.ts ? new Date(row.ts).toISOString() : 'unknown-time';
    const summary = Object.entries(row)
      .filter(([key]) => !['ts', 'type'].includes(key))
      .map(([key, value]) => `${key}=${typeof value === 'string' ? value : JSON.stringify(value)}`)
      .join(' ');
    console.log(`  ${ts}  ${row.type}${summary ? `  ${summary}` : ''}`);
  }
}

async function cmdSessions() {
  const socket = await connect();
  const response = await sendAndWait(socket, { type: MSG.SESSIONS }, MSG.SESSIONS_RESPONSE);
  socket.destroy();

  if (!response.sessions?.length) {
    console.log('No active sessions.');
    return;
  }

  console.log(`Active Sessions (${response.sessions.length}):\n`);
  for (const s of response.sessions) {
    const age = formatAgo(s.connectedAt);
    console.log(`  ${s.session}  (pid: ${s.pid || '?'}, connected: ${age})`);
    if (s.editingFiles?.length) {
      for (const f of s.editingFiles.slice(-5)) {
        console.log(`    - ${f}`);
      }
    }
  }
}

async function cmdCancel() {
  const socket = await connect();
  socket.write(encode({ type: MSG.REGISTER, session: SESSION, pid: process.pid }));
  socket.write(encode({ type: MSG.BUILD_CANCEL }));

  const parser = createParser((msg) => {
    if (msg.type === MSG.BUILD_CANCELLED) {
      console.log(`Build cancelled: ${msg.reason}`);
      socket.destroy();
      process.exit(0);
    } else if (msg.type === MSG.ERROR) {
      console.log(msg.message);
      socket.destroy();
      process.exit(1);
    }
  });
  socket.on('data', (data) => parser.feed(data));

  // Timeout fallback
  setTimeout(() => { socket.destroy(); process.exit(0); }, 5000);
}

async function cmdSubscribe() {
  const socket = await connect();
  socket.write(encode({ type: MSG.REGISTER, session: SESSION, pid: process.pid }));

  console.log('Subscribed to coordinator events. Ctrl+C to stop.\n');

  const parser = createParser((msg) => {
    const ts = c.dim(new Date().toISOString().slice(11, 19));
    const session = msg.session ? c.dim(` (${msg.session})`) : '';
    const build = msg.buildId ? c.dim(` build:${msg.buildId}`) : '';
    console.log(`[${ts}] ${msg.type}${session}${build}`);

    if (msg.type === MSG.BUILD_STEP) {
      if (msg.status === 'running') {
        console.log(c.yellow(`         ⏳ ${msg.name} (${msg.step}/${msg.total})`));
      } else if (msg.status === 'passed') {
        console.log(c.green(`         ✓  ${msg.name} (${msg.step}/${msg.total})`));
      } else {
        console.log(c.red(`         ✗  ${msg.name} (${msg.step}/${msg.total})`));
      }
    }
    if (msg.type === MSG.BUILD_FAILED && msg.error) {
      console.log(c.red(`         ${msg.error.slice(0, 200)}`));
    }
    if (msg.type === MSG.CONFLICT_WARNING && msg.warnings) {
      for (const w of msg.warnings) console.log(c.yellow(`         ! ${w}`));
    }

    // Exit on build completion
    if (msg.type === MSG.BUILD_SUCCEEDED) {
      socket.destroy();
      process.exit(0);
    } else if (msg.type === MSG.BUILD_FAILED) {
      socket.destroy();
      process.exit(1);
    } else if (msg.type === MSG.BUILD_CANCELLED) {
      socket.destroy();
      process.exit(2);
    }
  });

  socket.on('data', (data) => parser.feed(data));
  socket.on('close', () => { console.log('\nDisconnected.'); process.exit(0); });

  // Keep alive
  process.on('SIGINT', () => { socket.destroy(); process.exit(0); });
}

// ── Dispatch ────────────────────────────────────────────────────────────────

const commands = {
  build: cmdBuild,
  request: cmdBuild,
  status: cmdStatus,
  history: cmdHistory,
  events: cmdEvents,
  sessions: cmdSessions,
  cancel: cmdCancel,
  subscribe: cmdSubscribe,
};

const handler = commands[command];
if (!handler) {
  console.error(`Unknown command: ${command}\n`);
  console.log(USAGE);
  process.exit(1);
}

handler().catch((err) => {
  console.error(err.message);
  process.exit(1);
});
