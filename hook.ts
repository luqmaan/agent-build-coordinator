#!/usr/bin/env node
'use strict';

// =============================================================================
// Claude Code Hook Adapter
// =============================================================================
// Integrates the coordinator with Claude Code's hook system.
//
// Modes (passed as argv[2]):
//   pre-bash    Block dangerous commands (npm build/dev/start), announce push intent
//   post-bash   Trigger build on git push
//   post-edit   Track file edits for conflict detection
//
// Hook input is read from stdin as JSON (Claude Code hook protocol).
// Exit codes:
//   0  — Allow (no action or non-blocking notification sent)
//   2  — Block (PreToolUse only: prevents the command from running)
// =============================================================================

const net = require('net');
const os = require('os');
const path = require('path');
const { MSG, encode, createParser } = require('./protocol.ts');

const PROJECT_DIR = process.env.CLAUDE_PROJECT_DIR || process.cwd();
const SESSION = process.env.CLAUDE_SESSION_ID || `hook-${process.pid}`;

// Try to load socket path from project config
let SOCKET_PATH = process.env.COORDINATOR_SOCKET;
if (!SOCKET_PATH) {
  try {
    const config = require(path.join(PROJECT_DIR, 'coordinator.config.ts'));
    SOCKET_PATH = config.socketPath;
  } catch {}
}
SOCKET_PATH = SOCKET_PATH || path.join(process.env.XDG_RUNTIME_DIR || os.tmpdir(), 'agent-build-coordinator.sock');

const mode = process.argv[2];

// ── Read stdin ──────────────────────────────────────────────────────────────

let stdin = '';
process.stdin.setEncoding('utf8');
process.stdin.on('data', (chunk) => { stdin += chunk; });
process.stdin.on('end', () => {
  let input;
  try { input = JSON.parse(stdin); } catch { input = {}; }

  handleHook(mode, input).then(
    (code) => process.exit(code),
    () => process.exit(0) // Never block on internal errors
  );
});

// Hard timeout: hooks must be fast
setTimeout(() => process.exit(0), 5000);

// ── Handlers ────────────────────────────────────────────────────────────────

async function handleHook(mode, input) {
  switch (mode) {
    case 'pre-bash':  return handlePreBash(input);
    case 'post-bash': return handlePostBash(input);
    case 'post-edit': return handlePostEdit(input);
    default:          return 0;
  }
}

/**
 * PreToolUse/Bash — block dangerous commands, announce push intent.
 */
function handlePreBash(input) {
  const command = input.tool_input?.command || '';

  // Default blocked patterns
  let blocked = [
    { pattern: /\bnpm run (build|dev|start)\b/, message: 'Builds are managed by the coordinator. Use: node agent-build-coordinator/cli.ts build --wait' },
    { pattern: /\bnpm (start)\b/, message: 'Runtime restarts are managed by the coordinator. Use: node agent-build-coordinator/cli.ts build --wait' },
    { pattern: /\bnpx next (build|dev|start)\b/, message: 'Builds are managed by the coordinator. Use: node agent-build-coordinator/cli.ts build --wait' },
  ];

  // Try loading project-specific blocked commands
  try {
    const config = require(path.join(PROJECT_DIR, 'coordinator.config.ts'));
    if (config.blockedCommands) {
      blocked = config.blockedCommands.map(b => ({
        pattern: b.pattern instanceof RegExp
          ? b.pattern
          : new RegExp(b.pattern.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')),
        message: b.message,
      }));
    }
  } catch {}

  for (const b of blocked) {
    if (b.pattern.test(command)) {
      process.stderr.write(`BLOCKED: ${b.message}\n`);
      return 2;
    }
  }

  // Non-blocking: announce push intent to coordinator
  if (/\bgit push\b/.test(command)) {
    sendToDaemon({ type: MSG.PUSH_INTENT, session: SESSION }).catch(() => {});
  }

  return 0;
}

/**
 * PostToolUse/Bash — no-op (auto-build on push removed to avoid race with explicit build --wait).
 */
async function handlePostBash(input) {
  return 0;
}

/**
 * PostToolUse/Edit|Write — track file edits for conflict detection.
 */
async function handlePostEdit(input) {
  const filePath = input.tool_input?.file_path || '';
  if (!filePath) return 0;

  // Make path relative to project
  const relative = filePath.startsWith(PROJECT_DIR)
    ? filePath.slice(PROJECT_DIR.length + 1)
    : filePath;

  // Fire-and-forget: notify daemon of file edit
  sendToDaemon({ type: MSG.FILE_EDIT, session: SESSION, file: relative }).catch(() => {});

  return 0;
}

// ── Socket communication ────────────────────────────────────────────────────

/**
 * Connect to daemon, register, send a message, then disconnect.
 * Fast path — connects, writes, waits briefly, disconnects.
 */
function sendToDaemon(msg) {
  return new Promise((resolve, reject) => {
    const socket = net.createConnection(SOCKET_PATH, () => {
      socket.write(encode({ type: MSG.REGISTER, session: SESSION, pid: process.pid }));
      socket.write(encode(msg));

      // Check for conflict warnings in response
      const parser = createParser((response) => {
        if (response.type === MSG.CONFLICT_WARNING && response.warnings?.length) {
          for (const w of response.warnings) {
            process.stderr.write(`[coordinator] Warning: ${w}\n`);
          }
        }
      });
      socket.on('data', (data) => parser.feed(data));

      // Give the server a moment to process and respond, then disconnect
      setTimeout(() => { socket.destroy(); resolve(); }, 300);
    });

    socket.on('error', reject);

    // Don't wait forever
    setTimeout(() => { socket.destroy(); reject(new Error('timeout')); }, 2000);
  });
}
