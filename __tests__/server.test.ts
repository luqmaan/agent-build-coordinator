import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import net from 'net';
import fs from 'fs';
import path from 'path';
import os from 'os';
import { CoordinatorServer } from '../server.ts';
import { MSG, encode, createParser } from '../protocol.ts';

// ── Test helpers ────────────────────────────────────────────────────────────

function createTestConfig(tmpDir) {
  return {
    project: 'test',
    projectDir: tmpDir,
    socketPath: path.join(tmpDir, 'test.sock'),
    statusFile: path.join(tmpDir, 'status.json'),
    logDir: tmpDir,
    timingHistoryFile: path.join(tmpDir, 'timing-history.json'),
    persistence: {
      dir: path.join(tmpDir, '.coordinator'),
      stateFile: 'state.json',
      buildHistoryFile: 'build-history.jsonl',
      eventLogFile: 'events.jsonl',
    },
    pipeline: {
      build: {
        steps: [
          { name: 'test-build', command: 'echo "built" > built.txt' },
        ],
      },
    },
    notifications: {},
  };
}

function connectClient(socketPath) {
  return new Promise((resolve, reject) => {
    const socket = net.createConnection(socketPath, () => resolve(socket));
    socket.on('error', reject);
  });
}

function waitForMessage(socket, type, timeout = 5000) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`Timeout waiting for ${type}`)), timeout);
    const parser = createParser((msg) => {
      if (msg.type === type) {
        clearTimeout(timer);
        resolve(msg);
      }
    });
    socket.on('data', (data) => parser.feed(data));
  });
}

function collectMessages(socket, timeout = 3000) {
  return new Promise((resolve) => {
    const messages = [];
    const timer = setTimeout(() => resolve(messages), timeout);
    const parser = createParser((msg) => messages.push(msg));
    socket.on('data', (data) => parser.feed(data));
    socket.on('close', () => { clearTimeout(timer); resolve(messages); });
  });
}

function startServer(config) {
  return new Promise((resolve) => {
    const server = new CoordinatorServer(config);
    server.on('listening', () => resolve(server));
    server.start();
  });
}

// ── Tests ───────────────────────────────────────────────────────────────────

describe('CoordinatorServer', () => {
  let tmpDir;
  let server;

  beforeEach(() => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'coordinator-test-'));
  });

  afterEach(async () => {
    if (server) {
      server.stop();
      server = null;
    }
    await new Promise(r => setTimeout(r, 100));
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  // ── Server lifecycle ──────────────────────────────────────────────────

  it('starts and listens on socket', async () => {
    const config = createTestConfig(tmpDir);
    server = await startServer(config);
    expect(fs.existsSync(config.socketPath)).toBe(true);
  });

  it('cleans up stale socket on start', async () => {
    const config = createTestConfig(tmpDir);
    // Create a stale socket file
    fs.writeFileSync(config.socketPath, 'stale');
    server = await startServer(config);
    // Should have replaced it with a real socket
    const client = await connectClient(config.socketPath);
    client.destroy();
  });

  it('writes initial idle status file', async () => {
    const config = createTestConfig(tmpDir);
    server = await startServer(config);

    const status = JSON.parse(fs.readFileSync(config.statusFile, 'utf8'));
    expect(status.state).toBe('idle');
  });

  it('restores an interrupted build as lastBuild on startup', async () => {
    const config = createTestConfig(tmpDir);
    fs.mkdirSync(config.persistence.dir, { recursive: true });
    fs.writeFileSync(config.persistence.dir + '/state.json', JSON.stringify({
      version: 1,
      buildState: 'building',
      currentBuild: {
        buildId: 'restored-build',
        session: 'alice',
        startedAt: Date.now() - 5000,
        step: 'build',
        commit: 'abc123',
      },
      lastBuild: null,
      pendingRequest: null,
      scheduledBuildStart: null,
      activeSessions: 0,
    }) + '\n');

    server = await startServer(config);

    expect(server.lastBuild.state).toBe('interrupted');
    expect(server.lastBuild.buildId).toBe('restored-build');
    const historyPath = path.join(config.persistence.dir, config.persistence.buildHistoryFile);
    expect(fs.readFileSync(historyPath, 'utf8')).toContain('"state":"interrupted"');
  });

  // ── Session management ────────────────────────────────────────────────

  it('registers a client session', async () => {
    const config = createTestConfig(tmpDir);
    server = await startServer(config);

    const client = await connectClient(config.socketPath);
    client.write(encode({ type: MSG.REGISTER, session: 'alice', pid: 12345 }));

    const msg = await waitForMessage(client, MSG.REGISTERED);
    expect(msg.sessionId).toBe('alice');
    expect(msg.activeSessions).toBe(1);
    expect(msg.buildState).toBe('idle');

    client.destroy();
  });

  it('broadcasts session join to existing clients', async () => {
    const config = createTestConfig(tmpDir);
    server = await startServer(config);

    // Client 1 connects
    const client1 = await connectClient(config.socketPath);
    client1.write(encode({ type: MSG.REGISTER, session: 'alice', pid: 1 }));
    await waitForMessage(client1, MSG.REGISTERED);

    // Client 2 connects — client 1 should be notified
    const joinPromise = waitForMessage(client1, MSG.SESSION_JOINED);
    const client2 = await connectClient(config.socketPath);
    client2.write(encode({ type: MSG.REGISTER, session: 'bob', pid: 2 }));

    const joinMsg = await joinPromise;
    expect(joinMsg.session).toBe('bob');
    expect(joinMsg.activeSessions).toBe(2);

    client1.destroy();
    client2.destroy();
  });

  it('broadcasts session leave when client disconnects', async () => {
    const config = createTestConfig(tmpDir);
    server = await startServer(config);

    const client1 = await connectClient(config.socketPath);
    client1.write(encode({ type: MSG.REGISTER, session: 'alice', pid: 1 }));
    await waitForMessage(client1, MSG.REGISTERED);

    const client2 = await connectClient(config.socketPath);
    client2.write(encode({ type: MSG.REGISTER, session: 'bob', pid: 2 }));
    await waitForMessage(client1, MSG.SESSION_JOINED);

    // Bob disconnects
    const leavePromise = waitForMessage(client1, MSG.SESSION_LEFT);
    client2.destroy();

    const leaveMsg = await leavePromise;
    expect(leaveMsg.session).toBe('bob');
    expect(leaveMsg.activeSessions).toBe(1);

    client1.destroy();
  });

  // ── Status ────────────────────────────────────────────────────────────

  it('returns current status', async () => {
    const config = createTestConfig(tmpDir);
    server = await startServer(config);

    const client = await connectClient(config.socketPath);
    client.write(encode({ type: MSG.REGISTER, session: 'test', pid: 1 }));
    await waitForMessage(client, MSG.REGISTERED);

    client.write(encode({ type: MSG.STATUS }));
    const status = await waitForMessage(client, MSG.STATUS_RESPONSE);

    expect(status.buildState).toBe('idle');
    expect(status.activeSessions).toBe(1);
    expect(status.sessions).toHaveLength(1);
    expect(status.sessions[0].session).toBe('test');

    client.destroy();
  });

  it('returns status without registration and does not create an active session', async () => {
    const config = createTestConfig(tmpDir);
    server = await startServer(config);

    const client = await connectClient(config.socketPath);
    client.write(encode({ type: MSG.STATUS }));
    const status = await waitForMessage(client, MSG.STATUS_RESPONSE);

    expect(status.buildState).toBe('idle');
    expect(server._activeSessionCount()).toBe(0);

    client.destroy();
  });

  // ── Sessions list ─────────────────────────────────────────────────────

  it('returns sessions list', async () => {
    const config = createTestConfig(tmpDir);
    server = await startServer(config);

    const client = await connectClient(config.socketPath);
    client.write(encode({ type: MSG.REGISTER, session: 'test', pid: 42 }));
    await waitForMessage(client, MSG.REGISTERED);

    client.write(encode({ type: MSG.SESSIONS }));
    const response = await waitForMessage(client, MSG.SESSIONS_RESPONSE);

    expect(response.sessions).toHaveLength(1);
    expect(response.sessions[0].session).toBe('test');
    expect(response.sessions[0].pid).toBe(42);

    client.destroy();
  });

  // ── Build execution ───────────────────────────────────────────────────

  it('handles build request and broadcasts result', async () => {
    const config = createTestConfig(tmpDir);
    server = await startServer(config);

    const client = await connectClient(config.socketPath);
    client.write(encode({ type: MSG.REGISTER, session: 'builder', pid: 1 }));
    await waitForMessage(client, MSG.REGISTERED);

    // Request build
    const allMessages = collectMessages(client, 10000);
    client.write(encode({ type: MSG.BUILD_REQUEST, session: 'builder' }));

    // Wait for build to complete
    const messages = await allMessages;
    const types = messages.map(m => m.type);

    expect(types).toContain(MSG.BUILD_STARTED);
    expect(types).toContain(MSG.BUILD_SUCCEEDED);

    // Verify the build step actually ran
    expect(fs.existsSync(path.join(tmpDir, 'built.txt'))).toBe(true);

    // Check success message
    const success = messages.find(m => m.type === MSG.BUILD_SUCCEEDED);
    expect(success.session).toBe('builder');
    expect(typeof success.duration).toBe('number');

    client.destroy();
  });

  it('writes status file during and after build', async () => {
    const config = createTestConfig(tmpDir);
    server = await startServer(config);

    const client = await connectClient(config.socketPath);
    client.write(encode({ type: MSG.REGISTER, session: 'test', pid: 1 }));
    await waitForMessage(client, MSG.REGISTERED);

    client.write(encode({ type: MSG.BUILD_REQUEST, session: 'test' }));
    await waitForMessage(client, MSG.BUILD_SUCCEEDED, 10000);

    const status = JSON.parse(fs.readFileSync(config.statusFile, 'utf8'));
    expect(status.state).toBe('success');
    expect(status.session).toBe('test');

    client.destroy();
  });

  it('persists build history and events', async () => {
    const config = createTestConfig(tmpDir);
    server = await startServer(config);

    const client = await connectClient(config.socketPath);
    client.write(encode({ type: MSG.REGISTER, session: 'test', pid: 1 }));
    await waitForMessage(client, MSG.REGISTERED);

    client.write(encode({ type: MSG.BUILD_REQUEST, session: 'test' }));
    await waitForMessage(client, MSG.BUILD_SUCCEEDED, 10000);

    const historyPath = path.join(config.persistence.dir, config.persistence.buildHistoryFile);
    const eventsPath = path.join(config.persistence.dir, config.persistence.eventLogFile);

    expect(fs.existsSync(historyPath)).toBe(true);
    expect(fs.existsSync(eventsPath)).toBe(true);
    expect(fs.readFileSync(historyPath, 'utf8')).toContain('"state":"success"');
    expect(fs.readFileSync(eventsPath, 'utf8')).toContain('"type":"build-started"');

    client.destroy();
  });

  it('coalesces burst build requests during debounce window', async () => {
    const config = createTestConfig(tmpDir);
    config.buildStartDebounceMs = 200;
    server = await startServer(config);

    const alice = await connectClient(config.socketPath);
    alice.write(encode({ type: MSG.REGISTER, session: 'alice', pid: 1 }));
    await waitForMessage(alice, MSG.REGISTERED);

    const bob = await connectClient(config.socketPath);
    bob.write(encode({ type: MSG.REGISTER, session: 'bob', pid: 2 }));
    await waitForMessage(bob, MSG.REGISTERED);

    const aliceMessagesPromise = collectMessages(alice, 3000);
    const bobMessagesPromise = collectMessages(bob, 3000);

    alice.write(encode({ type: MSG.BUILD_REQUEST, session: 'alice' }));
    await new Promise(r => setTimeout(r, 50));
    bob.write(encode({ type: MSG.BUILD_REQUEST, session: 'bob' }));

    const [aliceMessages, bobMessages] = await Promise.all([
      aliceMessagesPromise,
      bobMessagesPromise,
    ]);

    const all = [...aliceMessages, ...bobMessages];
    const startedBuildIds = [...new Set(all
      .filter(m => m.type === MSG.BUILD_STARTED)
      .map(m => m.buildId))];
    const successEvents = all.filter(m => m.type === MSG.BUILD_SUCCEEDED);

    expect(startedBuildIds).toHaveLength(1);
    expect(successEvents.some(m => m.session === 'bob')).toBe(true);
    expect(successEvents.some(m => m.session === 'alice')).toBe(false);
    expect(all.some(m => m.type === MSG.BUILD_QUEUED)).toBe(true);

    alice.destroy();
    bob.destroy();
  });

  it('broadcasts build failure', async () => {
    const config = createTestConfig(tmpDir);
    config.pipeline.build.steps = [
      { name: 'failing-step', command: 'exit 1' },
    ];
    server = await startServer(config);

    const client = await connectClient(config.socketPath);
    client.write(encode({ type: MSG.REGISTER, session: 'test', pid: 1 }));
    await waitForMessage(client, MSG.REGISTERED);

    const allMessages = collectMessages(client, 10000);
    client.write(encode({ type: MSG.BUILD_REQUEST, session: 'test' }));

    const messages = await allMessages;
    const failure = messages.find(m => m.type === MSG.BUILD_FAILED);
    expect(failure).toBeTruthy();
    expect(failure.session).toBe('test');
    expect(failure.error).toBeTruthy();

    client.destroy();
  });

  it('cancels build when cancel requested', async () => {
    const config = createTestConfig(tmpDir);
    config.pipeline.build.steps = [
      { name: 'slow', command: 'sleep 30' },
    ];
    server = await startServer(config);

    const client = await connectClient(config.socketPath);
    client.write(encode({ type: MSG.REGISTER, session: 'test', pid: 1 }));
    await waitForMessage(client, MSG.REGISTERED);

    // Start build
    client.write(encode({ type: MSG.BUILD_REQUEST, session: 'test' }));
    await waitForMessage(client, MSG.BUILD_STARTED);

    // Cancel it
    client.write(encode({ type: MSG.BUILD_CANCEL }));
    const cancelMsg = await waitForMessage(client, MSG.BUILD_CANCELLED, 5000);
    expect(cancelMsg.reason).toContain('test');

    client.destroy();
  });

  it('returns error when cancelling with no build running', async () => {
    const config = createTestConfig(tmpDir);
    server = await startServer(config);

    const client = await connectClient(config.socketPath);
    client.write(encode({ type: MSG.REGISTER, session: 'test', pid: 1 }));
    await waitForMessage(client, MSG.REGISTERED);

    client.write(encode({ type: MSG.BUILD_CANCEL }));
    const error = await waitForMessage(client, MSG.ERROR);
    expect(error.message).toContain('No build running');

    client.destroy();
  });

  it('cancels a scheduled debounced build before it starts', async () => {
    const config = createTestConfig(tmpDir);
    config.buildStartDebounceMs = 1000;
    server = await startServer(config);

    const client = await connectClient(config.socketPath);
    client.write(encode({ type: MSG.REGISTER, session: 'test', pid: 1 }));
    await waitForMessage(client, MSG.REGISTERED);

    client.write(encode({ type: MSG.BUILD_REQUEST, session: 'test' }));
    await waitForMessage(client, MSG.BUILD_QUEUED);
    expect(server.scheduledBuildStart?.session).toBe('test');

    client.write(encode({ type: MSG.BUILD_CANCEL }));
    const cancelled = await waitForMessage(client, MSG.BUILD_CANCELLED);

    expect(cancelled.reason).toContain('Cancelled scheduled build');
    expect(server.scheduledBuildStart).toBeNull();

    await new Promise((resolve) => setTimeout(resolve, 1200));
    expect(fs.existsSync(path.join(tmpDir, 'built.txt'))).toBe(false);
    expect(server.buildState).toBe('idle');

    client.destroy();
  });

  // ── File edit tracking and conflict detection ─────────────────────────

  it('detects file edit conflicts between sessions', async () => {
    const config = createTestConfig(tmpDir);
    server = await startServer(config);

    const client1 = await connectClient(config.socketPath);
    client1.write(encode({ type: MSG.REGISTER, session: 'alice', pid: 1 }));
    await waitForMessage(client1, MSG.REGISTERED);

    const client2 = await connectClient(config.socketPath);
    client2.write(encode({ type: MSG.REGISTER, session: 'bob', pid: 2 }));
    await waitForMessage(client2, MSG.REGISTERED);

    // Alice edits a file
    client1.write(encode({ type: MSG.FILE_EDIT, session: 'alice', file: 'src/app/page.tsx' }));
    await new Promise(r => setTimeout(r, 100));

    // Bob edits the same file — both should get conflict warnings
    const conflict1 = waitForMessage(client1, MSG.CONFLICT_WARNING);
    const conflict2 = waitForMessage(client2, MSG.CONFLICT_WARNING);
    client2.write(encode({ type: MSG.FILE_EDIT, session: 'bob', file: 'src/app/page.tsx' }));

    const [c1, c2] = await Promise.all([conflict1, conflict2]);
    expect(c1.warnings[0]).toContain('bob');
    expect(c2.warnings[0]).toContain('alice');

    client1.destroy();
    client2.destroy();
  });

  it('no conflict when editing different files', async () => {
    const config = createTestConfig(tmpDir);
    server = await startServer(config);

    const client1 = await connectClient(config.socketPath);
    client1.write(encode({ type: MSG.REGISTER, session: 'alice', pid: 1 }));
    await waitForMessage(client1, MSG.REGISTERED);

    const client2 = await connectClient(config.socketPath);
    client2.write(encode({ type: MSG.REGISTER, session: 'bob', pid: 2 }));
    await waitForMessage(client2, MSG.REGISTERED);

    // Collect all messages for 500ms after edits
    const collector = collectMessages(client1, 500);

    client1.write(encode({ type: MSG.FILE_EDIT, session: 'alice', file: 'src/a.tsx' }));
    await new Promise(r => setTimeout(r, 50));
    client2.write(encode({ type: MSG.FILE_EDIT, session: 'bob', file: 'src/b.tsx' }));

    const messages = await collector;
    const conflicts = messages.filter(m => m.type === MSG.CONFLICT_WARNING);
    expect(conflicts).toHaveLength(0);

    client1.destroy();
    client2.destroy();
  });

  // ── Push intent ───────────────────────────────────────────────────────

  it('warns about file conflicts on push intent', async () => {
    const config = createTestConfig(tmpDir);
    server = await startServer(config);

    // Alice is editing files
    const client1 = await connectClient(config.socketPath);
    client1.write(encode({ type: MSG.REGISTER, session: 'alice', pid: 1 }));
    await waitForMessage(client1, MSG.REGISTERED);
    client1.write(encode({ type: MSG.FILE_EDIT, session: 'alice', file: 'src/utils.ts' }));
    await new Promise(r => setTimeout(r, 100));

    // Bob wants to push changes including that file
    const client2 = await connectClient(config.socketPath);
    client2.write(encode({ type: MSG.REGISTER, session: 'bob', pid: 2 }));
    await waitForMessage(client2, MSG.REGISTERED);

    client2.write(encode({ type: MSG.PUSH_INTENT, session: 'bob', files: ['src/utils.ts', 'src/other.ts'] }));
    const warning = await waitForMessage(client2, MSG.CONFLICT_WARNING);

    expect(warning.warnings[0]).toContain('alice');
    expect(warning.warnings[0]).toContain('src/utils.ts');

    client1.destroy();
    client2.destroy();
  });

  it('returns OK on push intent with no conflicts', async () => {
    const config = createTestConfig(tmpDir);
    server = await startServer(config);

    const client = await connectClient(config.socketPath);
    client.write(encode({ type: MSG.REGISTER, session: 'solo', pid: 1 }));
    await waitForMessage(client, MSG.REGISTERED);

    client.write(encode({ type: MSG.PUSH_INTENT, session: 'solo', files: ['src/app.tsx'] }));
    const ok = await waitForMessage(client, MSG.OK);
    expect(ok.type).toBe(MSG.OK);

    client.destroy();
  });

  it('warns about active build on push intent', async () => {
    const config = createTestConfig(tmpDir);
    config.pipeline.build.steps = [
      { name: 'slow', command: 'sleep 30' },
    ];
    server = await startServer(config);

    // Start a build
    const client1 = await connectClient(config.socketPath);
    client1.write(encode({ type: MSG.REGISTER, session: 'builder', pid: 1 }));
    await waitForMessage(client1, MSG.REGISTERED);
    client1.write(encode({ type: MSG.BUILD_REQUEST, session: 'builder' }));
    await waitForMessage(client1, MSG.BUILD_STARTED);

    // Another session tries to push
    const client2 = await connectClient(config.socketPath);
    client2.write(encode({ type: MSG.REGISTER, session: 'pusher', pid: 2 }));
    await waitForMessage(client2, MSG.REGISTERED);

    client2.write(encode({ type: MSG.PUSH_INTENT, session: 'pusher', files: [] }));
    const warning = await waitForMessage(client2, MSG.CONFLICT_WARNING);
    expect(warning.warnings[0]).toContain('Build in progress');

    // Cleanup
    server.pipeline?.abort();
    client1.destroy();
    client2.destroy();
  });

  // ── Deploy-phase queueing ────────────────────────────────────────────

  it('queues build request during deploy phase instead of cancelling', async () => {
    const config = createTestConfig(tmpDir);
    // Use a step named 'deploy' to trigger buildState → 'deploying'
    config.pipeline.build.steps = [
      { name: 'compile', command: 'echo compiled' },
      { name: 'deploy', command: 'sleep 5' },
    ];
    server = await startServer(config);

    // Initialize a git repo so HEAD tracking works
    const { execSync } = require('child_process');
    execSync('git init && git add -A && git commit --allow-empty -m "initial"', {
      cwd: tmpDir,
      stdio: 'ignore',
    });

    const client1 = await connectClient(config.socketPath);
    client1.write(encode({ type: MSG.REGISTER, session: 'builder1', pid: 1 }));
    await waitForMessage(client1, MSG.REGISTERED);

    // Start first build
    client1.write(encode({ type: MSG.BUILD_REQUEST, session: 'builder1' }));
    await waitForMessage(client1, MSG.BUILD_STARTED);

    // Wait for server to enter deploying state
    await new Promise<void>((resolve, reject) => {
      const timeout = setTimeout(() => reject(new Error('Timed out waiting for deploying state')), 10000);
      const check = () => {
        if (server.buildState === 'deploying') {
          clearTimeout(timeout);
          resolve();
        } else {
          setTimeout(check, 50);
        }
      };
      check();
    });

    // Make a new commit to change HEAD
    execSync('git commit --allow-empty -m "second"', { cwd: tmpDir, stdio: 'ignore' });

    // Second client requests a build during deploy phase
    const client2 = await connectClient(config.socketPath);
    client2.write(encode({ type: MSG.REGISTER, session: 'builder2', pid: 2 }));
    await waitForMessage(client2, MSG.REGISTERED);

    client2.write(encode({ type: MSG.BUILD_REQUEST, session: 'builder2' }));
    const queued = await waitForMessage(client2, MSG.BUILD_QUEUED);
    expect(queued.session).toBe('builder2');
    expect(queued.reason).toContain('Deploy in progress');

    // Verify the first build was NOT cancelled — it's still running
    expect(server.buildState).toBe('deploying');
    expect(server.currentBuild).toBeTruthy();

    // Cleanup
    server.pipeline?.abort();
    client1.destroy();
    client2.destroy();
  });

  it('processes queued build after current build finishes', async () => {
    const config = createTestConfig(tmpDir);
    // Fast compile + short deploy so the test finishes quickly
    config.pipeline.build.steps = [
      { name: 'compile', command: 'echo compiled' },
      { name: 'deploy', command: 'sleep 1' },
    ];
    server = await startServer(config);

    const { execSync } = require('child_process');
    execSync('git init && git add -A && git commit --allow-empty -m "initial"', {
      cwd: tmpDir,
      stdio: 'ignore',
    });

    const client = await connectClient(config.socketPath);
    client.write(encode({ type: MSG.REGISTER, session: 'builder1', pid: 1 }));
    await waitForMessage(client, MSG.REGISTERED);

    // Start first build
    client.write(encode({ type: MSG.BUILD_REQUEST, session: 'builder1' }));
    await waitForMessage(client, MSG.BUILD_STARTED);

    // Wait for deploying state
    await new Promise<void>((resolve, reject) => {
      const timeout = setTimeout(() => reject(new Error('Timed out waiting for deploying state')), 10000);
      const check = () => {
        if (server.buildState === 'deploying') {
          clearTimeout(timeout);
          resolve();
        } else {
          setTimeout(check, 50);
        }
      };
      check();
    });

    // Change HEAD and queue a request
    execSync('git commit --allow-empty -m "second"', { cwd: tmpDir, stdio: 'ignore' });

    const client2 = await connectClient(config.socketPath);
    client2.write(encode({ type: MSG.REGISTER, session: 'builder2', pid: 2 }));
    await waitForMessage(client2, MSG.REGISTERED);

    client2.write(encode({ type: MSG.BUILD_REQUEST, session: 'builder2' }));
    await waitForMessage(client2, MSG.BUILD_QUEUED);

    // Wait for the first build to succeed, then the queued build to start
    const secondBuild = await waitForMessage(client2, MSG.BUILD_STARTED, 15000);
    expect(secondBuild).toBeTruthy();

    // Let the second build finish
    await waitForMessage(client2, MSG.BUILD_SUCCEEDED, 15000);

    client.destroy();
    client2.destroy();
  });

  it('collapses multiple queued requests — only latest wins', async () => {
    const config = createTestConfig(tmpDir);
    config.pipeline.build.steps = [
      { name: 'compile', command: 'echo compiled' },
      { name: 'deploy', command: 'sleep 3' },
    ];
    server = await startServer(config);

    const { execSync } = require('child_process');
    execSync('git init && git add -A && git commit --allow-empty -m "initial"', {
      cwd: tmpDir,
      stdio: 'ignore',
    });

    const client1 = await connectClient(config.socketPath);
    client1.write(encode({ type: MSG.REGISTER, session: 'builder1', pid: 1 }));
    await waitForMessage(client1, MSG.REGISTERED);

    client1.write(encode({ type: MSG.BUILD_REQUEST, session: 'builder1' }));
    await waitForMessage(client1, MSG.BUILD_STARTED);

    // Wait for deploying state
    await new Promise<void>((resolve, reject) => {
      const timeout = setTimeout(() => reject(new Error('Timed out')), 10000);
      const check = () => {
        if (server.buildState === 'deploying') {
          clearTimeout(timeout);
          resolve();
        } else {
          setTimeout(check, 50);
        }
      };
      check();
    });

    execSync('git commit --allow-empty -m "second"', { cwd: tmpDir, stdio: 'ignore' });

    // Send two queued requests — only the latest should win
    const client2 = await connectClient(config.socketPath);
    client2.write(encode({ type: MSG.REGISTER, session: 'builder2', pid: 2 }));
    await waitForMessage(client2, MSG.REGISTERED);
    client2.write(encode({ type: MSG.BUILD_REQUEST, session: 'builder2' }));
    await waitForMessage(client2, MSG.BUILD_QUEUED);

    const client3 = await connectClient(config.socketPath);
    client3.write(encode({ type: MSG.REGISTER, session: 'builder3', pid: 3 }));
    await waitForMessage(client3, MSG.REGISTERED);
    client3.write(encode({ type: MSG.BUILD_REQUEST, session: 'builder3' }));
    await waitForMessage(client3, MSG.BUILD_QUEUED);

    // The pending request should be from builder3 (latest wins)
    expect(server.pendingRequest.session).toBe('builder3');

    // Cleanup
    server.pipeline?.abort();
    client1.destroy();
    client2.destroy();
    client3.destroy();
  });

  // ── Heartbeat ─────────────────────────────────────────────────────────

  it('responds to heartbeat', async () => {
    const config = createTestConfig(tmpDir);
    server = await startServer(config);

    const client = await connectClient(config.socketPath);
    client.write(encode({ type: MSG.REGISTER, session: 'test', pid: 1 }));
    await waitForMessage(client, MSG.REGISTERED);

    client.write(encode({ type: MSG.HEARTBEAT }));
    const ok = await waitForMessage(client, MSG.OK);
    expect(ok.type).toBe(MSG.OK);

    client.destroy();
  });

  // ── Multiple clients ──────────────────────────────────────────────────

  it('handles many concurrent clients', async () => {
    const config = createTestConfig(tmpDir);
    server = await startServer(config);

    const clients = [];
    for (let i = 0; i < 10; i++) {
      const client = await connectClient(config.socketPath);
      client.write(encode({ type: MSG.REGISTER, session: `client-${i}`, pid: 100 + i }));
      await waitForMessage(client, MSG.REGISTERED);
      clients.push(client);
    }

    // Check sessions count
    clients[0].write(encode({ type: MSG.SESSIONS }));
    const response = await waitForMessage(clients[0], MSG.SESSIONS_RESPONSE);
    expect(response.sessions).toHaveLength(10);

    for (const c of clients) c.destroy();
  });
});
