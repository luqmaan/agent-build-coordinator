import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import fs from 'fs';
import path from 'path';
import os from 'os';
import { execFile } from 'child_process';
import { promisify } from 'util';
import { CoordinatorServer } from '../server.ts';
import { CoordinatorStore } from '../store.ts';
import { MSG } from '../protocol.ts';

const CLI_PATH = path.resolve(__dirname, '..', 'cli.ts');
const execFileAsync = promisify(execFile);

function makeConfig(tmpDir) {
  const config = {
    project: 'cli-test',
    projectDir: tmpDir,
    socketPath: path.join(tmpDir, 'cli.sock'),
    statusFile: path.join(tmpDir, 'status.json'),
    timingHistoryFile: path.join(tmpDir, 'timing.json'),
    persistence: {
      dir: path.join(tmpDir, '.coordinator'),
      stateFile: 'state.json',
      buildHistoryFile: 'build-history.jsonl',
      eventLogFile: 'events.jsonl',
    },
    pipeline: {
      build: {
        steps: [{ name: 'build', command: 'echo ok > built.txt' }],
      },
    },
  };

  fs.writeFileSync(
    path.join(tmpDir, 'coordinator.config.ts'),
    `module.exports = ${JSON.stringify(config, null, 2)};\n`
  );

  return config;
}

function startServer(config) {
  return new Promise((resolve) => {
    const server = new CoordinatorServer(config);
    server.on('listening', () => resolve(server));
    server.start();
  });
}

describe('coordinator CLI', () => {
  let tmpDir;
  let server;
  let config;

  beforeEach(async () => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'coordinator-cli-test-'));
    config = makeConfig(tmpDir);
    server = await startServer(config);
  });

  afterEach(() => {
    if (server) server.stop();
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  it('status --json is pure JSON and does not register an active session', async () => {
    const { stdout } = await execFileAsync('node', [CLI_PATH, 'status', '--json'], {
      cwd: tmpDir,
      encoding: 'utf8',
      env: { ...process.env, COORDINATOR_SOCKET: '', CLAUDE_SESSION_ID: '' },
    });
    const parsed = JSON.parse(stdout.trim());
    expect(parsed.type).toBe('status-response');
    expect(server._activeSessionCount()).toBe(0);
  });

  it('history --json returns persisted build history', async () => {
    const store = new CoordinatorStore(config.persistence);
    store.appendBuild({ buildId: 'build-1', state: 'success', duration: 10, finishedAt: Date.now() });

    const { stdout } = await execFileAsync('node', [CLI_PATH, 'history', '--json'], {
      cwd: tmpDir,
      encoding: 'utf8',
      env: { ...process.env, COORDINATOR_SOCKET: '', CLAUDE_SESSION_ID: '' },
    });

    const parsed = JSON.parse(stdout.trim());
    expect(parsed[0].buildId).toBe('build-1');
  });

  it('events --json returns persisted event history', async () => {
    const store = new CoordinatorStore(config.persistence);
    store.appendEvent('hello', { value: 1 });

    const { stdout } = await execFileAsync('node', [CLI_PATH, 'events', '--json'], {
      cwd: tmpDir,
      encoding: 'utf8',
      env: { ...process.env, COORDINATOR_SOCKET: '', CLAUDE_SESSION_ID: '' },
    });

    const parsed = JSON.parse(stdout.trim());
    expect(parsed[0].type).toBe('hello');
  });

  it('build --wait exits non-zero if the coordinator disconnects before completion', async () => {
    server.stop();
    server = null;

    config.pipeline.build.steps = [
      { name: 'slow-build', command: `node -e "setTimeout(() => process.exit(0), 5000)"` },
    ];
    server = await startServer(config);

    const buildStarted = new Promise((resolve) => {
      const onBroadcast = (msg) => {
        if (msg.type === MSG.BUILD_STARTED) {
          server.off('broadcast', onBroadcast);
          resolve(null);
        }
      };
      server.on('broadcast', onBroadcast);
    });

    const run = execFileAsync('node', [CLI_PATH, 'build', '--wait'], {
      cwd: tmpDir,
      encoding: 'utf8',
      env: { ...process.env, COORDINATOR_SOCKET: '', CLAUDE_SESSION_ID: 'cli-disconnect-test' },
    });

    await buildStarted;
    server.stop();
    server = null;

    await expect(run).rejects.toMatchObject({
      code: 1,
      stderr: expect.stringContaining('Coordinator disconnected before the build completed.'),
    });
  });
});
