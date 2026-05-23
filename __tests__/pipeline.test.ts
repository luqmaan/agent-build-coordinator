import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { Pipeline, PipelineError } from '../pipeline.ts';
import fs from 'fs';
import path from 'path';
import os from 'os';

describe('Pipeline', () => {
  let tmpDir;

  beforeEach(() => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'pipeline-test-'));
  });

  afterEach(() => {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  function makeConfig(overrides = {}) {
    return {
      projectDir: tmpDir,
      logDir: tmpDir,
      pipeline: {
        build: { steps: [] },
        ...overrides,
      },
    };
  }

  // ── Build step execution ──────────────────────────────────────────────

  it('executes build steps in order', async () => {
    const stepEvents = [];
    const config = makeConfig({
      build: {
        steps: [
          { name: 'step1', command: 'echo "one" > step1.txt' },
          { name: 'step2', command: 'echo "two" > step2.txt' },
        ],
      },
    });

    const pipeline = new Pipeline(config);
    pipeline.on('step', (info) => stepEvents.push(info));

    const result = await pipeline.run('test-001', 'session-a');

    expect(result.success).toBe(true);
    expect(fs.existsSync(path.join(tmpDir, 'step1.txt'))).toBe(true);
    expect(fs.existsSync(path.join(tmpDir, 'step2.txt'))).toBe(true);

    // Each step emits 'running' then 'passed'
    const names = stepEvents.map(s => `${s.name}:${s.status}`);
    expect(names).toEqual(['step1:running', 'step1:passed', 'step2:running', 'step2:passed']);
  });

  it('stops on first failure', async () => {
    const config = makeConfig({
      build: {
        steps: [
          { name: 'good', command: 'echo ok' },
          { name: 'bad', command: 'exit 1' },
          { name: 'unreached', command: 'echo should-not-run > unreached.txt' },
        ],
      },
    });

    const pipeline = new Pipeline(config);
    const result = await pipeline.run('test-002', 'session-a');

    expect(result.success).toBe(false);
    expect(result.error).toContain('exit 1');
    expect(result.reason).toBe('step-failed');
    expect(fs.existsSync(path.join(tmpDir, 'unreached.txt'))).toBe(false);
  });

  it('optional steps do not fail the pipeline', async () => {
    const config = makeConfig({
      build: {
        steps: [
          { name: 'optional-fail', command: 'exit 1', optional: true },
          { name: 'continues', command: 'echo ok > continued.txt' },
        ],
      },
    });

    const pipeline = new Pipeline(config);
    const result = await pipeline.run('test-003', 'session-a');

    expect(result.success).toBe(true);
    expect(fs.existsSync(path.join(tmpDir, 'continued.txt'))).toBe(true);
  });

  // ── Validation steps ──────────────────────────────────────────────────

  it('validates required files exist', async () => {
    fs.writeFileSync(path.join(tmpDir, 'exists.txt'), 'ok');

    const config = makeConfig({
      build: {
        steps: [
          { name: 'validate', validate: ['exists.txt', 'missing.txt'] },
        ],
      },
    });

    const pipeline = new Pipeline(config);
    const result = await pipeline.run('test-004', 'session-a');

    expect(result.success).toBe(false);
    expect(result.error).toContain('missing.txt');
    expect(result.reason).toBe('validation');
  });

  it('passes when all validated files exist', async () => {
    fs.writeFileSync(path.join(tmpDir, 'a.txt'), 'ok');
    fs.writeFileSync(path.join(tmpDir, 'b.txt'), 'ok');

    const config = makeConfig({
      build: {
        steps: [
          { name: 'validate', validate: ['a.txt', 'b.txt'] },
        ],
      },
    });

    const pipeline = new Pipeline(config);
    const result = await pipeline.run('test-005', 'session-a');

    expect(result.success).toBe(true);
  });

  // ── Abort ─────────────────────────────────────────────────────────────

  it('can be aborted mid-build', async () => {
    const config = makeConfig({
      build: {
        steps: [
          { name: 'slow', command: 'sleep 30' },
        ],
      },
    });

    const pipeline = new Pipeline(config);

    // Abort after 200ms
    setTimeout(() => pipeline.abort(), 200);

    const result = await pipeline.run('test-006', 'session-a');

    expect(result.success).toBe(false);
    expect(result.reason).toBe('cancelled');
  });

  // ── Logging ───────────────────────────────────────────────────────────

  it('emits log events', async () => {
    const logs = [];
    const config = makeConfig({
      build: {
        steps: [
          { name: 'echo', command: 'echo "hello world"' },
        ],
      },
    });

    const pipeline = new Pipeline(config);
    pipeline.on('log', (line) => logs.push(line));

    await pipeline.run('test-007', 'session-a');

    expect(logs.some(l => l.includes('hello world'))).toBe(true);
  });

  it('writes a log file', async () => {
    const config = makeConfig({
      build: {
        steps: [
          { name: 'echo', command: 'echo "logged output"' },
        ],
      },
    });

    const pipeline = new Pipeline(config);
    const result = await pipeline.run('test-008', 'session-a');

    expect(result.logFile).toBeTruthy();
    expect(fs.existsSync(result.logFile)).toBe(true);
    const content = fs.readFileSync(result.logFile, 'utf8');
    expect(content).toContain('logged output');
  });

  // ── Duration ──────────────────────────────────────────────────────────

  it('reports duration in seconds', async () => {
    const config = makeConfig({
      build: {
        steps: [
          { name: 'quick', command: 'echo ok' },
        ],
      },
    });

    const pipeline = new Pipeline(config);
    const result = await pipeline.run('test-009', 'session-a');

    expect(typeof result.duration).toBe('number');
    expect(result.duration).toBeGreaterThanOrEqual(0);
  });

  // ── Step numbering ────────────────────────────────────────────────────

  it('numbers steps correctly', async () => {
    const stepEvents = [];
    const config = makeConfig({
      build: {
        steps: [
          { name: 'a', command: 'echo a' },
          { name: 'b', command: 'echo b' },
          { name: 'c', command: 'echo c' },
        ],
      },
    });

    const pipeline = new Pipeline(config);
    pipeline.on('step', (info) => {
      if (info.status === 'running') stepEvents.push(info);
    });

    await pipeline.run('test-010', 'session-a');

    expect(stepEvents.map(s => s.step)).toEqual([1, 2, 3]);
    expect(stepEvents.every(s => s.total === 3)).toBe(true);
  });

  // ── stderr handling ───────────────────────────────────────────────────

  it('captures stderr in logs', async () => {
    const logs = [];
    const config = makeConfig({
      build: {
        steps: [
          { name: 'warn', command: 'echo "warning msg" >&2' },
        ],
      },
    });

    const pipeline = new Pipeline(config);
    pipeline.on('log', (line) => logs.push(line));

    const result = await pipeline.run('test-011', 'session-a');

    expect(result.success).toBe(true);
    expect(logs.some(l => l.includes('warning msg'))).toBe(true);
  });

  // ── Empty pipeline ────────────────────────────────────────────────────

  it('succeeds with no steps', async () => {
    const config = makeConfig({ build: { steps: [] } });

    const pipeline = new Pipeline(config);
    const result = await pipeline.run('test-012', 'session-a');

    expect(result.success).toBe(true);
  });

  it('runs postRestart and postDeploy hooks for restart deploys', async () => {
    const config = makeConfig({
      deploy: {
        strategy: 'restart',
        restart: 'echo restarted > restart.txt',
        postRestart: 'echo post-restart > post-restart.txt',
        postDeploy: 'echo post-deploy > post-deploy.txt',
      },
    });

    const pipeline = new Pipeline(config);
    const result = await pipeline.run('test-013', 'session-a');

    expect(result.success).toBe(true);
    expect(fs.existsSync(path.join(tmpDir, 'restart.txt'))).toBe(true);
    expect(fs.existsSync(path.join(tmpDir, 'post-restart.txt'))).toBe(true);
    expect(fs.existsSync(path.join(tmpDir, 'post-deploy.txt'))).toBe(true);
  });

  // ── Static asset retention ────────────────────────────────────────────

  it('prepares static asset manifests and prunes non-runtime static files', () => {
    const releaseDir = path.join(tmpDir, 'release-20260523120000');
    fs.mkdirSync(path.join(releaseDir, '.next/static/chunks'), { recursive: true });
    fs.mkdirSync(path.join(releaseDir, '.next/static/css'), { recursive: true });
    fs.writeFileSync(path.join(releaseDir, '.next/static/chunks/app.js'), 'runtime');
    fs.writeFileSync(path.join(releaseDir, '.next/static/chunks/app.js.map'), 'source-map');
    fs.writeFileSync(path.join(releaseDir, '.next/static/chunks/app.hot-update.js'), 'hot-update');
    fs.writeFileSync(path.join(releaseDir, '.next/static/chunks/app.hot-update.json'), '{}');
    fs.writeFileSync(path.join(releaseDir, '.next/static/css/app.css'), 'css');

    const pipeline = new Pipeline(makeConfig());
    pipeline._prepareStaticAssetsForRelease(releaseDir, () => {});

    const manifest = fs.readFileSync(path.join(releaseDir, '.next/static-assets-manifest.txt'), 'utf8')
      .trim()
      .split('\n');
    expect(manifest).toEqual(['chunks/app.js', 'css/app.css']);
    expect(fs.existsSync(path.join(releaseDir, '.next/static/chunks/app.js'))).toBe(true);
    expect(fs.existsSync(path.join(releaseDir, '.next/static/css/app.css'))).toBe(true);
    expect(fs.existsSync(path.join(releaseDir, '.next/static/chunks/app.js.map'))).toBe(false);
    expect(fs.existsSync(path.join(releaseDir, '.next/static/chunks/app.hot-update.js'))).toBe(false);
    expect(fs.existsSync(path.join(releaseDir, '.next/static/chunks/app.hot-update.json'))).toBe(false);
  });

  it('merges only direct runtime assets from previous release manifests', () => {
    const releasesDir = path.join(tmpDir, 'releases');
    const previousDir = path.join(releasesDir, 'release-20260523110000');
    const newDir = path.join(releasesDir, 'release-20260523120000');
    fs.mkdirSync(path.join(previousDir, '.next/static/chunks'), { recursive: true });
    fs.mkdirSync(path.join(previousDir, '.next/static/css'), { recursive: true });
    fs.mkdirSync(path.join(newDir, '.next/static/chunks'), { recursive: true });

    fs.writeFileSync(path.join(previousDir, '.next/static/chunks/previous.js'), 'previous-runtime');
    fs.writeFileSync(path.join(previousDir, '.next/static/chunks/inherited-stale.js'), 'old-runtime');
    fs.writeFileSync(path.join(previousDir, '.next/static/chunks/previous.js.map'), 'source-map');
    fs.writeFileSync(path.join(previousDir, '.next/static/css/previous.css'), 'previous-css');
    fs.writeFileSync(path.join(previousDir, '.next/static-assets-manifest.txt'), [
      'chunks/previous.js',
      'chunks/previous.js.map',
      'css/previous.css',
      '',
    ].join('\n'));
    fs.writeFileSync(path.join(newDir, '.next/static/chunks/current.js'), 'current-runtime');

    const pipeline = new Pipeline(makeConfig());
    pipeline._mergeStaticFromPreviousReleases(releasesDir, newDir, 3, () => {});

    expect(fs.existsSync(path.join(newDir, '.next/static/chunks/current.js'))).toBe(true);
    expect(fs.existsSync(path.join(newDir, '.next/static/chunks/previous.js'))).toBe(true);
    expect(fs.existsSync(path.join(newDir, '.next/static/css/previous.css'))).toBe(true);
    expect(fs.existsSync(path.join(newDir, '.next/static/chunks/previous.js.map'))).toBe(false);
    expect(fs.existsSync(path.join(newDir, '.next/static/chunks/inherited-stale.js'))).toBe(false);
  });

  // ── Environment variables ─────────────────────────────────────────────

  it('passes custom env vars to commands', async () => {
    const config = makeConfig({
      build: {
        steps: [
          { name: 'env-test', command: 'echo $MY_VAR > env.txt', env: { MY_VAR: 'hello' } },
        ],
      },
    });

    const pipeline = new Pipeline(config);
    const result = await pipeline.run('test-013', 'session-a');

    expect(result.success).toBe(true);
    const content = fs.readFileSync(path.join(tmpDir, 'env.txt'), 'utf8').trim();
    expect(content).toBe('hello');
  });

  // ── PipelineError ─────────────────────────────────────────────────────

  it('PipelineError has reason field', () => {
    const err = new PipelineError('test error', 'test-reason');
    expect(err.message).toBe('test error');
    expect(err.reason).toBe('test-reason');
    expect(err.name).toBe('PipelineError');
    expect(err instanceof Error).toBe(true);
  });
});
