import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import fs from 'fs';
import path from 'path';
import os from 'os';
import { CoordinatorStore } from '../store.ts';

describe('CoordinatorStore', () => {
  let tmpDir;

  beforeEach(() => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'coordinator-store-test-'));
  });

  afterEach(() => {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  it('rotates event logs and keeps recent events readable', () => {
    const store = new CoordinatorStore({
      dir: tmpDir,
      eventLogFile: 'events.jsonl',
      maxEventHistoryFiles: 2,
      maxEventHistoryFileBytes: 90,
    });

    for (let i = 1; i <= 8; i++) {
      store.appendEvent(`event-${i}`, { seq: i });
    }

    expect(fs.existsSync(path.join(tmpDir, 'events.jsonl'))).toBe(true);
    expect(fs.existsSync(path.join(tmpDir, 'events.jsonl.1'))).toBe(true);
    expect(fs.existsSync(path.join(tmpDir, 'events.jsonl.2'))).toBe(true);
    expect(fs.existsSync(path.join(tmpDir, 'events.jsonl.3'))).toBe(false);

    const recent = store.readRecentEvents(3);
    expect(recent.map((row) => row.type)).toEqual(['event-8', 'event-7', 'event-6']);
  });

  it('rotates build history and keeps recent builds readable', () => {
    const store = new CoordinatorStore({
      dir: tmpDir,
      buildHistoryFile: 'builds.jsonl',
      maxBuildHistoryFiles: 2,
      maxBuildHistoryFileBytes: 120,
    });

    for (let i = 1; i <= 6; i++) {
      store.appendBuild({
        buildId: `b-${i}`,
        state: 'success',
        duration: i,
        finishedAt: i,
      });
    }

    expect(fs.existsSync(path.join(tmpDir, 'builds.jsonl.1'))).toBe(true);

    const recent = store.readRecentBuilds(2);
    expect(recent.map((row) => row.buildId)).toEqual(['b-6', 'b-5']);
  });

  it('skips malformed log lines and keeps readable history', () => {
    const logger = { warnings: [], warn(message) { this.warnings.push(message); } };
    const store = new CoordinatorStore({
      dir: tmpDir,
      eventLogFile: 'events.jsonl',
      buildHistoryFile: 'builds.jsonl',
      logger,
    });

    fs.writeFileSync(path.join(tmpDir, 'events.jsonl'), [
      JSON.stringify({ ts: 1, type: 'event-1' }),
      '{not-json',
      JSON.stringify({ ts: 2, type: 'event-2' }),
      '',
    ].join('\n'));

    fs.writeFileSync(path.join(tmpDir, 'builds.jsonl'), [
      JSON.stringify({ buildId: 'build-1', state: 'success', finishedAt: 1 }),
      '{"buildId":',
      JSON.stringify({ buildId: 'build-2', state: 'failed', finishedAt: 2 }),
      '',
    ].join('\n'));

    expect(store.readRecentEvents(10).map((row) => row.type)).toEqual(['event-2', 'event-1']);
    expect(store.readRecentBuilds(10).map((row) => row.buildId)).toEqual(['build-2', 'build-1']);
    expect(logger.warnings).toHaveLength(2);
    expect(logger.warnings[0]).toContain('Skipping malformed coordinator log line');
  });
});
