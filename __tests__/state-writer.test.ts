import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import fs from 'fs';
import path from 'path';
import os from 'os';
import { StateWriter } from '../state-writer.ts';

describe('StateWriter', () => {
  let tmpDir;

  beforeEach(() => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'coordinator-state-writer-test-'));
  });

  afterEach(() => {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  it('logs store persistence failures instead of throwing', () => {
    const logger = { errors: [], error(message) { this.errors.push(message); } };
    const writer = new StateWriter({
      store: {
        saveState() {
          throw new Error('disk full');
        },
      },
      logger,
    });

    const ok = writer.write({
      buildState: 'idle',
      currentBuild: null,
      lastBuild: null,
      pendingRequest: null,
      scheduledBuildStart: null,
      activeSessions: 0,
      queueDepth: 0,
    });

    expect(ok).toBe(false);
    expect(logger.errors[0]).toContain('Failed to persist coordinator state');
  });

  it('logs status file write failures instead of throwing', () => {
    const logger = { errors: [], error(message) { this.errors.push(message); } };
    const writer = new StateWriter({
      store: {
        saveState() {},
      },
      statusFile: path.join(tmpDir, 'missing', 'status.json'),
      logger,
    });

    const ok = writer.write({
      buildState: 'idle',
      currentBuild: null,
      lastBuild: null,
      pendingRequest: null,
      scheduledBuildStart: null,
      activeSessions: 0,
      queueDepth: 0,
    });

    expect(ok).toBe(false);
    expect(logger.errors[0]).toContain('Failed to write coordinator status file');
  });
});
