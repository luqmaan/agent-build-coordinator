import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import fs from 'fs';
import path from 'path';
import os from 'os';
import http from 'http';
import net from 'net';
import { CoordinatorMetrics } from '../metrics.ts';

function httpGet(url) {
  return new Promise((resolve, reject) => {
    const req = http.get(url, (res) => {
      let body = '';
      res.setEncoding('utf8');
      res.on('data', (chunk) => { body += chunk; });
      res.on('end', () => resolve(body));
    });
    req.on('error', reject);
  });
}

function getFreePort() {
  return new Promise((resolve, reject) => {
    const server = net.createServer();
    server.listen(0, '127.0.0.1', () => {
      const port = server.address().port;
      server.close(() => resolve(port));
    });
    server.on('error', reject);
  });
}

describe('CoordinatorMetrics', () => {
  let tmpDir;

  beforeEach(() => {
    tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'coordinator-metrics-test-'));
  });

  afterEach(() => {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  it('serves metrics over HTTP and writes the textfile export', async () => {
    const metrics = new CoordinatorMetrics({
      host: '127.0.0.1',
      port: 0,
      path: '/metrics',
      textFile: path.join(tmpDir, 'metrics.prom'),
    });

    await metrics.start();
    metrics.setActiveSessions(2);
    metrics.observeBuild('success', 12, 'none');
    metrics.hydrateFromBuilds([{ state: 'success', finishedAt: 123000 }]);
    await new Promise((resolve) => setTimeout(resolve, 50));

    const body = await httpGet(`http://127.0.0.1:${metrics.boundPort}/metrics`);
    expect(body).toContain('build_coordinator_active_sessions 2');
    expect(body).toContain('build_coordinator_builds_total');
    expect(fs.readFileSync(path.join(tmpDir, 'metrics.prom'), 'utf8')).toContain('build_coordinator_active_sessions 2');

    metrics.stop();
  });

  it('hydrates build counters and histograms from persisted builds without double counting', async () => {
    const metrics = new CoordinatorMetrics({
      host: '127.0.0.1',
      port: 0,
      path: '/metrics',
    });

    await metrics.start();
    metrics.hydrateFromBuilds([
      { buildId: 'build-1', state: 'success', resultReason: 'none', duration: 12, finishedAt: 12000 },
      { buildId: 'build-2', state: 'failed', resultReason: 'validation', duration: 8, finishedAt: 15000 },
      { buildId: 'build-3', state: 'cancelled', resultReason: 'superseded', duration: 3, finishedAt: 18000 },
      { buildId: 'build-4', state: 'interrupted', duration: 5, finishedAt: 21000 },
    ]);
    metrics.hydrateFromBuilds([
      { buildId: 'build-1', state: 'success', resultReason: 'none', duration: 12, finishedAt: 12000 },
      { buildId: 'build-2', state: 'failed', resultReason: 'validation', duration: 8, finishedAt: 15000 },
    ]);

    const body = await httpGet(`http://127.0.0.1:${metrics.boundPort}/metrics`);
    expect(body).toContain('build_coordinator_builds_total{result="success",reason="none"} 1');
    expect(body).toContain('build_coordinator_builds_total{result="failed",reason="validation"} 1');
    expect(body).toContain('build_coordinator_builds_total{result="cancelled",reason="superseded"} 1');
    expect(body).toContain('build_coordinator_builds_total{result="cancelled",reason="interrupted"} 1');
    expect(body).toContain('build_coordinator_build_duration_seconds_count{result="success"} 1');
    expect(body).toContain('build_coordinator_build_duration_seconds_count{result="failed"} 1');
    expect(body).toContain('build_coordinator_build_duration_seconds_count{result="cancelled"} 2');
    expect(body).toContain('build_coordinator_last_success_timestamp_seconds 12');
    expect(body).toContain('build_coordinator_last_completion_timestamp_seconds 21');

    metrics.stop();
  });

  it('logs metrics startup failures visibly', async () => {
    const logger = { errors: [], error(message) { this.errors.push(message); } };
    const port = await getFreePort();
    const first = new CoordinatorMetrics({ host: '127.0.0.1', port, path: '/metrics' });
    const second = new CoordinatorMetrics({ host: '127.0.0.1', port, path: '/metrics' }, logger);

    await first.start();
    const result = await second.start();

    expect(result).toBe(false);
    expect(logger.errors[0]).toContain('Failed to start metrics server');

    first.stop();
    second.stop();
  });
});
