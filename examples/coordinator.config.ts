const path = require('path');
const projectDir = process.cwd();
const stateDir = path.join(projectDir, '.coordinator');
const runtimeDir = process.env.XDG_RUNTIME_DIR || path.join(stateDir, 'run');
const metricsPort = process.env.COORDINATOR_METRICS_PORT
  ? Number(process.env.COORDINATOR_METRICS_PORT)
  : undefined;

module.exports = {
  project: 'example-app',
  projectDir,
  socketPath: path.join(runtimeDir, 'coordinator.sock'),
  socketMode: 0o660,
  statusFile: path.join(stateDir, 'status.json'),
  logDir: path.join(stateDir, 'logs'),
  timingHistoryFile: path.join(stateDir, 'timing-history.json'),
  persistence: {
    dir: stateDir,
    stateFile: 'state.json',
    buildHistoryFile: 'build-history.jsonl',
    eventLogFile: 'events.jsonl',
    maxBuildHistoryFiles: 5,
    maxEventHistoryFiles: 10,
    maxBuildHistoryFileBytes: 512 * 1024,
    maxEventHistoryFileBytes: 1024 * 1024,
  },
  metrics: {
    host: '127.0.0.1',
    port: metricsPort,
    path: '/metrics',
    textFile: path.join(stateDir, 'metrics.prom'),
  },
  buildStartDebounceMs: 3000,
  buildStartDebounceHighContentionSessions: 3,
  buildStartDebounceHighContentionMs: 15000,
  blockedCommands: [
    { pattern: 'npm run build', message: 'Builds are managed by the coordinator. Use: node agent-build-coordinator/cli.ts build --wait' },
    { pattern: 'npm run dev', message: 'Long-lived dev servers should not run on the shared host.' },
    { pattern: 'npm start', message: 'Restarts are managed by the coordinator deploy pipeline.' },
  ],
  pipeline: {
    build: {
      steps: [
        { name: 'install', command: 'npm ci' },
        { name: 'build', command: 'npm run build' },
      ],
    },
    deploy: {
      strategy: 'restart',
      restart: 'sudo systemctl restart your-app.service',
      serviceGuard: {
        service: 'your-app.service',
        retries: 5,
        intervalMs: 1000,
      },
      healthCheck: {
        url: process.env.APP_HEALTHCHECK_URL || 'http://127.0.0.1/healthz',
        expect: 200,
        retries: 5,
        interval: 2000,
      },
      postRestart: [
        'bash scripts/post-restart-cleanup.sh'
      ],
      postDeploy: [
        'bash scripts/post-deploy.sh'
      ],
    },
  },
  notifications: {},
};
