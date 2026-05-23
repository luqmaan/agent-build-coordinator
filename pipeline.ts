'use strict';

// =============================================================================
// Build + Deploy Pipeline
// =============================================================================
// Executes a configurable sequence of build steps and (optionally) deploys
// using a pluggable strategy. Framework-agnostic — the config defines the
// commands, validation files, and deploy behavior.
//
// Emits events:
//   'step'   — { name, status, step, total }
//   'log'    — string (one log line)
//   'notify' — string (message to send via notifier)
// =============================================================================

const { spawn, execSync } = require('child_process');
const fs = require('fs');
const path = require('path');
const net = require('net');
const os = require('os');
const http = require('http');
const https = require('https');
const { EventEmitter } = require('events');
const Sentry = require('@sentry/node');

const STATIC_ASSET_MANIFEST = '.next/static-assets-manifest.txt';

class Pipeline extends EventEmitter {
  constructor(config) {
    super();
    this.config = config;
    this.projectDir = config.projectDir || process.cwd();
    this.aborted = false;
    this.currentProcess = null;
  }

  /**
   * Signal the pipeline to abort. Kills any running child process.
   */
  abort() {
    this.aborted = true;
    if (this.currentProcess) {
      try { process.kill(-this.currentProcess.pid, 'SIGTERM'); } catch {}
      try { this.currentProcess.kill('SIGTERM'); } catch {}
    }
  }

  /**
   * Run the full build + deploy pipeline.
   * @returns {{ success, duration, logFile, error?, reason? }}
   */
  async run(buildId, session) {
    this.aborted = false;
    const startTime = Date.now();
    const logDir = this.config.logDir || os.tmpdir();
    const logFile = path.join(logDir, `coordinator-build-${buildId}.log`);
    const logStream = fs.createWriteStream(logFile);
    logStream.on('error', () => {}); // Swallow write errors (e.g. dir deleted during test cleanup)

    const log = (msg) => {
      try { logStream.write(msg + '\n'); } catch {}
      this.emit('log', msg);
    };

    const closeLog = () => new Promise((resolve) => {
      logStream.end(() => resolve());
    });

    try {
      log(`=== Build ${buildId} (session: ${session}) ===`);
      log(`Started: ${new Date().toISOString()}`);
      log('');

      // ── Build phase ───────────────────────────────────────────────────
      const buildSteps = this.config.pipeline?.build?.steps || [];
      const deployEnabled = !!this.config.pipeline?.deploy;
      // Count deploy sub-steps: canary + swap + health-check
      const deployStepCount = deployEnabled ? (
        (this.config.pipeline.deploy.canary ? 1 : 0) + 1 + // swap always
        (this.config.pipeline.deploy.healthCheck ? 1 : 0)
      ) : 0;
      const totalSteps = buildSteps.length + deployStepCount;
      let stepNum = 0;

      for (const step of buildSteps) {
        if (this.aborted) throw new PipelineError('Build cancelled', 'cancelled');
        stepNum++;
        this.emit('step', { name: step.name, status: 'running', step: stepNum, total: totalSteps });
        log(`--- Step ${stepNum}/${totalSteps}: ${step.name} ---`);

        if (step.validate) {
          this._validateFiles(step.validate, log);
        } else if (step.command) {
          await this._exec(step.command, { log, env: step.env, optional: step.optional });
        }

        this.emit('step', { name: step.name, status: 'passed', step: stepNum, total: totalSteps });
        log(`--- ${step.name}: passed ---`);
        log('');
      }

      // ── Deploy phase ──────────────────────────────────────────────────
      const deploy = this.config.pipeline?.deploy;
      if (deploy) {
        if (deploy.strategy === 'symlink-swap') {
          await this._symlinkDeploy(buildId, deploy, log, stepNum, totalSteps);
        } else if (deploy.strategy === 'restart') {
          stepNum++;
          this.emit('step', { name: 'restart', status: 'running', step: stepNum, total: totalSteps });
          log(`--- Step ${stepNum}/${totalSteps}: restart ---`);
          await this._exec(deploy.restart, { log });
          if (deploy.postRestart) {
            await this._runBestEffortCommands(deploy.postRestart, log);
          }
          if (deploy.postDeploy) {
            await this._runBestEffortCommands(deploy.postDeploy, log, 'Post-deploy');
          }
          this.emit('step', { name: 'restart', status: 'passed', step: stepNum, total: totalSteps });
        } else if (deploy.strategy === 'custom' && deploy.command) {
          stepNum++;
          this.emit('step', { name: 'deploy', status: 'running', step: stepNum, total: totalSteps });
          log(`--- Step ${stepNum}/${totalSteps}: deploy ---`);
          await this._exec(deploy.command, { log });
          if (deploy.postDeploy) {
            await this._runBestEffortCommands(deploy.postDeploy, log, 'Post-deploy');
          }
          this.emit('step', { name: 'deploy', status: 'passed', step: stepNum, total: totalSteps });
        }
      }

      const duration = Math.round((Date.now() - startTime) / 1000);
      log('');
      log(`=== Build ${buildId} SUCCEEDED in ${duration}s ===`);
      await closeLog();
      return { success: true, duration, logFile };

    } catch (error) {
      const duration = Math.round((Date.now() - startTime) / 1000);
      const reason = error instanceof PipelineError ? error.reason : 'failed';
      log('');
      log(`!!! Build ${buildId} FAILED: ${error.message} !!!`);
      // Report build failures to Sentry (skip cancellations — those are intentional)
      if (reason !== 'cancelled') {
        Sentry.captureException(error, { tags: { buildId, reason } });
      }
      await closeLog();
      return { success: false, error: error.message, reason, duration, logFile };
    }
  }

  // ── Helpers ─────────────────────────────────────────────────────────────

  _validateFiles(files, log) {
    for (const file of files) {
      const fullPath = path.resolve(this.projectDir, file);
      if (!fs.existsSync(fullPath)) {
        log(`MISSING: ${file}`);
        throw new PipelineError(`Bundle validation failed: missing ${file}`, 'validation');
      }
      log(`  OK: ${file}`);
    }
  }

  _exec(command, { log, env, optional, cwd } = {}) {
    return new Promise((resolve, reject) => {
      const proc = spawn('bash', ['-c', command], {
        cwd: cwd || this.projectDir,
        env: { ...process.env, ...(env || {}) },
        stdio: ['ignore', 'pipe', 'pipe'],
        detached: true,
      });

      this.currentProcess = proc;
      let output = '';

      proc.stdout.on('data', (data) => {
        const text = data.toString();
        output += text;
        for (const line of text.split('\n')) {
          if (line.trim()) log(line);
        }
      });

      proc.stderr.on('data', (data) => {
        const text = data.toString();
        output += text;
        for (const line of text.split('\n')) {
          if (line.trim()) log(line);
        }
      });

      proc.on('close', (code) => {
        this.currentProcess = null;
        if (this.aborted) {
          reject(new PipelineError('Build cancelled', 'cancelled'));
        } else if (code !== 0 && !optional) {
          const errorLines = output.split('\n')
            .filter(l => /error|fail|!!!|ENOENT/i.test(l))
            .slice(-5)
            .join('\n');
          reject(new PipelineError(
            `Step failed (exit ${code})${errorLines ? ': ' + errorLines : ''}`,
            'step-failed'
          ));
        } else {
          resolve(output);
        }
      });

      proc.on('error', (err) => {
        this.currentProcess = null;
        reject(new PipelineError(err.message, 'exec-error'));
      });
    });
  }

  // ── Symlink-swap deploy ─────────────────────────────────────────────────

  async _symlinkDeploy(buildId, deploy, log, stepNum, totalSteps) {
    const artifactDir = path.resolve(this.projectDir, deploy.artifactDir);
    const releasesDir = deploy.releasesDir;
    const currentLink = deploy.currentLink;
    const timestamp = new Date().toISOString().replace(/[-:T.Z]/g, '').slice(0, 15);
    const releaseDir = path.join(releasesDir, `release-${timestamp}`);

    // Move artifact to release directory
    fs.mkdirSync(releasesDir, { recursive: true });
    fs.renameSync(artifactDir, releaseDir);
    log(`Release prepared at ${releaseDir}`);
    this._prepareStaticAssetsForRelease(releaseDir, log);

    // ── Merge static assets from previous releases ──────────────────────
    // Clients that loaded HTML from a previous deploy reference old chunk
    // hashes under /_next/static/. By merging old static assets into the
    // new release, those URLs keep resolving instead of 404-ing.
    this._mergeStaticFromPreviousReleases(releasesDir, releaseDir, deploy.keepReleases || 3, log);

    // ── Canary validation ───────────────────────────────────────────────
    if (deploy.canary) {
      stepNum++;
      this.emit('step', { name: 'canary', status: 'running', step: stepNum, total: totalSteps });
      log('');
      log(`--- Step ${stepNum}/${totalSteps}: canary ---`);

      const canaryOk = await this._runCanary(deploy.canary, releaseDir, log);
      if (!canaryOk) {
        fs.rmSync(releaseDir, { recursive: true, force: true });
        this.emit('notify', `Build ${buildId}: canary validation FAILED — deploy aborted, production unaffected`);
        throw new PipelineError('Canary validation failed — deploy aborted, production unaffected', 'canary');
      }
      this.emit('step', { name: 'canary', status: 'passed', step: stepNum, total: totalSteps });
      log('--- canary: passed ---');
      log('');
    }

    // ── Atomic swap ─────────────────────────────────────────────────────
    stepNum++;
    this.emit('step', { name: 'deploy', status: 'running', step: stepNum, total: totalSteps });
    log(`--- Step ${stepNum}/${totalSteps}: deploy ---`);

    let prevRelease = null;
    try {
      prevRelease = fs.readlinkSync(currentLink);
      if (!path.isAbsolute(prevRelease)) {
        prevRelease = path.resolve(path.dirname(currentLink), prevRelease);
      }
    } catch {}
    if (prevRelease) log(`Previous release: ${prevRelease}`);

    // Atomic swap: create temp symlink then atomic rename
    const tmpLink = currentLink + '-new';
    try {
      execSync(`ln -sfn "${releaseDir}" "${tmpLink}"`, { stdio: 'ignore' });
      execSync(`mv -Tf "${tmpLink}" "${currentLink}"`, { stdio: 'ignore' });
    } catch (err) {
      throw new PipelineError(`Atomic swap failed: ${err.message}`, 'deploy');
    }
    log(`Deployed to ${releaseDir}`);

    // Restart production server
    if (deploy.restart) {
      log('Restarting server...');
      await this._exec(deploy.restart, { log }).catch((err) => {
        log(`Restart warning: ${err.message}`);
      });

      // Wait for server to actually be ready before proceeding.
      const readyUrl = deploy.healthCheck?.url || 'http://127.0.0.1/';
      const maxWait = 15000;
      const pollInterval = 500;
      const startWait = Date.now();
      let serverReady = false;

      log('Waiting for server to be ready...');
      while (Date.now() - startWait < maxWait) {
        try {
          const status = await this._httpGet(readyUrl);
          if (status === 200) {
            serverReady = true;
            log(`Server ready in ${Date.now() - startWait}ms`);
            break;
          }
        } catch {}
        await this._sleep(pollInterval);
      }

      if (!serverReady) {
        log('WARNING: Server not responding after reload — health check will catch this');
      }
    }

    if (deploy.serviceGuard) {
      await this._enforceServiceGuard(deploy.serviceGuard, log);
    }

    if (deploy.postRestart) {
      await this._runBestEffortCommands(deploy.postRestart, log);
    }

    this.emit('step', { name: 'deploy', status: 'passed', step: stepNum, total: totalSteps });
    log('--- deploy: passed ---');
    log('');

    // ── Post-deploy health check ────────────────────────────────────────
    if (deploy.healthCheck) {
      stepNum++;
      this.emit('step', { name: 'health-check', status: 'running', step: stepNum, total: totalSteps });
      log(`--- Step ${stepNum}/${totalSteps}: health-check ---`);

      const healthy = await this._healthCheck(deploy.healthCheck, log);
      if (!healthy) {
        // Attempt rollback
        if (deploy.rollback && prevRelease && fs.existsSync(prevRelease)) {
          log('');
          log('!!! POST-DEPLOY HEALTH CHECK FAILED — ROLLING BACK !!!');
          log(`Rolling back to ${prevRelease}`);

          try {
            execSync(`ln -sfn "${prevRelease}" "${tmpLink}"`, { stdio: 'ignore' });
            execSync(`mv -Tf "${tmpLink}" "${currentLink}"`, { stdio: 'ignore' });
            if (deploy.restart) {
              await this._exec(deploy.restart, { log }).catch(() => {});
            }

            const rollbackOk = await this._healthCheck(deploy.healthCheck, log);
            if (rollbackOk) {
              log('Rollback succeeded — site is back on previous release');
              this.emit('notify', `Build ${buildId}: health check failed, rolled back to previous release`);
            } else {
              log('!!! ROLLBACK ALSO FAILED — MANUAL INTERVENTION NEEDED !!!');
              this.emit('notify', `CRITICAL: Build ${buildId} health check AND rollback failed! Manual intervention needed!`);
            }
          } catch (err) {
            log(`Rollback error: ${err.message}`);
            this.emit('notify', `CRITICAL: Build ${buildId} rollback failed: ${err.message}`);
          }
        } else {
          log('!!! No previous release available for rollback !!!');
          this.emit('notify', `CRITICAL: Build ${buildId} health check failed, no previous release for rollback!`);
        }

        fs.rmSync(releaseDir, { recursive: true, force: true });
        throw new PipelineError('Post-deploy health check failed', 'health-check');
      }

      this.emit('step', { name: 'health-check', status: 'passed', step: stepNum, total: totalSteps });
      log('--- health-check: passed ---');
      log('');
    }

    // ── Post-deploy hooks (best-effort, never block deploy) ───────────
    if (deploy.postDeploy) {
      await this._runBestEffortCommands(deploy.postDeploy, log, 'Post-deploy');
    }

    // ── Cleanup old releases ────────────────────────────────────────────
    this._cleanupReleases(releasesDir, deploy.keepReleases || 3, currentLink, log);
  }

  async _runCanary(canary, releaseDir, log) {
    const port = canary.port || await this._findAvailablePort();

    // Kill any stale process on the port
    try { execSync(`kill $(lsof -ti:${port}) 2>/dev/null || true`, { stdio: 'ignore' }); } catch {}
    await this._sleep(500);

    // Build env for canary
    const env = {
      ...process.env,
      ...(canary.env || {}),
      PORT: String(port),
    };

    // Resolve command template
    const command = (canary.command || `node \${RELEASE_DIR}/server.js`)
      .replace(/\$\{RELEASE_DIR\}/g, releaseDir)
      .replace(/\$\{PORT\}/g, String(port));

    log(`Starting canary on port ${port}...`);

    const canaryLogFile = path.join(this.config.logDir || os.tmpdir(), 'coordinator-canary.log');
    const canaryLogStream = fs.createWriteStream(canaryLogFile);
    const canaryProc = spawn('bash', ['-c', command], {
      env,
      stdio: ['ignore', 'pipe', 'pipe'],
      detached: true,
    });
    canaryProc.stdout.pipe(canaryLogStream);
    canaryProc.stderr.pipe(canaryLogStream);

    let healthy = false;
    const hc = canary.healthCheck || {};
    const retries = hc.retries || 5;
    const interval = hc.interval || 3000;
    const expectedStatus = hc.expect || 200;
    const url = (hc.url || `http://127.0.0.1:\${PORT}/`)
      .replace(/\$\{PORT\}/g, String(port));

    for (let i = 1; i <= retries; i++) {
      await this._sleep(interval);

      // Check process is alive
      try { process.kill(canaryProc.pid, 0); } catch {
        log(`Canary process died`);
        break;
      }

      try {
        const status = await this._httpGet(url);
        log(`Canary health check ${i}/${retries}: HTTP ${status}`);
        if (status === expectedStatus) {
          healthy = true;
          break;
        }
      } catch (err) {
        log(`Canary health check ${i}/${retries}: ${err.message}`);
      }
    }

    // Run client-side browser check if HTTP health check passed
    // Catches hydration crashes that pass server-side health checks (SEV-1 2026-02-21)
    if (healthy && (canary.browserCheck !== false)) {
      try {
        log('Running client-side browser check...');
        const browserOk = await this._runBrowserCheck(port, log);
        if (!browserOk) {
          log('Client-side browser check FAILED — blocking deploy');
          healthy = false;
        } else {
          log('Client-side browser check passed');
        }
      } catch (err) {
        log(`Browser check error (non-blocking): ${err.message}`);
        // Don't fail deploy on browser check infra errors (Playwright not installed, etc.)
      }
    }

    // Always kill canary (production uses PM2)
    try { process.kill(-canaryProc.pid, 'SIGTERM'); } catch {}
    try { canaryProc.kill('SIGTERM'); } catch {}
    canaryLogStream.end();

    if (!healthy) {
      log('--- Canary log (last 20 lines) ---');
      try {
        const lines = fs.readFileSync(canaryLogFile, 'utf8').split('\n').slice(-20);
        for (const line of lines) { if (line.trim()) log(line); }
      } catch {}
    }

    return healthy;
  }

  /**
   * Launches Playwright against the canary to catch client-side JS errors that
   * pass HTTP health checks (e.g., React hydration crashes, TDZ violations).
   * Returns true if the page loads without critical JS errors.
   * See postmortem: postmortems/2026-02-21-pdp-client-crash.md
   */
  async _runBrowserCheck(port, log) {
    let browser;
    try {
      // Dynamic require — Playwright is a devDependency, may not be available
      const { chromium } = require('playwright');
      browser = await chromium.launch({ headless: true });
      const page = await browser.newPage();

      const jsErrors: string[] = [];
      page.on('pageerror', (err) => jsErrors.push(err.message));

      // Load homepage first to check basic client JS
      const baseUrl = `http://localhost:${port}`;
      log(`Browser check: loading ${baseUrl}`);
      await page.goto(baseUrl, { waitUntil: 'load', timeout: 15000 });
      await page.waitForTimeout(2000);

      // Navigate to a PDP via search — this exercises the most complex client components
      log('Browser check: navigating to a PDP via search...');
      await page.goto(`${baseUrl}/search?search=jordan`, { waitUntil: 'load', timeout: 15000 });
      await page.waitForTimeout(2000);

      // Try to click the first product card
      const productCard = page.getByTestId('product-card').first();
      const cardVisible = await productCard.isVisible().catch(() => false);

      if (cardVisible) {
        await productCard.click();
        await page.waitForLoadState('load');
        await page.waitForTimeout(3000);

        // Check for error boundary text
        const errorBoundary = await page.locator('text=Something went wrong').count();
        if (errorBoundary > 0) {
          log('Browser check: "Something went wrong" error boundary detected on PDP');
          return false;
        }
      } else {
        log('Browser check: no product cards found in search — skipping PDP check');
      }

      // Filter out known benign errors
      const criticalErrors = jsErrors.filter(
        (msg) => !msg.includes('ipapi.co') && !msg.includes('ResizeObserver')
      );

      if (criticalErrors.length > 0) {
        log(`Browser check: ${criticalErrors.length} JS error(s) detected:`);
        for (const err of criticalErrors.slice(0, 5)) {
          log(`  → ${err.substring(0, 200)}`);
        }
        return false;
      }

      log('Browser check: no critical JS errors detected');
      return true;
    } catch (err) {
      // Re-throw so the caller can decide whether to block or not
      throw err;
    } finally {
      if (browser) {
        await browser.close().catch(() => {});
      }
    }
  }

  async _healthCheck(hc, log) {
    const retries = hc.retries || 3;
    const interval = hc.interval || 3000;
    const expectedStatus = hc.expect || 200;
    const url = hc.url || 'http://127.0.0.1/';

    for (let i = 1; i <= retries; i++) {
      await this._sleep(interval);
      try {
        const status = await this._httpGet(url);
        log(`Health check ${i}/${retries}: HTTP ${status}`);
        if (status === expectedStatus) return true;
      } catch (err) {
        log(`Health check ${i}/${retries}: ${err.message}`);
      }
    }
    return false;
  }

  async _enforceServiceGuard(guard, log) {
    const service = guard.service;
    if (!service) {
      throw new PipelineError('Service guard requires a service name', 'deploy-guard');
    }
    const retries = Number(guard.retries || 5);
    const intervalMs = Number(guard.intervalMs || 500);

    for (let attempt = 1; attempt <= retries; attempt++) {
      const active = this._isSystemdServiceActive(service);
      if (active) {
        log(`[service-guard] ${service} is active`);
        return;
      }

      log(`[service-guard] ${service} inactive (attempt ${attempt}/${retries})`);
      if (guard.enforceCommand) {
        log(`[service-guard] Enforcing guard via: ${guard.enforceCommand}`);
        await this._exec(guard.enforceCommand, { log }).catch((err) => {
          throw new PipelineError(`Service guard enforce command failed: ${err.message}`, 'deploy-guard');
        });
      }
      await this._sleep(intervalMs);
    }

    throw new PipelineError(`Service guard failed: ${service} is not active`, 'deploy-guard');
  }

  _isSystemdServiceActive(serviceName) {
    try {
      execSync(`sudo systemctl is-active --quiet ${serviceName}`, { stdio: 'ignore' });
      return true;
    } catch {
      return false;
    }
  }

  async _runBestEffortCommands(commands, log, label = 'Post-restart') {
    const list = Array.isArray(commands) ? commands : [commands];
    for (const command of list.filter(Boolean)) {
      try {
        log(`${label}: ${command}`);
        await this._exec(command, { log });
      } catch (err) {
        log(`${label} warning (non-fatal): ${err.message}`);
      }
    }
  }

  _httpGet(url) {
    const mod = url.startsWith('https') ? https : http;
    return new Promise((resolve, reject) => {
      const req = mod.get(url, { timeout: 5000 }, (res) => {
        res.resume();
        resolve(res.statusCode);
      });
      req.on('error', reject);
      req.on('timeout', () => { req.destroy(); reject(new Error('timeout')); });
    });
  }

  _findAvailablePort() {
    return new Promise((resolve, reject) => {
      const server = net.createServer();
      server.unref();
      server.on('error', reject);
      server.listen(0, '127.0.0.1', () => {
        const address = server.address();
        const port = typeof address === 'object' && address ? address.port : null;
        server.close(() => {
          if (port) {
            resolve(port);
          } else {
            reject(new Error('Failed to allocate canary port'));
          }
        });
      });
    });
  }

  /**
   * Copy runtime .next/static/ assets from the last N previous releases into
   * the new release so clients referencing old chunk hashes still resolve.
   * Manifest-based copying avoids carrying forward stale inherited assets.
   */
  _mergeStaticFromPreviousReleases(releasesDir, newReleaseDir, keep, log) {
    try {
      const newReleaseName = path.basename(newReleaseDir);
      const releases = fs.readdirSync(releasesDir)
        .filter(d => d.startsWith('release-') && d !== newReleaseName)
        .sort()
        .reverse()
        .slice(0, keep);

      if (releases.length === 0) {
        log('No previous releases to merge static assets from');
        return;
      }

      const targetStatic = path.join(newReleaseDir, '.next', 'static');
      if (!fs.existsSync(targetStatic)) {
        log('WARNING: new release has no .next/static/ — skipping merge');
        return;
      }

      for (const rel of releases) {
        const srcRelease = path.join(releasesDir, rel);
        const srcStatic = path.join(srcRelease, '.next', 'static');
        if (!fs.existsSync(srcStatic)) {
          log(`  Skip ${rel} (no .next/static/)`);
          continue;
        }
        try {
          const assets = this._readStaticAssetManifest(srcRelease) || this._deriveStaticAssetList(srcRelease);
          if (assets.length === 0) {
            log(`  Skip ${rel} (no static asset manifest entries)`);
            continue;
          }

          let copied = 0;
          let skipped = 0;
          for (const relPath of assets) {
            const result = this._copyStaticAsset(srcStatic, targetStatic, relPath);
            if (result === 'copied') copied++;
            else skipped++;
          }
          log(`  Merged ${copied} static assets from ${rel}${skipped ? ` (${skipped} skipped)` : ''}`);
        } catch (err) {
          log(`  Static asset merge from ${rel} skipped: ${err.message}`);
        }
      }
    } catch (err) {
      log(`WARNING: static asset merge failed (non-fatal): ${err.message}`);
    }
  }

  _prepareStaticAssetsForRelease(releaseDir, log) {
    const staticDir = path.join(releaseDir, '.next', 'static');
    if (!fs.existsSync(staticDir)) return;

    const relPaths = this._walkFiles(staticDir)
      .map((file) => path.relative(staticDir, file).split(path.sep).join('/'))
      .filter((relPath) => !this._isDiscardableStaticAsset(relPath))
      .sort();

    const manifestPath = path.join(releaseDir, STATIC_ASSET_MANIFEST);
    fs.writeFileSync(manifestPath, `${relPaths.join('\n')}\n`);
    log(`Static asset manifest: ${relPaths.length} files`);

    let pruned = 0;
    for (const file of this._walkFiles(staticDir)) {
      const relPath = path.relative(staticDir, file).split(path.sep).join('/');
      if (!this._isDiscardableStaticAsset(relPath)) continue;
      fs.rmSync(file, { force: true });
      pruned++;
    }
    if (pruned > 0) {
      log(`Pruned ${pruned} non-runtime static assets from release`);
    }
  }

  _readStaticAssetManifest(releaseDir) {
    const manifestPath = path.join(releaseDir, STATIC_ASSET_MANIFEST);
    if (!fs.existsSync(manifestPath)) return null;

    return fs.readFileSync(manifestPath, 'utf8')
      .split(/\r?\n/)
      .map((line) => this._normalizeStaticAssetPath(line))
      .filter(Boolean);
  }

  _deriveStaticAssetList(releaseDir) {
    const staticDir = path.join(releaseDir, '.next', 'static');
    const assets = new Set();

    for (const manifest of ['build-manifest.json', 'app-build-manifest.json']) {
      const manifestPath = path.join(releaseDir, '.next', manifest);
      if (!fs.existsSync(manifestPath)) continue;
      try {
        this._collectStaticAssetStrings(JSON.parse(fs.readFileSync(manifestPath, 'utf8')), assets);
      } catch {}
    }

    for (const subdir of ['css', 'media']) {
      const dir = path.join(staticDir, subdir);
      if (!fs.existsSync(dir)) continue;
      for (const file of this._walkFiles(dir)) {
        const relPath = path.relative(staticDir, file).split(path.sep).join('/');
        if (!this._isDiscardableStaticAsset(relPath)) assets.add(relPath);
      }
    }

    return Array.from(assets).sort();
  }

  _collectStaticAssetStrings(value, assets) {
    if (typeof value === 'string') {
      const relPath = this._normalizeStaticAssetPath(value);
      if (relPath && !this._isDiscardableStaticAsset(relPath)) assets.add(relPath);
      return;
    }
    if (Array.isArray(value)) {
      for (const item of value) this._collectStaticAssetStrings(item, assets);
      return;
    }
    if (value && typeof value === 'object') {
      for (const item of Object.values(value)) this._collectStaticAssetStrings(item, assets);
    }
  }

  _normalizeStaticAssetPath(value) {
    if (typeof value !== 'string') return null;
    let relPath = value.replace(/^\/+/, '');
    if (relPath.startsWith('_next/static/')) relPath = relPath.slice('_next/static/'.length);
    if (relPath.startsWith('static/')) relPath = relPath.slice('static/'.length);
    if (!relPath || relPath.startsWith('../') || path.isAbsolute(relPath)) return null;
    return relPath;
  }

  _isDiscardableStaticAsset(relPath) {
    return relPath.endsWith('.map') ||
      relPath.endsWith('.hot-update.js') ||
      relPath.endsWith('.hot-update.json');
  }

  _copyStaticAsset(srcStatic, targetStatic, relPath) {
    const normalized = this._normalizeStaticAssetPath(relPath);
    if (!normalized || this._isDiscardableStaticAsset(normalized)) return 'skipped';

    const src = path.join(srcStatic, normalized);
    const dest = path.join(targetStatic, normalized);
    if (!src.startsWith(srcStatic + path.sep) || !dest.startsWith(targetStatic + path.sep)) {
      return 'skipped';
    }
    if (!fs.existsSync(src) || fs.existsSync(dest)) return 'skipped';

    fs.mkdirSync(path.dirname(dest), { recursive: true });
    fs.copyFileSync(src, dest);
    return 'copied';
  }

  _walkFiles(dir) {
    const files = [];
    const stack = [dir];
    while (stack.length > 0) {
      const current = stack.pop();
      for (const entry of fs.readdirSync(current, { withFileTypes: true })) {
        const fullPath = path.join(current, entry.name);
        if (entry.isDirectory()) stack.push(fullPath);
        else if (entry.isFile()) files.push(fullPath);
      }
    }
    return files;
  }

  _cleanupReleases(releasesDir, keep, currentLink, log) {
    try {
      let currentTarget;
      try { currentTarget = fs.readlinkSync(currentLink); } catch { return; }

      const releases = fs.readdirSync(releasesDir)
        .filter(d => d.startsWith('release-'))
        .sort()
        .reverse();

      const toRemove = releases.slice(keep).filter(r => {
        return path.join(releasesDir, r) !== currentTarget;
      });

      for (const r of toRemove) {
        fs.rmSync(path.join(releasesDir, r), { recursive: true, force: true });
        log(`Removed old release: ${r}`);
      }

      if (toRemove.length === 0) {
        log('No old releases to clean up');
      }
    } catch {}
  }

  _sleep(ms) {
    return new Promise(r => setTimeout(r, ms));
  }
}

class PipelineError extends Error {
  constructor(message, reason) {
    super(message);
    this.reason = reason;
    this.name = 'PipelineError';
  }
}

module.exports = { Pipeline, PipelineError };
