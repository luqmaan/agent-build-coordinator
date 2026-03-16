'use strict';

const fs = require('fs');
const path = require('path');

const DEFAULTS = {
  dir: path.join(process.cwd(), '.coordinator'),
  stateFile: 'state.json',
  buildHistoryFile: 'build-history.jsonl',
  eventLogFile: 'events.jsonl',
  maxBuildHistoryFiles: 5,
  maxEventHistoryFiles: 10,
  maxBuildHistoryFileBytes: 512 * 1024,
  maxEventHistoryFileBytes: 1024 * 1024,
};

class CoordinatorStore {
  constructor(config = {}) {
    this.dir = config.dir || DEFAULTS.dir;
    this.logger = config.logger || null;
    this.stateFile = this._resolvePath(config.stateFile || DEFAULTS.stateFile);
    this.buildHistoryFile = this._resolvePath(config.buildHistoryFile || DEFAULTS.buildHistoryFile);
    this.eventLogFile = this._resolvePath(config.eventLogFile || DEFAULTS.eventLogFile);
    this.maxBuildHistoryFiles = Number(config.maxBuildHistoryFiles || DEFAULTS.maxBuildHistoryFiles);
    this.maxEventHistoryFiles = Number(config.maxEventHistoryFiles || DEFAULTS.maxEventHistoryFiles);
    this.maxBuildHistoryFileBytes = Number(config.maxBuildHistoryFileBytes || DEFAULTS.maxBuildHistoryFileBytes);
    this.maxEventHistoryFileBytes = Number(config.maxEventHistoryFileBytes || DEFAULTS.maxEventHistoryFileBytes);
  }

  loadState() {
    try {
      return JSON.parse(fs.readFileSync(this.stateFile, 'utf8'));
    } catch {
      return null;
    }
  }

  saveState(state) {
    this._ensureParentDir(this.stateFile);
    fs.writeFileSync(this.stateFile, JSON.stringify(state, null, 2) + '\n');
  }

  appendBuild(build) {
    this._appendJsonLine(this.buildHistoryFile, {
      recordedAt: Date.now(),
      ...build,
    }, {
      maxFiles: this.maxBuildHistoryFiles,
      maxBytes: this.maxBuildHistoryFileBytes,
    });
  }

  appendEvent(type, payload = {}) {
    this._appendJsonLine(this.eventLogFile, {
      ts: Date.now(),
      type,
      ...payload,
    }, {
      maxFiles: this.maxEventHistoryFiles,
      maxBytes: this.maxEventHistoryFileBytes,
    });
  }

  readRecentBuilds(limit = 10) {
    return this._readJsonLines(this.buildHistoryFile).slice(-limit).reverse();
  }

  readRecentEvents(limit = 25) {
    return this._readJsonLines(this.eventLogFile).slice(-limit).reverse();
  }

  _resolvePath(value) {
    if (path.isAbsolute(value)) return value;
    return path.join(this.dir, value);
  }

  _ensureParentDir(filePath) {
    fs.mkdirSync(path.dirname(filePath), { recursive: true });
  }

  _appendJsonLine(filePath, value, options = {}) {
    this._ensureParentDir(filePath);
    fs.appendFileSync(filePath, JSON.stringify(value) + '\n');
    this._rotateIfNeeded(filePath, options.maxBytes, options.maxFiles);
  }

  _readJsonLines(filePath) {
    const files = this._segmentFiles(filePath).reverse();
    const rows = [];
    for (const currentFile of files) {
      if (!fs.existsSync(currentFile)) continue;

      let contents = '';
      try {
        contents = fs.readFileSync(currentFile, 'utf8');
      } catch (error) {
        this._warn(`Failed to read coordinator log file ${currentFile}: ${error.message}`);
        continue;
      }

      const lines = contents.split('\n');
      for (let index = 0; index < lines.length; index++) {
        const line = lines[index].trim();
        if (!line) continue;

        try {
          rows.push(JSON.parse(line));
        } catch (error) {
          this._warn(`Skipping malformed coordinator log line in ${currentFile}:${index + 1}: ${error.message}`);
        }
      }
    }

    return rows;
  }

  _rotateIfNeeded(filePath, maxBytes, maxFiles) {
    if (!Number.isFinite(maxBytes) || maxBytes <= 0) return;
    try {
      const size = fs.statSync(filePath).size;
      if (size <= maxBytes) return;
    } catch {
      return;
    }

    const fileCount = Number.isFinite(maxFiles) && maxFiles > 0 ? maxFiles : 1;
    for (let index = fileCount - 1; index >= 1; index--) {
      const from = `${filePath}.${index}`;
      const to = `${filePath}.${index + 1}`;
      if (fs.existsSync(from)) {
        fs.renameSync(from, to);
      }
    }

    if (fs.existsSync(filePath)) {
      fs.renameSync(filePath, `${filePath}.1`);
    }

    const overflow = `${filePath}.${fileCount + 1}`;
    if (fs.existsSync(overflow)) {
      fs.rmSync(overflow, { force: true });
    }

    fs.writeFileSync(filePath, '');
  }

  _segmentFiles(filePath) {
    const dir = path.dirname(filePath);
    const base = path.basename(filePath);
    let matches = [];
    try {
      matches = fs.readdirSync(dir)
        .filter((entry) => entry === base || entry.startsWith(`${base}.`))
        .map((entry) => path.join(dir, entry));
    } catch {
      return [filePath];
    }

    return matches.sort((left, right) => {
      const leftSuffix = this._segmentSuffix(left, filePath);
      const rightSuffix = this._segmentSuffix(right, filePath);
      return leftSuffix - rightSuffix;
    });
  }

  _segmentSuffix(candidate, filePath) {
    if (candidate === filePath) return 0;
    const suffix = Number(candidate.slice(filePath.length + 1));
    return Number.isFinite(suffix) ? suffix : Number.MAX_SAFE_INTEGER;
  }

  _warn(message) {
    const logger = this.logger;
    if (!logger) return;
    if (typeof logger.warn === 'function') {
      logger.warn(message);
      return;
    }
    if (typeof logger.error === 'function') {
      logger.error(message);
    }
  }
}

module.exports = { CoordinatorStore };
