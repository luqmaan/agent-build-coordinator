'use strict';

// =============================================================================
// Build Timing Tracker
// =============================================================================
// Persists historical build step durations and provides ETA estimates.
// Uses trimmed mean of recent builds for stable predictions.
// =============================================================================

const fs = require('fs');
const path = require('path');

const HISTORY_FILE = path.join(__dirname, 'build-timing-history.json');
const MAX_BUILDS = 30;
const MIN_SAMPLES = 3;
const TRIM_THRESHOLD = 5; // drop min+max when >= this many samples

interface StepTiming {
  [stepName: string]: number; // seconds
}

interface BuildRecord {
  buildId: string;
  commit: string | null;
  startedAt: number;
  duration: number;
  steps: StepTiming;
}

interface TimingData {
  _version: number;
  builds: BuildRecord[];
}

class TimingTracker {
  private data: TimingData;
  private historyFile: string;

  constructor(historyFile?: string) {
    this.historyFile = historyFile || HISTORY_FILE;
    this.data = this._load();
  }

  /**
   * Record a successful build's timing data.
   * Only successful builds are recorded — failed/cancelled have incomplete step data.
   */
  recordBuild(buildId: string, commit: string | null, startedAt: number, duration: number, stepTimings: StepTiming) {
    this.data.builds.push({ buildId, commit, startedAt, duration, steps: stepTimings });

    // Retain only the most recent builds
    if (this.data.builds.length > MAX_BUILDS) {
      this.data.builds = this.data.builds.slice(-MAX_BUILDS);
    }

    this._save();
  }

  /**
   * Get estimated durations for each step and total build time.
   * Returns null if insufficient data (< MIN_SAMPLES builds).
   */
  getEstimates(): { steps: StepTiming; total: number } | null {
    if (this.data.builds.length < MIN_SAMPLES) return null;

    // Use last 10 builds for estimates
    const recent = this.data.builds.slice(-10);

    // Collect all step names across recent builds
    const stepNames = new Set<string>();
    for (const build of recent) {
      for (const name of Object.keys(build.steps)) {
        stepNames.add(name);
      }
    }

    const steps: StepTiming = {};
    for (const name of stepNames) {
      const samples = recent
        .map(b => b.steps[name])
        .filter((v): v is number => v != null && v > 0);

      if (samples.length < MIN_SAMPLES) continue;

      steps[name] = this._trimmedMean(samples);
    }

    // Total estimate from trimmed mean of total durations
    const totalSamples = recent.map(b => b.duration).filter(d => d > 0);
    const total = totalSamples.length >= MIN_SAMPLES
      ? this._trimmedMean(totalSamples)
      : Object.values(steps).reduce((sum, v) => sum + v, 0);

    return { steps, total };
  }

  /**
   * Trimmed mean: drop min+max if >= TRIM_THRESHOLD samples, then average.
   */
  private _trimmedMean(values: number[]): number {
    const sorted = [...values].sort((a, b) => a - b);

    if (sorted.length >= TRIM_THRESHOLD) {
      // Drop lowest and highest
      sorted.shift();
      sorted.pop();
    }

    const sum = sorted.reduce((a, b) => a + b, 0);
    return Math.round(sum / sorted.length);
  }

  private _load(): TimingData {
    try {
      const raw = fs.readFileSync(this.historyFile, 'utf8');
      const data = JSON.parse(raw);
      if (data._version === 1 && Array.isArray(data.builds)) {
        return data;
      }
    } catch {}
    return { _version: 1, builds: [] };
  }

  private _save() {
    try {
      fs.mkdirSync(path.dirname(this.historyFile), { recursive: true });
      fs.writeFileSync(this.historyFile, JSON.stringify(this.data, null, 2) + '\n');
    } catch {}
  }
}

module.exports = { TimingTracker };
