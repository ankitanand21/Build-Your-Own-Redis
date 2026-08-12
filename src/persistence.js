'use strict';
const fs = require('fs');
const path = require('path');

/**
 * Persistence — two mechanisms, mirroring real Redis:
 *
 * 1. SNAPSHOT (RDB-style): the whole dataset is serialized to a single
 *    file (dump.orjson) on a timer, on SAVE/BGSAVE, and on graceful
 *    shutdown. On startup this file is loaded first. Fast to load,
 *    but can lose the last few seconds of writes if the process dies
 *    uncleanly.
 *
 * 2. AOF (Append-Only File): every write command is appended to
 *    appendonly.aof as it happens. On startup, if the AOF file is newer
 *    than the last snapshot (or no snapshot exists), we replay it
 *    command-by-command to reconstruct state. This trades some write
 *    throughput for near-zero data loss.
 *
 * Both are plain JSON / text so the whole thing stays dependency-free
 * and easy to inspect/debug — deliberate choice for a from-scratch
 * hackathon build over a binary RDB format.
 */

class Persistence {
  constructor({ dir = path.join(__dirname, '..', 'data'), snapshotFile = 'dump.json', aofFile = 'appendonly.aof', aofEnabled = true } = {}) {
    this.dir = dir;
    this.snapshotPath = path.join(dir, snapshotFile);
    this.aofPath = path.join(dir, aofFile);
    this.aofEnabled = aofEnabled;
    this._aofStream = null;
    if (!fs.existsSync(this.dir)) fs.mkdirSync(this.dir, { recursive: true });
  }

  // ---- snapshot ----
  saveSnapshot(store) {
    const payload = {
      savedAt: Date.now(),
      keys: store.toSnapshot(),
    };
    const tmp = this.snapshotPath + '.tmp';
    fs.writeFileSync(tmp, JSON.stringify(payload));
    fs.renameSync(tmp, this.snapshotPath); // atomic-ish replace
    return payload.keys.length;
  }

  hasSnapshot() {
    return fs.existsSync(this.snapshotPath);
  }

  loadSnapshot(store) {
    if (!this.hasSnapshot()) return 0;
    const raw = fs.readFileSync(this.snapshotPath, 'utf8');
    if (!raw.trim()) return 0;
    const payload = JSON.parse(raw);
    store.loadSnapshot(payload.keys || []);
    return payload.keys ? payload.keys.length : 0;
  }

  // ---- AOF ----
  openAof() {
    if (!this.aofEnabled) return;
    this._aofStream = fs.createWriteStream(this.aofPath, { flags: 'a' });
  }

  appendCommand(args) {
    if (!this.aofEnabled || !this._aofStream) return;
    // Store each command as a JSON array line -> simple, safe against
    // embedded spaces/newlines in values.
    this._aofStream.write(JSON.stringify(args) + '\n');
  }

  hasAof() {
    return fs.existsSync(this.aofPath) && fs.statSync(this.aofPath).size > 0;
  }

  loadAof() {
    if (!this.hasAof()) return [];
    const raw = fs.readFileSync(this.aofPath, 'utf8');
    return raw
      .split('\n')
      .filter((l) => l.trim())
      .map((l) => JSON.parse(l));
  }

  truncateAof() {
    if (fs.existsSync(this.aofPath)) fs.writeFileSync(this.aofPath, '');
  }

  closeAof() {
    if (this._aofStream) {
      this._aofStream.end();
      this._aofStream = null;
    }
  }
}

module.exports = { Persistence };
