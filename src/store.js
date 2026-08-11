'use strict';
/**
 * The storage engine.
 *
 * Every key maps to a Record:
 *   { type: 'string'|'list'|'hash'|'set'|'zset', value: <native JS structure>, expireAt: <ms epoch|null> }
 *
 * Data structure choices (explained further in README):
 *   string -> JS string                (O(1) get/set)
 *   list   -> JS Array                 (push/pop O(1) at ends, range O(n))
 *   hash   -> JS Map<string,string>    (O(1) field access)
 *   set    -> JS Set<string>           (O(1) membership)
 *   zset   -> Map<member,score> + a lazily-sorted cache for range queries
 *             (O(1) score lookup/update, O(n log n) only when a sorted
 *             view is actually requested and the set has changed since)
 */

class SortedSet {
  constructor() {
    this.scores = new Map(); // member -> score
    this._sortedCache = null; // Array<[member, score]> sorted by score, then member
  }

  add(member, score) {
    const isNew = !this.scores.has(member);
    this.scores.set(member, score);
    this._sortedCache = null;
    return isNew;
  }

  rem(member) {
    const existed = this.scores.delete(member);
    if (existed) this._sortedCache = null;
    return existed;
  }

  score(member) {
    return this.scores.has(member) ? this.scores.get(member) : null;
  }

  card() {
    return this.scores.size;
  }

  incrBy(member, delta) {
    const cur = this.scores.has(member) ? this.scores.get(member) : 0;
    const next = cur + delta;
    this.scores.set(member, next);
    this._sortedCache = null;
    return next;
  }

  _sorted() {
    if (!this._sortedCache) {
      this._sortedCache = [...this.scores.entries()].sort((a, b) => {
        if (a[1] !== b[1]) return a[1] - b[1];
        return a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0;
      });
    }
    return this._sortedCache;
  }

  range(start, stop, reverse = false) {
    const sorted = reverse ? [...this._sorted()].reverse() : this._sorted();
    const n = sorted.length;
    let s = start < 0 ? Math.max(n + start, 0) : start;
    let e = stop < 0 ? n + stop : stop;
    if (e >= n) e = n - 1;
    if (s > e || n === 0) return [];
    return sorted.slice(s, e + 1);
  }

  rank(member, reverse = false) {
    const sorted = reverse ? [...this._sorted()].reverse() : this._sorted();
    const idx = sorted.findIndex(([m]) => m === member);
    return idx === -1 ? null : idx;
  }

  toJSON() {
    return [...this.scores.entries()];
  }

  static fromJSON(entries) {
    const z = new SortedSet();
    for (const [m, s] of entries) z.scores.set(m, s);
    return z;
  }
}

class Store {
  constructor() {
    this.data = new Map(); // key -> Record
  }

  // ---- expiry helpers ----
  _isExpired(record) {
    return record.expireAt !== null && record.expireAt !== undefined && record.expireAt <= Date.now();
  }

  _purgeIfExpired(key) {
    const rec = this.data.get(key);
    if (rec && this._isExpired(rec)) {
      this.data.delete(key);
      return true;
    }
    return false;
  }

  // Actively sweep expired keys (called periodically by the server so
  // memory isn't held by dead keys even if nobody reads them).
  sweepExpired() {
    let removed = 0;
    const now = Date.now();
    for (const [key, rec] of this.data) {
      if (rec.expireAt !== null && rec.expireAt !== undefined && rec.expireAt <= now) {
        this.data.delete(key);
        removed++;
      }
    }
    return removed;
  }

  has(key) {
    this._purgeIfExpired(key);
    return this.data.has(key);
  }

  get(key) {
    this._purgeIfExpired(key);
    return this.data.get(key);
  }

  set(key, record) {
    this.data.set(key, record);
  }

  del(key) {
    this._purgeIfExpired(key);
    return this.data.delete(key);
  }

  type(key) {
    const rec = this.get(key);
    return rec ? rec.type : null;
  }

  keys(pattern) {
    const now = Date.now();
    const alive = [];
    for (const [k, rec] of this.data) {
      if (rec.expireAt !== null && rec.expireAt !== undefined && rec.expireAt <= now) continue;
      alive.push(k);
    }
    if (!pattern || pattern === '*') return alive;
    const re = globToRegExp(pattern);
    return alive.filter((k) => re.test(k));
  }

  flushAll() {
    this.data.clear();
  }

  size() {
    return this.keys('*').length;
  }

  // ---- expiry commands ----
  expire(key, seconds) {
    if (!this.has(key)) return 0;
    const rec = this.data.get(key);
    rec.expireAt = Date.now() + seconds * 1000;
    return 1;
  }

  pexpire(key, ms) {
    if (!this.has(key)) return 0;
    const rec = this.data.get(key);
    rec.expireAt = Date.now() + ms;
    return 1;
  }

  ttl(key) {
    if (!this.has(key)) return -2;
    const rec = this.data.get(key);
    if (rec.expireAt === null || rec.expireAt === undefined) return -1;
    return Math.max(0, Math.ceil((rec.expireAt - Date.now()) / 1000));
  }

  persist(key) {
    if (!this.has(key)) return 0;
    const rec = this.data.get(key);
    if (rec.expireAt === null || rec.expireAt === undefined) return 0;
    rec.expireAt = null;
    return 1;
  }

  // ---- snapshot (de)serialization ----
  toSnapshot() {
    const out = [];
    for (const [key, rec] of this.data) {
      if (this._isExpired(rec)) continue;
      let value;
      switch (rec.type) {
        case 'string': value = rec.value; break;
        case 'list': value = rec.value; break;
        case 'hash': value = [...rec.value.entries()]; break;
        case 'set': value = [...rec.value.values()]; break;
        case 'zset': value = rec.value.toJSON(); break;
        default: value = rec.value;
      }
      out.push({ key, type: rec.type, value, expireAt: rec.expireAt ?? null });
    }
    return out;
  }

  loadSnapshot(entries) {
    this.data.clear();
    const now = Date.now();
    for (const e of entries) {
      if (e.expireAt !== null && e.expireAt <= now) continue; // don't resurrect expired keys
      let value;
      switch (e.type) {
        case 'string': value = e.value; break;
        case 'list': value = e.value; break;
        case 'hash': value = new Map(e.value); break;
        case 'set': value = new Set(e.value); break;
        case 'zset': value = SortedSet.fromJSON(e.value); break;
        default: value = e.value;
      }
      this.data.set(e.key, { type: e.type, value, expireAt: e.expireAt });
    }
  }
}

function globToRegExp(pattern) {
  // Supports Redis-style KEYS glob: * ? [abc]
  let re = '^';
  for (const ch of pattern) {
    if (ch === '*') re += '.*';
    else if (ch === '?') re += '.';
    else if ('.+^$(){}|\\'.includes(ch)) re += '\\' + ch;
    else re += ch;
  }
  re += '$';
  return new RegExp(re);
}

module.exports = { Store, SortedSet };
