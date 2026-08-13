'use strict';
const { Reply } = require('./resp');
const { SortedSet } = require('./store');

// Commands that mutate the dataset — these get appended to the AOF and
// count as "dirty" for snapshot bookkeeping.
const WRITE_COMMANDS = new Set([
  'SET', 'SETEX', 'PSETEX', 'SETNX', 'GETSET', 'APPEND', 'INCR', 'DECR', 'INCRBY', 'DECRBY', 'MSET',
  'DEL', 'EXPIRE', 'PEXPIRE', 'PERSIST', 'FLUSHALL', 'RENAME',
  'LPUSH', 'RPUSH', 'LPOP', 'RPOP', 'LSET', 'LREM', 'LTRIM',
  'HSET', 'HMSET', 'HDEL', 'HINCRBY',
  'SADD', 'SREM', 'SPOP',
  'ZADD', 'ZREM', 'ZINCRBY',
]);

function typeError() {
  return Reply.error('WRONGTYPE Operation against a key holding the wrong kind of value');
}
function argError(cmd) {
  return Reply.error(`ERR wrong number of arguments for '${cmd.toLowerCase()}' command`);
}
function notIntError() {
  return Reply.error('ERR value is not an integer or out of range');
}
function notFloatError() {
  return Reply.error('ERR value is not a valid float');
}

/**
 * Fetch a record and verify its type, transparently handling expiry.
 * Returns { rec, err } — if the key is absent, rec is undefined and err is null.
 */
function checkType(store, key, expectedType) {
  const rec = store.get(key);
  if (!rec) return { rec: undefined, err: null };
  if (rec.type !== expectedType) return { rec, err: typeError() };
  return { rec, err: null };
}

function makeHandlers(store, server) {
  const H = {};

  // ---------- Connection / server ----------
  H.PING = (args) => (args.length > 1 ? Reply.bulk(args[1]) : Reply.simple('PONG'));
  H.ECHO = (args) => (args.length === 2 ? Reply.bulk(args[1]) : argError('ECHO'));
  H.SELECT = () => Reply.ok(); // single logical DB — accepted for client compatibility
  H.AUTH = (args, ctx) => {
    if (!server.password) return Reply.error('ERR Client sent AUTH, but no password is set');
    if (args.length !== 2) return argError('AUTH');
    if (args[1] !== server.password) return Reply.error('WRONGPASS invalid password');
    ctx.authenticated = true;
    return Reply.ok();
  };
  H.INFO = () => {
    const info = [
      '# Server',
      'redis_clone_version:1.0.0',
      `uptime_in_seconds:${Math.floor(process.uptime())}`,
      `connected_clients:${server.connectionCount}`,
      `total_commands_processed:${server.commandsProcessed}`,
      '# Keyspace',
      `db0:keys=${store.size()}`,
    ].join('\r\n');
    return Reply.bulk(info);
  };
  H.DBSIZE = () => Reply.integer(store.size());
  H.SAVE = () => {
    const n = server.persistence.saveSnapshot(store);
    return Reply.simple(`OK (${n} keys saved)`);
  };
  H.BGSAVE = () => {
    setImmediate(() => server.persistence.saveSnapshot(store));
    return Reply.simple('Background saving started');
  };
  H.FLUSHALL = () => { store.flushAll(); return Reply.ok(); };
  H.COMMAND = () => Reply.array([]);

  // ---------- Generic key commands ----------
  H.DEL = (args) => {
    if (args.length < 2) return argError('DEL');
    let count = 0;
    for (let i = 1; i < args.length; i++) if (store.del(args[i])) count++;
    return Reply.integer(count);
  };
  H.EXISTS = (args) => {
    if (args.length < 2) return argError('EXISTS');
    let count = 0;
    for (let i = 1; i < args.length; i++) if (store.has(args[i])) count++;
    return Reply.integer(count);
  };
  H.KEYS = (args) => Reply.array(store.keys(args[1] || '*').map((k) => Reply.bulk(k)));
  H.TYPE = (args) => Reply.simple(store.type(args[1]) || 'none');
  H.RENAME = (args) => {
    if (args.length !== 3) return argError('RENAME');
    const rec = store.get(args[1]);
    if (!rec) return Reply.error('ERR no such key');
    store.set(args[2], rec);
    store.del(args[1]);
    return Reply.ok();
  };

  // ---------- Expiry ----------
  H.EXPIRE = (args) => {
    if (args.length !== 3) return argError('EXPIRE');
    const secs = Number(args[2]);
    if (!Number.isFinite(secs)) return notIntError();
    return Reply.integer(store.expire(args[1], secs));
  };
  H.PEXPIRE = (args) => {
    if (args.length !== 3) return argError('PEXPIRE');
    const ms = Number(args[2]);
    if (!Number.isFinite(ms)) return notIntError();
    return Reply.integer(store.pexpire(args[1], ms));
  };
  H.TTL = (args) => Reply.integer(store.ttl(args[1]));
  H.PERSIST = (args) => Reply.integer(store.persist(args[1]));

  // ---------- Strings ----------
  H.SET = (args) => {
    if (args.length < 3) return argError('SET');
    const [, key, value, ...opts] = args;
    let ex = null, px = null, nx = false, xx = false;
    for (let i = 0; i < opts.length; i++) {
      const o = opts[i].toUpperCase();
      if (o === 'EX') { ex = Number(opts[++i]); }
      else if (o === 'PX') { px = Number(opts[++i]); }
      else if (o === 'NX') nx = true;
      else if (o === 'XX') xx = true;
    }
    const exists = store.has(key);
    if (nx && exists) return Reply.nil();
    if (xx && !exists) return Reply.nil();
    let expireAt = null;
    if (ex !== null) expireAt = Date.now() + ex * 1000;
    if (px !== null) expireAt = Date.now() + px;
    store.set(key, { type: 'string', value: String(value), expireAt });
    return Reply.ok();
  };
  H.SETNX = (args) => {
    if (args.length !== 3) return argError('SETNX');
    if (store.has(args[1])) return Reply.integer(0);
    store.set(args[1], { type: 'string', value: String(args[2]), expireAt: null });
    return Reply.integer(1);
  };
  H.SETEX = (args) => {
    if (args.length !== 4) return argError('SETEX');
    store.set(args[1], { type: 'string', value: String(args[3]), expireAt: Date.now() + Number(args[2]) * 1000 });
    return Reply.ok();
  };
  H.GET = (args) => {
    if (args.length !== 2) return argError('GET');
    const { rec, err } = checkType(store, args[1], 'string');
    if (err) return err;
    return rec ? Reply.bulk(rec.value) : Reply.nil();
  };
  H.GETSET = (args) => {
    const { rec, err } = checkType(store, args[1], 'string');
    if (err) return err;
    const old = rec ? rec.value : null;
    store.set(args[1], { type: 'string', value: String(args[2]), expireAt: null });
    return old === null ? Reply.nil() : Reply.bulk(old);
  };
  H.APPEND = (args) => {
    const { rec, err } = checkType(store, args[1], 'string');
    if (err) return err;
    const next = (rec ? rec.value : '') + args[2];
    store.set(args[1], { type: 'string', value: next, expireAt: rec ? rec.expireAt : null });
    return Reply.integer(next.length);
  };
  H.STRLEN = (args) => {
    const { rec, err } = checkType(store, args[1], 'string');
    if (err) return err;
    return Reply.integer(rec ? rec.value.length : 0);
  };
  H.MSET = (args) => {
    if (args.length < 3 || args.length % 2 !== 1) return argError('MSET');
    for (let i = 1; i < args.length; i += 2) {
      store.set(args[i], { type: 'string', value: String(args[i + 1]), expireAt: null });
    }
    return Reply.ok();
  };
  H.MGET = (args) => Reply.array(args.slice(1).map((k) => {
    const rec = store.get(k);
    return (rec && rec.type === 'string') ? Reply.bulk(rec.value) : Reply.nil();
  }));
  function incrByHelper(key, delta) {
    const { rec, err } = checkType(store, key, 'string');
    if (err) return err;
    const cur = rec ? Number(rec.value) : 0;
    if (!Number.isFinite(cur) || (rec && !/^-?\d+$/.test(rec.value))) return notIntError();
    const next = cur + delta;
    store.set(key, { type: 'string', value: String(next), expireAt: rec ? rec.expireAt : null });
    return Reply.integer(next);
  }
  H.INCR = (args) => incrByHelper(args[1], 1);
  H.DECR = (args) => incrByHelper(args[1], -1);
  H.INCRBY = (args) => {
    const d = Number(args[2]);
    if (!Number.isInteger(d)) return notIntError();
    return incrByHelper(args[1], d);
  };
  H.DECRBY = (args) => {
    const d = Number(args[2]);
    if (!Number.isInteger(d)) return notIntError();
    return incrByHelper(args[1], -d);
  };

  // ---------- Lists ----------
  function getListForWrite(key) {
    const { rec, err } = checkType(store, key, 'list');
    if (err) return { err };
    if (!rec) {
      const nrec = { type: 'list', value: [], expireAt: null };
      store.set(key, nrec);
      return { rec: nrec };
    }
    return { rec };
  }
  H.LPUSH = (args) => {
    if (args.length < 3) return argError('LPUSH');
    const { rec, err } = getListForWrite(args[1]);
    if (err) return err;
    for (let i = 2; i < args.length; i++) rec.value.unshift(args[i]);
    return Reply.integer(rec.value.length);
  };
  H.RPUSH = (args) => {
    if (args.length < 3) return argError('RPUSH');
    const { rec, err } = getListForWrite(args[1]);
    if (err) return err;
    for (let i = 2; i < args.length; i++) rec.value.push(args[i]);
    return Reply.integer(rec.value.length);
  };
  H.LPOP = (args) => {
    const { rec, err } = checkType(store, args[1], 'list');
    if (err) return err;
    if (!rec || rec.value.length === 0) return Reply.nil();
    const count = args[2] !== undefined ? Number(args[2]) : null;
    if (count === null) return Reply.bulk(rec.value.shift());
    const out = rec.value.splice(0, count);
    return Reply.array(out.map((v) => Reply.bulk(v)));
  };
  H.RPOP = (args) => {
    const { rec, err } = checkType(store, args[1], 'list');
    if (err) return err;
    if (!rec || rec.value.length === 0) return Reply.nil();
    const count = args[2] !== undefined ? Number(args[2]) : null;
    if (count === null) return Reply.bulk(rec.value.pop());
    const out = rec.value.splice(Math.max(0, rec.value.length - count)).reverse();
    return Reply.array(out.map((v) => Reply.bulk(v)));
  };
  H.LLEN = (args) => {
    const { rec, err } = checkType(store, args[1], 'list');
    if (err) return err;
    return Reply.integer(rec ? rec.value.length : 0);
  };
  H.LRANGE = (args) => {
    if (args.length !== 4) return argError('LRANGE');
    const { rec, err } = checkType(store, args[1], 'list');
    if (err) return err;
    if (!rec) return Reply.array([]);
    const n = rec.value.length;
    let start = Number(args[2]); let stop = Number(args[3]);
    if (start < 0) start = Math.max(n + start, 0);
    if (stop < 0) stop = n + stop;
    if (stop >= n) stop = n - 1;
    if (start > stop || n === 0) return Reply.array([]);
    return Reply.array(rec.value.slice(start, stop + 1).map((v) => Reply.bulk(v)));
  };
  H.LINDEX = (args) => {
    const { rec, err } = checkType(store, args[1], 'list');
    if (err) return err;
    if (!rec) return Reply.nil();
    let idx = Number(args[2]);
    if (idx < 0) idx = rec.value.length + idx;
    return (idx >= 0 && idx < rec.value.length) ? Reply.bulk(rec.value[idx]) : Reply.nil();
  };
  H.LSET = (args) => {
    const { rec, err } = checkType(store, args[1], 'list');
    if (err) return err;
    if (!rec) return Reply.error('ERR no such key');
    let idx = Number(args[2]);
    if (idx < 0) idx = rec.value.length + idx;
    if (idx < 0 || idx >= rec.value.length) return Reply.error('ERR index out of range');
    rec.value[idx] = args[3];
    return Reply.ok();
  };
  H.LREM = (args) => {
    const { rec, err } = checkType(store, args[1], 'list');
    if (err) return err;
    if (!rec) return Reply.integer(0);
    const count = Number(args[2]);
    const val = args[3];
    let removed = 0;
    if (count >= 0) {
      const limit = count === 0 ? Infinity : count;
      rec.value = rec.value.filter((v) => {
        if (removed < limit && v === val) { removed++; return false; }
        return true;
      });
    } else {
      const limit = -count;
      for (let i = rec.value.length - 1; i >= 0 && removed < limit; i--) {
        if (rec.value[i] === val) { rec.value.splice(i, 1); removed++; }
      }
    }
    return Reply.integer(removed);
  };
  H.LTRIM = (args) => {
    const { rec, err } = checkType(store, args[1], 'list');
    if (err) return err;
    if (!rec) return Reply.ok();
    const n = rec.value.length;
    let start = Number(args[2]); let stop = Number(args[3]);
    if (start < 0) start = Math.max(n + start, 0);
    if (stop < 0) stop = n + stop;
    if (stop >= n) stop = n - 1;
    rec.value = (start > stop) ? [] : rec.value.slice(start, stop + 1);
    return Reply.ok();
  };

  // ---------- Hashes ----------
  function getHashForWrite(key) {
    const { rec, err } = checkType(store, key, 'hash');
    if (err) return { err };
    if (!rec) {
      const nrec = { type: 'hash', value: new Map(), expireAt: null };
      store.set(key, nrec);
      return { rec: nrec };
    }
    return { rec };
  }
  H.HSET = (args) => {
    if (args.length < 4 || args.length % 2 !== 0) return argError('HSET');
    const { rec, err } = getHashForWrite(args[1]);
    if (err) return err;
    let added = 0;
    for (let i = 2; i < args.length; i += 2) {
      if (!rec.value.has(args[i])) added++;
      rec.value.set(args[i], String(args[i + 1]));
    }
    return Reply.integer(added);
  };
  H.HMSET = (args) => {
    const r = H.HSET(args);
    return r.type === 'error' ? r : Reply.ok();
  };
  H.HGET = (args) => {
    const { rec, err } = checkType(store, args[1], 'hash');
    if (err) return err;
    if (!rec || !rec.value.has(args[2])) return Reply.nil();
    return Reply.bulk(rec.value.get(args[2]));
  };
  H.HMGET = (args) => {
    const { rec, err } = checkType(store, args[1], 'hash');
    if (err) return err;
    return Reply.array(args.slice(2).map((f) => (rec && rec.value.has(f)) ? Reply.bulk(rec.value.get(f)) : Reply.nil()));
  };
  H.HDEL = (args) => {
    const { rec, err } = checkType(store, args[1], 'hash');
    if (err) return err;
    if (!rec) return Reply.integer(0);
    let count = 0;
    for (let i = 2; i < args.length; i++) if (rec.value.delete(args[i])) count++;
    return Reply.integer(count);
  };
  H.HEXISTS = (args) => {
    const { rec, err } = checkType(store, args[1], 'hash');
    if (err) return err;
    return Reply.integer(rec && rec.value.has(args[2]) ? 1 : 0);
  };
  H.HGETALL = (args) => {
    const { rec, err } = checkType(store, args[1], 'hash');
    if (err) return err;
    if (!rec) return Reply.array([]);
    const out = [];
    for (const [k, v] of rec.value) { out.push(Reply.bulk(k)); out.push(Reply.bulk(v)); }
    return Reply.array(out);
  };
  H.HKEYS = (args) => {
    const { rec, err } = checkType(store, args[1], 'hash');
    if (err) return err;
    return Reply.array(rec ? [...rec.value.keys()].map((k) => Reply.bulk(k)) : []);
  };
  H.HVALS = (args) => {
    const { rec, err } = checkType(store, args[1], 'hash');
    if (err) return err;
    return Reply.array(rec ? [...rec.value.values()].map((v) => Reply.bulk(v)) : []);
  };
  H.HLEN = (args) => {
    const { rec, err } = checkType(store, args[1], 'hash');
    if (err) return err;
    return Reply.integer(rec ? rec.value.size : 0);
  };
  H.HINCRBY = (args) => {
    const { rec, err } = getHashForWrite(args[1]);
    if (err) return err;
    const delta = Number(args[3]);
    if (!Number.isInteger(delta)) return notIntError();
    const cur = rec.value.has(args[2]) ? Number(rec.value.get(args[2])) : 0;
    const next = cur + delta;
    rec.value.set(args[2], String(next));
    return Reply.integer(next);
  };

  // ---------- Sets ----------
  function getSetForWrite(key) {
    const { rec, err } = checkType(store, key, 'set');
    if (err) return { err };
    if (!rec) {
      const nrec = { type: 'set', value: new Set(), expireAt: null };
      store.set(key, nrec);
      return { rec: nrec };
    }
    return { rec };
  }
  H.SADD = (args) => {
    if (args.length < 3) return argError('SADD');
    const { rec, err } = getSetForWrite(args[1]);
    if (err) return err;
    let added = 0;
    for (let i = 2; i < args.length; i++) if (!rec.value.has(args[i])) { rec.value.add(args[i]); added++; }
    return Reply.integer(added);
  };
  H.SREM = (args) => {
    const { rec, err } = checkType(store, args[1], 'set');
    if (err) return err;
    if (!rec) return Reply.integer(0);
    let count = 0;
    for (let i = 2; i < args.length; i++) if (rec.value.delete(args[i])) count++;
    return Reply.integer(count);
  };
  H.SISMEMBER = (args) => {
    const { rec, err } = checkType(store, args[1], 'set');
    if (err) return err;
    return Reply.integer(rec && rec.value.has(args[2]) ? 1 : 0);
  };
  H.SMEMBERS = (args) => {
    const { rec, err } = checkType(store, args[1], 'set');
    if (err) return err;
    return Reply.array(rec ? [...rec.value].map((v) => Reply.bulk(v)) : []);
  };
  H.SCARD = (args) => {
    const { rec, err } = checkType(store, args[1], 'set');
    if (err) return err;
    return Reply.integer(rec ? rec.value.size : 0);
  };
  H.SPOP = (args) => {
    const { rec, err } = checkType(store, args[1], 'set');
    if (err) return err;
    if (!rec || rec.value.size === 0) return Reply.nil();
    const arr = [...rec.value];
    const pick = arr[Math.floor(Math.random() * arr.length)];
    rec.value.delete(pick);
    return Reply.bulk(pick);
  };
  function setOp(args, op) {
    const sets = args.slice(1).map((k) => {
      const rec = store.get(k);
      return rec && rec.type === 'set' ? rec.value : new Set();
    });
    if (sets.length === 0) return new Set();
    let result = new Set(sets[0]);
    for (let i = 1; i < sets.length; i++) {
      if (op === 'union') for (const v of sets[i]) result.add(v);
      else if (op === 'inter') result = new Set([...result].filter((v) => sets[i].has(v)));
      else if (op === 'diff') for (const v of sets[i]) result.delete(v);
    }
    return result;
  }
  H.SUNION = (args) => Reply.array([...setOp(args, 'union')].map((v) => Reply.bulk(v)));
  H.SINTER = (args) => Reply.array([...setOp(args, 'inter')].map((v) => Reply.bulk(v)));
  H.SDIFF = (args) => Reply.array([...setOp(args, 'diff')].map((v) => Reply.bulk(v)));

  // ---------- Sorted sets ----------
  function getZSetForWrite(key) {
    const { rec, err } = checkType(store, key, 'zset');
    if (err) return { err };
    if (!rec) {
      const nrec = { type: 'zset', value: new SortedSet(), expireAt: null };
      store.set(key, nrec);
      return { rec: nrec };
    }
    return { rec };
  }
  H.ZADD = (args) => {
    if (args.length < 4 || args.length % 2 !== 0) return argError('ZADD');
    const { rec, err } = getZSetForWrite(args[1]);
    if (err) return err;
    let added = 0;
    for (let i = 2; i < args.length; i += 2) {
      const score = Number(args[i]);
      if (!Number.isFinite(score)) return notFloatError();
      if (rec.value.add(args[i + 1], score)) added++;
    }
    return Reply.integer(added);
  };
  H.ZREM = (args) => {
    const { rec, err } = checkType(store, args[1], 'zset');
    if (err) return err;
    if (!rec) return Reply.integer(0);
    let count = 0;
    for (let i = 2; i < args.length; i++) if (rec.value.rem(args[i])) count++;
    return Reply.integer(count);
  };
  H.ZSCORE = (args) => {
    const { rec, err } = checkType(store, args[1], 'zset');
    if (err) return err;
    if (!rec) return Reply.nil();
    const s = rec.value.score(args[2]);
    return s === null ? Reply.nil() : Reply.bulk(String(s));
  };
  H.ZCARD = (args) => {
    const { rec, err } = checkType(store, args[1], 'zset');
    if (err) return err;
    return Reply.integer(rec ? rec.value.card() : 0);
  };
  H.ZINCRBY = (args) => {
    const { rec, err } = getZSetForWrite(args[1]);
    if (err) return err;
    const delta = Number(args[2]);
    if (!Number.isFinite(delta)) return notFloatError();
    const next = rec.value.incrBy(args[3], delta);
    return Reply.bulk(String(next));
  };
  H.ZRANK = (args) => {
    const { rec, err } = checkType(store, args[1], 'zset');
    if (err) return err;
    if (!rec) return Reply.nil();
    const r = rec.value.rank(args[2]);
    return r === null ? Reply.nil() : Reply.integer(r);
  };
  function zrangeHelper(args, reverse) {
    if (args.length < 4) return argError('ZRANGE');
    const { rec, err } = checkType(store, args[1], 'zset');
    if (err) return err;
    if (!rec) return Reply.array([]);
    const withScores = args[4] && args[4].toUpperCase() === 'WITHSCORES';
    const entries = rec.value.range(Number(args[2]), Number(args[3]), reverse);
    const out = [];
    for (const [m, s] of entries) {
      out.push(Reply.bulk(m));
      if (withScores) out.push(Reply.bulk(String(s)));
    }
    return Reply.array(out);
  }
  H.ZRANGE = (args) => zrangeHelper(args, false);
  H.ZREVRANGE = (args) => zrangeHelper(args, true);

  return H;
}

module.exports = { makeHandlers, WRITE_COMMANDS, argError, typeError };
