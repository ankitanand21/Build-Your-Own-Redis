'use strict';
/**
 * Lightweight test suite — no test framework dependency.
 * Spawns the real server as a child process on a throwaway port,
 * drives it purely over TCP/RESP (i.e. black-box, like a real client
 * would), and asserts on the responses. Run with: npm test
 */
const { spawn } = require('child_process');
const net = require('net');
const path = require('path');
const fs = require('fs');
const assert = require('assert');

const PORT = 6391;
const DATA_DIR = path.join(__dirname, 'tmp-data');
if (fs.existsSync(DATA_DIR)) fs.rmSync(DATA_DIR, { recursive: true, force: true });
fs.mkdirSync(DATA_DIR);

let passed = 0, failed = 0;

function encodeCommand(args) {
  let out = `*${args.length}\r\n`;
  for (const a of args) {
    const buf = Buffer.from(String(a), 'utf8');
    out += `$${buf.length}\r\n${buf.toString('utf8')}\r\n`;
  }
  return out;
}

function decodeOne(buf) {
  if (buf.length === 0) return null;
  const type = String.fromCharCode(buf[0]);
  const lineEnd = buf.indexOf('\r\n');
  if (lineEnd === -1) return null;
  const line = buf.slice(1, lineEnd).toString('utf8');
  if (type === '+') return { value: line, length: lineEnd + 2 };
  if (type === '-') return { value: { error: line }, length: lineEnd + 2 };
  if (type === ':') return { value: Number(line), length: lineEnd + 2 };
  if (type === '$') {
    const len = parseInt(line, 10);
    if (len === -1) return { value: null, length: lineEnd + 2 };
    const dataStart = lineEnd + 2, dataEnd = dataStart + len;
    if (buf.length < dataEnd + 2) return null;
    return { value: buf.slice(dataStart, dataEnd).toString('utf8'), length: dataEnd + 2 };
  }
  if (type === '*') {
    const count = parseInt(line, 10);
    if (count === -1) return { value: null, length: lineEnd + 2 };
    let pos = lineEnd + 2; const items = [];
    for (let i = 0; i < count; i++) {
      const sub = decodeOne(buf.slice(pos));
      if (sub === null) return null;
      items.push(sub.value); pos += sub.length;
    }
    return { value: items, length: pos };
  }
  return null;
}

class TestClient {
  constructor(socket) { this.socket = socket; this.buf = Buffer.alloc(0); this.queue = []; }
  send(args) {
    return new Promise((resolve) => {
      this.queue.push(resolve);
      this.socket.write(encodeCommand(args));
    });
  }
  feed(chunk) {
    this.buf = Buffer.concat([this.buf, chunk]);
    while (true) {
      const r = decodeOne(this.buf);
      if (r === null) return;
      this.buf = this.buf.slice(r.length);
      const resolve = this.queue.shift();
      if (resolve) resolve(r.value);
    }
  }
}

function test(name, fn) {
  return fn()
    .then(() => { console.log(`  \u2713 ${name}`); passed++; })
    .catch((e) => { console.log(`  \u2717 ${name}\n      ${e.message}`); failed++; });
}

async function main() {
  const serverProc = spawn(process.execPath, [path.join(__dirname, '..', 'server.js')], {
    env: { ...process.env, REDIS_CLONE_PORT: String(PORT) },
    cwd: path.join(__dirname, '..'),
  });
  serverProc.stdout.on('data', () => {});
  serverProc.stderr.on('data', (d) => console.error('[server]', d.toString()));

  await new Promise((r) => setTimeout(r, 500)); // let it boot

  const socket = net.createConnection({ port: PORT, host: '127.0.0.1' });
  await new Promise((resolve, reject) => { socket.once('connect', resolve); socket.once('error', reject); });
  const client = new TestClient(socket);
  socket.on('data', (c) => client.feed(c));

  console.log('Running tests against live server...\n');

  await test('PING returns PONG', async () => {
    assert.strictEqual(await client.send(['PING']), 'PONG');
  });

  await test('SET / GET roundtrip', async () => {
    assert.strictEqual(await client.send(['SET', 'name', 'gemini']), 'OK');
    assert.strictEqual(await client.send(['GET', 'name']), 'gemini');
  });

  await test('EXISTS / DEL', async () => {
    assert.strictEqual(await client.send(['EXISTS', 'name']), 1);
    assert.strictEqual(await client.send(['DEL', 'name']), 1);
    assert.strictEqual(await client.send(['EXISTS', 'name']), 0);
  });

  await test('INCR / DECR', async () => {
    await client.send(['SET', 'counter', '10']);
    assert.strictEqual(await client.send(['INCR', 'counter']), 11);
    assert.strictEqual(await client.send(['DECRBY', 'counter', '5']), 6);
  });

  await test('EXPIRE / TTL / PERSIST', async () => {
    await client.send(['SET', 'temp', 'x']);
    assert.strictEqual(await client.send(['EXPIRE', 'temp', '100']), 1);
    const ttl = await client.send(['TTL', 'temp']);
    assert.ok(ttl > 0 && ttl <= 100);
    assert.strictEqual(await client.send(['PERSIST', 'temp']), 1);
    assert.strictEqual(await client.send(['TTL', 'temp']), -1);
  });

  await test('key actually expires (real time)', async () => {
    await client.send(['SET', 'shortlived', 'x']);
    await client.send(['PEXPIRE', 'shortlived', '300']);
    await new Promise((r) => setTimeout(r, 600));
    assert.strictEqual(await client.send(['GET', 'shortlived']), null);
    assert.strictEqual(await client.send(['EXISTS', 'shortlived']), 0);
  });

  await test('LIST commands', async () => {
    await client.send(['DEL', 'mylist']);
    await client.send(['RPUSH', 'mylist', 'a', 'b', 'c']);
    await client.send(['LPUSH', 'mylist', 'z']);
    const range = await client.send(['LRANGE', 'mylist', '0', '-1']);
    assert.deepStrictEqual(range, ['z', 'a', 'b', 'c']);
    assert.strictEqual(await client.send(['LLEN', 'mylist']), 4);
  });

  await test('HASH commands', async () => {
    await client.send(['DEL', 'myhash']);
    await client.send(['HSET', 'myhash', 'f1', 'v1', 'f2', 'v2']);
    assert.strictEqual(await client.send(['HGET', 'myhash', 'f1']), 'v1');
    const all = await client.send(['HGETALL', 'myhash']);
    assert.deepStrictEqual(all.sort(), ['f1', 'f2', 'v1', 'v2'].sort());
  });

  await test('SET (data type) commands', async () => {
    await client.send(['DEL', 'myset']);
    await client.send(['SADD', 'myset', 'a', 'b', 'c']);
    assert.strictEqual(await client.send(['SISMEMBER', 'myset', 'b']), 1);
    assert.strictEqual(await client.send(['SCARD', 'myset']), 3);
  });

  await test('ZSET commands', async () => {
    await client.send(['DEL', 'myzset']);
    await client.send(['ZADD', 'myzset', '1', 'one', '2', 'two', '3', 'three']);
    const range = await client.send(['ZRANGE', 'myzset', '0', '-1']);
    assert.deepStrictEqual(range, ['one', 'two', 'three']);
    assert.strictEqual(await client.send(['ZSCORE', 'myzset', 'two']), '2');
  });

  await test('WRONGTYPE error', async () => {
    await client.send(['SET', 'strkey', 'x']);
    const r = await client.send(['LPUSH', 'strkey', 'y']);
    assert.ok(r && r.error && r.error.includes('WRONGTYPE'));
  });

  await test('MULTI / EXEC transaction', async () => {
    await client.send(['MULTI']);
    client.socket.write(encodeCommand(['SET', 'txkey', '1']));
    client.socket.write(encodeCommand(['INCR', 'txkey']));
    const queuedReplies = await Promise.all([
      new Promise((res) => client.queue.push(res)),
      new Promise((res) => client.queue.push(res)),
    ]);
    assert.strictEqual(queuedReplies[0], 'QUEUED');
    assert.strictEqual(queuedReplies[1], 'QUEUED');
    const execResult = await client.send(['EXEC']);
    assert.deepStrictEqual(execResult, ['OK', 2]);
  });

  await test('FLUSHALL clears everything', async () => {
    await client.send(['FLUSHALL']);
    assert.strictEqual(await client.send(['DBSIZE']), 0);
  });

  socket.end();
  serverProc.kill('SIGTERM');
  await new Promise((r) => setTimeout(r, 300));

  console.log(`\n${passed} passed, ${failed} failed`);
  process.exit(failed > 0 ? 1 : 0);
}

main().catch((e) => { console.error(e); process.exit(1); });
