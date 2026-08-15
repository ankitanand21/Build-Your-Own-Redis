'use strict';
/**
 * Simple throughput benchmark (bonus feature), similar in spirit to
 * `redis-benchmark`. Opens N concurrent connections, pipelines SET/GET
 * commands, and reports ops/sec.
 *
 * Usage: node benchmark.js [numRequests] [numConnections] [port]
 */
const net = require('net');

const NUM_REQUESTS = Number(process.argv[2] || 20000);
const NUM_CONNECTIONS = Number(process.argv[3] || 10);
const PORT = Number(process.argv[4] || process.env.REDIS_CLONE_PORT || 6390);
const HOST = process.env.REDIS_CLONE_HOST || '127.0.0.1';

function encodeCommand(args) {
  let out = `*${args.length}\r\n`;
  for (const a of args) {
    const buf = Buffer.from(String(a), 'utf8');
    out += `$${buf.length}\r\n${buf.toString('utf8')}\r\n`;
  }
  return out;
}

function countReplies(buf) {
  // Count RESP top-level replies quickly by counting terminators of
  // simple/integer/bulk/array framing at depth 0. For this benchmark's
  // fixed SET (+OK) / GET ($...) traffic, counting '\r\n'-terminated
  // '+' and '$' headers at the start of a reply is sufficient and fast.
  let count = 0;
  for (let i = 0; i < buf.length; i++) {
    if (buf[i] === 0x2b /* + */ || buf[i] === 0x24 /* $ */) count++;
  }
  return count;
}

async function runBench(label, buildArgs) {
  return new Promise((resolve) => {
    const perConn = Math.floor(NUM_REQUESTS / NUM_CONNECTIONS);
    let connsReady = 0;
    let connsDone = 0;
    const start = process.hrtime.bigint();

    for (let c = 0; c < NUM_CONNECTIONS; c++) {
      const socket = net.createConnection({ port: PORT, host: HOST }, () => {
        connsReady++;
        let payload = '';
        for (let i = 0; i < perConn; i++) payload += encodeCommand(buildArgs(c, i));
        socket.write(payload);
      });
      let expected = perConn;
      let seen = 0;
      socket.on('data', (chunk) => {
        seen += countReplies(chunk);
        if (seen >= expected) {
          socket.end();
        }
      });
      socket.on('close', () => {
        connsDone++;
        if (connsDone === NUM_CONNECTIONS) {
          const end = process.hrtime.bigint();
          const seconds = Number(end - start) / 1e9;
          const total = perConn * NUM_CONNECTIONS;
          console.log(`${label}: ${total} requests in ${seconds.toFixed(3)}s -> ${(total / seconds).toFixed(0)} ops/sec`);
          resolve();
        }
      });
      socket.on('error', (e) => console.error('bench connection error:', e.message));
    }
  });
}

(async () => {
  console.log(`Benchmarking own-redis at ${HOST}:${PORT} — ${NUM_REQUESTS} requests over ${NUM_CONNECTIONS} connections`);
  await runBench('SET', (c, i) => ['SET', `bench:key:${c}:${i}`, `value-${i}`]);
  await runBench('GET', (c, i) => ['GET', `bench:key:${c}:${i}`]);
  await runBench('INCR', (c, i) => ['INCR', `bench:counter:${c}`]);
  await runBench('LPUSH', (c, i) => ['LPUSH', `bench:list:${c}`, `item-${i}`]);
  console.log('Done.');
})();
