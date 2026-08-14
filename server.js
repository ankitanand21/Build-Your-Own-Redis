'use strict';
const net = require('net');
const path = require('path');
const { RespParser, encodeAny, Reply } = require('./src/resp');
const { Store } = require('./src/store');
const { Persistence } = require('./src/persistence');
const { PubSub } = require('./src/pubsub');
const { makeHandlers, WRITE_COMMANDS } = require('./src/commands');

// ---------- Configuration (env-overridable) ----------
const PORT = Number(process.env.REDIS_CLONE_PORT || 6390);
const HOST = process.env.REDIS_CLONE_HOST || '127.0.0.1';
const PASSWORD = process.env.REDIS_CLONE_PASSWORD || null; // set to enable AUTH
const SNAPSHOT_INTERVAL_MS = Number(process.env.REDIS_CLONE_SNAPSHOT_INTERVAL_MS || 60_000);
const EXPIRY_SWEEP_INTERVAL_MS = 1000;
const AOF_ENABLED = process.env.REDIS_CLONE_AOF !== 'off';

const store = new Store();
const persistence = new Persistence({
  dir: path.join(__dirname, 'data'),
  aofEnabled: AOF_ENABLED,
});
const pubsub = new PubSub();

const server = {
  password: PASSWORD,
  persistence,
  connectionCount: 0,
  commandsProcessed: 0,
};

// ---------- Boot: load persisted state ----------
function bootstrap() {
  // Prefer AOF if it's the most complete source of truth; otherwise use
  // the snapshot. Simple strategy: load snapshot first (fast base state),
  // then note that AOF entries are already folded into future snapshots.
  // For this hackathon build we treat them as alternatives: if AOF has
  // data and looks newer/equal, replay it on top of a clean slate for
  // maximum durability; otherwise fall back to the snapshot.
  let loadedFrom = 'none';
  if (persistence.hasAof()) {
    const commands = persistence.loadAof();
    const handlers = makeHandlers(store, server);
    // We don't have per-connection ctx for AOF replay; use a stub.
    const replayCtx = { authenticated: true, inMulti: false };
    for (const args of commands) {
      const cmd = (args[0] || '').toUpperCase();
      if (handlers[cmd]) {
        try { handlers[cmd](args, replayCtx); } catch (_e) { /* ignore malformed */ }
      }
    }
    loadedFrom = `AOF (${commands.length} commands replayed)`;
  } else if (persistence.hasSnapshot()) {
    const n = persistence.loadSnapshot(store);
    loadedFrom = `snapshot (${n} keys)`;
  }
  console.log(`[boot] state restored from: ${loadedFrom}. Total keys in memory: ${store.size()}`);
  persistence.openAof();
}

// ---------- Background maintenance ----------
setInterval(() => {
  const removed = store.sweepExpired();
  if (removed > 0) console.log(`[expiry] swept ${removed} expired key(s)`);
}, EXPIRY_SWEEP_INTERVAL_MS).unref();

let dirtySinceSnapshot = false;
setInterval(() => {
  if (!dirtySinceSnapshot) return;
  const n = persistence.saveSnapshot(store);
  dirtySinceSnapshot = false;
  console.log(`[snapshot] auto-saved ${n} keys`);
}, SNAPSHOT_INTERVAL_MS).unref();

// ---------- Connection handling ----------
const handlers = makeHandlers(store, server);

function handleConnection(socket) {
  server.connectionCount++;
  const remote = `${socket.remoteAddress}:${socket.remotePort}`;
  console.log(`[conn] client connected: ${remote} (total: ${server.connectionCount})`);

  const ctx = {
    authenticated: !server.password,
    inMulti: false,
    multiQueue: [],
    multiError: false,
    subscriptions: new Set(),
    sendPubSubMessage(channel, message) {
      socket.write(encodeAny(Reply.array([Reply.bulk('message'), Reply.bulk(channel), Reply.bulk(message)])));
    },
  };

  const parser = new RespParser(
    (args) => processCommand(args, ctx, socket),
    (errMsg) => socket.write(encodeAny(Reply.error(errMsg)))
  );

  socket.on('data', (chunk) => {
    try {
      parser.push(chunk);
    } catch (e) {
      socket.write(encodeAny(Reply.error(`ERR ${e.message}`)));
    }
  });

  socket.on('close', () => {
    server.connectionCount--;
    pubsub.unsubscribeAll(ctx);
    console.log(`[conn] client disconnected: ${remote} (total: ${server.connectionCount})`);
  });

  socket.on('error', () => { /* swallow ECONNRESET etc. */ });
}

function processCommand(args, ctx, socket) {
  if (!args || args.length === 0) return;
  server.commandsProcessed++;
  const cmdName = args[0].toUpperCase();

  // ---- AUTH gate ----
  if (server.password && !ctx.authenticated && cmdName !== 'AUTH') {
    socket.write(encodeAny(Reply.error('NOAUTH Authentication required.')));
    return;
  }

  // ---- Pub/Sub mode ----
  if (cmdName === 'SUBSCRIBE') {
    for (let i = 1; i < args.length; i++) {
      pubsub.subscribe(ctx, args[i]);
      socket.write(encodeAny(Reply.array([Reply.bulk('subscribe'), Reply.bulk(args[i]), Reply.integer(ctx.subscriptions.size)])));
    }
    return;
  }
  if (cmdName === 'UNSUBSCRIBE') {
    const channels = args.length > 1 ? args.slice(1) : [...ctx.subscriptions];
    for (const ch of channels) {
      pubsub.unsubscribe(ctx, ch);
      socket.write(encodeAny(Reply.array([Reply.bulk('unsubscribe'), Reply.bulk(ch), Reply.integer(ctx.subscriptions.size)])));
    }
    return;
  }
  if (cmdName === 'PUBLISH') {
    if (args.length !== 3) { socket.write(encodeAny(Reply.error("ERR wrong number of arguments for 'publish' command"))); return; }
    const n = pubsub.publish(args[1], args[2]);
    socket.write(encodeAny(Reply.integer(n)));
    return;
  }

  // ---- Transactions: MULTI / EXEC / DISCARD ----
  if (cmdName === 'MULTI') {
    if (ctx.inMulti) { socket.write(encodeAny(Reply.error('ERR MULTI calls can not be nested'))); return; }
    ctx.inMulti = true; ctx.multiQueue = []; ctx.multiError = false;
    socket.write(encodeAny(Reply.ok()));
    return;
  }
  if (cmdName === 'DISCARD') {
    if (!ctx.inMulti) { socket.write(encodeAny(Reply.error('ERR DISCARD without MULTI'))); return; }
    ctx.inMulti = false; ctx.multiQueue = []; ctx.multiError = false;
    socket.write(encodeAny(Reply.ok()));
    return;
  }
  if (cmdName === 'EXEC') {
    if (!ctx.inMulti) { socket.write(encodeAny(Reply.error('ERR EXEC without MULTI'))); return; }
    if (ctx.multiError) {
      ctx.inMulti = false; ctx.multiQueue = [];
      socket.write(encodeAny(Reply.error('EXECABORT Transaction discarded because of previous errors.')));
      return;
    }
    const queued = ctx.multiQueue;
    ctx.inMulti = false; ctx.multiQueue = [];
    const results = queued.map((qargs) => runCommand(qargs, ctx));
    socket.write(encodeAny(Reply.array(results)));
    return;
  }
  if (ctx.inMulti) {
    if (!handlers[cmdName]) { ctx.multiError = true; socket.write(encodeAny(Reply.error(`ERR unknown command '${args[0]}'`))); return; }
    ctx.multiQueue.push(args);
    socket.write(encodeAny(Reply.simple('QUEUED')));
    return;
  }

  // ---- Normal, immediate execution ----
  const reply = runCommand(args, ctx);
  socket.write(encodeAny(reply));
}

function runCommand(args, ctx) {
  const cmdName = args[0].toUpperCase();
  const handler = handlers[cmdName];
  if (!handler) return Reply.error(`ERR unknown command '${args[0]}'`);
  let reply;
  try {
    reply = handler(args, ctx);
  } catch (e) {
    return Reply.error(`ERR ${e.message}`);
  }
  if (WRITE_COMMANDS.has(cmdName) && reply.type !== 'error') {
    dirtySinceSnapshot = true;
    persistence.appendCommand(args);
  }
  return reply;
}

// ---------- Graceful shutdown ----------
function shutdown() {
  console.log('\n[shutdown] saving snapshot before exit...');
  try {
    const n = persistence.saveSnapshot(store);
    console.log(`[shutdown] saved ${n} keys.`);
    // A clean snapshot makes the AOF redundant for the *next* boot,
    // so we truncate it to keep replay fast (classic Redis "rewrite").
    persistence.truncateAof();
  } catch (e) {
    console.error('[shutdown] snapshot save failed:', e.message);
  }
  persistence.closeAof();
  tcpServer.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 1000).unref();
}

process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);

// ---------- Start ----------
bootstrap();
const tcpServer = net.createServer(handleConnection);
tcpServer.listen(PORT, HOST, () => {
  console.log(`own-redis server listening on ${HOST}:${PORT}`);
  console.log(`Connect with:  node cli.js  (or)  redis-cli -p ${PORT}`);
});
