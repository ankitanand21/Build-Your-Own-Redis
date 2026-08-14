'use strict';
const net = require('net');
const readline = require('readline');
const { RespParser, tokenizeInline } = require('./src/resp');

const PORT = Number(process.argv[2] || process.env.REDIS_CLONE_PORT || 6390);
const HOST = process.argv[3] || process.env.REDIS_CLONE_HOST || '127.0.0.1';

const socket = net.createConnection({ port: PORT, host: HOST }, () => {
  console.log(`Connected to own-redis at ${HOST}:${PORT}`);
  rl.prompt();
});

const rl = readline.createInterface({ input: process.stdin, output: process.stdout, prompt: `${HOST}:${PORT}> ` });

// Encode a command as a real RESP array-of-bulk-strings request, exactly
// like a genuine redis-cli would, exercising the same wire protocol path.
function encodeCommand(args) {
  let out = `*${args.length}\r\n`;
  for (const a of args) {
    const buf = Buffer.from(String(a), 'utf8');
    out += `$${buf.length}\r\n${buf.toString('utf8')}\r\n`;
  }
  return out;
}

// Pretty-print decoded RESP values the way redis-cli does.
function prettyPrint(value, indent = '') {
  if (value === null) { console.log(`${indent}(nil)`); return; }
  if (typeof value === 'object' && value.__type === 'array') {
    if (value.items.length === 0) { console.log(`${indent}(empty array)`); return; }
    value.items.forEach((item, i) => {
      if (typeof item === 'object' && item !== null && item.__type === 'array') {
        console.log(`${indent}${i + 1}) `);
        prettyPrint(item, indent + '   ');
      } else {
        console.log(`${indent}${i + 1}) ${formatScalar(item)}`);
      }
    });
    return;
  }
  console.log(`${indent}${formatScalar(value)}`);
}
function formatScalar(v) {
  if (v === null) return '(nil)';
  if (typeof v === 'number') return `(integer) ${v}`;
  if (typeof v === 'object' && v.__type === 'error') return `(error) ${v.message}`;
  return `"${v}"`;
}

// A tiny RESP reply decoder (client-side) matching the server's encoder.
let buffer = Buffer.alloc(0);
function tryDecodeReplies() {
  while (buffer.length > 0) {
    const consumed = decodeOne(buffer);
    if (consumed === null) return; // need more data
    buffer = buffer.slice(consumed.length);
    onReply(consumed.value);
  }
}

function decodeOne(buf) {
  if (buf.length === 0) return null;
  const type = String.fromCharCode(buf[0]);
  const lineEnd = buf.indexOf('\r\n');
  if (lineEnd === -1) return null;
  const line = buf.slice(1, lineEnd).toString('utf8');

  if (type === '+') return { value: line, length: lineEnd + 2 };
  if (type === '-') return { value: { __type: 'error', message: line }, length: lineEnd + 2 };
  if (type === ':') return { value: Number(line), length: lineEnd + 2 };
  if (type === '$') {
    const len = parseInt(line, 10);
    if (len === -1) return { value: null, length: lineEnd + 2 };
    const dataStart = lineEnd + 2;
    const dataEnd = dataStart + len;
    if (buf.length < dataEnd + 2) return null;
    return { value: buf.slice(dataStart, dataEnd).toString('utf8'), length: dataEnd + 2 };
  }
  if (type === '*') {
    const count = parseInt(line, 10);
    if (count === -1) return { value: null, length: lineEnd + 2 };
    let pos = lineEnd + 2;
    const items = [];
    for (let i = 0; i < count; i++) {
      const sub = decodeOne(buf.slice(pos));
      if (sub === null) return null;
      items.push(sub.value);
      pos += sub.length;
    }
    return { value: { __type: 'array', items }, length: pos };
  }
  return { value: line, length: lineEnd + 2 };
}

function onReply(value) {
  prettyPrint(value);
  rl.prompt();
}

socket.on('data', (chunk) => {
  buffer = Buffer.concat([buffer, chunk]);
  tryDecodeReplies();
});

socket.on('error', (err) => {
  console.error(`Could not connect: ${err.message}`);
  process.exit(1);
});

socket.on('close', () => {
  console.log('\nConnection closed.');
  process.exit(0);
});

rl.on('line', (line) => {
  const trimmed = line.trim();
  if (!trimmed) { rl.prompt(); return; }
  if (['exit', 'quit'].includes(trimmed.toLowerCase())) { socket.end(); return; }
  const args = tokenizeInline(trimmed);
  socket.write(encodeCommand(args));
});

rl.on('close', () => { socket.end(); });
