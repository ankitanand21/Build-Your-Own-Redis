'use strict';
/**
 * RESP (REdis Serialization Protocol) — implemented from scratch.
 *
 * Encoding types we emit:
 *   Simple String  -> +OK\r\n
 *   Error          -> -ERR message\r\n
 *   Integer        -> :123\r\n
 *   Bulk String    -> $6\r\nfoobar\r\n   (or $-1\r\n for null)
 *   Array          -> *2\r\n...\r\n     (or *-1\r\n for null array)
 *
 * Decoding: we parse whatever the client sends. We support the RESP
 * "array of bulk strings" request form (what real redis-cli / clients use)
 * AND a plain inline-command fallback (space separated line, no protocol),
 * so that a raw `telnet`/`nc` session or a naive client also works.
 */

const CRLF = '\r\n';

// ---------- Encoding (server -> client) ----------

function encodeSimpleString(str) {
  return `+${str}${CRLF}`;
}

function encodeError(message) {
  return `-${message}${CRLF}`;
}

function encodeInteger(num) {
  return `:${num}${CRLF}`;
}

function encodeBulkString(str) {
  if (str === null || str === undefined) return `$-1${CRLF}`;
  const buf = Buffer.from(String(str), 'utf8');
  return `$${buf.length}${CRLF}${buf.toString('utf8')}${CRLF}`;
}

function encodeNullArray() {
  return `*-1${CRLF}`;
}

function encodeArray(items) {
  if (items === null) return encodeNullArray();
  let out = `*${items.length}${CRLF}`;
  for (const item of items) {
    out += encodeAny(item);
  }
  return out;
}

/**
 * Encode a JS "reply descriptor" produced by the command layer into RESP.
 * Descriptor shape: { type: 'simple'|'error'|'integer'|'bulk'|'array'|'nil', value }
 */
function encodeAny(reply) {
  if (reply === null || reply === undefined) return encodeBulkString(null);
  if (typeof reply !== 'object' || !('type' in reply)) {
    // Convenience: allow raw JS values too.
    if (typeof reply === 'number') return encodeInteger(reply);
    if (Array.isArray(reply)) return encodeArray(reply);
    return encodeBulkString(reply);
  }
  switch (reply.type) {
    case 'simple': return encodeSimpleString(reply.value);
    case 'error': return encodeError(reply.value);
    case 'integer': return encodeInteger(reply.value);
    case 'bulk': return encodeBulkString(reply.value);
    case 'nil': return encodeBulkString(null);
    case 'nilarray': return encodeNullArray();
    case 'array': return encodeArray(reply.value);
    default: return encodeBulkString(String(reply.value));
  }
}

// Reply builder helpers used by the command layer
const Reply = {
  ok: () => ({ type: 'simple', value: 'OK' }),
  simple: (v) => ({ type: 'simple', value: v }),
  error: (v) => ({ type: 'error', value: v }),
  integer: (v) => ({ type: 'integer', value: v }),
  bulk: (v) => ({ type: 'bulk', value: v }),
  nil: () => ({ type: 'nil' }),
  nilArray: () => ({ type: 'nilarray' }),
  array: (v) => ({ type: 'array', value: v }),
};

// ---------- Decoding (client -> server) ----------
/**
 * A streaming RESP request parser. Feed it chunks via .push(buffer);
 * it emits complete commands (array of string arguments) via the
 * onCommand callback. Handles partial TCP packets correctly by
 * buffering until a full frame is available.
 */
class RespParser {
  constructor(onCommand, onError) {
    this.buffer = Buffer.alloc(0);
    this.onCommand = onCommand;
    this.onError = onError;
  }

  push(chunk) {
    this.buffer = Buffer.concat([this.buffer, chunk]);
    this._drain();
  }

  _drain() {
    // Keep parsing as many complete commands as are available.
    // eslint-disable-next-line no-constant-condition
    while (true) {
      if (this.buffer.length === 0) return;

      if (this.buffer[0] === 0x2a /* '*' */) {
        const parsed = this._parseArrayCommand();
        if (parsed === undefined) return; // need more data
        if (parsed) this.onCommand(parsed);
      } else {
        // Inline command fallback: read one line, split on whitespace.
        const idx = this.buffer.indexOf('\r\n');
        if (idx === -1) {
          // Also accept plain \n terminated lines (e.g. from `nc`)
          const nl = this.buffer.indexOf('\n');
          if (nl === -1) return; // wait for more data
          const line = this.buffer.slice(0, nl).toString('utf8').replace(/\r$/, '');
          this.buffer = this.buffer.slice(nl + 1);
          this._emitInline(line);
          continue;
        }
        const line = this.buffer.slice(0, idx).toString('utf8');
        this.buffer = this.buffer.slice(idx + 2);
        this._emitInline(line);
      }
    }
  }

  _emitInline(line) {
    if (!line.trim()) return;
    const args = tokenizeInline(line);
    if (args.length) this.onCommand(args);
  }

  // Parses one full "*N\r\n$len\r\ndata\r\n..." frame from the start of
  // this.buffer. Returns:
  //   array of strings  -> a complete command was parsed and consumed
  //   undefined         -> not enough data yet, buffer left untouched
  //   null              -> malformed frame, error reported, buffer reset
  _parseArrayCommand() {
    const buf = this.buffer;
    let pos = 0;

    const headerEnd = buf.indexOf('\r\n', pos);
    if (headerEnd === -1) return undefined;
    const count = parseInt(buf.slice(1, headerEnd).toString('utf8'), 10);
    if (Number.isNaN(count)) {
      this.buffer = Buffer.alloc(0);
      this.onError('ERR Protocol error: invalid multibulk length');
      return null;
    }
    pos = headerEnd + 2;

    const args = [];
    for (let i = 0; i < count; i++) {
      if (pos >= buf.length) return undefined; // need more data
      if (buf[pos] !== 0x24 /* '$' */) {
        this.buffer = Buffer.alloc(0);
        this.onError("ERR Protocol error: expected '$'");
        return null;
      }
      const lenEnd = buf.indexOf('\r\n', pos);
      if (lenEnd === -1) return undefined;
      const len = parseInt(buf.slice(pos + 1, lenEnd).toString('utf8'), 10);
      const dataStart = lenEnd + 2;
      const dataEnd = dataStart + len;
      if (buf.length < dataEnd + 2) return undefined; // need more data
      args.push(buf.slice(dataStart, dataEnd).toString('utf8'));
      pos = dataEnd + 2;
    }
    this.buffer = buf.slice(pos);
    return args;
  }
}

// Basic tokenizer supporting quoted strings for inline commands, e.g.
//   SET greeting "hello world"
function tokenizeInline(line) {
  const tokens = [];
  let i = 0;
  while (i < line.length) {
    while (i < line.length && /\s/.test(line[i])) i++;
    if (i >= line.length) break;
    if (line[i] === '"' || line[i] === "'") {
      const quote = line[i];
      i++;
      let start = i;
      let token = '';
      while (i < line.length && line[i] !== quote) {
        if (line[i] === '\\' && i + 1 < line.length) {
          token += line[i + 1];
          i += 2;
        } else {
          token += line[i];
          i++;
        }
      }
      i++; // skip closing quote
      tokens.push(token);
    } else {
      let start = i;
      while (i < line.length && !/\s/.test(line[i])) i++;
      tokens.push(line.slice(start, i));
    }
  }
  return tokens;
}

module.exports = { RespParser, encodeAny, Reply, tokenizeInline };
