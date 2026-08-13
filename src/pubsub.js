'use strict';
/**
 * Minimal Pub/Sub broker. Channels map to a Set of subscriber connections.
 * Each connection object must expose a `.sendRaw(buffer|string)` method.
 */
class PubSub {
  constructor() {
    this.channels = new Map(); // channel -> Set<conn>
  }

  subscribe(conn, channel) {
    if (!this.channels.has(channel)) this.channels.set(channel, new Set());
    this.channels.get(channel).add(conn);
    conn.subscriptions.add(channel);
  }

  unsubscribe(conn, channel) {
    const set = this.channels.get(channel);
    if (set) {
      set.delete(conn);
      if (set.size === 0) this.channels.delete(channel);
    }
    conn.subscriptions.delete(channel);
  }

  unsubscribeAll(conn) {
    for (const channel of [...conn.subscriptions]) {
      this.unsubscribe(conn, channel);
    }
  }

  publish(channel, message) {
    const set = this.channels.get(channel);
    if (!set || set.size === 0) return 0;
    let count = 0;
    for (const conn of set) {
      conn.sendPubSubMessage(channel, message);
      count++;
    }
    return count;
  }
}

module.exports = { PubSub };
