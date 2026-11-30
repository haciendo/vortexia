// An unreachable relay must not take the process down (found on ba-win:
// nostr-tools' onerror → close() → undici fires error again → stack overflow).
import './helpers/isolate.js';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { _guardedWebSocket } from '../src/vortex-relay/nostrWebSocket.js';

test('close() on the guarded WebSocket runs once, so onerror → close → onerror cannot recurse', () => {
  // A stand-in with undici's bad behavior: close() while connecting fires error synchronously.
  class ReentrantSocket {
    constructor() { this.closes = 0; }
    close() { this.closes += 1; this.onerror?.(); }
  }
  const Guarded = _guardedWebSocket(ReentrantSocket);
  const ws = new Guarded();
  let errors = 0;
  ws.onerror = () => { errors += 1; ws.close(); }; // what nostr-tools does
  ws.onerror();
  assert.equal(ws.closes, 1);
  assert.equal(errors, 2);
  // And unguarded, the same wiring overflows the stack.
  const raw = new ReentrantSocket();
  raw.onerror = () => raw.close();
  assert.throws(() => raw.onerror(), RangeError);
});

test('a SimplePool on an unreachable relay rejects the publish instead of crashing', async () => {
  const { SimplePool, generateSecretKey, finalizeEvent } = await import('nostr-tools');
  const { nostrWebSocket } = await import('../src/vortex-relay/nostrWebSocket.js');
  const pool = new SimplePool({ websocketImplementation: await nostrWebSocket() });
  const ev = finalizeEvent({ kind: 1, created_at: Math.floor(Date.now() / 1000), tags: [], content: 'x' }, generateSecretKey());
  const [r] = await Promise.allSettled(pool.publish(['ws://127.0.0.1:1'], ev));
  assert.equal(r.status, 'rejected');
  pool.destroy?.();
});
