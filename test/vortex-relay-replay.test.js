import { test } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { VortexRelayBridge, relayMessageKey } from '../src/vortex-relay/bridge.js';

// A relay whose reads return whatever the test says — the shape of a
// Nostr read that merges public relays answering (or not) within their
// timeout: the same log, longer or shorter from one poll to the next.
function scriptedRelay() {
  return { next: [], async readFile() { return this.next; } };
}
function bridgeWith(relay, opts = {}) {
  const delivered = [];
  const bridge = new VortexRelayBridge({ envName: 'uy-mac', relay, ...opts });
  bridge._deliverLocally = (m) => delivered.push(m.text);
  return { bridge, delivered };
}
const msg = (id, text, ts = Date.now()) => ({ id, from: 'LocalAgentSociety', text, agentNames: ['System'], routedFrom: 'ba-mac', ts });
const tmpFile = () => path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'vx-seen-')), 'relay-seen.json');

test('a read that comes back shorter and then full again does not re-deliver (2026-09-30 rollout replay)', async () => {
  const relay = scriptedRelay();
  const { bridge, delivered } = bridgeWith(relay);
  const a = msg('a', 'older'), b = msg('b', 'rollout request');
  relay.next = [a, b];
  await bridge._pollOnce();
  relay.next = [b]; // one relay slow: the older event missing
  await bridge._pollOnce();
  relay.next = [a, b];
  await bridge._pollOnce();
  relay.next = [b, a]; // different order
  await bridge._pollOnce();
  assert.deepEqual(delivered, ['older', 'rollout request']);
});

test('the seen-set survives a restart: a new bridge on the same file delivers only what is new', async () => {
  const seenFile = tmpFile();
  const relay = scriptedRelay();
  relay.next = [msg('a', 'one')];
  const first = bridgeWith(relay, { seenFile });
  await first.bridge._pollOnce();
  assert.deepEqual(first.delivered, ['one']);

  relay.next = [msg('a', 'one'), msg('b', 'two')];
  const second = bridgeWith(relay, { seenFile });
  await second.bridge._pollOnce();
  assert.deepEqual(second.delivered, ['two']);
});

test('first run, enrolment date unknown: only recent stored messages are delivered', async () => {
  const seenFile = tmpFile();
  const relay = scriptedRelay();
  relay.next = [msg('old', 'yesterday', Date.now() - 24 * 3600 * 1000), msg('new', 'just now')];
  const { bridge, delivered } = bridgeWith(relay, { seenFile });
  await bridge._pollOnce();
  assert.deepEqual(delivered, ['just now']);
  assert.ok(fs.existsSync(seenFile));
});

test('relayMessageKey: id when present, content hash for older senders without one', () => {
  assert.equal(relayMessageKey({ id: 'x', text: 'a' }), 'id:x');
  const legacy = { from: 'A', text: 'hi', ts: 1 };
  assert.equal(relayMessageKey(legacy), relayMessageKey({ ...legacy }));
  assert.notEqual(relayMessageKey(legacy), relayMessageKey({ ...legacy, ts: 2 }));
});

test('first run: an empty first read (relays timing out) does not end the bootstrap window', async () => {
  const relay = scriptedRelay();
  const { bridge, delivered } = bridgeWith(relay, { seenFile: tmpFile() });
  relay.next = [];
  await bridge._pollOnce();
  relay.next = [msg('old', 'yesterday', Date.now() - 24 * 3600 * 1000), msg('new', 'just now')];
  await bridge._pollOnce();
  assert.deepEqual(delivered, ['just now']);
});

const HOUR = 3600 * 1000;
const DAY = 24 * HOUR;

async function quietly(fn) {
  const warn = console.warn, lines = [];
  console.warn = (...a) => lines.push(a.join(' '));
  try { await fn(); } finally { console.warn = warn; }
  return lines;
}

test('a new machine receives everything sent since it joined, however long it was off', async () => {
  const relay = scriptedRelay();
  relay.next = [48, 12, 2, 0.5].map((h) => msg(`h${h}`, `${h}h`, Date.now() - h * HOUR));
  const { bridge, delivered } = bridgeWith(relay, { seenFile: tmpFile(), enrolledAt: Date.now() - 3 * DAY });
  await bridge._pollOnce();
  assert.deepEqual(delivered, ['48h', '12h', '2h', '0.5h']);
});

test('started once, received nothing, off for 10 days: what was sent meanwhile is delivered', async () => {
  const seenFile = tmpFile();
  const relay = scriptedRelay();
  const realNow = Date.now;
  try {
    Date.now = () => realNow() - 10 * DAY;
    await bridgeWith(relay, { seenFile }).bridge._pollOnce();
  } finally { Date.now = realNow; }
  assert.ok(fs.existsSync(seenFile), 'written on the first start, before any message');
  relay.next = [msg('a', 'while off', Date.now() - 9 * DAY)];
  const { bridge, delivered } = bridgeWith(relay, { seenFile });
  await bridge._pollOnce();
  assert.deepEqual(delivered, ['while off']);
});

test('what is too old to deliver is logged, once, and stays undelivered after a restart', async () => {
  const seenFile = tmpFile();
  const relay = scriptedRelay();
  relay.next = [msg('old', 'before joining', Date.now() - 5 * DAY)];
  const first = bridgeWith(relay, { seenFile, enrolledAt: Date.now() - DAY });
  const lines = await quietly(async () => { await first.bridge._pollOnce(); await first.bridge._pollOnce(); });
  assert.equal(lines.length, 1);
  assert.match(lines[0], /not delivering 1 stored message.*LocalAgentSociety@ba-mac -> System/);
  const second = bridgeWith(relay, { seenFile });
  await quietly(() => second.bridge._pollOnce());
  assert.deepEqual([...first.delivered, ...second.delivered], []);
});

test('a delivered message still on the relay after its seen key expired is not delivered again', async () => {
  const seenFile = tmpFile();
  const ts = Date.now() - 40 * DAY;
  fs.writeFileSync(seenFile, JSON.stringify({ seen: { 'id:old': ts } }));
  const relay = scriptedRelay();
  relay.next = [msg('old', 'forty days ago', ts), msg('new', 'now')];
  const { bridge, delivered } = bridgeWith(relay, { seenFile });
  await quietly(async () => {
    await bridge._pollOnce(); // saves, which drops the expired key
    await bridge._pollOnce();
    await bridgeWith(relay, { seenFile }).bridge._pollOnce();
  });
  assert.deepEqual(delivered, ['now']);
  assert.ok(!fs.readFileSync(seenFile, 'utf8').includes('id:old'));
});

test('polled while the local broker connection is down: delivered after it reconnects', async () => {
  const relay = scriptedRelay();
  relay.next = [msg('a', 'hello')];
  const sent = [];
  const bridge = new VortexRelayBridge({ envName: 'uy-mac', relay, seenFile: tmpFile() });
  bridge.localClient = { connected: false, send: (to, text) => sent.push([to, text]) };
  await bridge._pollOnce();
  assert.deepEqual(sent, []);
  bridge.localClient.connected = true;
  await bridge._pollOnce();
  await bridge._pollOnce();
  assert.deepEqual(sent, [['System', 'hello']]);
});
