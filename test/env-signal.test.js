// Machine-to-machine signals (envSignal.js): LAS on one Mac publishes
// vortexia/env-signal/send, LAS on the paired Mac gets vortexia/env-signal/recv.
import './helpers/isolate.js';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import mqtt from 'mqtt';
import { generateSecretKey, getPublicKey, matchFilter } from 'nostr-tools';
import { startBroker } from '../src/broker.js';
import { FriendsStore } from '../src/vortex-relay/friends.js';
import { DirectMqttTransport } from '../src/vortex-relay/directTransport.js';
import { EnvSignals, ENV_SIGNAL_SEND, ENV_SIGNAL_RECV } from '../src/vortex-relay/envSignal.js';

// Two brokers in one process: pin distinct ports (as the direct-transport test does).
let nextPort = 19700 + Math.floor(Math.random() * 200) * 2;
const ports = () => ({ mqttPort: nextPort++, wsPort: nextPort++ });

const skA = generateSecretKey();
const skB = generateSecretKey();

function store(dir, name, peer, peerPk) {
  const s = new FriendsStore({ file: path.join(dir, `${name}.json`) });
  s.add({ envName: peer, pubkey: peerPk });
  return s;
}

async function las(port) {
  const c = mqtt.connect(`mqtt://127.0.0.1:${port}`);
  await new Promise((r) => c.on('connect', r));
  const got = [];
  c.on('message', (t, m) => { if (t === ENV_SIGNAL_RECV) got.push(JSON.parse(m.toString())); });
  await new Promise((r) => c.subscribe(ENV_SIGNAL_RECV, r));
  return { c, got };
}

const until = async (cond, ms = 3000) => { const t = Date.now(); while (!cond() && Date.now() - t < ms) await new Promise((r) => setTimeout(r, 20)); assert.ok(cond(), 'timed out'); };

test('a signal crosses the LAN path in well under a second, and only between env friends', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'vx-sig-'));
  const a = await startBroker({ persist: false, ...ports() });
  const b = await startBroker({ persist: false, ...ports() });
  const direct = new DirectMqttTransport({ envName: 'mac-b', host: '127.0.0.1', mqttPort: b.mqttPort });
  await direct.connect();
  const sigA = await new EnvSignals({ envName: 'mac-a', mqttPort: a.mqttPort, friends: store(dir, 'a', 'mac-b', getPublicKey(skB)), directFor: (e) => (e === 'mac-b' ? direct : null), logger: {} }).start();
  const sigB = await new EnvSignals({ envName: 'mac-b', mqttPort: b.mqttPort, friends: store(dir, 'b', 'mac-a', getPublicKey(skA)), logger: {} }).start();
  const lasA = await las(a.mqttPort);
  const lasB = await las(b.mqttPort);
  try {
    const t0 = Date.now();
    lasA.c.publish(ENV_SIGNAL_SEND, JSON.stringify({ to: 'mac-b', signal: { type: 'mic-hold', holding: true } }));
    await until(() => lasB.got.length === 1);
    assert.ok(Date.now() - t0 < 1000);
    assert.equal(lasB.got[0].from, 'mac-a');
    assert.deepEqual(lasB.got[0].signal, { type: 'mic-hold', holding: true });
    assert.equal(lasA.got.length, 0, 'the sender does not hear itself');

    await assert.rejects(sigA.send('stranger', { type: 'x' }), /not an active env friend/);
    await assert.rejects(sigA.send('mac-b', 'nope'), /must be an object/);
    // A signal under a name B doesn't know is dropped.
    direct.client.mqttClient.publish('vortex-relay/env-signal/in/mallory', JSON.stringify({ signal: { type: 'x' }, ts: Date.now() }));
    await new Promise((r) => setTimeout(r, 200));
    assert.equal(lasB.got.length, 1);
  } finally {
    lasA.c.end(true); lasB.c.end(true);
    await sigA.close(); await sigB.close(); await direct.disconnect();
    await a.close(); await b.close();
  }
});

test('without a LAN path the signal goes as an encrypted ephemeral Nostr event', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'vx-sig-n-'));
  const subs = [];
  const published = [];
  const pool = {
    // Same signature as nostr-tools' SimplePool: ONE filter object.
    subscribeMany: (relays, filter, { onevent }) => { assert.ok(!Array.isArray(filter), 'subscribeMany takes a single filter'); const s = { filter, onevent }; subs.push(s); return { close() {} }; },
    publish: (relays, e) => { published.push(e); for (const s of subs) if (matchFilter(s.filter, e)) s.onevent(e); return relays.map(() => Promise.resolve('ok')); },
  };
  const a = await startBroker({ persist: false, ...ports() });
  const b = await startBroker({ persist: false, ...ports() });
  const sigA = await new EnvSignals({ envName: 'mac-a', mqttPort: a.mqttPort, friends: store(dir, 'a', 'mac-b', getPublicKey(skB)), secretKey: skA, relays: ['wss://r'], pool, logger: {} }).start();
  const sigB = await new EnvSignals({ envName: 'mac-b', mqttPort: b.mqttPort, friends: store(dir, 'b', 'mac-a', getPublicKey(skA)), secretKey: skB, relays: ['wss://r'], pool, logger: {} }).start();
  const lasB = await las(b.mqttPort);
  try {
    assert.deepEqual(await sigA.send('mac-b', { type: 'mic-hold', holding: false }), ['nostr']);
    await until(() => lasB.got.length === 1);
    assert.deepEqual(lasB.got[0].signal, { type: 'mic-hold', holding: false });
    assert.equal(lasB.got[0].from, 'mac-a');
    assert.equal(published[0].kind, 27879);
    assert.ok(!published[0].content.includes('mic-hold'), 'encrypted');
    // A replay of the same event is ignored.
    for (const s of subs) s.onevent(published[0]);
    await new Promise((r) => setTimeout(r, 200));
    assert.equal(lasB.got.length, 1);
  } finally {
    lasB.c.end(true);
    await sigA.close(); await sigB.close();
    await a.close(); await b.close();
  }
});

test('a send goes over LAN and Nostr both, and LAS on the other side gets it once', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'vx-sig-both-'));
  const subs = [];
  const pool = {
    subscribeMany: (relays, filter, { onevent }) => { subs.push({ filter, onevent }); return { close() {} }; },
    publish: (relays, e) => { setTimeout(() => { for (const s of subs) if (matchFilter(s.filter, e)) s.onevent(e); }, 50); return relays.map(() => Promise.resolve('ok')); },
  };
  const a = await startBroker({ persist: false, ...ports() });
  const b = await startBroker({ persist: false, ...ports() });
  const direct = new DirectMqttTransport({ envName: 'mac-b', host: '127.0.0.1', mqttPort: b.mqttPort });
  await direct.connect();
  const sigA = await new EnvSignals({ envName: 'mac-a', mqttPort: a.mqttPort, friends: store(dir, 'a', 'mac-b', getPublicKey(skB)), directFor: () => direct, secretKey: skA, relays: ['wss://r'], pool, logger: {} }).start();
  const sigB = await new EnvSignals({ envName: 'mac-b', mqttPort: b.mqttPort, friends: store(dir, 'b', 'mac-a', getPublicKey(skA)), secretKey: skB, relays: ['wss://r'], pool, logger: {} }).start();
  const lasB = await las(b.mqttPort);
  try {
    assert.deepEqual(await sigA.send('mac-b', { type: 'speaking', on: true }), ['lan', 'nostr']);
    await until(() => lasB.got.length === 1);
    await new Promise((r) => setTimeout(r, 300));
    assert.equal(lasB.got.length, 1, 'the Nostr copy was dropped as a duplicate');
    assert.ok(lasB.got[0].id);
  } finally {
    lasB.c.end(true);
    await sigA.close(); await sigB.close(); await direct.disconnect();
    await a.close(); await b.close();
  }
});

test('a LAN peer that changed address is found again through rehost', async () => {
  const b = await startBroker({ persist: false, ...ports() });
  const deadPort = nextPort++;
  let lookups = 0;
  const direct = new DirectMqttTransport({
    envName: 'mac-b', host: '127.0.0.1', mqttPort: deadPort, reconnectBaseMs: 20,
    rehost: async () => { lookups++; return { host: '127.0.0.1', mqttPort: b.mqttPort }; },
  });
  try {
    await direct.connect().catch(() => direct._scheduleReconnect());
    await until(() => direct.connected);
    assert.ok(lookups >= 1);
    assert.equal(direct.mqttPort, b.mqttPort);
  } finally {
    await direct.disconnect();
    await b.close();
  }
});
