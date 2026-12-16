// "Que no se pierda ningún mensaje": the outbox (outbox.js) and the acks
// between machines. Everything is simulated — machines are bridges sharing an
// in-memory relay that can be switched off, and the clock is moved by hand.
import './helpers/isolate.js';
import { test, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { startBroker } from '../src/broker.js';
import { VortexiaClient } from '../src/client.js';
import { VortexRelayBridge, VORTEX_RELAY_DIRECT_KIND } from '../src/vortex-relay/bridge.js';
import { DirectMqttTransport } from '../src/vortex-relay/directTransport.js';
import { InMemoryRelay } from '../src/vortex-relay/relay.js';

const HOUR = 3600 * 1000;
const DAY = 24 * HOUR;

const realNow = Date.now;
const realConsole = { log: console.log, warn: console.warn, error: console.error };
let offset = 0;
let logged = [];
const advance = (ms) => { offset += ms; };
beforeEach(() => {
  offset = 0;
  logged = [];
  Date.now = () => realNow() + offset;
  for (const k of Object.keys(realConsole)) console[k] = (...a) => logged.push(a.join(' '));
});
afterEach(() => { Date.now = realNow; Object.assign(console, realConsole); });

/** The shared relay, with a switch. */
class Net extends InMemoryRelay {
  down = false;
  async readFile(f) { if (this.down) return []; return super.readFile(f); } // what an offline Nostr query does
  async appendMessage(f, m) { if (this.down) throw new Error('offline'); return super.appendMessage(f, structuredClone(m)); }
  async writeFile(f, d) { if (this.down) throw new Error('offline'); return super.writeFile(f, d); }
  sent(env) { return (this.files.get(`inbox-${env}.json`) ?? []).filter((m) => !m.ackOf); }
  acks(env) { return (this.files.get(`inbox-${env}.json`) ?? []).filter((m) => m.ackOf); }
}

const tmpDir = () => fs.mkdtempSync(path.join(os.tmpdir(), 'vx-outbox-'));

/** One machine. Same `dir` = the same machine restarted. */
function machine(envName, net, { dir = tmpDir(), envNames = ['mac', 'pc'], ...opts } = {}) {
  const bridge = new VortexRelayBridge({
    envName, relay: net, envNames, ackDelayMs: 0,
    seenFile: path.join(dir, 'seen.json'), outboxDir: path.join(dir, 'outbox'), directoryCacheFile: path.join(dir, 'directory.json'), ...opts,
  });
  const got = [];
  bridge.localClient = { connected: true, send: (to, text, extra) => got.push({ ...extra, to, text }) };
  return {
    bridge, got, dir,
    texts: () => got.filter((m) => m.kind === 'vortex-relay-delivery').map((m) => m.text),
    errors: () => got.filter((m) => m.kind === 'vortex-relay-direct-error').map((m) => m.text),
    files: () => fs.readdirSync(path.join(dir, 'outbox')),
    say: (text, to = 'Bob@pc', from = 'Ana') => bridge._onLocalMessage({ kind: VORTEX_RELAY_DIRECT_KIND, from, to, text }),
    publish: () => bridge.publishSelf([{ agentName: envName === 'pc' ? 'Bob' : 'Ana', scopeText: 'x' }]),
    /** What the running process does every second or so. */
    async run() {
      await bridge.syncDirectory();
      await bridge._pollOnce();
      await bridge._flushAcks();
      bridge.outbox.tick();
      await Promise.all(bridge.outbox._flushing.values());
    },
  };
}

test('everything down, then back: all messages arrive, in order, once, and the outbox empties', async () => {
  const net = new Net();
  const mac = machine('mac', net), pc = machine('pc', net);
  await pc.publish(); await mac.publish();
  await mac.run(); await pc.run();

  net.down = true;
  for (const t of ['1', '2', '3']) await mac.say(t);
  for (let i = 0; i < 20; i++) { advance(60_000); await mac.run(); await pc.run(); }
  assert.deepEqual(pc.texts(), []);
  assert.equal(mac.files().length, 3, 'on disk while nothing works');

  net.down = false;
  await mac.run(); // the first sync that reads something is the network coming back: no waiting out the backoff
  await pc.run();
  assert.deepEqual(pc.texts(), ['1', '2', '3']);
  assert.equal(mac.files().length, 3, 'a relay taking it is not proof it arrived');
  await mac.run();
  assert.equal(mac.files().length, 0, 'acknowledged');
  for (let i = 0; i < 10; i++) { advance(DAY); await mac.run(); await pc.run(); }
  assert.deepEqual(pc.texts(), ['1', '2', '3']);
  assert.deepEqual(mac.errors(), []);
});

test('the message is on disk before the first attempt', async () => {
  const net = new Net();
  const mac = machine('mac', net);
  let onDisk = null;
  net.appendMessage = async () => { onDisk = mac.files().filter((f) => f.endsWith('.json')).length; };
  await mac.say('hello');
  assert.equal(onDisk, 1);
});

test('restart with messages pending: they go out, in order, with the ids they had', async () => {
  const net = new Net();
  const before = machine('mac', net);
  net.down = true;
  await before.say('1'); await before.say('2');
  const ids = before.bridge.outbox.entries('pc').map((e) => e.routed.id);

  const after = machine('mac', net, { dir: before.dir });
  net.down = false;
  await after.say('3');
  await after.run();
  const pc = machine('pc', net);
  await pc.run();
  assert.deepEqual(pc.texts(), ['1', '2', '3']);
  assert.deepEqual(pc.got.map((m) => m.id).slice(0, 2), ids, 'the agent sees the same id too');
});

test('restart between the send and the ack: still waiting for it, not sent again at once', async () => {
  const net = new Net();
  const before = machine('mac', net);
  await before.say('hello');
  const after = machine('mac', net, { dir: before.dir });
  await after.run();
  assert.equal(net.sent('pc').length, 1);
  const pc = machine('pc', net);
  await pc.run();
  await after.run();
  assert.equal(after.files().length, 0);
});

test('a half-written or damaged outbox file does not stop the others, nor is it deleted', async () => {
  const net = new Net();
  net.down = true;
  const before = machine('mac', net);
  await before.say('good');
  fs.writeFileSync(path.join(before.dir, 'outbox', '000000000000-x.json'), '{"seq":');
  const after = machine('mac', net, { dir: before.dir });
  assert.equal(after.bridge.outbox.size, 1);
  assert.ok(after.files().some((f) => f.endsWith('.bad')));
});

test('a relay that loses the message: sent again after a while, same id, delivered once', async () => {
  const net = new Net();
  const mac = machine('mac', net), pc = machine('pc', net);
  await mac.say('hello');
  const id = net.sent('pc')[0].id;
  net.files.delete('inbox-pc.json');
  advance(30 * 60_000); await mac.run();
  assert.equal(net.sent('pc').length, 0, 'not yet');
  advance(HOUR); await mac.run();
  assert.deepEqual(net.sent('pc').map((m) => [m.id, m.attempt]), [[id, 2]]);
  await pc.run(); await mac.run();
  assert.deepEqual(pc.texts(), ['hello']);
  assert.equal(mac.files().length, 0);
});

test('a lost ack: the repeat is not delivered again, but it is acknowledged again', async () => {
  const net = new Net();
  const mac = machine('mac', net), pc = machine('pc', net);
  await mac.say('hello');
  await pc.run();
  assert.equal(net.acks('mac').length, 1);
  await pc.run(); await pc.run();
  assert.equal(net.acks('mac').length, 1, 'reading the same store again does not repeat the ack');
  net.files.delete('inbox-mac.json');

  const pcRestarted = machine('pc', net, { dir: pc.dir });
  await pcRestarted.run();
  assert.equal(net.acks('mac').length, 0, 'nor does a restart');
  advance(2 * HOUR); await mac.run(); // gives up waiting, sends again
  await pcRestarted.run(); await mac.run();
  assert.deepEqual([...pc.texts(), ...pcRestarted.texts()], ['hello']);
  assert.equal(mac.files().length, 0);
});

test('a new PC, paired but never seen, turned on two days later receives everything', async () => {
  const net = new Net();
  const mac = machine('mac', net);
  await mac.publish(); await mac.run();
  await mac.say('welcome'); await mac.say('second', 'Anyone@pc');
  assert.deepEqual(mac.errors(), [], 'not in the directory yet is not an error');
  for (let i = 0; i < 48; i++) { advance(HOUR); await mac.run(); }

  const pc = machine('pc', net, { enrolledAt: Date.now() - 2 * DAY });
  await pc.publish();
  await pc.run(); await mac.run();
  assert.deepEqual(pc.got.map((m) => [m.to, m.text]), [['Bob', 'welcome'], ['Anyone', 'second']]);
  assert.equal(mac.files().length, 0);
});

test('a new PC that does not know when it joined still gets them, once the sender repeats', async () => {
  const net = new Net();
  const mac = machine('mac', net);
  await mac.say('hello');
  advance(30 * 60_000);
  const pc = machine('pc', net); // first run, no pairing date: drops what is older than 10 min
  await pc.run();
  assert.deepEqual(pc.texts(), []);
  advance(HOUR);
  await mac.run(); await pc.run(); await mac.run();
  assert.deepEqual(pc.texts(), ['hello']);
  assert.equal(mac.files().length, 0);
});

test('an older version, which sends no acks: done once the relay takes it, never repeated', async () => {
  const net = new Net();
  const mac = machine('mac', net);
  await mac.say('before knowing anything about it');
  assert.equal(mac.files().length, 1);
  await net.writeFile('directory-pc.json', { envName: 'pc', agents: [{ agentName: 'Bob', scopeText: 'x' }], updatedAt: Date.now() });
  await mac.run();
  assert.equal(mac.files().length, 0);
  await mac.say('after');
  assert.equal(mac.files().length, 0);
  for (let i = 0; i < 40; i++) { advance(DAY); await mac.run(); }
  assert.equal(net.sent('pc').length, 2);
  assert.deepEqual(mac.errors(), []);

  net.down = true;
  await mac.say('offline');
  assert.equal(mac.files().length, 1, 'what never left is kept for an old version too');
  net.down = false;
  advance(3000); await mac.run();
  assert.equal(net.sent('pc').length, 3);
});

test('an older version receiving an ack or a message with the new fields: nothing odd reaches its agents', async () => {
  // The delivery loop of the version before acks, word for word in effect.
  const net = new Net();
  const mac = machine('mac', net), pc = machine('pc', net);
  await mac.say('hello');
  await pc.run();
  const delivered = [];
  for (const m of net.acks('mac')) for (const agent of m.agentNames) delivered.push(agent);
  assert.deepEqual(delivered, []);
});

test('never delivered in 30 days: the sender is told, and only then is it dropped', async () => {
  const net = new Net();
  const mac = machine('mac', net);
  net.down = true;
  await mac.say('important');
  advance(29 * DAY); await mac.run();
  assert.deepEqual(mac.errors(), []);
  advance(2 * DAY);
  mac.bridge.localClient.connected = false;
  await mac.run();
  assert.equal(mac.files().length, 1, 'kept until the sender can be told');
  mac.bridge.localClient.connected = true;
  await mac.run();
  assert.equal(mac.files().length, 0);
  assert.equal(mac.errors().length, 1);
  assert.match(mac.errors()[0], /not delivered: pc could not be reached in 30 days.*Bob@pc.*important/);
  assert.equal(mac.got[0].to, 'Ana');
});

test('taken by a relay but never confirmed in 30 days: the sender is told that too', async () => {
  const net = new Net();
  const mac = machine('mac', net);
  await mac.say('hello');
  advance(31 * DAY); await mac.run();
  assert.match(mac.errors()[0], /never confirmed/);
});

test('outbox full: the new message is refused with a notice, the ones waiting stay', async () => {
  const net = new Net();
  net.down = true;
  const mac = machine('mac', net, { outboxOpts: { cap: 2 } });
  for (const t of ['1', '2', '3']) await mac.say(t);
  assert.deepEqual(mac.bridge.outbox.entries('pc').map((e) => e.routed.text), ['1', '2']);
  assert.match(mac.errors()[0], /not sent: 2 messages are already waiting for pc.*"3"/);
});

test('a name the other machine does not list: kept and sent, and the sender is told which names exist', async () => {
  const net = new Net();
  const mac = machine('mac', net), pc = machine('pc', net);
  const notices = () => mac.got.filter((m) => m.kind === 'vortex-relay-direct-notice');
  await mac.say('too early to know', 'Bbo@pc');
  assert.equal(notices().length, 0, 'no directory yet: nothing to compare against');

  await pc.bridge.publishSelf(['System', 'Zoe', 'Bob'].map((agentName) => ({ agentName, scopeText: 'x' })));
  await mac.run();
  net.down = true;
  await mac.say('typo', 'Bbo@pc/shell');
  assert.equal(notices().length, 1);
  assert.equal(notices()[0].to, 'Ana');
  assert.equal(notices()[0].known[0], 'Bob', 'closest first');
  assert.match(notices()[0].text, /pc lists no agent named "Bbo".*kept.*Bob, .*System/);
  assert.deepEqual(mac.errors(), [], 'not a rejection');

  await mac.say('again', 'Bbo@pc');
  assert.equal(notices().length, 1, 'not on every message');
  advance(2 * HOUR);
  await mac.say('later', 'Bbo@pc');
  assert.equal(notices().length, 2);
  await mac.say('right', 'Bob@pc');
  assert.equal(notices().length, 2);

  net.down = false;
  await mac.run(); await pc.run();
  assert.deepEqual(pc.got.map((m) => [m.to, m.text]), [['Bbo', 'too early to know'], ['Bbo', 'typo'], ['Bbo', 'again'], ['Bbo', 'later'], ['Bob', 'right']]);
});

test('a name not listed and the outbox full: only the refusal, not a notice saying it was kept', async () => {
  const net = new Net();
  const mac = machine('mac', net, { outboxOpts: { cap: 1 } }), pc = machine('pc', net);
  await pc.publish(); await mac.run();
  net.down = true;
  await mac.say('1'); await mac.say('2', 'Bbo@pc');
  assert.equal(mac.errors().length, 1);
  assert.equal(mac.got.length, 1);
});

test('an environment that is not paired is refused; so is an unknown bare name', async () => {
  const net = new Net();
  const mac = machine('mac', net);
  await mac.say('x', 'Bob@stranger');
  await mac.say('x', 'Nobody');
  assert.match(mac.errors()[0], /"stranger" is not paired/);
  assert.match(mac.errors()[1], /no agent named "Nobody"/);
  assert.equal(mac.files().length, 0);
});

test('unpaired while messages wait: nothing is sent to it, they stay', async () => {
  const net = new Net();
  let envs = ['mac', 'pc'];
  const mac = machine('mac', net, { envNames: () => envs });
  net.down = true;
  await mac.say('hello');
  net.down = false;
  envs = ['mac'];
  advance(HOUR); await mac.run();
  assert.equal(net.sent('pc').length, 0);
  assert.equal(mac.files().length, 1);
});

test('retries wait longer each time; waking up retries at once', async () => {
  const net = new Net();
  const mac = machine('mac', net);
  net.down = true;
  let tries = 0;
  const append = net.appendMessage.bind(net);
  net.appendMessage = (...a) => { tries++; return append(...a); };
  await mac.say('hello');
  const tick = async () => { mac.bridge.outbox.tick(); await Promise.all(mac.bridge.outbox._flushing.values()); };
  for (let s = 0; s < 3600; s++) { advance(1000); await tick(); }
  assert.ok(tries > 10 && tries < 30, `${tries} tries in an hour`);

  net.down = false;
  mac.bridge.outbox.entries('pc')[0].nextAt = Date.now() + 5 * 60_000;
  advance(1000); await tick();
  assert.equal(net.sent('pc').length, 0);
  advance(60_000); await tick(); // a minute between two ticks: the Mac slept
  assert.equal(net.sent('pc').length, 1);
});

test('a message no relay accepts does not block the ones behind it forever', async () => {
  const net = new Net();
  const mac = machine('mac', net), pc = machine('pc', net);
  const append = net.appendMessage.bind(net);
  net.appendMessage = async (f, m) => { if (m.text === 'huge') throw new Error('event too large'); return append(f, m); };
  await mac.say('huge'); await mac.say('normal');
  for (let i = 0; i < 12; i++) { advance(20_000); await mac.run(); }
  await pc.run();
  assert.deepEqual(pc.texts(), ['normal']);
  assert.deepEqual(mac.bridge.outbox.entries('pc').map((e) => e.routed.text), ['huge', 'normal']);
});

test('one machine down does not hold up another', async () => {
  const net = new Net();
  const mac = machine('mac', net, { envNames: ['mac', 'pc', 'other'] });
  const append = net.appendMessage.bind(net);
  net.appendMessage = async (f, m) => { if (f.includes('-pc')) throw new Error('no'); return append(f, m); };
  await mac.say('a'); await mac.say('b', 'Eva@other');
  assert.equal(net.sent('other').length, 1);
});

test('names still resolve when vortexia starts with no network', async () => {
  const net = new Net();
  const pc = machine('pc', net), before = machine('mac', net);
  await pc.publish(); await before.run();
  net.down = true;
  const after = machine('mac', net, { dir: before.dir });
  await after.say('hello', 'Bob'); // bare name
  assert.deepEqual(after.errors(), []);
  assert.equal(after.files().length, 1);
});

test('a scope intent to another environment also goes through the outbox', async () => {
  const net = new Net();
  net.down = true;
  const mac = machine('mac', net, { directory: [{ envName: 'pc', agentName: 'Bob', scopeText: 'weather rain wind' }], matchOpts: { embedder: (await import('../src/vortex-relay/embeddings.js')).bagOfWordsEmbedder } });
  await mac.bridge._onLocalMessage({ kind: 'vortex-relay-intent', from: 'Ana', intent: 'weather rain wind', text: 'umbrella?' });
  assert.equal(mac.files().length, 1);
});

// ── with real (local, throwaway) brokers: the direct path ──

let port = 20800;
async function live(envName, net, opts = {}) {
  const broker = await startBroker({ mqttPort: port++, wsPort: port++ });
  const m = machine(envName, net, opts);
  const agent = new VortexiaClient({ port: broker.mqttPort });
  await agent.register(envName === 'pc' ? 'Bob' : 'Ana');
  const inbox = [];
  agent.on('message', (e) => inbox.push(e));
  const gateway = new VortexiaClient({ port: broker.mqttPort });
  await gateway.register(`${envName}-gateway`, { mailbox: true });
  m.bridge.attach(gateway);
  return { ...m, broker, inbox, close: async () => { m.bridge.stop(); await agent.close(); await gateway.close(); await broker.close(); } };
}
async function until(what, check, ms = 5000) {
  const end = realNow() + ms;
  while (!check()) {
    if (realNow() > end) assert.fail(`timed out: ${what}`);
    await new Promise((r) => setTimeout(r, 20));
  }
}

test('direct connection whose confirmation is lost: the relay copy is not delivered twice', async () => {
  const net = new Net();
  const mac = await live('mac', net), pc = await live('pc', net);
  const direct = new DirectMqttTransport({ envName: 'pc', host: 'localhost', mqttPort: pc.broker.mqttPort });
  try {
    await pc.publish(); await mac.bridge.syncDirectory();
    const send = direct.send.bind(direct);
    direct.send = async (...a) => { await send(...a); throw new Error('no ack from broker'); };
    await mac.bridge.attachDirectTransport('pc', direct);
    await mac.say('hello');
    assert.equal(net.sent('pc').length, 1, 'fell back to the relay');
    await until('direct copy', () => pc.inbox.length);
    await pc.bridge._pollOnce();
    await new Promise((r) => setTimeout(r, 100));
    assert.deepEqual(pc.inbox.map((e) => [e.text, e.from, e.transport]), [['hello', 'Ana@mac', 'lan-direct']]);
  } finally { await direct.disconnect(); await mac.close(); await pc.close(); }
});

test('the other machine shows up on the LAN: what waited goes straight there, in order, and is acknowledged', async () => {
  const net = new Net();
  const mac = await live('mac', net), pc = await live('pc', net);
  const toPc = new DirectMqttTransport({ envName: 'pc', host: 'localhost', mqttPort: pc.broker.mqttPort });
  const toMac = new DirectMqttTransport({ envName: 'mac', host: 'localhost', mqttPort: mac.broker.mqttPort });
  try {
    await pc.publish(); await mac.publish();
    await mac.bridge.syncDirectory(); await pc.bridge.syncDirectory();
    await mac.say('1'); // the relay has it, pc hasn't read it
    net.down = true;
    await mac.say('2'); await mac.say('3');
    await pc.bridge.attachDirectTransport('mac', toMac);
    await mac.bridge.attachDirectTransport('pc', toPc);
    await until('acks over the LAN', () => mac.files().length === 0);
    net.down = false;
    await pc.bridge._pollOnce();
    await new Promise((r) => setTimeout(r, 100));
    assert.deepEqual(pc.inbox.map((e) => e.text), ['1', '2', '3']);
  } finally { await toPc.disconnect(); await toMac.disconnect(); await mac.close(); await pc.close(); }
});

test('an older version on the LAN gets it straight in the agent\'s inbox, with the message\'s id', async () => {
  const net = new Net();
  const mac = await live('mac', net), pc = await live('pc', net);
  const direct = new DirectMqttTransport({ envName: 'pc', host: 'localhost', mqttPort: pc.broker.mqttPort });
  try {
    await net.writeFile('directory-pc.json', { agents: [{ agentName: 'Bob', scopeText: 'x' }], updatedAt: Date.now() });
    await mac.bridge.syncDirectory();
    await mac.bridge.attachDirectTransport('pc', direct);
    let id;
    const send = direct.send.bind(direct);
    direct.send = (to, text, extra) => { id = extra.id; assert.equal(to, 'Bob'); return send(to, text, extra); };
    await mac.say('hello');
    await until('delivery', () => pc.inbox.length);
    assert.ok(id);
    assert.equal(pc.inbox[0].id, id);
    assert.equal(mac.files().length, 0);
  } finally { await direct.disconnect(); await mac.close(); await pc.close(); }
});
