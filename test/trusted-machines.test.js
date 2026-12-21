// Trusted machines (LAS ADR 0011): one invitation code, and rules for which
// agent talks with which. Machines are simulated: two keys, two friends
// stores, and the paths between them are functions.
import './helpers/isolate.js';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { generateSecretKey, getPublicKey } from 'nostr-tools';
import { FriendsStore, normalizeRules, OPEN_RULES } from '../src/vortex-relay/friends.js';
import { PairingManager, encryptEventTo, openEvent, parsePairUri } from '../src/vortex-relay/pairing.js';
import { MachineJoiner } from '../src/vortex-relay/join.js';
import { handleFriendsControl, handlePairControl, FRIENDS_RULES_TOPIC, PAIR_REDEEM_TOPIC, PAIR_START_TOPIC } from '../src/vortex-relay/control.js';
import { BrokerAuthenticator } from '../src/auth.js';
import { VortexRelayBridge, VORTEX_RELAY_DIRECT_KIND } from '../src/vortex-relay/bridge.js';
import { InMemoryRelay } from '../src/vortex-relay/relay.js';

const tmp = () => fs.mkdtempSync(path.join(os.tmpdir(), 'vx-trust-'));
const quiet = { info() {}, warn() {}, error() {} };
const HOUR = 3_600_000;

function side(envName, dir = tmp()) {
  const secretKey = generateSecretKey();
  const friends = new FriendsStore({ file: path.join(dir, 'friends.json') });
  return { envName, dir, secretKey, pubkey: getPublicKey(secretKey), friends };
}

function inviterOf(s, opts = {}) {
  return new PairingManager({ envName: s.envName, secretKey: s.secretKey, friends: s.friends, stateFile: path.join(s.dir, 'invitations.json'), endpoints: () => ({ lan: ['10.0.0.5:9023'] }), ...opts });
}

/** The inviter's side of the LAN path: its device gateway, as plain functions. */
function lanTo(pairing) {
  return async (url, init = {}) => {
    const answer = (status, body) => ({ status, json: async () => body });
    if (init.method === 'POST') {
      const event = JSON.parse(init.body);
      try {
        const payload = await openEvent(pairing.secretKey, event);
        return answer(202, { sessionId: pairing.handleRequest(event, payload) });
      } catch (err) { return answer(409, { error: err.message }); }
    }
    await new Promise((r) => setTimeout(r, 5));
    const st = pairing.status(decodeURIComponent(url.split('/pair/')[1]));
    return answer(st.state === 'paired' ? 200 : ['waiting', 'pending'].includes(st.state) ? 202 : 410, st);
  };
}

/** The relay path: the request reaches the inviter whenever `deliver` is called (it may be off). */
function relayBetween(joinerSide, pairing) {
  const queue = [];
  let joiner;
  return {
    attach(j) { joiner = j; },
    publish: async (pubkey, payload) => { queue.push(await encryptEventTo(joinerSide.secretKey, pubkey, payload)); },
    async deliver() {
      for (const event of queue.splice(0)) {
        let sessionId;
        try { sessionId = pairing.handleRequest(event, await openEvent(pairing.secretKey, event)); } catch (err) {
          joiner.handlePayload(event.pubkey === joinerSide.pubkey ? getPublicKey(pairing.secretKey) : null, { type: 'error', error: err.message });
          continue;
        }
        await new Promise((r) => setTimeout(r, 10));
        const st = pairing.status(sessionId);
        if (st.event) await joiner.handleReply(st.event);
      }
    },
  };
}

test('an invitation for a machine lasts up to 24 h, carries its expiry, and survives a restart', async () => {
  const home = side('ba-mac');
  const p = inviterOf(home);
  const { uri, expiresAt, sessionId } = await p.start({ role: 'env', autoAccept: true, rules: [{ local: 'Coach', remote: '*' }] });
  assert.ok(Math.abs(expiresAt - Date.now() - 24 * HOUR) < 5000, 'default is the 24 h maximum');
  assert.equal(parsePairUri(uri).expiresAt, expiresAt);
  const longer = await p.start({ role: 'env', ttlMs: 48 * HOUR });
  assert.ok(longer.expiresAt - Date.now() <= 24 * HOUR);
  const phone = await p.start({ role: 'device', ttlMs: 24 * HOUR });
  assert.ok(phone.expiresAt - Date.now() <= 15 * 60_000, 'a phone QR keeps its 15 min');
  await assert.rejects(p.start({ role: 'device', autoAccept: true }), /autoAccept is for machine/);

  const after = inviterOf(home);
  assert.equal(after.status(sessionId).state, 'waiting');
  assert.equal(after.status(phone.sessionId), null, 'only machine invitations are kept');
});

test('joining over the LAN: both sides become env friends, the joiner pastes nothing back', async () => {
  const home = side('ba-mac'), pc = side('joel-win');
  const pairing = inviterOf(home);
  const events = [];
  const { uri } = await pairing.start({ role: 'env', autoAccept: true, rules: [{ local: 'Coach', remote: '*' }] });
  const joiner = new MachineJoiner({ envName: pc.envName, secretKey: pc.secretKey, friends: pc.friends, fetchImpl: lanTo(pairing), onEvent: (e) => events.push(e), logger: quiet });
  const result = await joiner.redeem({ uri, rules: [{ local: '*', remote: 'Coach' }] });
  assert.equal(result.ok, true);
  assert.equal(result.state, 'paired');
  assert.equal(result.envName, 'ba-mac');
  assert.deepEqual(home.friends.get('joel-win').rules, [{ local: 'Coach', remote: '*' }]);
  assert.equal(home.friends.get('joel-win').pubkey, pc.pubkey);
  assert.deepEqual(pc.friends.get('ba-mac').rules, [{ local: '*', remote: 'Coach' }]);
  assert.equal(pc.friends.get('ba-mac').pubkey, home.pubkey);
  assert.deepEqual(events, [{ type: 'joined', envName: 'ba-mac' }]);
});

test('the inviter is off when the code is used: the join waits, across a restart, and completes when it answers', async () => {
  const home = side('ba-mac'), pc = side('joel-win');
  const pairing = inviterOf(home);
  const { uri } = await pairing.start({ role: 'env', autoAccept: true });
  const relay = relayBetween(pc, pairing);
  const stateFile = path.join(pc.dir, 'joins.json');
  const first = new MachineJoiner({ envName: pc.envName, secretKey: pc.secretKey, friends: pc.friends, publish: relay.publish, fetchImpl: null, stateFile, waitMs: 50, logger: quiet });
  const result = await first.redeem({ uri });
  assert.deepEqual([result.ok, result.state], [true, 'waiting']);
  assert.equal(pc.friends.get('ba-mac'), null);

  const events = [];
  const restarted = new MachineJoiner({ envName: pc.envName, secretKey: pc.secretKey, friends: pc.friends, fetchImpl: null, stateFile, onEvent: (e) => events.push(e), logger: quiet });
  assert.deepEqual(restarted.waiting().map((w) => w.envName), ['ba-mac']);
  relay.attach(restarted);
  await relay.deliver(); // the inviter comes on and reads its relays
  assert.ok(pc.friends.get('ba-mac'));
  assert.ok(home.friends.get('joel-win'));
  assert.deepEqual(rulesOf(home, 'joel-win'), OPEN_RULES, 'no rules chosen: everyone with everyone');
  assert.deepEqual(events, [{ type: 'joined', envName: 'ba-mac' }]);
  assert.deepEqual(restarted.waiting(), []);
});
const rulesOf = (s, env) => s.friends.rulesOf(env);

test('a code works once; an expired, a phone or an own code is refused with a reason', async () => {
  const home = side('ba-mac'), pc = side('pc'), other = side('other');
  const pairing = inviterOf(home);
  const { uri } = await pairing.start({ role: 'env', autoAccept: true });
  const join = (s, u) => new MachineJoiner({ envName: s.envName, secretKey: s.secretKey, friends: s.friends, fetchImpl: lanTo(pairing), logger: quiet }).redeem({ uri: u });
  assert.equal((await join(pc, uri)).ok, true);
  const again = await join(other, uri);
  assert.equal(again.ok, false);
  assert.match(again.error, /unknown or used token/);
  assert.equal(home.friends.get('other'), null);

  assert.match((await join(pc, (await pairing.start({ role: 'device' })).uri)).error, /pairs a phone/);
  assert.match((await join(home, (await pairing.start({ role: 'env' })).uri)).error, /made on this machine/);
  const shortLived = await pairing.start({ role: 'env', ttlMs: 30_000 });
  const late = new MachineJoiner({ envName: 'x', secretKey: other.secretKey, friends: other.friends, fetchImpl: lanTo(pairing), now: () => Date.now() + 60_000, logger: quiet });
  assert.match((await late.redeem({ uri: shortLived.uri })).error, /expired/);
  assert.match((await late.redeem({ uri: 'hello' })).error, /not a vxpair/);
});

test('without autoAccept a machine invitation still waits for a human decision', async () => {
  const home = side('ba-mac'), pc = side('pc');
  const pairing = inviterOf(home);
  const { uri } = await pairing.start({ role: 'env' });
  const r = await new MachineJoiner({ envName: 'pc', secretKey: pc.secretKey, friends: pc.friends, fetchImpl: lanTo(pairing), waitMs: 300, logger: quiet }).redeem({ uri });
  assert.equal(r.state, 'waiting');
  assert.equal(pairing.pending()[0].envName, 'pc');
  assert.equal(home.friends.get('pc'), null);
});

test('an answer signed by the right key but naming another machine is not believed', async () => {
  const home = side('ba-mac'), pc = side('pc');
  const pairing = inviterOf(home);
  const { uri } = await pairing.start({ role: 'env' });
  const joiner = new MachineJoiner({ envName: 'pc', secretKey: pc.secretKey, friends: pc.friends, publish: async () => {}, fetchImpl: null, waitMs: 20, logger: quiet });
  await joiner.redeem({ uri });
  const forged = await encryptEventTo(home.secretKey, pc.pubkey, { type: 'PAIR_ACK', homeEnvName: 'someone-else' });
  await joiner.handleReply(forged);
  assert.equal(pc.friends.get('someone-else'), null);
  assert.equal(pc.friends.get('ba-mac'), null);
});

test('control topics: start with autoAccept and rules, redeem, set rules', async () => {
  const home = side('ba-mac'), pc = side('pc');
  const pairing = inviterOf(home);
  const started = await handlePairControl(pairing, PAIR_START_TOPIC, { id: 1, role: 'env', autoAccept: true, rules: [{ local: 'dev-LAS', remote: 'System' }] });
  assert.equal(started.ok, true);
  const joiner = new MachineJoiner({ envName: 'pc', secretKey: pc.secretKey, friends: pc.friends, fetchImpl: lanTo(pairing), logger: quiet });
  const redeemed = await handlePairControl(inviterOf(pc), PAIR_REDEEM_TOPIC, { id: 2, uri: started.uri }, joiner);
  assert.deepEqual([redeemed.id, redeemed.ok, redeemed.envName, redeemed.state], [2, true, 'ba-mac', 'paired']);

  const set = handleFriendsControl(home.friends, FRIENDS_RULES_TOPIC, { id: 3, envName: 'pc', rules: [{ local: 'Coach', remote: '*' }, { local: 'Coach', remote: '*' }] });
  assert.deepEqual(set, { id: 3, ok: true, envName: 'pc', rules: [{ local: 'Coach', remote: '*' }] });
  assert.equal(handleFriendsControl(home.friends, FRIENDS_RULES_TOPIC, { id: 4, envName: 'nobody', rules: [] }).error, 'unknown friend');
  assert.match(handleFriendsControl(home.friends, FRIENDS_RULES_TOPIC, { id: 5, envName: 'pc', rules: [{ local: 'a b', remote: '*' }] }).error, /invalid rule/);
  assert.match(handleFriendsControl(home.friends, FRIENDS_RULES_TOPIC, { id: 6, envName: 'pc', rules: 'all' }).error, /must be an array/);
});

test('rules in the store: defaults, validation, the public list, phones untouched', () => {
  const s = side('ba-mac');
  const pk = (n) => n.toString(16).padStart(64, '0');
  s.friends.add({ envName: 'uy-mac', pubkey: pk(1) });
  s.friends.add({ envName: 'phone', pubkey: pk(2), role: 'device' });
  s.friends.add({ envName: 'javier', pubkey: pk(3), rules: [] });
  assert.deepEqual(s.friends.rulesOf('uy-mac'), OPEN_RULES, 'an existing friend: everyone with everyone');
  assert.equal(s.friends.allows('uy-mac', 'Anyone', 'Anybody'), true);
  assert.equal(s.friends.allows('javier', 'Coach', 'Javier'), false, 'linked but silent');
  assert.equal(s.friends.allows('not-a-friend', 'a', 'b'), true, 'configured by env var only: no rules to apply');
  assert.throws(() => s.friends.setRules('phone', []), /rules are for machines/);

  s.friends.setRules('javier', [{ local: 'Coach', remote: '*' }]);
  assert.equal(s.friends.allows('javier', 'Coach', 'Javier'), true);
  assert.equal(s.friends.allows('javier', 'System', 'Javier'), false);
  s.friends.add({ envName: 'javier', pubkey: pk(4) }); // re-paired
  assert.deepEqual(s.friends.rulesOf('javier'), [{ local: 'Coach', remote: '*' }], 'a re-pair keeps the rules');
  s.friends.revoke('javier');
  assert.equal(s.friends.allows('javier', 'Coach', 'Javier'), false);

  const pub = Object.fromEntries(s.friends.toPublic().map((f) => [f.envName, f]));
  assert.deepEqual(pub['uy-mac'].rules, OPEN_RULES);
  assert.equal('rules' in pub.phone, false);
  assert.equal(pub['uy-mac'].fingerprint, '0000·0000·0000·0000');
  assert.equal(JSON.stringify(pub).includes(pk(1)), false, 'no keys');
  assert.deepEqual(normalizeRules([{ local: ' Coach ', remote: '*' }]), [{ local: 'Coach', remote: '*' }]);
});

// ── enforcement in vortex-relay ──

function machine(envName, relay, rules) {
  const store = { allows: (env, local, remote) => (rules[env] ?? []).some((r) => (r.local === '*' || r.local === local) && (r.remote === '*' || r.remote === remote)) };
  const bridge = new VortexRelayBridge({ envName, relay, envNames: ['mac', 'pc'], ackDelayMs: 0, allows: store.allows.bind(store) });
  const got = [];
  bridge.localClient = { connected: true, send: (to, text, extra) => got.push({ ...extra, to, text }) };
  return {
    bridge, got, rules,
    delivered: () => got.filter((m) => m.kind === 'vortex-relay-delivery').map((m) => `${m.to}<-${m.from}: ${m.text}`),
    errors: () => got.filter((m) => m.kind === 'vortex-relay-direct-error').map((m) => `${m.to}: ${m.text}`),
    say: (from, to, text) => bridge._onLocalMessage({ kind: VORTEX_RELAY_DIRECT_KIND, from, to, text }),
    async run() { await bridge._pollOnce(); await bridge._flushAcks(); bridge.outbox.tick(); await Promise.all(bridge.outbox._flushing.values()); },
  };
}

test('outgoing: a pair my rules do not allow is not sent, and the sender is told at once', async () => {
  const relay = new InMemoryRelay();
  const mac = machine('mac', relay, { pc: [{ local: 'Coach', remote: '*' }] });
  await mac.say('System', 'Bob@pc', 'hi');
  await mac.say('Coach', 'Bob@pc', 'hello');
  assert.deepEqual(mac.errors(), ["System: not sent: mac's rules for pc don't let System and Bob@pc exchange messages"]);
  assert.deepEqual((await relay.readFile('inbox-pc.json')).map((m) => m.text), ['hello']);
});

test('incoming: refused where it arrives, the sender is told, and it is not sent again', async () => {
  const relay = new InMemoryRelay();
  const mac = machine('mac', relay, { pc: [{ local: '*', remote: '*' }] });
  const pc = machine('pc', relay, { mac: [{ local: 'Bob', remote: 'Coach' }] });
  await mac.say('System', 'Bob@pc', 'from System');
  await mac.say('Coach', 'Bob@pc', 'from Coach');
  await pc.run(); await mac.run(); await pc.run(); await mac.run();
  assert.deepEqual(pc.delivered(), ['Bob<-Coach@mac: from Coach']);
  assert.deepEqual(mac.errors(), ["System: pc refused this message: its rules for mac don't let Bob (on pc) and System (on mac) exchange messages"]);
  assert.equal(mac.bridge.outbox.size, 0, 'both acknowledged: nothing waits to be sent again');
  assert.equal(pc.bridge.outbox.size, 0);
});

test('a refusal for a message we never sent is not passed to any agent', async () => {
  const relay = new InMemoryRelay();
  const mac = machine('mac', relay, { pc: [{ local: '*', remote: '*' }] });
  await relay.appendMessage('inbox-mac.json', { id: 'x', refusalOf: 'never-sent', from: 'vortex-relay', agentNames: ['System'], text: 'fake', routedFrom: 'pc', ts: Date.now() });
  const warn = console.warn; console.warn = () => {};
  try { await mac.run(); } finally { console.warn = warn; }
  assert.deepEqual(mac.got, []);
});

test('rules tightened while a message waited in the outbox: it is not sent, the sender is told', async () => {
  const relay = new InMemoryRelay();
  const rules = { pc: [{ local: '*', remote: '*' }] };
  const mac = machine('mac', relay, rules);
  const append = relay.appendMessage.bind(relay);
  relay.appendMessage = async () => { throw new Error('offline'); };
  const warn = console.warn; console.warn = () => {};
  try {
    await mac.say('System', 'Bob@pc', 'later');
    rules.pc = [];
    relay.appendMessage = append;
    mac.bridge.outbox.kick();
    await Promise.all(mac.bridge.outbox._flushing.values());
  } finally { console.warn = warn; }
  assert.deepEqual(await relay.readFile('inbox-pc.json'), []);
  assert.equal(mac.errors().length, 1);
  assert.equal(mac.bridge.outbox.size, 0);
});

test('LAN: an older machine publishing straight into an agent inbox is held to the same rules', () => {
  const friends = { allows: (env, local, remote) => env === 'uy-mac' && local === 'Coach' && remote === 'System' };
  const auth = new BrokerAuthenticator({ envName: 'ba-mac', friends, mode: 'enforce' });
  const client = { vxFriend: { envName: 'uy-mac', role: 'env' } };
  const env = (from) => Buffer.from(JSON.stringify({ from, text: 'x' }));
  assert.equal(auth.allowsInboxPublish(client, 'Coach', env('System@uy-mac')), true);
  assert.equal(auth.allowsInboxPublish(client, 'Monkey', env('System')), false);
  assert.equal(auth.allowsInboxPublish(client, 'ba-mac-gateway', env('System')), true, 'the bridge checks its own hand-off');
  assert.equal(auth.allowsInboxPublish({}, 'Monkey', env('x')), true, 'local clients are not machines');
});

test('over Nostr, with the real relay links on both machines', async () => {
  const { DeviceRelayLink } = await import('../src/vortex-relay/deviceRelay.js');
  const subs = [], events = [];
  const pool = {
    subscribeMany(_r, filter, { onevent }) { const s = { filter, onevent }; subs.push(s); for (const e of events) if (filter['#p']?.some((p) => e.tags.some((t) => t[0] === 'p' && t[1] === p))) onevent(e); return { close() {} }; },
    async querySync() { return []; },
    publish(_r, e) { events.push(e); for (const s of subs) if (s.filter['#p']?.some((p) => e.tags.some((t) => t[0] === 'p' && t[1] === p))) setTimeout(() => s.onevent(e), 1); return [Promise.resolve('ok')]; },
    destroy() {},
  };
  const home = side('ba-mac'), pc = side('joel-win');
  const pairing = inviterOf(home);
  const homeLink = await new DeviceRelayLink({ gateway: {}, pairing, friends: home.friends, secretKey: home.secretKey, relays: ['wss://r'], stateFile: path.join(home.dir, 's.json'), pool, logger: quiet }).start();
  const joiner = new MachineJoiner({ envName: 'joel-win', secretKey: pc.secretKey, friends: pc.friends, fetchImpl: null, logger: quiet });
  const pcLink = new DeviceRelayLink({ gateway: {}, friends: pc.friends, secretKey: pc.secretKey, relays: ['wss://r'], stateFile: path.join(pc.dir, 's.json'), pool, logger: quiet });
  pcLink.joiner = joiner;
  joiner.publish = (pk, payload) => pcLink.publishTo(pk, payload);
  await pcLink.start();
  try {
    const { uri } = await pairing.start({ role: 'env', autoAccept: true, rules: [{ local: 'Coach', remote: '*' }] });
    const r = await joiner.redeem({ uri });
    assert.deepEqual([r.ok, r.state], [true, 'paired']);
    assert.equal(home.friends.get('joel-win').pubkey, pc.pubkey);
    assert.equal(pc.friends.get('ba-mac').pubkey, home.pubkey);
  } finally { homeLink.close(); pcLink.close(); }
});

test('a code can carry fields vortexia does not know (LAS adds a=<agent>)', async () => {
  const { uri } = await inviterOf(side('ba-mac')).start({ role: 'env' });
  assert.deepEqual(parsePairUri(`${uri}&a=Coach&zz=1`), parsePairUri(uri));
});

test('a code does not let its holder take the name of a machine already trusted', async () => {
  const home = side('ba-mac'), uy = side('uy-mac'), impostor = side('uy-mac');
  home.friends.add({ envName: 'uy-mac', pubkey: uy.pubkey });
  const pairing = inviterOf(home);
  const { uri } = await pairing.start({ role: 'env', autoAccept: true, rules: [{ local: 'Coach', remote: '*' }], rulesMode: 'merge' });
  const join = (s) => new MachineJoiner({ envName: s.envName, secretKey: s.secretKey, friends: s.friends, fetchImpl: lanTo(pairing), logger: quiet }).redeem({ uri });
  const r = await join(impostor);
  assert.equal(r.ok, false);
  assert.match(r.error, /already paired with another key/);
  assert.equal(home.friends.get('uy-mac').pubkey, uy.pubkey);
  assert.deepEqual(home.friends.rulesOf('uy-mac'), OPEN_RULES);
  assert.equal((await join(side('javier'))).ok, true, 'the code was not spent');
});

test('nor does a code made by someone else replace a machine I already trust', async () => {
  const uy = side('uy-mac'), impostor = side('uy-mac'), me = side('ba-mac');
  me.friends.add({ envName: 'uy-mac', pubkey: uy.pubkey });
  const pairing = inviterOf(impostor);
  const { uri } = await pairing.start({ role: 'env', autoAccept: true });
  const r = await new MachineJoiner({ envName: 'ba-mac', secretKey: me.secretKey, friends: me.friends, fetchImpl: lanTo(pairing), logger: quiet }).redeem({ uri });
  assert.equal(r.ok, false);
  assert.match(r.error, /already paired with another key/);
  assert.equal(me.friends.get('uy-mac').pubkey, uy.pubkey);
  assert.equal(impostor.friends.get('ba-mac'), null, 'nothing was sent');
});

test('pairing a trusted machine again: rulesMode merge adds, replace (the default) replaces', async () => {
  const A = { local: 'Coach', remote: '*' }, B = { local: 'System', remote: 'Joel' };
  const pairAgain = async ({ mine, theirs, mode, before }) => {
    const home = side('ba-mac'), pc = side('pc');
    before?.(home, pc);
    if (mine) home.friends.add({ envName: 'pc', pubkey: pc.pubkey, rules: mine });
    if (theirs) pc.friends.add({ envName: 'ba-mac', pubkey: home.pubkey, rules: theirs });
    const pairing = inviterOf(home);
    const { uri, sessionId } = await pairing.start({ role: 'env', autoAccept: true, rules: [B], ...(mode ? { rulesMode: mode } : {}) });
    const restarted = inviterOf(home); // the mode is kept with the invitation
    assert.equal(restarted.status(sessionId).state, 'waiting');
    const r = await new MachineJoiner({ envName: 'pc', secretKey: pc.secretKey, friends: pc.friends, fetchImpl: lanTo(restarted), logger: quiet }).redeem({ uri, rules: [B], ...(mode ? { rulesMode: mode } : {}) });
    assert.equal(r.ok, true);
    return [home.friends.rulesOf('pc'), pc.friends.rulesOf('ba-mac')];
  };
  // Only the inviter lost nothing; the joiner had been removed on its side.
  assert.deepEqual((await pairAgain({ mine: [A], mode: 'merge' })), [[A, B], [B]]);
  assert.deepEqual((await pairAgain({ mine: [A] })), [[B], [B]]);
  // A machine open to everyone stays open.
  const open = (home, pc) => home.friends.add({ envName: 'pc', pubkey: pc.pubkey });
  assert.deepEqual((await pairAgain({ before: open, mode: 'merge' }))[0], [...OPEN_RULES, B]);
  // What a removed machine used to be allowed does not come back.
  const removed = (home, pc) => { home.friends.add({ envName: 'pc', pubkey: pc.pubkey }); home.friends.revoke('pc'); };
  assert.deepEqual((await pairAgain({ before: removed, mode: 'merge' }))[0], [B]);
});

test('redeeming a code from a machine I already trust adds the rules on both sides', async () => {
  const A = { local: 'Coach', remote: '*' }, B = { local: 'System', remote: 'Joel' };
  const home = side('ba-mac'), pc = side('pc');
  home.friends.add({ envName: 'pc', pubkey: pc.pubkey, rules: [A] });
  pc.friends.add({ envName: 'ba-mac', pubkey: home.pubkey, rules: [A] });
  const pairing = inviterOf(home);
  const { uri } = await pairing.start({ role: 'env', autoAccept: true, rules: [B], rulesMode: 'merge' });
  const r = await new MachineJoiner({ envName: 'pc', secretKey: pc.secretKey, friends: pc.friends, fetchImpl: lanTo(pairing), logger: quiet }).redeem({ uri, rules: [B], rulesMode: 'merge' });
  assert.deepEqual([r.ok, r.state], [true, 'paired']);
  assert.deepEqual(pc.friends.rulesOf('ba-mac'), [A, B]);
  assert.deepEqual(home.friends.rulesOf('pc'), [A, B], 'the inviter hears about it too');
});
