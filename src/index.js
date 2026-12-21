#!/usr/bin/env node
// This file must keep LF line endings on Windows too (see .gitattributes).
import './env.js'; // must load first — see env.js's doc comment
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { startBroker, defaultDataDir } from './broker.js';
import { scanScopes } from './scope.js';
import { logger, capStdioLogs } from './logger.js';
import { startLoopWatchdog } from './watchdog.js';
import { VortexiaClient, dropMailbox } from './client.js';
import { VortexRelayBridge } from './vortex-relay/bridge.js';
import { GistRelay, NostrRelay, MultiRelay, nostrRelaysFromEnv } from './vortex-relay/relay.js';
import { discoverLocalRoster } from './vortex-relay/localRoster.js';
import { LanDiscovery } from './vortex-relay/lanDiscovery.js';
import { FriendsStore, parsePeersEnv, FRIENDS_TOPIC, formatFriendCode, parseFriendCode, FRIEND_CODE_PREFIX } from './vortex-relay/friends.js';
import { startFriendsControl } from './vortex-relay/control.js';
import { MachineJoiner } from './vortex-relay/join.js';
import { PairingManager } from './vortex-relay/pairing.js';
import { DeviceGateway } from './vortex-relay/deviceGateway.js';
import { DeviceRelayLink } from './vortex-relay/deviceRelay.js';
import { EnvSignals } from './vortex-relay/envSignal.js';
import os from 'node:os';
import { getPublicKey } from 'nostr-tools';

// Where a paired device can reach this env directly: private IPv4s (LAN) and
// Tailscale's 100.64/10, with the WS port that serves the device gateway.
function deviceEndpoints(wsPort) {
  const lan = [];
  const ts = [];
  for (const addrs of Object.values(os.networkInterfaces())) {
    for (const a of addrs || []) {
      if (a.family !== 'IPv4' || a.internal) continue;
      const m = /^100\.(\d+)\./.exec(a.address);
      if (m && Number(m[1]) >= 64 && Number(m[1]) <= 127) ts.push(`${a.address}:${wsPort}`);
      else if (/^(10\.|192\.168\.|172\.(1[6-9]|2\d|3[01])\.)/.test(a.address)) lan.push(`${a.address}:${wsPort}`);
    }
  }
  return { lan, ts };
}
import { BrokerAuthenticator, buildBrokerCredentials } from './auth.js';

function openFriendsStore() {
  return new FriendsStore({ file: path.join(defaultDataDir(), 'friends.json'), seed: parsePeersEnv(process.env.VORTEXIA_NOSTR_PEERS || '') });
}

// Retained, key-free view of the friends store on the local broker (ADR
// 0001 §2), for the LAS backend's "paired devices" list. Re-checked on a
// short timer because `vortexia friends …` writes the file from another
// process; published only when it changes.
function startFriendsPublisher(client, store, intervalMs = 5000) {
  let last = null;
  const tick = () => {
    const mqtt = client.mqttClient;
    if (!mqtt?.connected) return;
    const friends = store.toPublic();
    const signature = JSON.stringify(friends);
    if (signature === last) return;
    last = signature;
    mqtt.publish(FRIENDS_TOPIC, JSON.stringify({ updatedAt: Date.now(), friends }), { qos: 1, retain: true });
  };
  tick();
  const timer = setInterval(tick, intervalMs);
  timer.unref?.();
  return { stop: () => clearInterval(timer), refresh: tick };
}

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(__dirname, '..');
const PID_FILE = path.join(ROOT, 'vortexia.pid');
const PORT_FILE = path.join(ROOT, 'vortexia.port.json');

function readPidFile() {
  try {
    const raw = fs.readFileSync(PID_FILE, 'utf8').trim();
    return raw ? parseInt(raw, 10) : null;
  } catch {
    return null;
  }
}

function isRunning(pid) {
  if (!pid) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch {
    return false;
  }
}

function readPortFile() {
  try {
    return JSON.parse(fs.readFileSync(PORT_FILE, 'utf8'));
  } catch {
    return null;
  }
}

/**
 * vortex-relay is opt-in: only starts if VORTEXIA_ENV_NAME and at least one
 * transport is configured (VORTEXIA_GIST_ID and/or
 * VORTEXIA_NOSTR_SECRET_KEY). An instance with neither (the common case —
 * a single-Mac society) runs exactly as before. See docs/vortex-relay-poc.md
 * for how to provision a Gist/token or a Nostr key, and
 * VORTEXIA_RELAY_ENV_NAMES (comma-separated) to list every
 * environment expected to publish to the shared directory — this
 * environment's own name is added automatically if omitted.
 *
 * When more than one transport is configured, they're combined via
 * MultiRelay (see relay.js): per-message writes chain in priority order
 * (cheapest/most-reliable first, Gist last) with automatic fallback and a
 * circuit breaker, reads merge whatever every live transport has, and one
 * transport being down/rate-limited doesn't block the other.
 * VORTEXIA_NOSTR_SECRET_KEY is hex-encoded (see nostr-tools
 * generateSecretKey/bytesToHex) — it's this environment's own signing
 * identity, not a shared secret like the Gist token; losing it only lets
 * someone impersonate THIS environment's writes.
 */
/**
 * Opt-out (VORTEXIA_LAN_DISCOVERY=0), not opt-in: a failure anywhere here
 * — mDNS unsupported, macOS Local Network permission denied, an isolated
 * router — must never take down vortex-relay itself, only mean this
 * environment falls back to relay-only for peers it can't reach directly.
 * ConnectionRouter already treats "no direct connection attached" as a
 * normal case (ranks relay next), so the failure mode here is exactly
 * that, not a crash.
 */
async function startLanDiscovery(bridge, { envName, mqttPort, wsPort }) {
  if (process.env.VORTEXIA_LAN_DISCOVERY === '0') return null;
  const lan = new LanDiscovery({ envName, mqttPort, wsPort });
  try {
    await lan.advertise();
  } catch (err) {
    logger.warn(`[vortexia] LAN discovery unavailable (${err.message}) — peers on this LAN will go through the relay instead of a direct connection`);
    return null;
  }
  bridge.attachLanDiscovery(lan);
  logger.info(`[vortexia] LAN direct-connection discovery enabled (mDNS) for env=${envName}`);
  return lan;
}

async function startVortexRelay(mqttPort, wsPort, wsServer = null) {
  const envName = process.env.VORTEXIA_ENV_NAME;
  const gistId = process.env.VORTEXIA_GIST_ID;
  const nostrSecretHex = process.env.VORTEXIA_NOSTR_SECRET_KEY;
  if (!envName) {
    logger.info('[vortexia] vortex-relay disabled: VORTEXIA_ENV_NAME is not set (single-Mac mode, no cross-machine messaging)');
    return null;
  }
  if (!gistId && !nostrSecretHex) {
    logger.warn('[vortexia] vortex-relay disabled: VORTEXIA_ENV_NAME is set but no transport is configured (need VORTEXIA_GIST_ID and/or VORTEXIA_NOSTR_SECRET_KEY) — see vortexia.env.example');
    return null;
  }

  const configuredEnvNames = (process.env.VORTEXIA_RELAY_ENV_NAMES || envName)
    .split(',').map((s) => s.trim()).filter(Boolean);
  if (!configuredEnvNames.includes(envName)) configuredEnvNames.push(envName);
  // Live: every active `env` friend counts too (the store re-reads
  // friends.json on change), so `vortexia friends add` alone reaches a new
  // environment — no .env edit, no restart.
  const envFriends = openFriendsStore();
  const envNames = () => [...new Set([...configuredEnvNames, ...envFriends.active().filter((f) => f.role === 'env').map((f) => f.envName)])];

  // Order here is MultiRelay's chain priority for appendMessage (see
  // relay.js) — cheapest/most-reliable first. Nostr has no shared-token
  // rate limit and no read-modify-write race; Gist does (100/hour
  // gist_update, shared across every writer on the token), so it goes
  // last, tried only once Nostr's circuit is actually open or missing.
  const transports = [];
  let nostrRelay = null;
  if (nostrSecretHex) {
    // Trust comes from the friends store (data/friends.json), seeded by
    // VORTEXIA_NOSTR_PEERS ("envName:pubkeyHex,…") for pairings made by
    // hand before it existed — see friends.js and docs/adr/0001-device-pairing.md.
    // VORTEXIA_NOSTR_ENCRYPT=1: write NIP-44 encrypted events (reads
    // always accept both) — switch it on only once every peer runs a
    // vortexia that reads them.
    const encrypt = /^(1|true|yes)$/i.test(process.env.VORTEXIA_NOSTR_ENCRYPT || '');
    nostrRelay = new NostrRelay({ secretKey: Buffer.from(nostrSecretHex, 'hex'), friends: openFriendsStore(), encrypt, envName, relays: nostrRelaysFromEnv() });
    transports.push(nostrRelay);
  }
  if (gistId) transports.push(new GistRelay({ gistId, token: process.env.VORTEXIA_GIST_TOKEN }));
  const relay = transports.length > 1 ? new MultiRelay(transports) : transports[0];
  if (nostrRelay) {
    logger.info(`[vortexia] Nostr identity pubkey (share this for peers to trust ${envName}): ${await nostrRelay.publicKeyHex()}`);
    logger.info(`[vortexia] Nostr relays: ${nostrRelay.relayUrls.join(', ')}`);
    logger.info(`[vortexia] Nostr writes are ${nostrRelay.encrypt ? 'NIP-44 encrypted' : 'PLAINTEXT (set VORTEXIA_NOSTR_ENCRYPT=1 once every peer reads encrypted)'}; reads accept both`);
  }
  // The gateway is the one consumer of `<env>-gateway`'s inbox: connect
  // as its mailbox session so an intent published in the moments before
  // it was up (the broker accepts publishes as soon as it binds) is
  // queued and handled, not dropped.
  const gateway = new VortexiaClient({ port: mqttPort });
  // Sign in to LAN peers' brokers as their friend (ADR 0001 §5) — needs our Nostr key.
  const directCredentialsFor = nostrSecretHex ? (peerEnv) => buildBrokerCredentials(Buffer.from(nostrSecretHex, 'hex'), peerEnv) : null;
  // When this machine joined: its first paired environment (seeds carry no date).
  const enrolledAt = Math.min(...envFriends.list().filter((f) => f.role === 'env' && f.addedAt).map((f) => f.addedAt));
  const dataFile = (name) => path.join(defaultDataDir(), name);
  // Attached before the gateway connects: its mailbox is delivered (and so
  // emptied) the moment it does, and nobody listening meant lost messages.
  const bridge = new VortexRelayBridge({
    envName, relay, envNames, directCredentialsFor,
    seenFile: dataFile(`relay-seen-${envName}.json`),
    outboxDir: dataFile(`relay-outbox-${envName}`),
    directoryCacheFile: dataFile(`relay-directory-${envName}.json`),
    enrolledAt: Number.isFinite(enrolledAt) ? enrolledAt : null,
    // Which of our agents may talk with which of theirs (ADR LAS-0011 §2).
    allows: (env, local, remote) => envFriends.allows(env, local, remote),
  }).attach(gateway);
  await gateway.register(`${envName}-gateway`, { mailbox: true });
  // The client never reconnects by itself (reconnectPeriod 0). Without
  // this, one keep-alive timeout — the Mac sleeping is enough — left the
  // gateway dead until the next restart: every outgoing cross-machine
  // message sat unread in its mailbox and every incoming one was published
  // on a closed client and lost (2026-09-30, 16:53 → found 17:20). Same
  // mailbox id, so whatever queued meanwhile is delivered on reconnect.
  let gatewayStopping = false;
  let gatewayRetryMs = 1000;
  let gatewayTimer = null;
  const reconnectGateway = () => {
    // One pending attempt at a time: a failed connect both rejects and
    // emits 'close'.
    if (gatewayStopping || gatewayTimer) return;
    gatewayTimer = setTimeout(async () => {
      gatewayTimer = null;
      try {
        await gateway.register(`${envName}-gateway`, { mailbox: true });
        gatewayRetryMs = 1000;
        logger.info(`[vortexia] vortex-relay gateway reconnected (${envName}-gateway)`);
      } catch (err) {
        logger.warn(`[vortexia] vortex-relay gateway reconnect failed (${err.message}) — retrying in ${gatewayRetryMs}ms`);
        gatewayRetryMs = Math.min(gatewayRetryMs * 2, 30000);
        reconnectGateway();
      }
    }, gatewayRetryMs);
    gatewayTimer.unref?.();
  };
  gateway.on('close', () => {
    if (gatewayStopping) return;
    logger.warn(`[vortexia] vortex-relay gateway connection closed — reconnecting`);
    reconnectGateway();
  });
  const stopGateway = async () => { gatewayStopping = true; clearTimeout(gatewayTimer); await gateway.close(); };

  // Re-read on every publish tick (see startDirectorySync): the LAS backend
  // may come up after vortexia, and agents register late. A failed read
  // returns [] — keep the last non-empty roster rather than publishing an
  // empty one over it.
  let roster = await discoverLocalRoster();
  const rosterSource = async () => {
    const fresh = await discoverLocalRoster();
    if (fresh.length || !roster.length) roster = fresh;
    return roster;
  };
  // See bridge.js's startDirectorySync doc comment: publish (a Gist write)
  // hits GitHub's 100/hour gist_update secondary limit shared across every
  // environment using the same token, so it stays well below that; sync
  // (a read) doesn't share that budget and can run far more often.
  bridge.startDirectorySync(rosterSource, { publishIntervalMs: 300000, syncIntervalMs: 15000 });
  bridge.startPolling(1000);
  const lan = await startLanDiscovery(bridge, { envName, mqttPort, wsPort });
  const friendsStore = openFriendsStore();
  const friendsPublisher = startFriendsPublisher(gateway, friendsStore);
  // Pairing and the device gateway need this env's Nostr key (ADR 0001 §3, §9).
  let pairing = null;
  let deviceGateway = null;
  let joiner = null;
  if (nostrSecretHex) {
    const secretKey = Buffer.from(nostrSecretHex, 'hex');
    pairing = new PairingManager({
      envName, secretKey, friends: friendsStore,
      endpoints: () => deviceEndpoints(wsPort),
      relays: nostrRelay ? nostrRelay.relayUrls : [],
      // Machine invitations last up to 24 h: kept across restarts and `las update`.
      stateFile: path.join(defaultDataDir(), 'pair-invitations.json'),
    });
    joiner = new MachineJoiner({ envName, secretKey, friends: friendsStore, stateFile: path.join(defaultDataDir(), 'pair-joins.json'), logger });
    if (wsServer) {
      deviceGateway = new DeviceGateway({ envName, secretKey, friends: friendsStore, pairing, mqttPort, dataDir: defaultDataDir(), logger });
      await deviceGateway.start();
      deviceGateway.attach(wsServer);
      logger.info(`[vortexia] device gateway on the WS port (${wsPort}): http://<lan>:${wsPort}/device/…${deviceGateway.dev ? ' — DEV MODE' : ''}`);
    }
  }
  startFriendsControl({ mqttPort, store: friendsStore, pairing, joiner, onChange: friendsPublisher.refresh, logger });
  // The phone away from home, with no LAN or Tailscale path (ADR 0001 §9.1).
  // Started after the friends control so it wraps pairing.onEvent last.
  if (deviceGateway && !/^(0|false|no|off)$/i.test(process.env.VORTEXIA_DEVICE_RELAY || '')) {
    const relays = nostrRelay ? nostrRelay.relayUrls : nostrRelaysFromEnv();
    const link = new DeviceRelayLink({
      gateway: deviceGateway, pairing, friends: friendsStore,
      secretKey: Buffer.from(nostrSecretHex, 'hex'), relays,
      stateFile: path.join(defaultDataDir(), 'device-relay-state.json'), logger,
    });
    // The same link carries machine invitations both ways: a join's
    // PAIR_REQUEST out, and the inviter's answer back.
    link.joiner = joiner;
    if (joiner) joiner.publish = (pubkey, payload) => link.publishTo(pubkey, payload);
    await link.start();
  }

  // Machine-to-machine signals (mic-hold, …): LAN direct, Nostr ephemeral as backup.
  await new EnvSignals({
    envName, mqttPort, friends: friendsStore, logger,
    directFor: (env) => bridge._directTransports.get(env) ?? null,
    secretKey: nostrSecretHex ? Buffer.from(nostrSecretHex, 'hex') : null,
    relays: nostrRelay ? nostrRelay.relayUrls : nostrRelaysFromEnv(),
  }).start().catch((err) => logger.warn(`[vortexia] env signals unavailable: ${err.message}`));

  logger.info(`[vortexia] vortex-relay enabled: env=${envName}, envNames=[${envNames().join(', ')}], local roster=${roster.length} agent(s)`);
  return { bridge, gateway, stopGateway, lan };
}

async function cmdStart() {
  const existingPid = readPidFile();
  if (isRunning(existingPid)) {
    console.log(`vortexia is already running (pid ${existingPid}).`);
    return;
  }

  // Non-loopback clients must be friends (ADR 0001 §5); VORTEXIA_BROKER_AUTH
  // = warn (default: log, let in) | enforce | off.
  const authenticator = new BrokerAuthenticator({ envName: process.env.VORTEXIA_ENV_NAME || null, friends: openFriendsStore(), logger });
  logger.info(`[vortexia] broker auth for non-loopback clients: ${authenticator.mode}`);
  const { mqttPort, wsPort, wsServer, close } = await startBroker({ authenticator });

  fs.writeFileSync(PID_FILE, String(process.pid));
  fs.writeFileSync(PORT_FILE, JSON.stringify({ mqttPort, wsPort, pid: process.pid }, null, 2));

  logger.info(`vortexia broker started (pid ${process.pid})`);
  logger.info(`  MQTT (TCP):     localhost:${mqttPort}`);
  logger.info(`  MQTT (WebSocket): localhost:${wsPort}`);
  logger.info(`  data dir:       ${defaultDataDir()}`);
  startLoopWatchdog();
  // launchd's stdout/stderr files have no rotation — cap them now and hourly.
  capStdioLogs();
  setInterval(capStdioLogs, 60 * 60 * 1000).unref();

  const vortexRelay = await startVortexRelay(mqttPort, wsPort, wsServer).catch((err) => {
    logger.error(`[vortexia] vortex-relay failed to start: ${err.message}`);
    return null;
  });

  const shutdown = async (signal) => {
    logger.info(`vortexia: received ${signal}, shutting down...`);
    // Hard deadline: nothing below may keep the process alive past this —
    // not a hung registry, not a client that never acks. launchd would
    // SIGKILL us eventually anyway; better to exit on our own terms with
    // the mailbox snapshot already flushed (close() does that first).
    setTimeout(() => {
      logger.warn('vortexia: shutdown exceeded 5s — exiting now');
      process.exit(0);
    }, 5000).unref();
    try {
      if (vortexRelay) {
        vortexRelay.bridge.stop();
        vortexRelay.lan?.stop();
        await vortexRelay.stopGateway();
      }
      await close();
    } finally {
      try { fs.unlinkSync(PID_FILE); } catch {}
      try { fs.unlinkSync(PORT_FILE); } catch {}
      process.exit(0);
    }
  };

  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));

  // A restart-on-crash launchd/systemd unit only helps if the process
  // actually exits on a fatal error instead of hanging in a broken state —
  // log the cause before going down so the crash shows up in vortexia.log,
  // not just as a silent gap in uptime.
  process.on('uncaughtException', (err) => {
    logger.error(`vortexia: uncaught exception, exiting: ${err.stack || err.message}`);
    process.exit(1);
  });
  process.on('unhandledRejection', (reason) => {
    const message = reason instanceof Error ? (reason.stack || reason.message) : String(reason);
    logger.error(`vortexia: unhandled rejection, exiting: ${message}`);
    process.exit(1);
  });
}

function cmdStop() {
  const pid = readPidFile();
  if (!isRunning(pid)) {
    console.log('vortexia is not running.');
    try { fs.unlinkSync(PID_FILE); } catch {}
    try { fs.unlinkSync(PORT_FILE); } catch {}
    return;
  }
  process.kill(pid, 'SIGTERM');
  console.log(`vortexia: sent SIGTERM to pid ${pid}.`);
}

function cmdStatus() {
  const pid = readPidFile();
  const running = isRunning(pid);
  const ports = readPortFile();
  if (running) {
    console.log(`vortexia is running (pid ${pid}).`);
    if (ports) {
      console.log(`  MQTT (TCP):       localhost:${ports.mqttPort}`);
      console.log(`  MQTT (WebSocket): localhost:${ports.wsPort}`);
    }
  } else {
    console.log('vortexia is not running.');
  }
}

function cmdScopeScan(dir) {
  if (!dir) {
    console.log('Usage: vortexia scope scan <dir>');
    process.exit(1);
  }
  let result;
  try {
    result = scanScopes(path.resolve(dir));
  } catch (err) {
    console.error(`vortexia: could not scan '${dir}': ${err.message}`);
    process.exit(1);
  }
  const { rungs, warnings } = result;
  for (const w of warnings) console.warn(`warning: ${w}`);
  if (rungs.length === 0) {
    console.log('No .vxia-scope.*.md files or README found.');
    return;
  }
  for (const r of rungs) {
    console.log(`\n=== rung ${r.rung} (${r.source}) ===`);
    console.log(r.text);
  }
}

async function cmdMailboxDrop(args) {
  const force = args.includes('--force');
  const clientId = args.find((a) => !a.startsWith('--'));
  if (!clientId) {
    console.log('Usage: vortexia mailbox drop <clientId> [--force]');
    process.exit(1);
  }
  try {
    const result = await dropMailbox(clientId, { force });
    console.log(result.dropped ? `dropped ${clientId}` : `not dropped ${clientId}: ${result.reason}`);
    process.exit(result.dropped || result.reason === 'no such mailbox' ? 0 : 1);
  } catch (err) {
    console.error(`vortexia: ${err.message}`);
    process.exit(1);
  }
}

function cmdFriends(args) {
  const store = openFriendsStore();
  const [sub, ...rest] = args;
  const flag = (name) => {
    const i = rest.indexOf(name);
    if (i < 0) return undefined;
    const [, value] = rest.splice(i, 2);
    return value;
  };
  try {
    switch (sub) {
      case undefined:
      case 'list': {
        const all = store.list();
        if (!all.length) { console.log('No friends yet. Pair one with: vortexia friends add <envName> <pubkeyHex> [--device] [--label "…"]'); return; }
        for (const f of all) {
          const state = f.revokedAt ? `revoked ${new Date(f.revokedAt).toISOString()}` : 'active';
          console.log(`${f.envName.padEnd(20)} ${f.role.padEnd(6)} ${state.padEnd(32)} ${f.pubkey.slice(0, 16)}…  ${f.label}${f.source === 'env' ? '  (from VORTEXIA_NOSTR_PEERS)' : ''}`);
        }
        return;
      }
      case 'code': {
        // My own one-line code, to send to whoever should add me.
        const env = process.env.VORTEXIA_ENV_NAME;
        const sk = process.env.VORTEXIA_NOSTR_SECRET_KEY;
        if (!env || !sk) throw new Error('need VORTEXIA_ENV_NAME and VORTEXIA_NOSTR_SECRET_KEY (vortexia.env) to print a friend code');
        console.log(formatFriendCode(env, getPublicKey(Buffer.from(sk, 'hex'))));
        return;
      }
      case 'add': {
        const isDevice = rest.includes('--device');
        if (isDevice) rest.splice(rest.indexOf('--device'), 1);
        const label = flag('--label');
        // `add <vxfriend:…>` (the whole pasted code, even split across
        // arguments by the shell) or the long form `add <envName> <pubkeyHex>`.
        const joined = rest.join(' ');
        const code = joined.includes(FRIEND_CODE_PREFIX) ? parseFriendCode(joined) : null;
        if (joined.includes(FRIEND_CODE_PREFIX) && !code) throw new Error(`not a valid friend code (expected ${FRIEND_CODE_PREFIX}<envName>:<64 hex pubkey>)`);
        const [envName, pubkey] = code ? [code.envName, code.pubkey] : rest;
        const sk = process.env.VORTEXIA_NOSTR_SECRET_KEY;
        if (sk && String(pubkey).toLowerCase() === getPublicKey(Buffer.from(sk, 'hex'))) throw new Error('that is your own code — send it to the other machine, and paste theirs here');
        if (envName === process.env.VORTEXIA_ENV_NAME) throw new Error(`"${envName}" is this environment's own name`);
        const f = store.add({ envName, pubkey, role: isDevice ? 'device' : 'env', label });
        console.log(`Paired ${f.envName} (${f.role}).${f.role === 'env' ? ' The running vortexia picks it up by itself. For it to reach you back, the other side adds your code: vortexia friends code' : ''}`);
        return;
      }
      case 'revoke': {
        const f = store.revoke(rest[0]);
        if (!f) throw new Error(`no friend named "${rest[0]}"`);
        console.log(`Revoked ${f.envName}.`);
        return;
      }
      case 'rename': {
        const f = store.rename(rest[0], rest.slice(1).join(' '));
        if (!f) throw new Error(`no friend named "${rest[0]}"`);
        console.log(`${f.envName} is now "${f.label}".`);
        return;
      }
      default:
        throw new Error('usage: vortexia friends [list|code|add <vxfriend:…code> | add <envName> <pubkeyHex> [--device] [--label "…"]|revoke <envName>|rename <envName> <label>]');
    }
  } catch (err) {
    console.error(`vortexia: ${err.message}`);
    process.exit(1);
  }
}

const cmd = process.argv[2];

switch (cmd) {
  case 'start':
    cmdStart();
    break;
  case 'stop':
    cmdStop();
    break;
  case 'status':
    cmdStatus();
    break;
  case 'scope':
    if (process.argv[3] === 'scan') {
      cmdScopeScan(process.argv[4]);
    } else {
      console.log('Usage: vortexia scope scan <dir>');
      process.exit(1);
    }
    break;
  case 'mailbox':
    if (process.argv[3] === 'drop') {
      cmdMailboxDrop(process.argv.slice(4));
    } else {
      console.log('Usage: vortexia mailbox drop <clientId> [--force]');
      process.exit(1);
    }
    break;
  case 'friends':
    cmdFriends(process.argv.slice(3));
    break;
  default:
    console.log('Usage: vortexia <start|stop|status|scope scan <dir>|mailbox drop <clientId> [--force]|friends …>');
    process.exit(cmd ? 1 : 0);
}
