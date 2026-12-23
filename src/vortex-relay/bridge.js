// Bridges one environment's local vortexia broker to vortex-relay: a
// local agent publishes a "vortex-relay intent" (no named recipient — just
// what it needs, per docs/future-las-agent-scope-router.md section 1b),
// the bridge decides which environment(s) actually match via router.js,
// and either delivers locally (same environment) or writes it into the
// target environment's file on the shared relay (a different environment
// — potentially a different machine, connected only through that relay).
// Meanwhile it polls its OWN file on the relay for messages other
// environments routed to it, and delivers those to the matched local
// agent(s).

import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import { pickTargets } from './router.js';
import { publishDirectory, mergeDirectories, resolveDirectoryName, splitSessionSelector } from './directory.js';
import { DirectMqttTransport } from './directTransport.js';
import { ConnectionRouter, LocalConnection, DirectConnection, RelayConnection, qualifySender, VORTEX_RELAY_ROUTED_KIND } from './connection.js';
import { RelayOutbox } from './outbox.js';

// Retained on the local broker: the merged directory, for local consumers (PROTOCOL.md).
export const LOCAL_DIRECTORY_TOPIC = 'vortex-relay/directory';

export const VORTEX_RELAY_KIND = 'vortex-relay-intent';

// Point-to-point: "deliver to this exact name, wherever it lives" — as
// opposed to VORTEX_RELAY_KIND, which has no named recipient and routes by
// scope match instead. A local backend (`las agent inject`) that can't
// find `targetName` in its own local registry publishes one of these to
// the environment's gateway agent instead of 404ing; the bridge resolves
// the name (local-first, then federated) and either delivers locally or
// relays to the owning environment, bypassing pickTargets entirely — an
// exact name is exact, it doesn't need a semantic match.
export const VORTEX_RELAY_DIRECT_KIND = 'vortex-relay-direct';

const DAY_MS = 24 * 60 * 60 * 1000;
// Relays keep messages longer than this (damus still had ours after months),
// so a message older than the TTL is never delivered: its key may already
// have been dropped from the seen-set, and it would arrive a second time.
const SEEN_TTL_MS = 30 * DAY_MS;
// Keys outlive the messages they identify, so a sender whose clock runs
// ahead can't have its message repeated in the gap.
const SEEN_KEEP_MS = SEEN_TTL_MS + 2 * DAY_MS;
const SEEN_MAX = 5000;
const SEEN_BOOTSTRAP_WINDOW_MS = 10 * 60 * 1000;
// A peer may add this machine, and write to it, before this machine adds the peer back.
const ENROLL_MARGIN_MS = DAY_MS;

/** Identity of a relay message: its id, or (older senders without one) its full content. */
export function relayMessageKey(m) {
  if (m && typeof m.id === 'string' && m.id) return `id:${m.id}`;
  return `sha:${crypto.createHash('sha256').update(JSON.stringify(m)).digest('hex')}`;
}

// Acks wait this long to travel together: one relay write for many messages.
const ACK_DELAY_MS = 2000;
const ACK_RETRY_MS = 30 * 1000;
const ACK_BATCH = 500; // ids per ack, well under NIP-44's 64 KB
// A live machine republishes its directory every 5 min; a longer gap means it was away.
const AWAY_MS = 11 * 60 * 1000;

const SENT_MAX = 10_000;
const NOTICE_EVERY_MS = 60 * 60 * 1000; // per sender and address
const NOTICE_MAX_NAMES = 50;

const LEARNED_TTL_MS = 6 * 60 * 60 * 1000;

function editDistance(a, b) {
  let row = Array.from({ length: b.length + 1 }, (_, j) => j);
  for (let i = 1; i <= a.length; i++) {
    const next = [i];
    for (let j = 1; j <= b.length; j++) next[j] = Math.min(next[j - 1] + 1, row[j] + 1, row[j - 1] + (a[i - 1] === b[j - 1] ? 0 : 1));
    row = next;
  }
  return row[b.length];
}

/** `System`, from `System@uy-mac` or `System/shell`. */
function bareName(name) {
  return String(name ?? '').split('/')[0].split('@')[0];
}

function refusalText(here, there, local, remote, { theirs = false } = {}) {
  return theirs
    ? `${here} refused this message: its rules for ${there} don't let ${local} (on ${here}) and ${remote} (on ${there}) exchange messages`
    : `not sent: ${here}'s rules for ${there} don't let ${local} and ${remote}@${there} exchange messages`;
}

function writeAtomic(file, data) {
  fs.mkdirSync(path.dirname(file), { recursive: true });
  const tmp = `${file}.tmp`;
  fs.writeFileSync(tmp, data);
  fs.renameSync(tmp, file);
}

export class VortexRelayBridge {
  /**
   * @param {object} opts
   * @param {string} opts.envName - this environment's name (must match a
   *   directory entry's envName for its own agents)
   * @param {import('./relay.js').Relay} opts.relay
   * @param {Array<{envName: string, agentName: string, scopeText: string}>} [opts.directory] -
   *   a static seed directory (used as-is by tests, and merged with
   *   whatever syncDirectory() pulls from the relay). Optional if
   *   opts.envNames is given — the live merge covers the same ground for
   *   real (N-environment, no hand-maintained array) deployments.
   * @param {string[]|(() => string[])} [opts.envNames] - every environment expected to
   *   publish its own directory file on the relay (this one included);
   *   enables syncDirectory()/startDirectorySync() for exact-name
   *   (VORTEX_RELAY_DIRECT_KIND) resolution across N environments.
   * @param {object} [opts.matchOpts] - passed through to pickTargets (minScore, closeness, embedder)
   * @param {Record<string, string>} [opts.transportPins] -
   *   per-envName lock to one Connection by name ("relay", a
   *   DirectTransport's own name like "lan-direct", or any future
   *   connection kind) — no fallback, that peer only ever uses this one
   *   medium. Unlisted envNames get the auto default: cheapest/fastest
   *   available Connection first, falling back down the list on failure
   *   (see connection.js/ConnectionRouter).
   */
  /**
   * `seenFile` (optional): where the ids of relay messages already delivered
   * are kept across restarts — see _pollOnce. Without it the seen-set lives
   * in memory only (tests).
   * `enrolledAt` (optional): ms when this machine joined (its first paired
   * environment). With no seenFile on disk yet, stored messages since then
   * are delivered; unknown, only those of the last few minutes are.
   * `outboxDir` (optional): where messages to other environments wait until
   * they arrive (outbox.js). `directoryCacheFile` (optional): the last merged
   * directory, so names still resolve when vortexia starts with no network.
   */
  get envNames() {
    return typeof this._envNames === 'function' ? this._envNames() : this._envNames;
  }

  set envNames(value) {
    this._envNames = value;
  }

  constructor({ envName, relay, directory = [], envNames, matchOpts = {}, transportPins = {}, seenFile = null, enrolledAt = null, directCredentialsFor = null, outboxDir = null, directoryCacheFile = null, ackDelayMs = ACK_DELAY_MS, outboxOpts = {}, allows = () => true }) {
    // Signs this environment in to a LAN peer's broker (auth.js); null = no credentials.
    this.directCredentialsFor = directCredentialsFor;
    this.envName = envName;
    this.relay = relay;
    this.directory = directory;
    // An array, or a function re-read on every use: index.js passes one that
    // adds every active `env` friend, so `vortexia friends add` is enough to
    // reach a new environment, no VORTEXIA_RELAY_ENV_NAMES edit, no restart.
    this._envNames = envNames ?? [envName];
    this.matchOpts = matchOpts;
    this.transportPins = transportPins;
    this.localClient = null;
    this._pollTimer = null;
    this._directoryTimer = null;
    this._publishTimer = null;
    // Relay messages already delivered, key -> first-seen ms. Keyed by
    // message identity, NOT by position in the store: a Nostr read merges
    // whatever each public relay answers within its timeout, so the same
    // log comes back longer or shorter from one poll to the next, and a
    // position cursor walked backwards on every short read and re-delivered
    // the tail on the next full one (a single rollout request reached
    // System@uy-mac 9+ times, 2026-09-30). Persisted, because a restart
    // used to start the cursor at -1 and replay the whole store.
    this.seenFile = seenFile;
    this.enrolledAt = enrolledAt;
    // (env, localAgent, remoteAgent) => boolean: the friend's rules (ADR
    // LAS-0011 §2), checked where a message leaves and where one arrives.
    this.allows = allows;
    // Ids of messages our agents sent to other machines, id -> {env, from, to}:
    // a refusal is only believed for one of these.
    this._sent = new Map();
    // Messages older than this are not delivered (first run); persisted in
    // seenFile, so it holds across restarts and empty reads. null = no limit.
    this._since = null;
    // Keys already reported as too old to deliver, so each is logged once per run.
    this._reportedOld = new Set();
    // Messages already acknowledged, key -> highest attempt: a higher one
    // means the sender never got our ack.
    this._acked = new Map();
    this._pendingAcks = new Map(); // env -> {ids: Map<id, attempt>, at: ms}
    this._ackDelayMs = ackDelayMs;
    this._seen = this._loadSeen();
    // What resolveDirectoryName() searches — starts as the static seed,
    // widened by syncDirectory() once it's run at least once.
    this._mergedEntries = directory;
    // What each environment's published snapshot says about it: {updatedAt, acks}.
    this._peers = new Map();
    this.directoryCacheFile = directoryCacheFile;
    this._loadDirectoryCache();
    this._online = null;
    this._directUp = new Set();
    this._lastTs = 0;
    this._noticed = new Map(); // sender + address -> when it was last told the name isn't listed
    // Agents proven to exist by a delivery we received (X, routedFrom E ⇒
    // X@E exists) even though E's published directory is stale or missing
    // them. key `X@E` -> {envName, agentName, scopeText, expires}. Folded
    // into resolution by _resolveEntries(), expired lazily.
    this._learned = new Map();
    this._syncGeneration = 0;
    // name -> sorted envs joined, of the last collision warning logged, so a
    // collision is warned once (and again only when its env set changes)
    // instead of every 15s sync — that repeat filled launchd.err.log to
    // hundreds of MB on both machines.
    this._warnedCollisions = new Map();
    // Live DirectTransport per peer envName — see directTransport.js.
    // Populated by attachDirectTransport() (directly, or via
    // attachLanDiscovery() reacting to peers coming up/down).
    this._directTransports = new Map();
    this._router = new ConnectionRouter();
    // this.relay is read live (via the arrow below), not snapshotted —
    // see RelayConnection's relayRef doc: a caller may reassign
    // bridge.relay after construction (tests do, to simulate a relay
    // going flaky mid-run) and delivery must see that swap.
    this._relayConnection = new RelayConnection(() => this.relay, { outboxFileFor: (env) => this.outboxFileFor(env) });
    this._localConnection = new LocalConnection((routed) => this._deliverLocally(routed));
    this.outbox = new RelayOutbox({
      dir: outboxDir,
      label: `[vortex-relay:${envName}]`,
      send: (env, routed) => this._sendFromOutbox(env, routed),
      peerAcks: (env) => this._peerAcks(env),
      isLinked: (env) => this._isLinked(env),
      onGiveUp: (entry, reason) => this._giveUp(entry, reason),
      onKick: (env) => this._router.reset(env),
      ...outboxOpts,
    });
  }

  /** Candidate Connections for `envName`, cheapest/fastest first is handled by the router — this just filters to what applies. */
  _connectionsFor(envName) {
    if (envName === this.envName) return [this._localConnection];
    const connections = [];
    const direct = this._directTransports.get(envName);
    if (direct) connections.push(new DirectConnection(direct, { viaGateway: this._peerAcks(envName) === true }));
    connections.push(this._relayConnection);
    return connections;
  }

  /** Register a live DirectTransport for `envName` and connect it. */
  async attachDirectTransport(envName, transport) {
    await this.detachDirectTransport(envName);
    this._directTransports.set(envName, transport);
    await transport.connect();
    this._watchDirect();
    return transport;
  }

  async detachDirectTransport(envName) {
    const existing = this._directTransports.get(envName);
    if (!existing) return;
    this._directTransports.delete(envName);
    await existing.disconnect();
  }

  /**
   * Wire a LanDiscovery instance's peer-up/peer-down events to
   * attach/detach a DirectMqttTransport automatically — the "direct LAN
   * connection" medium José asked for, requiring no manual config once
   * mDNS finds a peer. `ClientImpl` is test-injectable (see
   * DirectMqttTransport).
   */
  attachLanDiscovery(lanDiscovery, { ClientImpl } = {}) {
    lanDiscovery.discover({
      onUp: (peer) => {
        this.attachDirectTransport(
          peer.envName,
          new DirectMqttTransport({
            envName: peer.envName, host: peer.host, mqttPort: peer.mqttPort,
            rehost: () => lanDiscovery.lookup(peer.envName),
            ...(ClientImpl ? { ClientImpl } : {}),
            ...(this.directCredentialsFor ? { credentialsFor: this.directCredentialsFor } : {}),
          }),
        ).then(
          () => console.log(`[vortex-relay:${this.envName}] LAN direct connection to ${peer.envName} established (${peer.host}:${peer.mqttPort})`),
          (err) => console.error(`[vortex-relay:${this.envName}] direct transport to ${peer.envName} failed to connect:`, err),
        );
      },
      onDown: (envName) => {
        this.detachDirectTransport(envName)
          .then(() => console.log(`[vortex-relay:${this.envName}] LAN direct connection to ${envName} closed (peer left the network)`))
          .catch((err) => console.error(`[vortex-relay:${this.envName}] direct transport to ${envName} failed to disconnect cleanly:`, err));
      },
    });
    return this;
  }

  outboxFileFor(envName) {
    return `inbox-${envName}.json`;
  }

  /** Attach the local VortexiaClient this bridge listens on / delivers into. */
  attach(localClient) {
    this.localClient = localClient;
    localClient.on('message', (envelope) => {
      this._onLocalMessage(envelope).catch((err) => {
        console.error(`[vortex-relay:${this.envName}] failed handling local message:`, err);
      });
    });
    this._tickTimer = setInterval(() => this.tick(), 1000);
    this._tickTimer.unref?.();
    return this;
  }

  /** Stop every timer. What is still pending stays in the outbox. */
  stop() {
    this.stopPolling();
    this.stopDirectorySync();
    clearInterval(this._tickTimer);
    this._tickTimer = null;
  }

  tick() {
    this._watchDirect();
    this.outbox.tick();
    this._flushAcks().catch((err) => console.error(`[vortex-relay:${this.envName}] sending acks failed:`, err));
  }

  /** A direct connection that came up (found, or back after a drop) carries what was waiting. */
  _watchDirect() {
    for (const [env, transport] of this._directTransports) {
      if (!transport.connected) { this._directUp.delete(env); continue; }
      if (this._directUp.has(env)) continue;
      this._directUp.add(env);
      // Only to a peer that drops repeats: it may already have them from the relay.
      this.outbox.kick(env, { resend: this._peerAcks(env) === true });
    }
    for (const env of this._directUp) if (!this._directTransports.has(env)) this._directUp.delete(env);
  }

  /** Does this environment's version acknowledge messages? null = nothing known yet. */
  _peerAcks(envName) {
    return this._peers.get(envName)?.acks ?? null;
  }

  /** Paired, configured, or in the static seed: somewhere we are allowed to write to. */
  _isLinked(envName) {
    return envName === this.envName || Boolean(this.envNames?.includes(envName)) || this.directory.some((e) => e.envName === envName);
  }

  async _sendFromOutbox(envName, routed) {
    const agent = routed.agentNames?.[0];
    if (routed.from && agent && !routed.refusalOf && envName !== this.envName && !this.allows(envName, bareName(routed.from), agent)) {
      this._tellSender(routed.from, refusalText(this.envName, envName, bareName(routed.from), agent), { to: `${agent}@${envName}`, failedId: routed.id });
      return { done: true };
    }
    const acks = this._peerAcks(envName);
    const via = await this._deliverToEnv(envName, routed);
    const direct = via !== 'relay';
    // Straight into the agent's inbox on its own broker is as far as it goes.
    return { done: acks === false || (direct && acks !== true), viaGateway: direct && acks === true };
  }

  /** A vortex-relay-direct-error for a local agent; false if the broker is unreachable. */
  _tellSender(from, text, extra) {
    if (!this.localClient || this.localClient.connected === false) return false;
    try {
      this.localClient.send(from, text, { kind: 'vortex-relay-direct-error', ...extra });
      return true;
    } catch { return false; }
  }

  /** Tell the sender a message is being given up on. False if it can't be told now. */
  _giveUp(entry, reason) {
    const { from, text, intent, id } = entry.routed;
    console.warn(`[vortex-relay:${this.envName}] message ${id} from ${from} to ${entry.to}: ${reason}`);
    if (!from) return true;
    if (!this.localClient || this.localClient.connected === false) return false;
    const said = String(text ?? intent ?? '');
    try {
      this.localClient.send(from, `${reason}. Message to ${entry.to}: "${said.length > 200 ? `${said.slice(0, 200)}…` : said}"`, {
        kind: 'vortex-relay-direct-error', to: entry.to, failedId: id,
      });
      return true;
    } catch { return false; }
  }

  /**
   * A message for `envName`. Another environment: into the outbox, on disk
   * before anything else happens. This one: straight to its broker.
   */
  async _dispatch(envName, routed, { to } = {}) {
    if (envName === this.envName) {
      try { await this._deliverToEnv(envName, routed); return; } catch (err) {
        console.warn(`[vortex-relay:${this.envName}] local delivery failed (${err.message}) — kept in the outbox`);
      }
    }
    this._rememberSent(envName, routed, to);
    await this.outbox.add(envName, routed, { to });
  }

  _rememberSent(envName, routed, to) {
    if (!routed.id || !routed.from) return;
    this._sent.set(routed.id, { env: envName, from: bareName(routed.from), sender: routed.from, to: to ?? `${routed.agentNames?.[0]}@${envName}` });
    while (this._sent.size > SENT_MAX) this._sent.delete(this._sent.keys().next().value);
  }

  /** Send time, never repeated or going back: the receiver orders by it. */
  _nextTs() {
    this._lastTs = Math.max(Date.now(), this._lastTs + 1);
    return this._lastTs;
  }

  async _onLocalMessage(envelope) {
    if (envelope.kind === VORTEX_RELAY_DIRECT_KIND) {
      return this._onDirectMessage(envelope);
    }
    if (envelope.kind === VORTEX_RELAY_ROUTED_KIND) {
      if (envelope.routed && typeof envelope.routed === 'object' && this._receive(envelope.routed)) this._saveSeen();
      return;
    }
    if (envelope.kind !== VORTEX_RELAY_KIND) return;

    const targets = await pickTargets(envelope.intent, this._mergedEntries, this.matchOpts);
    const refused = targets.filter((t) => t.envName !== this.envName && !this.allows(t.envName, bareName(envelope.from), t.agentName));
    if (refused.length) {
      this._replyDirectError(envelope, refused.map((t) => refusalText(this.envName, t.envName, bareName(envelope.from), t.agentName)).join('; '));
    }
    // One message per agent, not per environment, so each is retried alone.
    await Promise.all(targets.filter((t) => !refused.includes(t)).map((t) => this._dispatch(t.envName, {
      id: crypto.randomUUID(),
      from: envelope.from,
      intent: envelope.intent,
      text: envelope.text,
      agentNames: [t.agentName],
      routedFrom: this.envName,
      ts: this._nextTs(),
    })));
  }

  /**
   * Send `routed` to `envName` via whichever Connection applies — local,
   * a live DirectTransport, or the relay/lake — picked by ConnectionRouter
   * (cheapest/fastest available, falling back on failure), or pinned via
   * transportPins[envName] (see connection.js and the constructor doc).
   */
  async _deliverToEnv(envName, routed) {
    return this._router.deliver(envName, routed, this._connectionsFor(envName), { pin: this.transportPins[envName] });
  }

  // `routed.transport` — how this message actually reached this agent:
  // 'local' (never crossed a relay), or the name of whichever relay
  // served it (see MultiRelay.lastReadVia, set by _pollOnce right before
  // calling this). Surfaced as message metadata per José's request, so a
  // human reading the widget (or another agent) can see which channel
  // carried a given message, not just that it arrived.
  _deliverLocally(routed) {
    const from = this._qualifySender(routed.from, routed.routedFrom);
    this._learnSender(routed.from, routed.routedFrom);
    for (const agentName of routed.agentNames) {
      this.localClient.send(agentName, routed.text ?? routed.intent, {
        ...(routed.id ? { id: routed.id } : {}),
        from,
        kind: 'vortex-relay-delivery',
        routedFrom: routed.routedFrom,
        transport: routed.transport ?? 'unknown',
        ...(routed.session ? { session: routed.session } : {}),
      });
    }
  }

  /**
   * `System` from another env is not the local `System`: qualify a bare
   * sender as `Name@routedFrom` so same-named agents on different Macs
   * don't read as from == to == own name. Already-qualified senders and
   * local deliveries are left alone.
   */
  _qualifySender(from, routedFrom) {
    return qualifySender(from, routedFrom, this.envName);
  }

  /** A received delivery proves `from@routedFrom` exists — remember it for LEARNED_TTL_MS. */
  _learnSender(from, routedFrom) {
    if (!from || !routedFrom || routedFrom === this.envName) return;
    const at = from.lastIndexOf('@');
    const agentName = at > 0 ? from.slice(0, at) : from;
    const envName = at > 0 ? from.slice(at + 1) : routedFrom;
    if (envName === this.envName || !this.envNames?.includes(envName)) return;
    this._learned.set(`${agentName}@${envName}`, { envName, agentName, scopeText: agentName, expires: Date.now() + LEARNED_TTL_MS });
  }

  /** Merged directory plus unexpired learned entries the directory doesn't already carry. */
  _resolveEntries() {
    const now = Date.now();
    const extra = [];
    for (const [key, e] of this._learned) {
      if (e.expires <= now) { this._learned.delete(key); continue; }
      if (!this._mergedEntries.some((m) => m.envName === e.envName && m.agentName === e.agentName)) {
        extra.push({ envName: e.envName, agentName: e.agentName, scopeText: e.scopeText });
      }
    }
    return extra.length ? [...this._mergedEntries, ...extra] : this._mergedEntries;
  }

  /**
   * Point-to-point delivery for `envelope.to` (bare name or `name@env`),
   * bypassing pickTargets entirely — an exact name doesn't need a
   * semantic match. Resolution is local-first (see resolveDirectoryName):
   * a bare name that also exists locally always means "my local one," the
   * same way two colleagues named the same thing on different machines
   * each answer to their own name without confusion. An ambiguous or
   * unresolvable name gets a reply back to the sender instead of being
   * silently dropped or guessed at.
   */
  async _onDirectMessage(envelope) {
    // `Name@env/<session>`: route on `Name@env`, carry the selector as-is.
    const { address, session } = splitSessionSelector(envelope.to);
    let unlisted = false;
    let resolved = resolveDirectoryName(address, this.envName, this._resolveEntries());

    if (resolved.status === 'not-found') {
      // A paired machine whose directory we haven't seen (it's off, or new)
      // is still an address: keep the message for it.
      const at = address.lastIndexOf('@');
      const env = at > 0 ? address.slice(at + 1) : null;
      if (env && env !== this.envName && this._isLinked(env)) {
        resolved = { status: 'resolved', envName: env, agentName: address.slice(0, at) };
        unlisted = this._peers.has(env);
      } else {
        this._replyDirectError(envelope, env && env !== this.envName
          ? `"${env}" is not paired with ${this.envName}, so "${envelope.to}" can't be reached`
          : `no agent named "${envelope.to}" is known across vortex-relay`);
        return;
      }
    }
    if (resolved.status === 'ambiguous') {
      this._replyDirectError(
        envelope,
        `"${envelope.to}" exists in more than one environment — use one of: ${resolved.candidates.join(', ')}`,
      );
      return;
    }

    if (resolved.envName !== this.envName && !this.allows(resolved.envName, bareName(envelope.from), resolved.agentName)) {
      this._replyDirectError(envelope, refusalText(this.envName, resolved.envName, bareName(envelope.from), resolved.agentName));
      return;
    }

    const routed = {
      id: crypto.randomUUID(),
      from: envelope.from,
      text: envelope.text,
      agentNames: [resolved.agentName],
      ...(session ? { session } : {}),
      routedFrom: this.envName,
      ts: this._nextTs(),
    };
    const sending = this._dispatch(resolved.envName, routed, { to: envelope.to });
    // Already stored (the outbox writes before its first await), unless it was full.
    if (unlisted && this.outbox.entries(resolved.envName).some((e) => e.routed.id === routed.id)) {
      this._noticeUnlisted(envelope, resolved);
    }
    await sending;
  }

  /**
   * The machine is known but lists no such agent: probably a typo, maybe an
   * agent that is about to exist. The message is kept; the sender is told
   * which names there are. Not a `vortex-relay-direct-error`: that means
   * "not sent", and LAS would have the sender send it again.
   */
  _noticeUnlisted(envelope, { envName, agentName }) {
    if (!envelope.from) return;
    const key = `${envelope.from}\n${agentName}@${envName}`;
    if (Date.now() - (this._noticed.get(key) ?? -Infinity) < NOTICE_EVERY_MS) return;
    const names = [...new Set(this._resolveEntries().filter((e) => e.envName === envName).map((e) => e.agentName))];
    const distance = new Map(names.map((n) => [n, editDistance(n.toLowerCase(), agentName.toLowerCase())]));
    names.sort((a, b) => distance.get(a) - distance.get(b) || a.localeCompare(b));
    const shown = names.slice(0, NOTICE_MAX_NAMES).join(', ') + (names.length > NOTICE_MAX_NAMES ? ` and ${names.length - NOTICE_MAX_NAMES} more` : '');
    try {
      this.localClient.send(envelope.from, `${envName} lists no agent named "${agentName}". The message was kept and will be delivered to that name anyway; if it was a typo, send it again to the right one. `
        + (names.length ? `Agents on ${envName}, closest name first: ${shown}` : `${envName} lists no agents right now`), {
        kind: 'vortex-relay-direct-notice', to: envelope.to, known: names,
      });
      this._noticed.set(key, Date.now());
    } catch (err) {
      console.warn(`[vortex-relay:${this.envName}] could not tell ${envelope.from} that ${envelope.to} is not listed: ${err.message}`);
    }
  }

  _replyDirectError(envelope, reason) {
    if (!envelope.from) return;
    this.localClient.send(envelope.from, reason, {
      kind: 'vortex-relay-direct-error',
      to: envelope.to,
    });
  }

  /** Publish this environment's own agent roster to the relay (see directory.js). */
  async publishSelf(agents) {
    await publishDirectory(this.relay, this.envName, agents);
  }

  /**
   * Refresh the merged, all-environments directory used by exact-name
   * resolution (and, for anything not passed a static `directory` seed,
   * by pickTargets too). Logs — doesn't throw — on a name collision
   * across environments; resolveDirectoryName is what actually enforces
   * "never guess" at delivery time.
   */
  async syncDirectory() {
    // Guard against overlapping calls landing out of order: a real relay
    // read can take anywhere from milliseconds to tens of seconds (Nostr
    // queries especially), and syncDirectory() runs on a 15s timer — if an
    // earlier-started call happens to resolve AFTER a later-started one
    // (slower relay, network hiccup), the "last call to FINISH" naively
    // overwriting _mergedEntries would clobber fresher data with staler
    // data. Found live: a collision warning proved a merge briefly had
    // both environments' entries, but a lookup moments later saw
    // something else — this generation token makes only the
    // most-recently-STARTED call's result ever win, regardless of finish
    // order.
    const generation = ++this._syncGeneration;
    const { entries, collisions, failures, missing, peers } = await mergeDirectories(this.relay, this.envNames);
    if (generation !== this._syncGeneration) {
      // A newer syncDirectory() call has since started — its result (once
      // it lands) is what should win, not this now-stale one. Bail out
      // BEFORE logging anything about `collisions`/`entries`: warning
      // about what THIS call saw, when its result is about to be thrown
      // away, was actively misleading during a live incident — the log
      // implied _mergedEntries had a collision that, in the case that
      // actually mattered, it didn't yet.
      return { entries: this._mergedEntries, collisions };
    }
    const seen = new Map();
    for (const [name, envs] of collisions) {
      const key = [...envs].sort().join(',');
      seen.set(name, key);
      if (this._warnedCollisions.get(name) === key) continue;
      console.warn(`[vortex-relay:${this.envName}] "${name}" exists in multiple environments: ${envs.join(', ')} — exact-name delivery to the bare name will require a name@env qualifier unless one is local`);
    }
    // Forget names no longer colliding, so a later recurrence warns again.
    this._warnedCollisions = seen;
    // A failed read (every relay threw for that envName this cycle — e.g. a
    // simultaneous Gist rate-limit + Nostr timeout, seen live) means
    // "unknown this cycle," not "this environment has no agents." Without
    // this fallback, one bad cycle would silently drop that environment's
    // agents from _mergedEntries for ~15s, and any exact-name
    // (name@env) vortex-relay-direct lookup landing in that window got a
    // false not-found even though nothing changed on the far side.
    for (const envName of failures) {
      const stale = this._mergedEntries.filter((e) => e.envName === envName);
      if (stale.length) {
        console.warn(`[vortex-relay:${this.envName}] directory read for ${envName} failed this cycle — keeping ${stale.length} stale entr${stale.length === 1 ? 'y' : 'ies'} from the last successful sync`);
        entries.push(...stale);
      }
    }
    // No file found for an environment that had one: offline, a Nostr read
    // returns nothing instead of throwing. Keep what we knew (a roster
    // really emptied is a published file with no agents, not a missing one).
    for (const envName of missing) entries.push(...this._mergedEntries.filter((e) => e.envName === envName && !this.directory.includes(e)));
    // Static seed entries (if any) stay available too, e.g. for tests that
    // never call publishSelf/syncDirectory against a real relay directory.
    this._mergedEntries = [...this.directory, ...entries];
    this._publishLocalDirectory();
    this._notePeers(peers);
    this._saveDirectoryCache();
    return { entries: this._mergedEntries, collisions };
  }

  /** What this sync says about who is around: wakes the outbox when the network or a peer is back. */
  _notePeers(peers) {
    const back = [];
    for (const [env, peer] of peers) {
      const known = this._peers.get(env);
      if (known && peer.updatedAt < known.updatedAt) continue; // a relay's stale copy
      this._peers.set(env, peer);
      if (env !== this.envName && (!known || peer.updatedAt - known.updatedAt > AWAY_MS)) back.push(env);
    }
    const online = peers.size > 0;
    if (online && this._online === false) this.outbox.kick();
    this._online = online;
    for (const env of back) this.outbox.peerReappeared(env);
  }

  _loadDirectoryCache() {
    if (!this.directoryCacheFile) return;
    try {
      const { entries, peers } = JSON.parse(fs.readFileSync(this.directoryCacheFile, 'utf8'));
      const linked = (entries ?? []).filter((e) => e?.agentName && this._isLinked(e.envName));
      this._mergedEntries = [...this.directory, ...linked];
      this._peers = new Map(Object.entries(peers ?? {}));
    } catch (err) {
      if (err.code !== 'ENOENT') console.warn(`[vortex-relay:${this.envName}] directory cache unreadable (${err.message}) — waiting for the first sync`);
    }
  }

  _saveDirectoryCache() {
    if (!this.directoryCacheFile) return;
    const data = JSON.stringify({ entries: this._mergedEntries.filter((e) => !this.directory.includes(e)), peers: Object.fromEntries(this._peers) });
    if (data === this._lastDirectoryCache) return;
    try {
      writeAtomic(this.directoryCacheFile, data);
      this._lastDirectoryCache = data;
    } catch (err) {
      console.warn(`[vortex-relay:${this.envName}] could not write directory cache: ${err.message}`);
    }
  }

  /**
   * Make the merged directory readable on THIS environment's broker:
   * retained JSON on `vortex-relay/directory` (PROTOCOL.md), republished
   * only when it changes. It is the one place a local consumer (the LAS
   * backend) learns anything about agents on other machines — e.g. their
   * widget color, so a friend there is painted in its own tone.
   */
  _publishLocalDirectory() {
    const mqtt = this.localClient?.mqttClient;
    // Disconnected (the Mac slept): a publish now is lost. The next sync retries.
    if (!mqtt || mqtt.connected === false) return;
    const entries = this._mergedEntries.map(({ envName, agentName, scopeText, color }) => ({ envName, agentName, scopeText, ...(color ? { color } : {}) }));
    const signature = JSON.stringify(entries);
    // A new client means a reconnect: republish, the last one may not have arrived.
    if (signature === this._lastLocalDirectory && mqtt === this._lastDirectoryClient) return;
    this._lastLocalDirectory = signature;
    this._lastDirectoryClient = mqtt;
    mqtt.publish(LOCAL_DIRECTORY_TOPIC, JSON.stringify({ envName: this.envName, updatedAt: Date.now(), entries }), { qos: 1, retain: true }, (err) => {
      if (err) this._lastLocalDirectory = null;
    });
  }

  /**
   * Periodically republish this env's roster and refresh the merged
   * directory. Publish and sync are independent, deliberately:
   *
   *  - Different budgets (learned with the Gist transport, removed
   *    2026-12-23): a Gist write hit GitHub's separate
   *    "gist_update" secondary rate limit (100/hour, TOTAL across every
   *    writer sharing that token — not per-process), while a read doesn't.
   *    Chaining publish -> sync meant one rate-limited write silently
   *    starved every read behind it too — an environment already in the
   *    directory would stop seeing OTHER environments' updates just
   *    because ITS OWN publish failed, which has nothing to do with
   *    whether reads are still fine.
   *  - Different natural frequency: a roster changes rarely (an agent
   *    registers/deregisters); the merged directory (who else has shown
   *    up) is worth refreshing far more often, and cheaply, since reads
   *    aren't the scarce resource here.
   *
   * Defaults: publish every 5 min (12/hour per environment — two
   * environments sharing one token stay at 24/hour, well under the
   * 100/hour cap with room for manual/test traffic too); sync every 15s.
   */
  startDirectorySync(agents, { publishIntervalMs = 300000, syncIntervalMs = 15000 } = {}) {
    // Same overlap guard as startPolling, and for the same reason: a slow
    // relay round-trip shouldn't let ticks pile up into more and more
    // concurrent requests against the same relays over time.
    let publishBusy = false;
    let syncBusy = false;
    let lastPublished = null;
    // `agents` may be a (sync or async) function: the roster is re-read on
    // every tick, so agents that register after startup — or a LAS backend
    // that came up after vortexia — reach the directory instead of the
    // startup snapshot being republished forever.
    const currentRoster = async () => (typeof agents === 'function' ? agents() : agents);
    const publishTick = async ({ onlyIfChanged = false } = {}) => {
      if (publishBusy) return;
      publishBusy = true;
      try {
        const roster = await currentRoster();
        const signature = JSON.stringify(roster);
        if (onlyIfChanged && signature === lastPublished) return;
        await this.publishSelf(roster);
        lastPublished = signature;
      } catch (err) {
        console.error(`[vortex-relay:${this.envName}] directory publish failed:`, err);
      } finally {
        publishBusy = false;
      }
    };
    const syncTick = () => {
      if (syncBusy) return;
      syncBusy = true;
      this.syncDirectory()
        .catch((err) => console.error(`[vortex-relay:${this.envName}] directory sync failed:`, err))
        .finally(() => { syncBusy = false; });
      // Cheap local re-read; only a changed roster costs a relay write.
      publishTick({ onlyIfChanged: true });
    };
    publishTick();
    syncTick();
    this._publishTimer = setInterval(() => publishTick(), publishIntervalMs);
    this._directoryTimer = setInterval(syncTick, syncIntervalMs);
    return this;
  }

  stopDirectorySync() {
    clearInterval(this._publishTimer);
    clearInterval(this._directoryTimer);
    this._publishTimer = null;
    this._directoryTimer = null;
  }

  /** Start polling this environment's own file on the relay for incoming federated messages. */
  startPolling(intervalMs = 300) {
    // Overlap guard: a real relay read can take anywhere from
    // milliseconds to many seconds (a Gist 403 falling through to a
    // multi-relay Nostr query especially) — without this, a slow read
    // means the NEXT tick fires before it finishes, piling up more and
    // more concurrent in-flight queries against the same relays over
    // time. Found live: this is very likely why Nostr started timing out
    // on every relay simultaneously once Gist started 403ing on every
    // poll tick — every 1s poll fell through to a full 3-relay Nostr
    // query, and they stacked up faster than they could resolve.
    let busy = false;
    this._pollTimer = setInterval(() => {
      if (busy) return;
      busy = true;
      this._pollOnce()
        .catch((err) => console.error(`[vortex-relay:${this.envName}] poll failed:`, err))
        .finally(() => { busy = false; });
    }, intervalMs);
    return this;
  }

  stopPolling() {
    clearInterval(this._pollTimer);
    this._pollTimer = null;
  }

  async _pollOnce() {
    const messages = await this.relay.readFile(this.outboxFileFor(this.envName));
    if (!Array.isArray(messages)) return;
    let changed = false;
    const tooOld = [];
    // The store's own order isn't reliable (Nostr dates events by the second).
    const ordered = [...messages].sort((a, b) => (a?.ts ?? 0) - (b?.ts ?? 0));
    try {
      for (const m of ordered) {
        const received = this._receive(m, { tooOld });
        if (received === null) break;
        changed = received || changed;
      }
    } finally {
      if (changed) this._saveSeen();
    }
    if (tooOld.length) this._logTooOld(tooOld);
  }

  /**
   * A message from another environment, from the relay or handed over
   * directly. Delivers it unless it's a repeat, and acknowledges it if the
   * sender asks. Returns whether the seen-set changed, or null when the
   * local broker is unreachable and it has to be offered again later.
   */
  _receive(m, { tooOld = [] } = {}) {
    if (Array.isArray(m?.ackOf)) {
      this.outbox.acknowledge(m.routedFrom, m.ackOf);
      return false;
    }
    if (typeof m?.refusalOf === 'string') return this._receiveRefusal(m);
    const key = relayMessageKey(m);
    if (this._seen.has(key)) {
      this._queueAck(m, key);
      return false;
    }
    if (this._isTooOld(m)) {
      if (!this._reportedOld.has(key)) tooOld.push(m);
      this._reportedOld.add(key);
      return false;
    }
    // The broker connection drops when the Mac sleeps: leave it unseen, the
    // next poll after the gateway reconnects (or the sender's retry) delivers it.
    if (this.localClient?.connected === false) return null;
    const remote = bareName(m.from);
    const fromFriend = m.routedFrom && m.routedFrom !== this.envName;
    const refused = fromFriend ? (m.agentNames ?? []).filter((a) => !this.allows(m.routedFrom, a, remote)) : [];
    if (refused.length) this._refuse(m, refused, remote);
    const allowed = refused.length ? { ...m, agentNames: m.agentNames.filter((a) => !refused.includes(a)) } : m;
    try {
      if (allowed.agentNames?.length || !refused.length) this._deliverLocally(allowed);
    } catch (err) {
      if (this.localClient?.connected === false) return null;
      // Undeliverable (malformed): retrying every poll would never help.
      console.error(`[vortex-relay:${this.envName}] dropped undeliverable message ${key}: ${err.message}`);
    }
    this._seen.set(key, Date.now());
    this._queueAck(m, key);
    return true;
  }

  /**
   * Our rules don't let these local agents talk with `remote` at
   * m.routedFrom: not delivered (still acknowledged, so it isn't sent again),
   * and the sender gets an answer back by the same way messages go.
   */
  _refuse(m, agents, remote) {
    console.warn(`[vortex-relay:${this.envName}] refused ${m.id} from ${remote}@${m.routedFrom} to ${agents.join(', ')}: not allowed by the rules for ${m.routedFrom}`);
    if (!m.id || !m.from || !this._isLinked(m.routedFrom)) return;
    this.outbox.add(m.routedFrom, {
      id: crypto.randomUUID(),
      refusalOf: m.id,
      from: `vortex-relay`,
      agentNames: [remote],
      text: agents.map((a) => refusalText(this.envName, m.routedFrom, a, remote, { theirs: true })).join('; '),
      routedFrom: this.envName,
      ts: this._nextTs(),
    }).catch((err) => console.error(`[vortex-relay:${this.envName}] could not send a refusal to ${m.routedFrom}:`, err));
  }

  /** A machine refused something we sent: tell the agent that sent it. Only for ids we sent there. */
  _receiveRefusal(m) {
    const key = relayMessageKey(m);
    if (this._seen.has(key)) { this._queueAck(m, key); return false; }
    const sent = this._sent.get(m.refusalOf);
    if (!sent || sent.env !== m.routedFrom) {
      console.warn(`[vortex-relay:${this.envName}] a refusal from ${m.routedFrom} for ${m.refusalOf}, which we didn't send there (or before a restart) — ignored`);
    } else if (!this._tellSender(sent.sender, String(m.text ?? ''), { to: sent.to, failedId: m.refusalOf })) {
      return null; // the broker is unreachable: next poll
    }
    this.outbox.acknowledge(m.routedFrom, [m.refusalOf]);
    this._seen.set(key, Date.now());
    this._queueAck(m, key);
    return true;
  }

  _queueAck(m, key) {
    if (!m.ack || !m.id || !m.routedFrom || m.routedFrom === this.envName || !this._isLinked(m.routedFrom)) return;
    const attempt = Number(m.attempt) || 1;
    if (attempt <= (this._acked.get(key) ?? 0)) return;
    let pending = this._pendingAcks.get(m.routedFrom);
    if (!pending) this._pendingAcks.set(m.routedFrom, pending = { ids: new Map(), at: Date.now() + this._ackDelayMs });
    pending.ids.set(m.id, Math.max(attempt, pending.ids.get(m.id) ?? 0));
  }

  /**
   * An ack is a routed message for nobody (`agentNames: []`) carrying the
   * ids, so a version that knows nothing of acks delivers it to no one. Not
   * kept in the outbox: if it's lost, the sender sends again and is answered again.
   */
  async _flushAcks() {
    for (const [env, pending] of this._pendingAcks) {
      if (pending.busy || pending.at > Date.now()) continue;
      const batch = [...pending.ids].slice(0, ACK_BATCH);
      pending.busy = true;
      try {
        await this._deliverToEnv(env, {
          id: crypto.randomUUID(), agentNames: [], ackOf: batch.map(([id]) => id), routedFrom: this.envName, ts: Date.now(),
        });
        for (const [id, attempt] of batch) {
          this._acked.set(`id:${id}`, attempt);
          if (pending.ids.get(id) === attempt) pending.ids.delete(id);
        }
        this._saveSeen();
        pending.at = Date.now() + this._ackDelayMs;
      } catch {
        pending.at = Date.now() + ACK_RETRY_MS;
      } finally {
        pending.busy = false;
      }
      if (!pending.ids.size) this._pendingAcks.delete(env);
    }
  }

  _isTooOld(m) {
    const ts = m?.ts;
    // Sent again by a machine still waiting for our ack: we never had it.
    if (this._since && (ts ?? 0) < this._since && !(m?.ack && m.attempt > 1)) return true;
    return typeof ts === 'number' && ts < Date.now() - SEEN_TTL_MS;
  }

  _logTooOld(messages) {
    const when = (ts) => (typeof ts === 'number' ? new Date(ts).toISOString() : 'no date');
    const shown = messages.slice(0, 10).map((m) => `${m?.from}@${m?.routedFrom} -> ${(m?.agentNames ?? []).join('+')} (${when(m?.ts)})`);
    const more = messages.length > shown.length ? `, and ${messages.length - shown.length} more` : '';
    const since = this._since ? ` or from before ${when(this._since)}` : '';
    console.warn(`[vortex-relay:${this.envName}] not delivering ${messages.length} stored message(s) older than ${SEEN_TTL_MS / DAY_MS} days${since}: ${shown.join(', ')}${more}`);
  }

  _loadSeen() {
    const seen = new Map();
    if (!this.seenFile) return seen;
    try {
      const data = JSON.parse(fs.readFileSync(this.seenFile, 'utf8'));
      for (const [k, t] of Object.entries(data?.seen ?? {})) seen.set(k, t);
      if (typeof data?.since === 'number') this._since = data.since;
      for (const [k, n] of Object.entries(data?.acked ?? {})) if (seen.has(k)) this._acked.set(k, n);
    } catch (err) {
      if (err.code === 'ENOENT') {
        // First run. Write the file now, not on the first message: a machine
        // that had received nothing looked new on every start, and dropped
        // whatever was sent while it was off.
        this._since = this.enrolledAt ? this.enrolledAt - ENROLL_MARGIN_MS : Date.now() - SEEN_BOOTSTRAP_WINDOW_MS;
        this._seen = seen;
        this._saveSeen();
      } else console.warn(`[vortex-relay:${this.envName}] relay seen-set ${this.seenFile} unreadable (${err.message}) — starting empty`);
    }
    return seen;
  }

  _saveSeen() {
    if (!this.seenFile) return;
    // Bounded: drop entries past their keep time, then the oldest beyond the cap.
    const cutoff = Date.now() - SEEN_KEEP_MS;
    let entries = [...this._seen].filter(([, t]) => t >= cutoff);
    if (entries.length > SEEN_MAX) entries = entries.sort((a, b) => a[1] - b[1]).slice(-SEEN_MAX);
    this._seen = new Map(entries);
    for (const k of this._acked.keys()) if (!this._seen.has(k)) this._acked.delete(k);
    try {
      writeAtomic(this.seenFile, JSON.stringify({
        ...(this._since ? { since: this._since } : {}),
        seen: Object.fromEntries(entries),
        ...(this._acked.size ? { acked: Object.fromEntries(this._acked) } : {}),
      }));
    } catch (err) {
      console.warn(`[vortex-relay:${this.envName}] could not write relay seen-set ${this.seenFile}: ${err.message}`);
    }
  }
}
