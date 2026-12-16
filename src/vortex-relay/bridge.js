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
import { ConnectionRouter, LocalConnection, DirectConnection, RelayConnection, qualifySender } from './connection.js';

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

const LEARNED_TTL_MS = 6 * 60 * 60 * 1000;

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
   */
  get envNames() {
    return typeof this._envNames === 'function' ? this._envNames() : this._envNames;
  }

  set envNames(value) {
    this._envNames = value;
  }

  constructor({ envName, relay, directory = [], envNames, matchOpts = {}, transportPins = {}, seenFile = null, enrolledAt = null, directCredentialsFor = null }) {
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
    // Messages older than this are not delivered (first run); persisted in
    // seenFile, so it holds across restarts and empty reads. null = no limit.
    this._since = null;
    // Keys already reported as too old to deliver, so each is logged once per run.
    this._reportedOld = new Set();
    this._seen = this._loadSeen();
    // What resolveDirectoryName() searches — starts as the static seed,
    // widened by syncDirectory() once it's run at least once.
    this._mergedEntries = directory;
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
  }

  /** Candidate Connections for `envName`, cheapest/fastest first is handled by the router — this just filters to what applies. */
  _connectionsFor(envName) {
    if (envName === this.envName) return [this._localConnection];
    const connections = [];
    const direct = this._directTransports.get(envName);
    if (direct) connections.push(new DirectConnection(direct));
    connections.push(this._relayConnection);
    return connections;
  }

  /** Register a live DirectTransport for `envName` and connect it. */
  async attachDirectTransport(envName, transport) {
    await this.detachDirectTransport(envName);
    this._directTransports.set(envName, transport);
    await transport.connect();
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
    return this;
  }

  async _onLocalMessage(envelope) {
    if (envelope.kind === VORTEX_RELAY_DIRECT_KIND) {
      return this._onDirectMessage(envelope);
    }
    if (envelope.kind !== VORTEX_RELAY_KIND) return;

    const targets = await pickTargets(envelope.intent, this._mergedEntries, this.matchOpts);
    const agentNamesByEnv = new Map();
    for (const t of targets) {
      if (!agentNamesByEnv.has(t.envName)) agentNamesByEnv.set(t.envName, []);
      agentNamesByEnv.get(t.envName).push(t.agentName);
    }

    for (const [envName, agentNames] of agentNamesByEnv) {
      const routed = {
        id: crypto.randomUUID(),
        from: envelope.from,
        intent: envelope.intent,
        text: envelope.text,
        agentNames,
        routedFrom: this.envName,
        ts: Date.now(),
      };
      await this._deliverToEnv(envName, routed);
    }
  }

  /**
   * Send `routed` to `envName` via whichever Connection applies — local,
   * a live DirectTransport, or the relay/lake — picked by ConnectionRouter
   * (cheapest/fastest available, falling back on failure), or pinned via
   * transportPins[envName] (see connection.js and the constructor doc).
   */
  async _deliverToEnv(envName, routed) {
    await this._router.deliver(envName, routed, this._connectionsFor(envName), { pin: this.transportPins[envName] });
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
    const resolved = resolveDirectoryName(address, this.envName, this._resolveEntries());

    if (resolved.status === 'not-found') {
      this._replyDirectError(envelope, `no agent named "${envelope.to}" is known across vortex-relay`);
      return;
    }
    if (resolved.status === 'ambiguous') {
      this._replyDirectError(
        envelope,
        `"${envelope.to}" exists in more than one environment — use one of: ${resolved.candidates.join(', ')}`,
      );
      return;
    }

    const routed = {
      id: crypto.randomUUID(),
      from: envelope.from,
      text: envelope.text,
      agentNames: [resolved.agentName],
      ...(session ? { session } : {}),
      routedFrom: this.envName,
      ts: Date.now(),
    };
    await this._deliverToEnv(resolved.envName, routed);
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
    const { entries, collisions, failures, missing } = await mergeDirectories(this.relay, this.envNames);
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
    return { entries: this._mergedEntries, collisions };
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
   *  - Different budgets: a GistRelay write hits GitHub's separate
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
    try {
      for (const m of messages) {
        const key = relayMessageKey(m);
        if (this._seen.has(key)) continue;
        if (this._isTooOld(m)) {
          if (!this._reportedOld.has(key)) tooOld.push(m);
          this._reportedOld.add(key);
          continue;
        }
        // The broker connection drops when the Mac sleeps: leave the rest
        // unseen, the next poll after the gateway reconnects delivers them.
        if (this.localClient?.connected === false) break;
        try {
          this._deliverLocally(m);
        } catch (err) {
          if (this.localClient?.connected === false) break;
          // Undeliverable (malformed): retrying every poll would never help.
          console.error(`[vortex-relay:${this.envName}] dropped undeliverable message ${key}: ${err.message}`);
        }
        this._seen.set(key, Date.now());
        changed = true;
      }
    } finally {
      if (changed) this._saveSeen();
    }
    if (tooOld.length) this._logTooOld(tooOld);
  }

  _isTooOld(m) {
    const ts = m?.ts;
    if (this._since && (ts ?? 0) < this._since) return true;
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
    try {
      fs.mkdirSync(path.dirname(this.seenFile), { recursive: true });
      const tmp = `${this.seenFile}.tmp`;
      fs.writeFileSync(tmp, JSON.stringify({ ...(this._since ? { since: this._since } : {}), seen: Object.fromEntries(entries) }));
      fs.renameSync(tmp, this.seenFile);
    } catch (err) {
      console.warn(`[vortex-relay:${this.envName}] could not write relay seen-set ${this.seenFile}: ${err.message}`);
    }
  }
}
