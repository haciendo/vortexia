// Machine-to-machine signals (no agent, no mailbox): a small JSON object from
// this environment to a paired one, fire-and-forget. First use: "mic-hold",
// so the Macs in the same room go quiet while José dictates on one of them.
//
// Local contract (LAS, loopback only like every vortexia/* topic):
//   publish   vortexia/env-signal/send  {"to": "<envName>", "signal": {...}}
//   subscribe vortexia/env-signal/recv  {"from": "<envName>", "signal": {...}, "ts": ms}
// QoS 0, never retained, no retries: the sender renews (LAS: every 10 s) and
// the receiver lets it expire (LAS: 30 s).
//
// Path, cheapest first:
// Every send goes over both paths below (when available); the receiver keeps
// the first copy by id.
//   1. LAN direct: the bridge's live connection to the peer's broker
//      publishes vortex-relay/env-signal/in/<ourEnv> there. The peer's broker
//      only lets a signed-in friend publish under its own envName (broker.js),
//      and the peer's EnvSignals republishes it as .../recv.
//   2. Nostr: an ephemeral event (kind 27879, not stored by relays), NIP-44
//      encrypted to the friend's key, p-tagged. Only active env friends'
//      events are accepted, and only fresh ones (≤ 30 s).
// Only active `env` friends can be addressed or heard.

import crypto from 'node:crypto';
import mqtt from 'mqtt';
import { nostrWebSocket } from './nostrWebSocket.js';

export const ENV_SIGNAL_SEND = 'vortexia/env-signal/send';
export const ENV_SIGNAL_RECV = 'vortexia/env-signal/recv';
export const ENV_SIGNAL_IN_PREFIX = 'vortex-relay/env-signal/in/';
export const ENV_SIGNAL_KIND = 27879; // ephemeral range (20000–29999): relays forward, never store
export const MAX_SIGNAL_BYTES = 2048;
const MAX_AGE_MS = 30_000;

export class EnvSignals {
  /**
   * @param {object} opts
   * @param {string} opts.envName
   * @param {number} opts.mqttPort - the local broker
   * @param {import('./friends.js').FriendsStore} opts.friends
   * @param {(envName: string) => any} [opts.directFor] - the bridge's DirectMqttTransport for a peer, if any
   * @param {Uint8Array|null} [opts.secretKey] - Nostr key; without it there is no relay fallback
   * @param {string[]} [opts.relays]
   * @param {object} [opts.pool] - SimplePool-like {subscribeMany, publish, close} (tests)
   */
  constructor({ envName, mqttPort, host = '127.0.0.1', friends, directFor = () => null, secretKey = null, relays = [], pool = null, logger = console, now = Date.now }) {
    this.envName = envName;
    this.mqttPort = mqttPort;
    this.host = host;
    this.friends = friends;
    this.directFor = directFor;
    this.secretKey = secretKey;
    this.relays = relays;
    this.pool = pool;
    this.logger = logger;
    this.now = now;
    this._seen = new Map(); // nostr event id → expiry
    this._seenSignals = new Map(); // signal id → expiry (LAN + Nostr copies of one send)
    this._sub = null;
    this.mqtt = null;
  }

  async start() {
    this.mqtt = mqtt.connect(`mqtt://${this.host}:${this.mqttPort}`, {
      clientId: `vortexia-env-signal-${crypto.randomBytes(4).toString('hex')}`,
      // Fire-and-forget traffic: mqtt.js's own reconnect is fine here.
      reconnectPeriod: 2000,
      keepalive: 15,
    });
    this.mqtt.on('message', (topic, payload) => this._onLocal(topic, payload));
    this.mqtt.on('connect', () => this.mqtt.subscribe([ENV_SIGNAL_SEND, `${ENV_SIGNAL_IN_PREFIX}+`], { qos: 0 }));
    this.mqtt.on('error', (err) => this.logger.warn?.(`[vortexia] env-signal: local broker: ${err.message}`));
    await new Promise((resolve) => this.mqtt.once('connect', resolve));

    if (this.secretKey && this.relays.length) {
      const { getPublicKey, SimplePool } = await import('nostr-tools');
      this.pubkey = getPublicKey(this.secretKey);
      if (!this.pool) this.pool = new SimplePool({ enablePing: true, enableReconnect: true, websocketImplementation: await nostrWebSocket() });
      // One filter object, not an array: this nostr-tools takes a single
      // Filter, and relays reject an array ("invalid type: sequence"), which
      // silently killed every Nostr-delivered signal (2026-12-04).
      this._sub = this.pool.subscribeMany(
        this.relays,
        { kinds: [ENV_SIGNAL_KIND], '#p': [this.pubkey], since: Math.floor(this.now() / 1000) - 30 },
        { onevent: (e) => this._onNostr(e).catch((err) => this.logger.warn?.(`[vortexia] env-signal: nostr event: ${err.message}`)) },
      );
    }
    return this;
  }

  async close() {
    try { this._sub?.close(); } catch { /* already closed */ }
    await new Promise((resolve) => (this.mqtt ? this.mqtt.end(false, {}, resolve) : resolve()));
  }

  _envFriend(envName) {
    const f = this.friends.get(envName);
    return f && !f.revokedAt && f.role === 'env' ? f : null;
  }

  _onLocal(topic, payload) {
    let msg;
    try { msg = JSON.parse(payload.toString()); } catch { return; }
    if (topic === ENV_SIGNAL_SEND) {
      this.send(msg?.to, msg?.signal).catch((err) => this.logger.warn?.(`[vortexia] env-signal → ${msg?.to}: ${err.message}`));
      return;
    }
    if (topic.startsWith(ENV_SIGNAL_IN_PREFIX)) {
      const from = topic.slice(ENV_SIGNAL_IN_PREFIX.length);
      if (!this._envFriend(from)) return;
      this._deliver(from, msg?.signal, msg?.ts, msg?.id);
    }
  }

  _deliver(from, signal, ts, id) {
    if (!signal || typeof signal !== 'object') return;
    const now = this.now();
    const t = Number(ts) || now;
    if (now - t > MAX_AGE_MS) return;
    // Each send goes over LAN and Nostr both: hand LAS only the first copy.
    if (id) {
      for (const [k, exp] of this._seenSignals) if (exp < now) this._seenSignals.delete(k);
      if (this._seenSignals.has(id)) return;
      this._seenSignals.set(id, now + 2 * MAX_AGE_MS);
    }
    this.mqtt.publish(ENV_SIGNAL_RECV, JSON.stringify({ from, signal, ts: t, ...(id ? { id } : {}) }), { qos: 0, retain: false });
  }

  /**
   * Send one signal to a paired env, over LAN direct (when connected) AND
   * Nostr: a LAN socket can look connected for up to ~30 s after the peer
   * moved (DHCP) or slept, and a QoS 0 publish into it vanishes silently
   * (2026-12-04: ba-mac → uy-mac lost every signal). The receiver drops the
   * second copy by id. Resolves with the paths used, e.g. ['lan', 'nostr'].
   */
  async send(to, signal) {
    if (!signal || typeof signal !== 'object' || Array.isArray(signal)) throw new Error('signal must be an object');
    const friend = this._envFriend(to);
    if (!friend) throw new Error(`"${to}" is not an active env friend`);
    const body = JSON.stringify({ signal, ts: this.now(), id: crypto.randomBytes(8).toString('hex') });
    if (Buffer.byteLength(body) > MAX_SIGNAL_BYTES) throw new Error(`signal over ${MAX_SIGNAL_BYTES} bytes`);

    const direct = this.directFor(to);
    const directMqtt = direct?.connected ? direct.client?.mqttClient : null;
    const paths = [];
    if (directMqtt?.connected) {
      directMqtt.publish(`${ENV_SIGNAL_IN_PREFIX}${this.envName}`, body, { qos: 0, retain: false });
      paths.push('lan');
    }
    if (!this.pool || !this.pubkey) {
      if (paths.length) return paths;
      throw new Error(`no LAN path to ${to} and no Nostr key`);
    }
    const { finalizeEvent } = await import('nostr-tools');
    const nip44 = await import('nostr-tools/nip44');
    const event = finalizeEvent({
      kind: ENV_SIGNAL_KIND,
      created_at: Math.floor(this.now() / 1000),
      tags: [['p', friend.pubkey]],
      content: nip44.encrypt(body, nip44.getConversationKey(this.secretKey, friend.pubkey)),
    }, this.secretKey);
    // Fire-and-forget: one relay taking it is enough, nobody waits on the rest.
    for (const p of this.pool.publish(this.relays, event)) Promise.resolve(p).catch(() => {});
    paths.push('nostr');
    return paths;
  }

  async _onNostr(event) {
    const t = this.now();
    for (const [id, exp] of this._seen) if (exp < t) this._seen.delete(id);
    if (this._seen.has(event.id)) return;
    this._seen.set(event.id, t + 2 * MAX_AGE_MS);
    if (t / 1000 - event.created_at > MAX_AGE_MS / 1000) return;
    const friend = this.friends.byPubkey(event.pubkey);
    if (!friend || friend.role !== 'env') return;
    const { verifyEvent } = await import('nostr-tools');
    if (!verifyEvent(event)) return;
    const nip44 = await import('nostr-tools/nip44');
    const msg = JSON.parse(nip44.decrypt(event.content, nip44.getConversationKey(this.secretKey, event.pubkey)));
    this._deliver(friend.envName, msg?.signal, msg?.ts, msg?.id);
  }
}
