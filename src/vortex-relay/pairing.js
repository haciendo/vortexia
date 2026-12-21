// Pairing sessions (docs/adr/0001-device-pairing.md §3, §10).
//
// A session starts when the LAS UI (or the CLI) asks for one: a single-use
// token goes into a `vxpair:` URI shown as a QR. A signed PAIR_REQUEST that
// carries the token moves it to `pending`, and a human decision then makes
// it `paired` (friend added, PAIR_ACK ready) or `rejected`. Past expiresAt,
// an undecided session becomes `expired`. Tokens are burned on first use.
//
// A phone's session lives minutes, in memory. A machine invitation (role
// env, ADR LAS-0011 §1) lives up to 24 h and is kept in `stateFile`, so a
// restart or `las update` doesn't void a code already sent by chat; with
// `autoAccept` its valid token is the consent and no human decides.

import crypto from 'node:crypto';
import { normalizeRules, checkRulesMode } from './friends.js';
import fs from 'node:fs';
import path from 'node:path';

export const DEFAULT_PAIR_TTL_MS = 600_000;
export const MAX_PAIR_TTL_MS = 900_000;
export const MAX_ENV_PAIR_TTL_MS = 24 * 3_600_000;
export const DEVICE_EVENT_KIND = 7879;

/** "3F9A·C21E·77B0·4D18" — first 8 bytes of a pubkey, for humans to compare. */
export function fingerprint(pubkeyHex) {
  return String(pubkeyHex).slice(0, 16).toUpperCase().match(/.{4}/g).join('·');
}

export function buildPairUri({ envName, pubkey, token, role, lan = [], ts = [], relays = [], expiresAt = null }) {
  const q = new URLSearchParams({ env: envName, pk: pubkey, t: token, role });
  if (expiresAt) q.set('x', String(expiresAt));
  if (lan.length) q.set('lan', lan.join(','));
  if (ts.length) q.set('ts', ts.join(','));
  if (relays.length) q.set('r', relays.join(','));
  return `vxpair:1?${q.toString()}`;
}

/** The fields of a `vxpair:` URI, or throws. */
export function parsePairUri(uri) {
  const m = /vxpair:1\?(\S+)/.exec(String(uri || '').trim());
  if (!m) throw new Error('not a vxpair: code');
  const q = new URLSearchParams(m[1]);
  const list = (k) => (q.get(k) ? q.get(k).split(',').filter(Boolean) : []);
  const out = { envName: q.get('env') || '', pubkey: (q.get('pk') || '').toLowerCase(), token: q.get('t') || '', role: q.get('role') || 'device', lan: list('lan'), ts: list('ts'), relays: list('r'), expiresAt: Number(q.get('x')) || null };
  if (!out.envName || /[\s/@,:#+|]/.test(out.envName)) throw new Error('the code carries no valid machine name');
  if (!/^[0-9a-f]{64}$/.test(out.pubkey)) throw new Error('the code carries no valid key');
  if (!out.token) throw new Error('the code carries no token');
  return out;
}

export class PairingManager {
  /**
   * @param {object} opts
   * @param {string} opts.envName
   * @param {Uint8Array} opts.secretKey - this env's Nostr key (signs PAIR_ACK)
   * @param {import('./friends.js').FriendsStore} opts.friends
   * @param {() => {lan?: string[], ts?: string[]}} [opts.endpoints]
   * @param {string[]} [opts.relays]
   * @param {(pending: object[]) => void} [opts.onPendingChange]
   * @param {(event: object) => void} [opts.onEvent] - paired/rejected/expired/cancelled
   */
  constructor({ envName, secretKey, friends, endpoints = () => ({}), relays = [], now = Date.now, onPendingChange = () => {}, onEvent = () => {}, stateFile = null }) {
    this.envName = envName;
    this.secretKey = secretKey;
    this.friends = friends;
    this.endpoints = endpoints;
    this.relays = relays;
    this.now = now;
    this.onPendingChange = onPendingChange;
    this.onEvent = onEvent;
    this.sessions = new Map();
    this._pubkey = null;
    this.stateFile = stateFile;
    this._load();
  }

  // Only machine invitations are kept: a phone's QR is on screen for minutes.
  _load() {
    if (!this.stateFile) return;
    try {
      const { sessions } = JSON.parse(fs.readFileSync(this.stateFile, 'utf8'));
      for (const s of sessions ?? []) if (s?.sessionId && s.expiresAt > this.now()) this.sessions.set(s.sessionId, s);
    } catch (err) {
      if (err.code !== 'ENOENT') console.warn(`[vortexia] pairing: ${this.stateFile} unreadable (${err.message}) — open invitations lost`);
    }
  }

  _save() {
    if (!this.stateFile) return;
    const sessions = [...this.sessions.values()].filter((s) => s.role === 'env' && (s.state === 'waiting' || s.state === 'pending'));
    try {
      fs.mkdirSync(path.dirname(this.stateFile), { recursive: true });
      const tmp = `${this.stateFile}.${process.pid}.tmp`;
      fs.writeFileSync(tmp, JSON.stringify({ sessions }), { mode: 0o600 });
      fs.renameSync(tmp, this.stateFile);
    } catch (err) {
      console.warn(`[vortexia] pairing: could not save invitations: ${err.message}`);
    }
  }

  async pubkey() {
    if (!this._pubkey) this._pubkey = (await import('nostr-tools')).getPublicKey(this.secretKey);
    return this._pubkey;
  }

  /**
   * @param {object} [opts]
   * @param {'device'|'env'} [opts.role]
   * @param {number} [opts.ttlMs] - up to 15 min for a device, 24 h for a machine (its default)
   * @param {boolean} [opts.autoAccept] - machines only: a valid token is the consent
   * @param {Array<{local: string, remote: string}>} [opts.rules] - machines only: the new friend's rules
   * @param {'replace'|'merge'} [opts.rulesMode] - if it is already a friend when it accepts: replace its rules, or add to them
   */
  async start({ role = 'device', label, ttlMs, autoAccept = false, rules, rulesMode } = {}) {
    const mode = checkRulesMode(rulesMode);
    if (!['device', 'env'].includes(role)) throw new Error('role must be device or env');
    if (autoAccept && role !== 'env') throw new Error('autoAccept is for machine invitations (role env)');
    const max = role === 'env' ? MAX_ENV_PAIR_TTL_MS : MAX_PAIR_TTL_MS;
    const ttl = Math.min(Math.max(Number(ttlMs) || (role === 'env' ? MAX_ENV_PAIR_TTL_MS : DEFAULT_PAIR_TTL_MS), 30_000), max);
    if (rules !== undefined && role !== 'env') throw new Error('rules are for machine invitations (role env)');
    const sessionId = crypto.randomUUID();
    const token = crypto.randomBytes(16).toString('base64url');
    const expiresAt = this.now() + ttl;
    const { lan = [], ts = [] } = this.endpoints() || {};
    const uri = buildPairUri({ envName: this.envName, pubkey: await this.pubkey(), token, role, lan, ts, relays: this.relays, ...(role === 'env' ? { expiresAt } : {}) });
    const cleanRules = rules === undefined ? undefined : normalizeRules(rules);
    this.sessions.set(sessionId, { sessionId, token, role, label, expiresAt, state: 'waiting', requester: null, reply: null, autoAccept: Boolean(autoAccept), ...(cleanRules ? { rules: cleanRules, rulesMode: mode } : {}) });
    this._save();
    return { sessionId, uri, expiresAt };
  }

  cancel(sessionId) {
    const s = this.sessions.get(sessionId);
    if (!s) return false;
    if (s.state === 'waiting' || s.state === 'pending') {
      const wasPending = s.state === 'pending';
      s.state = 'cancelled';
      s.token = null;
      this._save();
      this.onEvent({ type: 'cancelled', sessionId });
      if (wasPending) this._emitPending();
    }
    return true;
  }

  /**
   * A signed event (already signature-checked by the caller) whose
   * decrypted payload is a PAIR_REQUEST. Returns the sessionId it moved to
   * pending.
   * @param {{pubkey: string}} event
   * @param {{type: 'PAIR_REQUEST', token: string, envName: string, label?: string}} payload
   */
  handleRequest(event, payload) {
    this.sweep();
    if (payload?.type !== 'PAIR_REQUEST') throw new Error('not a PAIR_REQUEST');
    const s = [...this.sessions.values()].find((x) => x.token && x.token === payload.token);
    if (!s) throw new Error('unknown or used token');
    if (s.state !== 'waiting') throw new Error(`session is ${s.state}`);
    const envName = String(payload.envName || '');
    if (!envName || /[\s/@,:#+|]/.test(envName)) throw new Error(`invalid envName "${envName}"`);
    if (envName === this.envName) throw new Error('envName is this environment');
    const holder = this.friends.byPubkey(event.pubkey);
    if (holder && holder.envName !== envName) throw new Error(`this key is already paired as "${holder.envName}"`);
    // Nobody looks at the key here, so a code can't take over a trusted name.
    const conflict = s.autoAccept && this.friends.nameConflict(envName, event.pubkey);
    if (conflict) throw new Error(conflict);
    s.token = null; // single use, burned now
    s.state = 'pending';
    s.requester = { pubkey: event.pubkey, envName, label: payload.label || s.label || envName, requestedAt: this.now() };
    this._save();
    if (s.autoAccept) {
      // The token proves the code reached them; whoever made it chose to send it.
      this.decide(s.sessionId, true).catch((err) => console.warn(`[vortexia] pairing: accepting ${envName}: ${err.message}`));
    } else {
      this._emitPending();
    }
    return s.sessionId;
  }

  /** @returns {Promise<{ok: true, envName: string} | {ok: false, error: string}>} */
  async decide(sessionId, accept) {
    this.sweep();
    const s = this.sessions.get(sessionId);
    if (!s) return { ok: false, error: 'unknown session' };
    if (s.state === 'expired') return { ok: false, error: 'expired' };
    if (s.state !== 'pending') return { ok: false, error: `session is ${s.state}` };
    const { envName, pubkey, label } = s.requester;
    if (accept) {
      this.friends.add({ envName, pubkey, role: s.role, label, ...(s.rules ? { rules: s.rules, rulesMode: s.rulesMode } : {}) });
      s.state = 'paired';
      s.reply = await this._reply(pubkey, {
        type: 'PAIR_ACK', homeEnvName: this.envName, homePubkey: await this.pubkey(), role: s.role,
        endpoints: this.endpoints() || {}, relays: this.relays,
      });
      this.onEvent({ type: 'paired', sessionId, envName });
    } else {
      s.state = 'rejected';
      s.reply = await this._reply(pubkey, { type: 'PAIR_REJECT', homeEnvName: this.envName });
      this.onEvent({ type: 'rejected', sessionId, envName });
    }
    this._save();
    this._emitPending();
    return { ok: true, envName };
  }

  /** What a requester polling its session sees: {state, event?}. */
  status(sessionId) {
    this.sweep();
    const s = this.sessions.get(sessionId);
    if (!s) return null;
    return { state: s.state, ...(s.reply ? { event: s.reply } : {}) };
  }

  pending() {
    return [...this.sessions.values()].filter((s) => s.state === 'pending').map((s) => ({
      sessionId: s.sessionId, role: s.role, envName: s.requester.envName, label: s.requester.label,
      fingerprint: fingerprint(s.requester.pubkey), requestedAt: s.requester.requestedAt, expiresAt: s.expiresAt,
    }));
  }

  /** Expire undecided sessions; forget finished ones an hour after expiry. */
  sweep() {
    const t = this.now();
    let pendingChanged = false;
    for (const s of this.sessions.values()) {
      if ((s.state === 'waiting' || s.state === 'pending') && t > s.expiresAt) {
        if (s.state === 'pending') pendingChanged = true;
        s.state = 'expired';
        s.token = null;
        this.onEvent({ type: 'expired', sessionId: s.sessionId, ...(s.requester ? { envName: s.requester.envName } : {}) });
        this._save();
      }
      if (t > s.expiresAt + 3_600_000) this.sessions.delete(s.sessionId);
    }
    if (pendingChanged) this._emitPending();
  }

  _emitPending() {
    this.onPendingChange(this.pending());
  }

  async _reply(recipientPubkey, payload) {
    return encryptEventTo(this.secretKey, recipientPubkey, payload);
  }
}

/** A signed kind-7879 event whose content is `payload` NIP-44 encrypted to `recipientPubkey`. */
export async function encryptEventTo(secretKey, recipientPubkey, payload) {
  const { finalizeEvent } = await import('nostr-tools');
  const nip44 = await import('nostr-tools/nip44');
  const key = nip44.getConversationKey(secretKey, recipientPubkey);
  return finalizeEvent({
    kind: DEVICE_EVENT_KIND,
    created_at: Math.floor(Date.now() / 1000),
    tags: [['p', recipientPubkey]],
    content: nip44.encrypt(JSON.stringify(payload), key),
  }, secretKey);
}

/** Verify a 7879 event and decrypt its payload with our key. Throws on anything invalid. */
export async function openEvent(secretKey, event) {
  const { verifyEvent } = await import('nostr-tools');
  const nip44 = await import('nostr-tools/nip44');
  if (!event || event.kind !== DEVICE_EVENT_KIND) throw new Error(`event kind must be ${DEVICE_EVENT_KIND}`);
  if (!verifyEvent(event)) throw new Error('bad signature');
  const payload = JSON.parse(nip44.decrypt(event.content, nip44.getConversationKey(secretKey, event.pubkey)));
  return payload;
}
