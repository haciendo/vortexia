// Joining a machine with its invitation code (ADR LAS-0011 §1): the side
// that received a `vxpair:` code with role=env sends a signed, encrypted
// PAIR_REQUEST to the inviter, over the relays and over the LAN when the
// code lists addresses, and adds the inviter as an `env` friend when its
// PAIR_ACK arrives. Nothing is pasted back.
//
// The inviter may be off when the code is used (a PC that is off most of the
// day): the request waits on the relays, and the join is kept in `stateFile`
// until the answer comes or the code expires, across restarts.

import fs from 'node:fs';
import path from 'node:path';
import { parsePairUri, encryptEventTo, openEvent } from './pairing.js';
import { normalizeRules, checkRulesMode } from './friends.js';

const DEFAULT_WAIT_MS = 20_000;
const LAN_POLL_MS = 500;
const FALLBACK_TTL_MS = 24 * 3_600_000; // a code from before expiry dates were written in it

export class MachineJoiner {
  /**
   * @param {object} opts
   * @param {string} opts.envName - this machine
   * @param {Uint8Array} opts.secretKey
   * @param {import('./friends.js').FriendsStore} opts.friends
   * @param {((pubkey: string, payload: object) => Promise<void>)|null} [opts.publish] - over the relays (DeviceRelayLink.publishTo)
   * @param {typeof fetch|null} [opts.fetchImpl] - the LAN path; null turns it off
   * @param {string|null} [opts.stateFile]
   * @param {(event: object) => void} [opts.onEvent] - joined | join-rejected | join-failed | join-expired
   */
  constructor({ envName, secretKey, friends, publish = null, fetchImpl = globalThis.fetch, stateFile = null, onEvent = () => {}, now = Date.now, logger = console, waitMs = DEFAULT_WAIT_MS }) {
    Object.assign(this, { envName, secretKey, friends, publish, fetchImpl, stateFile, onEvent, now, logger, waitMs });
    this._joins = new Map(); // inviter pubkey -> join
    this._waiters = new Map(); // inviter pubkey -> resolve(result)
    this._load();
  }

  /**
   * @param {{uri: string, label?: string, rules?: Array<{local: string, remote: string}>, rulesMode?: 'replace'|'merge'}} req
   * @returns {Promise<{ok: true, envName: string, state: 'paired'|'waiting', fingerprint: string} | {ok: false, envName?: string, error: string}>}
   */
  async redeem({ uri, label, rules, rulesMode } = {}) {
    let code;
    try { code = parsePairUri(uri); } catch (err) { return { ok: false, error: err.message }; }
    const { envName } = code;
    if (code.role !== 'env') return { ok: false, envName, error: 'this code pairs a phone, not a machine' };
    if (envName === this.envName) return { ok: false, envName, error: 'this code was made on this machine' };
    if (code.expiresAt && code.expiresAt < this.now()) return { ok: false, envName, error: 'the code has expired' };
    const conflict = this.friends.nameConflict(envName, code.pubkey);
    if (conflict) return { ok: false, envName, error: conflict };
    const mode = checkRulesMode(rulesMode);
    const cleanRules = rules === undefined ? undefined : normalizeRules(rules);
    const fingerprint = code.pubkey.slice(0, 16).toUpperCase().match(/.{4}/g).join('·');
    const friend = this.friends.get(envName);
    // Already a friend here: its rules change now, and the request still goes
    // out, for the inviter to apply its own (or to take us back if it removed us).
    const known = Boolean(friend && !friend.revokedAt);
    if (known && cleanRules) this.friends.setRules(envName, cleanRules, mode);
    const join = {
      envName, pubkey: code.pubkey, token: code.token, label: label || envName, lan: [...code.lan, ...code.ts],
      expiresAt: code.expiresAt || this.now() + FALLBACK_TTL_MS, startedAt: this.now(),
      ...(known ? { known } : cleanRules ? { rules: cleanRules, rulesMode: mode } : {}),
    };
    this._joins.set(join.pubkey, join);
    this._save();
    const answered = new Promise((resolve) => this._waiters.set(join.pubkey, resolve));
    const payload = { type: 'PAIR_REQUEST', token: join.token, envName: this.envName, label: this.envName, role: 'env' };
    const paths = [];
    if (this.publish) paths.push(this.publish(join.pubkey, payload).catch((err) => { throw new Error(`relays: ${err.message}`); }));
    if (this.fetchImpl) for (const addr of join.lan) paths.push(this._viaLan(addr, join, payload));
    if (!paths.length) return this._finish(join, { ok: false, envName, error: 'no way to reach that machine: no relays here and no LAN address in the code' });
    // Every path failed outright (not merely unanswered): say so now.
    const failedEverywhere = Promise.allSettled(paths).then((r) => (r.every((x) => x.status === 'rejected')
      ? { ok: false, envName, error: r.map((x) => x.reason?.message).join('; ') } : null));
    const timeout = new Promise((resolve) => setTimeout(() => resolve({ ok: true, envName, state: 'waiting', fingerprint }), this.waitMs).unref?.());
    const result = await Promise.race([answered, failedEverywhere.then((r) => r ?? answered), timeout]);
    if (!result.ok && this._joins.get(join.pubkey) === join) this._finish(join, result);
    if (known) {
      if (!result.ok) this.logger.warn?.(`[vortexia] join: ${envName} is already trusted here, but did not take the code: ${result.error}`);
      return { ok: true, envName, state: 'paired', fingerprint };
    }
    return { fingerprint, ...result };
  }

  /** The LAN path: the inviter's device gateway, the same one a phone pairs through. */
  async _viaLan(addr, join, payload) {
    const base = `http://${addr}/device`;
    const event = await encryptEventTo(this.secretKey, join.pubkey, payload);
    const res = await this.fetchImpl(`${base}/events`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(event), signal: AbortSignal.timeout(5000) });
    const body = await res.json().catch(() => ({}));
    if (res.status !== 202 || !body.sessionId) throw new Error(`${addr}: ${body.error || res.status}`);
    const until = Math.min(join.expiresAt, this.now() + 60_000);
    while (this._joins.get(join.pubkey) === join && this.now() < until) {
      const st = await this.fetchImpl(`${base}/pair/${encodeURIComponent(body.sessionId)}`, { signal: AbortSignal.timeout(5000) });
      const s = await st.json().catch(() => ({}));
      if (s.event) return this.handleReply(s.event);
      if (st.status !== 202) throw new Error(`${addr}: ${s.state || s.error || st.status}`);
      await new Promise((r) => setTimeout(r, LAN_POLL_MS));
    }
    return false;
  }

  /**
   * A kind-7879 event from a machine we are joining (relay or LAN). Returns
   * true if it was for a join of ours.
   */
  async handleReply(event) {
    const join = this._joins.get(event?.pubkey);
    if (!join) return false;
    let payload;
    try { payload = await openEvent(this.secretKey, event); } catch { return false; }
    return this.handlePayload(event.pubkey, payload);
  }

  /** An already opened payload from `pubkey` (DeviceRelayLink opens them). */
  handlePayload(pubkey, payload) {
    const join = this._joins.get(pubkey);
    if (!join) return false;
    if (payload?.type === 'PAIR_ACK') {
      if (payload.homeEnvName !== join.envName || (payload.homePubkey && payload.homePubkey !== join.pubkey)) {
        this.logger.warn?.(`[vortexia] join: an answer from ${join.envName}'s key names another machine (${payload.homeEnvName}) — ignored`);
        return true;
      }
      const conflict = this.friends.nameConflict(join.envName, join.pubkey); // paired by other means while we waited
      if (conflict) {
        this._finish(join, { ok: false, envName: join.envName, error: conflict }, { type: 'join-failed', envName: join.envName, error: conflict });
        return true;
      }
      // A known friend was updated when the code was used; a late answer
      // must not undo what was changed here since.
      if (!join.known) this.friends.add({ envName: join.envName, pubkey: join.pubkey, role: 'env', label: join.label, ...(join.rules ? { rules: join.rules, rulesMode: join.rulesMode } : {}) });
      this.logger.info?.(`[vortexia] joined ${join.envName}: it is now a trusted machine`);
      this._finish(join, { ok: true, envName: join.envName, state: 'paired' }, { type: 'joined', envName: join.envName });
      return true;
    }
    if (payload?.type === 'PAIR_REJECT') {
      this._finish(join, { ok: false, envName: join.envName, error: `${join.envName} turned the request down` }, { type: 'join-rejected', envName: join.envName });
      return true;
    }
    if (payload?.type === 'error') {
      // The token was already used by another of our paths: that one will answer.
      if (/used token/.test(payload.error || '') && this.now() - join.startedAt < 120_000) return true;
      this._finish(join, { ok: false, envName: join.envName, error: `${join.envName}: ${payload.error}` }, { type: 'join-failed', envName: join.envName, error: payload.error });
      return true;
    }
    return payload?.type === 'pair-pending';
  }

  _finish(join, result, event = null) {
    if (this._joins.get(join.pubkey) === join) {
      this._joins.delete(join.pubkey);
      this._save();
    }
    this._waiters.get(join.pubkey)?.(result);
    this._waiters.delete(join.pubkey);
    if (event) this.onEvent(event);
    return result;
  }

  /** Joins still waiting for an answer: {envName, fingerprint, expiresAt}. */
  waiting() {
    return [...this._joins.values()].map((j) => ({ envName: j.envName, fingerprint: j.pubkey.slice(0, 16).toUpperCase().match(/.{4}/g).join('·'), expiresAt: j.expiresAt }));
  }

  sweep() {
    for (const j of [...this._joins.values()]) {
      if (j.expiresAt < this.now()) this._finish(j, { ok: false, envName: j.envName, error: 'no answer before the code expired' }, { type: 'join-expired', envName: j.envName });
    }
  }

  _load() {
    if (!this.stateFile) return;
    try {
      for (const j of JSON.parse(fs.readFileSync(this.stateFile, 'utf8')).joins ?? []) if (j?.pubkey && j.expiresAt > this.now()) this._joins.set(j.pubkey, j);
    } catch (err) {
      if (err.code !== 'ENOENT') this.logger.warn?.(`[vortexia] join: ${this.stateFile} unreadable (${err.message})`);
    }
  }

  _save() {
    if (!this.stateFile) return;
    try {
      fs.mkdirSync(path.dirname(this.stateFile), { recursive: true });
      const tmp = `${this.stateFile}.${process.pid}.tmp`;
      fs.writeFileSync(tmp, JSON.stringify({ joins: [...this._joins.values()] }), { mode: 0o600 });
      fs.renameSync(tmp, this.stateFile);
    } catch (err) {
      this.logger.warn?.(`[vortexia] join: could not save: ${err.message}`);
    }
  }
}
