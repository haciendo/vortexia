// Outbox for vortex-relay: every message to another environment is written to
// disk BEFORE the first attempt, and removed only once it is known to have
// arrived (PROTOCOL.md, "Messages between machines"). Nothing here knows
// about transports: the bridge hands in `send`, and says what it knows about
// each peer.
//
// One file per message (written to a .tmp and renamed), so a busy queue never
// rewrites itself and a crash can only touch the message being written.
//
// Life of an entry:
//   queued  — no transport has taken it yet. In order per destination: the
//             head is retried with growing waits and the rest wait behind it.
//   waiting — a transport took it, the other machine hasn't acknowledged it.
//             It doesn't hold up the ones behind; sent again if the ack takes
//             too long. Same id every time: the receiver drops repeats.
//   gone    — acknowledged, or taken by a transport for a peer whose version
//             sends no acks. Expired: gone too, after telling the sender.

import fs from 'node:fs';
import path from 'node:path';

export const OUTBOX_TTL_MS = 30 * 24 * 60 * 60 * 1000; // same as the mailboxes
export const OUTBOX_CAP = 1000; // per destination
const RETRY_BASE_MS = 2000;
const RETRY_MAX_MS = 5 * 60 * 1000;
const HOUR = 60 * 60 * 1000;
const ACK_WAITS_MS = [HOUR, 6 * HOUR, 24 * HOUR, 72 * HOUR]; // the last one repeats
const REAPPEARED_GRACE_MS = 60 * 1000; // a machine that just came back reads its inbox by itself first
const WAKE_GAP_MS = 30 * 1000;
// A head failing this many times in a row may be the problem itself (too big
// for the relays) rather than the network: let the next one try.
const STUCK_AFTER = 5;

export class RelayOutbox {
  /**
   * @param {object} opts
   * @param {string|null} [opts.dir] - null keeps it in memory (tests)
   * @param {(env: string, routed: object) => Promise<{done: boolean, viaGateway?: boolean}>} opts.send -
   *   rejects if no transport took it; `done`: it arrived, or no ack will ever come
   * @param {(env: string) => boolean|null} opts.peerAcks - does this peer send acks? null = not known yet
   * @param {(env: string) => boolean} [opts.isLinked] - entries for an unpaired environment stay put
   * @param {(entry: object, reason: string) => boolean} opts.onGiveUp - tell the sender; false = couldn't, ask again later
   * @param {(env: string) => void} [opts.onKick] - about to retry at once (forget circuit breakers)
   */
  constructor({ dir = null, send, peerAcks, isLinked = () => true, onGiveUp, onKick = () => {}, cap = OUTBOX_CAP, ttlMs = OUTBOX_TTL_MS, now = Date.now, label = '' }) {
    Object.assign(this, { dir, send, peerAcks, isLinked, onGiveUp, onKick, cap, ttlMs, now, label });
    /** @type {Map<string, object[]>} env -> entries, oldest first */
    this._queues = new Map();
    this._flushing = new Map();
    this._again = new Set();
    this._failing = new Set(); // envs whose trouble was already logged
    this._seq = 0;
    this._timer = null;
    this._lastTick = null;
    this._load();
  }

  _load() {
    if (!this.dir) return;
    fs.mkdirSync(this.dir, { recursive: true, mode: 0o700 });
    for (const name of fs.readdirSync(this.dir).sort()) {
      const file = path.join(this.dir, name);
      if (name.endsWith('.tmp')) { fs.rmSync(file, { force: true }); continue; }
      if (!name.endsWith('.json')) continue;
      try {
        const entry = JSON.parse(fs.readFileSync(file, 'utf8'));
        if (!entry?.env || !entry.routed?.id || !Number.isFinite(entry.seq)) throw new Error('not an outbox entry');
        entry.nextAt = entry.sentAt ? entry.nextAt : 0; // a restart is a good moment to retry
        entry.failures = 0;
        this._queue(entry.env).push(entry);
        this._seq = Math.max(this._seq, entry.seq);
      } catch (err) {
        console.error(`${this.label} unreadable outbox file ${file} (${err.message}) — kept as .bad`);
        try { fs.renameSync(file, `${file}.bad`); } catch { /* still there for a human to look at */ }
      }
    }
    for (const q of this._queues.values()) q.sort((a, b) => a.seq - b.seq);
    if (this.size) console.log(`${this.label} outbox: ${this.size} message(s) pending from before: ${[...this._queues].map(([env, q]) => `${env}=${q.length}`).join(', ')}`);
  }

  _queue(env) {
    if (!this._queues.has(env)) this._queues.set(env, []);
    return this._queues.get(env);
  }

  get size() {
    let n = 0;
    for (const q of this._queues.values()) n += q.length;
    return n;
  }

  entries(env) { return [...(this._queues.get(env) ?? [])]; }

  _file(entry) { return path.join(this.dir, `${String(entry.seq).padStart(12, '0')}-${entry.routed.id}.json`); }

  _write(entry, { sync = false } = {}) {
    if (!this.dir) return;
    const file = this._file(entry);
    const tmp = `${file}.tmp`;
    const fd = fs.openSync(tmp, 'w', 0o600);
    try {
      fs.writeFileSync(fd, JSON.stringify(entry));
      if (sync) fs.fsyncSync(fd);
    } finally { fs.closeSync(fd); }
    fs.renameSync(tmp, file);
  }

  /** State of an entry already on disk: failing to update it costs a repeat (deduplicated), never the message. */
  _update(entry) {
    try { this._write(entry); } catch (err) { console.error(`${this.label} could not update outbox entry: ${err.message}`); }
  }

  _remove(entry) {
    const q = this._queue(entry.env);
    const i = q.indexOf(entry);
    if (i < 0) return;
    q.splice(i, 1);
    if (!q.length) this._queues.delete(entry.env);
    if (this.dir) {
      try { fs.rmSync(this._file(entry), { force: true }); } catch (err) { console.error(`${this.label} could not remove outbox entry: ${err.message}`); }
    }
  }

  /** Store `routed` for `env` (synchronously) and start sending it. `to` is the address as the sender wrote it. */
  add(env, routed, { to } = {}) {
    const q = this._queue(env);
    const entry = { seq: ++this._seq, env, to: to ?? `${routed.agentNames.join('+')}@${env}`, routed, tries: 0, failures: 0, sends: 0, sentAt: null, nextAt: 0 };
    if (q.length >= this.cap) {
      this.onGiveUp(entry, `not sent: ${q.length} messages are already waiting for ${env}`);
      return Promise.resolve();
    }
    try {
      this._write(entry, { sync: true });
    } catch (err) {
      console.error(`${this.label} could not store a message for ${env} (${err.message}) — trying to send it anyway, it won't survive a restart`);
    }
    q.push(entry);
    const head = q.find((e) => !e.sentAt);
    head.nextAt = 0; // something new to say: worth trying now
    return this.flush(env);
  }

  /** The other machine has these. */
  acknowledge(env, ids) {
    const set = new Set(ids);
    for (const e of this.entries(env)) if (set.has(e.routed.id)) this._remove(e);
  }

  /**
   * Something changed (network back, machine awake, peer found): retry now.
   * `resend`: the unacknowledged go again too, in order — used when a better
   * path opens, so what is still on its way isn't overtaken.
   */
  kick(env, { resend = false } = {}) {
    for (const name of env ? [env] : [...this._queues.keys()]) {
      if (!this._queues.has(name)) continue;
      this.onKick(name);
      for (const e of this._queue(name)) {
        if (e.sentAt && !resend) continue;
        e.sentAt = null;
        e.nextAt = 0;
        e.failures = 0;
      }
      this.flush(name);
    }
  }

  /** The peer is back: whatever it doesn't acknowledge shortly goes again. */
  peerReappeared(env) {
    const soon = this.now() + REAPPEARED_GRACE_MS;
    for (const e of this.entries(env)) if (e.sentAt) e.nextAt = Math.min(e.nextAt, soon);
    this.kick(env);
  }

  /** One pass at a time per destination; a request during a pass runs another after it. */
  flush(env) {
    if (this._flushing.has(env)) { this._again.add(env); return this._flushing.get(env); }
    const run = (async () => {
      do {
        this._again.delete(env);
        await this._pass(env);
      } while (this._again.has(env));
    })().finally(() => this._flushing.delete(env));
    this._flushing.set(env, run);
    return run;
  }

  async _pass(env) {
    if (!this.isLinked(env)) return;
    for (const e of this.entries(env)) {
      if (!this._queue(env).includes(e)) continue; // acknowledged meanwhile
      const resending = Boolean(e.sentAt);
      if (e.nextAt > this.now()) {
        if (resending || e.failures >= STUCK_AFTER) continue;
        return;
      }
      e.tries++;
      this._update(e);
      let result;
      try {
        result = await this.send(env, { ...e.routed, ack: true, attempt: e.tries });
      } catch (err) {
        e.failures++;
        e.nextAt = this.now() + Math.min(RETRY_BASE_MS * 2 ** (e.failures - 1), RETRY_MAX_MS);
        if (!this._failing.has(env)) {
          this._failing.add(env);
          console.warn(`${this.label} can't reach ${env} (${err.message}) — messages for it wait in the outbox`);
        }
        if (resending || e.failures > STUCK_AFTER) continue;
        return;
      }
      if (this._failing.delete(env)) console.log(`${this.label} ${env} reachable again — sending what was waiting`);
      e.failures = 0;
      if (result.done) { this._remove(e); continue; }
      e.sentAt = this.now();
      e.viaGateway = Boolean(result.viaGateway);
      e.nextAt = e.sentAt + ACK_WAITS_MS[Math.min(e.sends, ACK_WAITS_MS.length - 1)];
      e.sends++;
      if (this._queue(env).includes(e)) this._update(e);
      else if (!this._queue(env).length) this._queues.delete(env);
    }
  }

  tick() {
    const now = this.now();
    const woke = this._lastTick !== null && now - this._lastTick > WAKE_GAP_MS;
    this._lastTick = now;
    for (const env of [...this._queues.keys()]) {
      for (const e of this.entries(env)) {
        if (now - e.routed.ts > this.ttlMs) {
          const days = Math.round(this.ttlMs / (24 * HOUR));
          const reason = e.sentAt
            ? `${env} never confirmed receiving this message in ${days} days — it may not have arrived`
            : `not delivered: ${env} could not be reached in ${days} days`;
          if (this.onGiveUp(e, reason)) this._remove(e);
        } else if (e.sentAt && this.peerAcks(env) === false) {
          // Turns out this peer's version sends no acks. The relay has it,
          // which is all there is to know — unless it went to the peer's
          // gateway in a form that version doesn't understand.
          if (e.viaGateway) { e.sentAt = null; e.nextAt = 0; } else this._remove(e);
        }
      }
    }
    if (woke) this.kick();
    for (const env of this._queues.keys()) {
      if (!this._flushing.has(env)) this.flush(env).catch((err) => console.error(`${this.label} outbox for ${env}:`, err));
    }
  }

  start(intervalMs = 1000) {
    if (this._timer) return this;
    this._timer = setInterval(() => this.tick(), intervalMs);
    this._timer.unref?.();
    return this;
  }

  stop() {
    clearInterval(this._timer);
    this._timer = null;
  }
}
