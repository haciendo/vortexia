// Friends store — who this environment trusts (docs/adr/0001-device-pairing.md §2).
//
// One file, data/friends.json, owned by vortexia. Each friend is an endpoint
// identified by its public key: another `env` (a Mac/PC running its own broker)
// or a `device` (a phone: keypair, no broker). Revoking is local and instant —
// the entry stays with `revokedAt` set, so a revoked key is never re-trusted
// by a later seed.
//
// VORTEXIA_NOSTR_PEERS still works as a seed: those peers are trusted as
// role `env` unless the file has an entry with the same envName (the file
// wins, including a revocation). Seeds are never written to the file.
//
// The store re-reads the file whenever its mtime changes, so `vortexia
// friends …` run from another process takes effect without a restart.

import fs from 'node:fs';
import path from 'node:path';

/** Retained on the local broker: the key-free friends list (FriendsStore.toPublic). */
export const FRIENDS_TOPIC = 'vortex-relay/friends';

const HEX_PUBKEY = /^[0-9a-f]{64}$/;
const ROLES = new Set(['env', 'device']);
const RULE_NAME = /^(\*|[^\s/@,:#+|*]+)$/;

/** Everyone with everyone: what an env friend has until its rules are set (ADR LAS-0011 §2). */
export const OPEN_RULES = Object.freeze([Object.freeze({ local: '*', remote: '*' })]);

/** Validated copy of a rules list, or throws. `[]` is valid: linked but silent. */
export function normalizeRules(rules) {
  if (!Array.isArray(rules)) throw new Error('rules must be an array of {local, remote}');
  const seen = new Set();
  const out = [];
  for (const r of rules) {
    const local = String(r?.local ?? '').trim();
    const remote = String(r?.remote ?? '').trim();
    if (!RULE_NAME.test(local) || !RULE_NAME.test(remote)) throw new Error(`invalid rule ${JSON.stringify(r)}: local and remote are an agent name or "*"`);
    const key = `${local}\n${remote}`;
    if (!seen.has(key)) { seen.add(key); out.push({ local, remote }); }
  }
  return out;
}

/** How new rules meet the ones a friend already has: 'replace' (the default) or 'merge'. */
export function checkRulesMode(mode = 'replace') {
  if (mode !== 'replace' && mode !== 'merge') throw new Error('rulesMode must be "merge" or "replace"');
  return mode;
}

/** Do `rules` let this machine's `local` and the friend's `remote` exchange messages? */
export function rulesAllow(rules, local, remote) {
  return (rules ?? OPEN_RULES).some((r) => (r.local === '*' || r.local === local) && (r.remote === '*' || r.remote === remote));
}

/** Parse "envName:pubkeyHex,envName2:pubkeyHex2" (VORTEXIA_NOSTR_PEERS). */
export function parsePeersEnv(value = '') {
  return value
    .split(',').map((s) => s.trim()).filter(Boolean)
    .map((pair) => {
      const i = pair.indexOf(':');
      return i < 0 ? null : { envName: pair.slice(0, i).trim(), pubkey: pair.slice(i + 1).trim().toLowerCase() };
    })
    .filter((p) => p && p.envName && HEX_PUBKEY.test(p.pubkey));
}

/**
 * One-line friend code for copy-paste (WhatsApp, chat): `vxfriend:<envName>:<pubkeyHex>`.
 * It carries no secret — only who you are — and pairing is mutual: each
 * side adds the other's code.
 */
export const FRIEND_CODE_PREFIX = 'vxfriend:';

export function formatFriendCode(envName, pubkey) {
  if (!envName || /[\s/@,:#+]/.test(envName)) throw new Error(`invalid envName "${envName}"`);
  const pk = String(pubkey || '').toLowerCase();
  if (!HEX_PUBKEY.test(pk)) throw new Error('pubkey must be 64 hex characters');
  return `${FRIEND_CODE_PREFIX}${envName}:${pk}`;
}

/** Parse a friend code, tolerating what chat apps wrap around it (quotes, backticks, *bold*, spaces, line breaks). Returns {envName, pubkey} or null. */
export function parseFriendCode(text) {
  const re = /vxfriend:([^\s:`'"*]+):([0-9a-fA-F]{64})(?![0-9a-fA-F])/;
  const raw = String(text || '');
  // Second try without whitespace, for a code a chat app broke across lines.
  const m = re.exec(raw) || re.exec(raw.replace(/\s+/g, ''));
  return m ? { envName: m[1], pubkey: m[2].toLowerCase() } : null;
}

export class FriendsStore {
  /**
   * @param {object} opts
   * @param {string} opts.file - path to friends.json
   * @param {Array<{envName: string, pubkey: string}>} [opts.seed] - trusted as role env (VORTEXIA_NOSTR_PEERS)
   * @param {() => number} [opts.now]
   */
  constructor({ file, seed = [], now = Date.now } = {}) {
    if (!file) throw new Error('FriendsStore requires a file');
    this.file = file;
    this.seed = seed.map((s) => ({ envName: s.envName, pubkey: s.pubkey.toLowerCase(), role: 'env', label: s.envName, addedAt: 0, revokedAt: null, source: 'env' }));
    this.now = now;
    this._mtimeMs = -1;
    this._fileFriends = [];
  }

  _reload() {
    let mtimeMs;
    try {
      mtimeMs = fs.statSync(this.file).mtimeMs;
    } catch {
      this._mtimeMs = -1;
      this._fileFriends = [];
      return;
    }
    if (mtimeMs === this._mtimeMs) return;
    try {
      const parsed = JSON.parse(fs.readFileSync(this.file, 'utf8'));
      this._fileFriends = Array.isArray(parsed?.friends) ? parsed.friends.filter((f) => f?.envName && HEX_PUBKEY.test(f.pubkey || '')) : [];
      this._mtimeMs = mtimeMs;
    } catch {
      // A half-written or corrupt file: keep what we had rather than
      // dropping every friendship (writes are atomic, so this is rare).
    }
  }

  _write(friends) {
    fs.mkdirSync(path.dirname(this.file), { recursive: true });
    const tmp = `${this.file}.${process.pid}.tmp`;
    fs.writeFileSync(tmp, `${JSON.stringify({ friends }, null, 2)}\n`, { mode: 0o600 });
    fs.renameSync(tmp, this.file);
    this._mtimeMs = -1;
    this._reload();
  }

  /** Every friend, file entries first, then seeds not overridden by the file. Includes revoked ones. */
  list() {
    this._reload();
    const named = new Set(this._fileFriends.map((f) => f.envName));
    return [...this._fileFriends.map((f) => ({ ...f, source: 'file' })), ...this.seed.filter((s) => !named.has(s.envName))];
  }

  /** Friends currently trusted (not revoked). */
  active() {
    return this.list().filter((f) => !f.revokedAt);
  }

  get(envName) {
    return this.list().find((f) => f.envName === envName) ?? null;
  }

  /** The active friend holding this pubkey, or null — what auth checks ask. */
  byPubkey(pubkey) {
    const pk = String(pubkey || '').toLowerCase();
    return this.active().find((f) => f.pubkey === pk) ?? null;
  }

  /** Why a code can't pair `pubkey` as `envName`, or null: it never changes the key of a name already trusted. */
  nameConflict(envName, pubkey) {
    const f = this.get(envName);
    return f && !f.revokedAt && f.pubkey !== String(pubkey).toLowerCase()
      ? `"${envName}" is already paired with another key; remove it first` : null;
  }

  activePubkeys() {
    return [...new Set(this.active().map((f) => f.pubkey))];
  }

  /**
   * Add a friend, or re-pair one (a new pubkey or role for the same envName
   * replaces it and clears any revocation). Throws on invalid input or when
   * the pubkey already belongs to a different active friend.
   * With rulesMode 'merge', `rules` are added to those of the same machine
   * (same key, not revoked) instead of replacing them.
   */
  add({ envName, pubkey, role = 'env', label, rules, rulesMode }) {
    const mode = checkRulesMode(rulesMode);
    if (!envName || /[\s/@,:#+]/.test(envName)) throw new Error(`invalid envName "${envName}"`);
    const pk = String(pubkey || '').toLowerCase();
    if (!HEX_PUBKEY.test(pk)) throw new Error('pubkey must be 64 hex characters (x-only secp256k1)');
    if (!ROLES.has(role)) throw new Error(`role must be one of ${[...ROLES].join(', ')}`);
    const clash = this.active().find((f) => f.pubkey === pk && f.envName !== envName);
    if (clash) throw new Error(`pubkey already belongs to friend "${clash.envName}"`);
    this._reload();
    // Re-pairing the same machine keeps the rules it had, unless new ones come with it.
    const before = this._fileFriends.find((f) => f.envName === envName && f.role === 'env');
    const current = this.get(envName); // seeds too
    const same = current && !current.revokedAt && current.role === 'env' && current.pubkey === pk;
    const kept = rules === undefined ? before?.rules
      : normalizeRules(mode === 'merge' && same ? [...(current.rules ?? OPEN_RULES), ...normalizeRules(rules)] : rules);
    const friend = { envName, pubkey: pk, role, label: label || envName, addedAt: this.now(), revokedAt: null, ...(role === 'env' && kept ? { rules: kept } : {}) };
    this._write([...this._fileFriends.filter((f) => f.envName !== envName), friend]);
    return friend;
  }

  /** Revoke a friend (file entry or seed). Returns the revoked entry, or null if unknown. */
  revoke(envName) {
    const current = this.get(envName);
    if (!current) return null;
    this._reload();
    const { source, ...rest } = current;
    const revoked = { ...rest, revokedAt: this.now() };
    this._write([...this._fileFriends.filter((f) => f.envName !== envName), revoked]);
    return revoked;
  }

  /** Replace an env friend's rules, or add to them with mode 'merge' (file entry or seed). Returns the friend, or null if unknown. */
  setRules(envName, rules, mode) {
    const merge = checkRulesMode(mode) === 'merge';
    let clean = normalizeRules(rules);
    const current = this.get(envName);
    if (!current) return null;
    if (current.role !== 'env') throw new Error(`rules are for machines; ${envName} is a ${current.role}`);
    if (merge) clean = normalizeRules([...(current.rules ?? OPEN_RULES), ...clean]);
    this._reload();
    const { source, ...rest } = current;
    this._write([...this._fileFriends.filter((f) => f.envName !== envName), { ...rest, rules: clean }]);
    return this.get(envName);
  }

  /** An env friend's rules: everyone with everyone when it has none yet. Null for unknown or revoked. */
  rulesOf(envName) {
    const f = this.get(envName);
    if (!f || f.revokedAt || f.role !== 'env') return null;
    return f.rules ?? OPEN_RULES;
  }

  /**
   * May this machine's agent `local` and `remote` at `envName` exchange
   * messages? An environment that isn't a friend (reached through
   * VORTEXIA_RELAY_ENV_NAMES alone) has no rules here: allowed, as before.
   */
  allows(envName, local, remote) {
    const f = this.get(envName);
    if (!f) return true;
    if (f.revokedAt || f.role !== 'env') return false;
    return rulesAllow(f.rules ?? OPEN_RULES, local, remote);
  }

  rename(envName, label) {
    this._reload();
    const current = this._fileFriends.find((f) => f.envName === envName);
    if (!current) {
      const seeded = this.get(envName);
      if (!seeded) return null;
      const { source, ...rest } = seeded;
      this._write([...this._fileFriends, { ...rest, label }]);
    } else {
      this._write(this._fileFriends.map((f) => (f.envName === envName ? { ...f, label } : f)));
    }
    return this.get(envName);
  }

  /** What other local processes may see (retained vortex-relay/friends): no keys. */
  toPublic() {
    return this.list().map(({ envName, role, label, addedAt, revokedAt, lastSeen, rules, pubkey }) => ({
      envName, role, label, addedAt, revokedAt, ...(lastSeen ? { lastSeen } : {}),
      // A fingerprint is safe to show; it is what people compare.
      ...(pubkey ? { fingerprint: pubkey.slice(0, 16).toUpperCase().match(/.{4}/g).join('·') } : {}),
      ...(role === 'env' ? { rules: rules ?? OPEN_RULES } : {}),
    }));
  }
}
