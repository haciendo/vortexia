// The federated agent directory: who exists, in which environment, and
// what their scope is — built from each environment's own live roster
// instead of a hand-maintained array (the known limitation flagged in
// docs/vortex-relay-poc.md). Every environment publishes its own snapshot
// file on the relay (sole writer, so no read-modify-write race — same
// rule GistRelay.appendMessage already relies on for outbox files) and
// merges everyone else's snapshot to get the full picture. Works for any
// number of environments: each new one is just one more file to read.

function directoryFileFor(envName) {
  return `directory-${envName}.json`;
}

/**
 * Publish this environment's own agent roster to the relay. Call whenever
 * the local roster changes (an agent registers/unregisters) or on a
 * refresh interval — see VortexRelayBridge.startDirectorySync.
 * @param {import('./relay.js').Relay} relay
 * @param {string} envName
 * @param {Array<{agentName: string, scopeText: string}>} agents
 */
export async function publishDirectory(relay, envName, agents) {
  await relay.writeFile(directoryFileFor(envName), {
    envName,
    agents,
    // This version acknowledges vortex-relay messages (PROTOCOL.md,
    // "Messages between machines"); absent = it never will.
    features: ['ack'],
    updatedAt: Date.now(),
  });
}

/**
 * Read and merge every environment's published roster into one flat
 * directory, suitable for pickTargets(). Environments that have never
 * published (or whose file is unreadable) are silently skipped — a
 * missing environment degrades that environment's reachability, not the
 * whole merge.
 *
 * @param {import('./relay.js').Relay} relay
 * @param {string[]} envNames - every environment expected to publish a
 *   directory file, this one included
 * @returns {Promise<{entries: Array<{envName: string, agentName: string, scopeText: string}>, collisions: Map<string, string[]>, failures: string[], missing: string[], peers: Map<string, {updatedAt: number, acks: boolean}>}>}
 *   `collisions` maps a bare agentName to the list of envNames that both
 *   claim it — same name, different environments, same as two colleagues
 *   who happen to share a job title on different machines (e.g. "System"
 *   on each Mac). Callers must not silently pick one; see
 *   resolveDirectoryName below. `failures` lists envNames whose directory
 *   file THREW on read this call (every relay failed) — as opposed to an
 *   envName simply missing from `envNames`, or one that read fine but
 *   published an empty roster. Callers should treat a failure as "unknown
 *   this cycle," not "this environment has no agents" (see
 *   VortexRelayBridge.syncDirectory, which falls back to the previous
 *   cycle's entries for a failed envName rather than dropping it).
 *   `missing` lists envNames whose read answered but found no file — never
 *   published, or the machine is offline (a Nostr query then returns nothing).
 */
export async function mergeDirectories(relay, envNames) {
  const entries = [];
  const byName = new Map();
  const failures = [];
  const missing = [];
  const peers = new Map();

  for (const envName of envNames) {
    let snapshot;
    try {
      snapshot = await relay.readFile(directoryFileFor(envName));
    } catch (err) {
      // A THROWN read (every configured relay failed this cycle — e.g. a
      // simultaneous Gist rate-limit + Nostr timeout, seen live) is
      // different from an environment that simply hasn't published yet:
      // that case still degrades this one environment's reachability, not
      // the whole merge, but the caller (VortexRelayBridge.syncDirectory)
      // needs to know it happened so it can fall back to stale-but-present
      // data instead of treating "couldn't read right now" as "this
      // environment has no agents" — a vortex-relay-direct lookup landing in
      // that window would otherwise get a false not-found even though
      // nothing actually changed on the far side.
      console.warn(`[vortex-relay] could not read directory for ${envName}: ${err.message}`);
      failures.push(envName);
      continue;
    }
    // A published roster is an object; an empty array is a relay with no such file.
    if (Array.isArray(snapshot) && !snapshot.length) missing.push(envName);
    const agents = Array.isArray(snapshot) ? snapshot : snapshot?.agents;
    if (!Array.isArray(agents)) continue;
    if (!Array.isArray(snapshot)) {
      peers.set(envName, { updatedAt: Number(snapshot.updatedAt) || 0, acks: Array.isArray(snapshot.features) && snapshot.features.includes('ack') });
    }

    for (const agent of agents) {
      if (!agent?.agentName || !agent?.scopeText) continue;
      const entry = { envName, agentName: agent.agentName, scopeText: agent.scopeText };
      // Optional (rosters from before it existed have none): the agent's widget color.
      if (/^#[0-9a-fA-F]{6}$/.test(agent.color || '')) entry.color = agent.color;
      entries.push(entry);
      if (!byName.has(agent.agentName)) byName.set(agent.agentName, []);
      byName.get(agent.agentName).push(envName);
    }
  }

  const collisions = new Map();
  for (const [name, envs] of byName) {
    if (envs.length > 1) collisions.set(name, envs);
  }

  return { entries, collisions, failures, missing, peers };
}

/**
 * Split an address `Name[@env][/<session>]` (PROTOCOL.md "Sessions") into
 * the part vortex-relay routes on and the session selector it only carries.
 * Everything after the first `/` — a session id, a runtime (`claude`,
 * `codex`, `shell`) or `*` — is resolved by the owning environment's
 * backend, which holds the session registry; vortex-relay never interprets
 * it. Agent names are topic segments, so they never contain `/`.
 *
 * @param {string} to
 * @returns {{address: string, session: string|null}}
 */
export function splitSessionSelector(to) {
  const slash = to.indexOf('/');
  if (slash < 0) return { address: to, session: null };
  return { address: to.slice(0, slash), session: to.slice(slash + 1) || null };
}

/**
 * Resolve a `to` addressee for exact-name, point-to-point delivery.
 * Accepts either a bare name ("System") or an env-qualified one
 * ("System@uy-mac"). Never guesses across a same-name collision:
 *
 *  - Qualified (`name@env`): resolves to exactly that env, or 'not-found'
 *    if that env never published that name.
 *  - Bare name, local match exists: resolves locally — "talk to *my*
 *    System" is the unqualified default, matching how these names were
 *    never meant to be globally unique in the first place.
 *  - Bare name, no local match, exactly one remote match: resolves there.
 *  - Bare name, no local match, multiple remote matches (a real
 *    collision): 'ambiguous' — caller must ask for the `name@env` form
 *    rather than picking one.
 *  - No match anywhere: 'not-found'.
 *
 * @param {string} to - bare name or `name@env`
 * @param {string} localEnvName
 * @param {Array<{envName: string, agentName: string, scopeText: string}>} entries - from mergeDirectories, PLUS the local roster (a bridge's own agents may not be in its own merged snapshot if it hasn't republished since a new local agent joined)
 * @returns {{status: 'resolved', envName: string, agentName: string} | {status: 'ambiguous', candidates: string[]} | {status: 'not-found'}}
 */
export function resolveDirectoryName(to, localEnvName, entries) {
  const at = to.lastIndexOf('@');
  if (at > 0) {
    const bareName = to.slice(0, at);
    const envName = to.slice(at + 1);
    const match = entries.find((e) => e.agentName === bareName && e.envName === envName);
    return match ? { status: 'resolved', envName, agentName: bareName } : { status: 'not-found' };
  }

  const matches = entries.filter((e) => e.agentName === to);
  if (matches.length === 0) return { status: 'not-found' };

  const local = matches.find((e) => e.envName === localEnvName);
  if (local) return { status: 'resolved', envName: localEnvName, agentName: to };

  const remoteEnvs = [...new Set(matches.map((e) => e.envName))];
  if (remoteEnvs.length === 1) return { status: 'resolved', envName: remoteEnvs[0], agentName: to };

  return { status: 'ambiguous', candidates: remoteEnvs.map((env) => `${to}@${env}`) };
}
