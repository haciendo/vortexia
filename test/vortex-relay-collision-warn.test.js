import { test } from 'node:test';
import assert from 'node:assert/strict';
import { VortexRelayBridge } from '../src/vortex-relay/bridge.js';
import { InMemoryRelay } from '../src/vortex-relay/relay.js';
import { publishDirectory } from '../src/vortex-relay/directory.js';

// The collision warning used to repeat on EVERY 15s sync, for every
// colliding name — 2M lines / ~400 MB of launchd.err.log on each machine.
test('syncDirectory warns about a cross-env name collision once, and again only when its env set changes', async (t) => {
  const warnings = [];
  t.mock.method(console, 'warn', (msg) => warnings.push(msg));
  const relay = new InMemoryRelay();
  await publishDirectory(relay, 'ba-mac', [{ agentName: 'System', scopeText: 'a' }]);
  await publishDirectory(relay, 'uy-mac', [{ agentName: 'System', scopeText: 'b' }]);
  const bridge = new VortexRelayBridge({ envName: 'ba-mac', relay, envNames: ['ba-mac', 'uy-mac', 'ar-mac'] });
  const collisionWarnings = () => warnings.filter((w) => w.includes('exists in multiple environments'));

  await bridge.syncDirectory();
  await bridge.syncDirectory();
  await bridge.syncDirectory();
  assert.equal(collisionWarnings().length, 1);

  await publishDirectory(relay, 'ar-mac', [{ agentName: 'System', scopeText: 'c' }]);
  await bridge.syncDirectory();
  await bridge.syncDirectory();
  assert.equal(collisionWarnings().length, 2, 'env set changed → warn again, once');

  // Collision goes away, then comes back → warn again.
  await publishDirectory(relay, 'uy-mac', []);
  await publishDirectory(relay, 'ar-mac', []);
  await bridge.syncDirectory();
  await publishDirectory(relay, 'uy-mac', [{ agentName: 'System', scopeText: 'b' }]);
  await bridge.syncDirectory();
  assert.equal(collisionWarnings().length, 3);
});
