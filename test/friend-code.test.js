// One-line friend codes (vxfriend:<envName>:<pubkeyHex>) and live envNames:
// `vortexia friends add <code>` alone is enough to reach a new environment.
import './helpers/isolate.js';
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { generateSecretKey, getPublicKey } from 'nostr-tools';
import { formatFriendCode, parseFriendCode, FriendsStore } from '../src/vortex-relay/friends.js';
import { VortexRelayBridge } from '../src/vortex-relay/bridge.js';

const CLI = path.join(path.dirname(fileURLToPath(import.meta.url)), '..', 'src', 'index.js');
const pk = getPublicKey(generateSecretKey());

test('friend code round-trips, and survives what chat apps wrap around it', () => {
  const code = formatFriendCode('ba-win', pk);
  assert.equal(code, `vxfriend:ba-win:${pk}`);
  assert.deepEqual(parseFriendCode(code), { envName: 'ba-win', pubkey: pk });
  assert.deepEqual(parseFriendCode(`Hola! pegá esto: \`${code}\` 👍`), { envName: 'ba-win', pubkey: pk });
  assert.deepEqual(parseFriendCode(`*${code.toUpperCase().replace('VXFRIEND:BA-WIN', 'vxfriend:ba-win')}*`), { envName: 'ba-win', pubkey: pk });
  assert.deepEqual(parseFriendCode(`vxfriend:ba-win:${pk.slice(0, 30)}\n${pk.slice(30)}`), { envName: 'ba-win', pubkey: pk });
  assert.equal(parseFriendCode(`vxfriend:ba-win:${pk.slice(0, 63)}`), null);
  assert.equal(parseFriendCode(`vxfriend:ba-win:${pk}ab`), null);
  assert.throws(() => formatFriendCode('bad name', pk));
});

test('vortexia friends code prints mine; friends add <code> pairs as env and refuses my own', () => {
  const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'vx-fc-'));
  const sk = Buffer.from(generateSecretKey()).toString('hex');
  const env = { ...process.env, VORTEXIA_DATA_DIR: dataDir, VORTEXIA_ENV_NAME: 'ba-mac', VORTEXIA_NOSTR_SECRET_KEY: sk, VORTEXIA_NOSTR_PEERS: '' };
  const run = (...args) => execFileSync(process.execPath, [CLI, 'friends', ...args], { env, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] });
  const mine = run('code').trim();
  assert.equal(mine, `vxfriend:ba-mac:${getPublicKey(Buffer.from(sk, 'hex'))}`);
  assert.throws(() => run('add', mine), /your own code/);
  assert.match(run('add', `vxfriend:ba-win:${pk}`), /Paired ba-win \(env\)/);
  const f = new FriendsStore({ file: path.join(dataDir, 'friends.json') }).get('ba-win');
  assert.equal(f.pubkey, pk);
  assert.equal(f.role, 'env');
  assert.throws(() => run('add', 'vxfriend:ba-x:nothex'), /not a valid friend code/);
});

test('bridge envNames can be live: a friend added later is accepted without a restart', () => {
  const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'vx-fe-'));
  const store = new FriendsStore({ file: path.join(dataDir, 'friends.json') });
  const envNames = () => [...new Set(['ba-mac', ...store.active().filter((x) => x.role === 'env').map((x) => x.envName)])];
  const bridge = new VortexRelayBridge({ envName: 'ba-mac', relay: {}, envNames });
  bridge._learnSender('Agent@ba-win', 'ba-win');
  assert.equal(bridge._learned.size, 0);
  store.add({ envName: 'ba-win', pubkey: pk });
  assert.deepEqual(bridge.envNames, ['ba-mac', 'ba-win']);
  bridge._learnSender('Agent@ba-win', 'ba-win');
  assert.ok(bridge._learned.has('Agent@ba-win'));
});
