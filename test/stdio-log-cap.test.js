import { test } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { capStdioLogs } from '../src/logger.js';

test('capStdioLogs truncates an oversized launchd log in place, keeping its tail from a line boundary', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'vortexia-cap-'));
  const err = path.join(dir, 'launchd.err.log');
  const out = path.join(dir, 'launchd.out.log');
  const lines = Array.from({ length: 2000 }, (_, i) => `line ${i}`).join('\n') + '\n';
  fs.writeFileSync(err, lines);
  fs.writeFileSync(out, 'small\n');
  // An O_APPEND writer opened BEFORE the cap (like launchd's fd) keeps appending at the new end.
  const fd = fs.openSync(err, 'a');

  capStdioLogs({ dir, maxBytes: 1000, keepBytes: 200 });
  fs.writeSync(fd, 'after cap\n');
  fs.closeSync(fd);

  const capped = fs.readFileSync(err, 'utf8');
  assert.ok(capped.length < 400, `capped size ${capped.length}`);
  assert.match(capped, /capped: dropped/);
  assert.ok(capped.includes('line 1999\nafter cap\n'));
  assert.doesNotMatch(capped.split('\n')[1], /^ine|^ne|^e /, 'starts at a line boundary');
  assert.equal(fs.readFileSync(out, 'utf8'), 'small\n', 'under the cap → untouched');
});
