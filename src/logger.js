import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(__dirname, '..');
const LOG_DIR = path.join(ROOT, 'logs');
// Overridable so test runs don't interleave into the SAME file the real
// launchd-managed service writes to — the path is resolved by module
// location, not by process, so without this every `node --test` run's
// client-connect/disconnect noise landed in the exact log a human (or
// another agent) would read to check on the real, production broker,
// making test fixtures indistinguishable from real traffic. See
// package.json's "test" script for where this gets set.
const LOG_FILE = process.env.VORTEXIA_LOG_FILE || path.join(LOG_DIR, 'vortexia.log');
const RETENTION_DAYS = 7;

function todayStamp(d = new Date()) {
  return d.toISOString().slice(0, 10); // YYYY-MM-DD
}

/**
 * Daily-rotating file logger, no external dependencies.
 *
 * Rotation happens lazily on write: if the current log file's mtime is from
 * a prior day, it's renamed to `vortexia.log.YYYY-MM-DD` before the new line
 * is appended, and rotated files older than RETENTION_DAYS are pruned. This
 * covers both "still running at midnight" and "process restarted the next
 * day" without a timer.
 */
class DailyRotatingLogger {
  constructor() {
    fs.mkdirSync(LOG_DIR, { recursive: true });
    this._lastRotationCheck = null;
  }

  _rotateIfNeeded() {
    const today = todayStamp();
    if (this._lastRotationCheck === today) return; // already checked this process-day
    this._lastRotationCheck = today;

    let stat;
    try {
      stat = fs.statSync(LOG_FILE);
    } catch {
      return; // no existing file, nothing to rotate
    }
    const fileDay = todayStamp(stat.mtime);
    if (fileDay === today) return;

    const rotated = `${LOG_FILE}.${fileDay}`;
    try {
      fs.renameSync(LOG_FILE, rotated);
    } catch {
      /* best-effort */
    }
    this._prune();
  }

  _prune() {
    let entries;
    try {
      entries = fs.readdirSync(LOG_DIR);
    } catch {
      return;
    }
    const cutoff = Date.now() - RETENTION_DAYS * 24 * 60 * 60 * 1000;
    for (const name of entries) {
      const match = name.match(/^vortexia\.log\.(\d{4}-\d{2}-\d{2})$/);
      if (!match) continue;
      const day = new Date(`${match[1]}T00:00:00Z`).getTime();
      if (Number.isNaN(day) || day < cutoff) {
        try {
          fs.unlinkSync(path.join(LOG_DIR, name));
        } catch {
          /* best-effort */
        }
      }
    }
  }

  write(level, message) {
    this._rotateIfNeeded();
    const line = `[${new Date().toISOString()}] [${level}] ${message}\n`;
    try {
      fs.appendFileSync(LOG_FILE, line);
    } catch {
      /* file logging is best-effort — never let it crash the broker */
    }
  }

  info(message) {
    this.write('INFO', message);
    console.log(message);
  }

  warn(message) {
    this.write('WARN', message);
    console.warn(message);
  }

  error(message) {
    this.write('ERROR', message);
    console.error(message);
  }
}

export const logger = new DailyRotatingLogger();

// launchd's StandardOutPath/StandardErrorPath (scripts/install-service.sh)
// have no rotation of their own and reached ~450 MB. launchd opens them with
// O_APPEND, so truncating IN PLACE is safe — its next write lands at the new
// end — while renaming would just leave launchd writing to the renamed file.
// Cap: once a file passes STDIO_MAX_BYTES, keep only its last
// STDIO_KEEP_BYTES (from a line boundary).
const STDIO_LOGS = ['launchd.err.log', 'launchd.out.log'];
const STDIO_MAX_BYTES = 10 * 1024 * 1024;
const STDIO_KEEP_BYTES = 1024 * 1024;

export function capStdioLogs({ dir = path.dirname(LOG_FILE), maxBytes = STDIO_MAX_BYTES, keepBytes = STDIO_KEEP_BYTES } = {}) {
  for (const name of STDIO_LOGS) {
    const file = path.join(dir, name);
    try {
      const { size } = fs.statSync(file);
      if (size <= maxBytes) continue;
      const fd = fs.openSync(file, 'r+');
      try {
        const tail = Buffer.alloc(Math.min(keepBytes, size));
        fs.readSync(fd, tail, 0, tail.length, size - tail.length);
        const nl = tail.indexOf(10);
        const kept = nl >= 0 ? tail.subarray(nl + 1) : tail;
        const header = Buffer.from(`[${new Date().toISOString()}] [vortexia] ${name} capped: dropped ${size - kept.length} older bytes\n`);
        fs.ftruncateSync(fd, 0);
        fs.writeSync(fd, Buffer.concat([header, kept]), 0, header.length + kept.length, 0);
      } finally {
        fs.closeSync(fd);
      }
    } catch {
      /* missing file or best-effort failure — never crash the broker */
    }
  }
}
export { LOG_FILE, LOG_DIR };
