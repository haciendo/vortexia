// The WebSocket class handed to every nostr-tools SimplePool.
//
// Found on ba-win (Windows 11, Node 22, undici's global WebSocket): when a
// relay can't be reached, nostr-tools' ws.onerror calls ws.close(), and
// undici's close() on a socket that is still CONNECTING fails the
// connection again, firing 'error' again, synchronously. That loop ends in
// "RangeError: Maximum call stack size exceeded" as an uncaught exception,
// and one unreachable relay took the whole broker down. Here close() runs at
// most once per socket and never throws, so a dead relay just stays dead.
//
// Node < 22 has no global WebSocket: then the `ws` package is used, with the
// same guard.

let cached = null;

function guarded(Base) {
  return class GuardedWebSocket extends Base {
    close(...args) {
      if (this._vxClosing) return;
      this._vxClosing = true;
      // `ws` (Node < 22): closing a socket still CONNECTING aborts the handshake and emits 'error' ("WebSocket was
      // closed before the connection was established") on the next tick. nostr-tools closes a relay that timed out
      // after it dropped its own handlers, so that error had no listener and killed the broker in a restart loop
      // (ba-mac, 2026-12-17). A socket we close has nothing left to report.
      if (typeof this.on === 'function') this.on('error', () => {});
      else this.addEventListener?.('error', () => {});
      try {
        super.close(...args);
      } catch {
        // A socket that never opened has nothing to close.
      }
    }
  };
}

export async function nostrWebSocket() {
  if (!cached) {
    const Base = typeof globalThis.WebSocket === 'undefined' ? (await import('ws')).default : globalThis.WebSocket;
    cached = guarded(Base);
  }
  return cached;
}

export { guarded as _guardedWebSocket };
