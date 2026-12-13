# ACTIVE-CONTEXT — Vortexia (updated 2026-12-13, before the macOS 26.7.3 reboot — confirmed)

## Last work (done, in master and pushed)
- dbb6fc9 — the name-collision warning in bridge.js is logged once per name (again only if its env set changes);
  vortexia caps launchd.{err,out}.log in place (keeps the last 1 MB once over 10 MB, at start and hourly).
- 8254052 — install-service.sh: exits without touching anything if there is no gui domain (SSH/headless/sandbox),
  waits until bootout has really finished, never kills the launchd pid, the fallback runs under setsid and is checked by port after 5s.
- System@uy-mac was told it can run `las update` (outside the Claude Code sandbox).

## Still to do
- The full `npm test` suite hung in test/device-gateway.test.js (it never finished, no failure shown). Investigate.
- install-service.sh has not been run for real yet; only `bash -n` passed.
- See memory: device pairing (ENCRYPT=1 / AUTH=enforce pending), device gateway restart pending.

## Next step
Only if José asks for it (System said it is his call):
Run `node --test test/device-gateway.test.js` on its own (through npm test, for isolation) and find out why it hangs.

## Servers
vortexia runs as a launchd service (RunAtLoad): it comes back by itself after the reboot. It was not stopped by hand.
