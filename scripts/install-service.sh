#!/bin/bash
# Installs vortexia as a macOS launchd LaunchAgent: starts at login, and
# restarts automatically on crash (see launchd/com.localagentsociety.vortexia.plist.template
# for the exact semantics). Idempotent — safe to re-run after an update.
set -euo pipefail

if [ "$(uname)" != "Darwin" ]; then
    echo "install-service.sh only supports macOS (launchd) today." >&2
    echo "See docs/service-persistence.md for the Linux/Windows plan." >&2
    exit 1
fi

ROOT="$( cd "$( dirname "${BASH_SOURCE[0]}" )/.." && pwd )"
LABEL="com.localagentsociety.vortexia"
PLIST_DST="$HOME/Library/LaunchAgents/$LABEL.plist"
NODE_BIN="$(command -v node)"

if [ -z "$NODE_BIN" ]; then
    echo "ERROR: node not found on PATH. Install Node and re-run." >&2
    exit 1
fi

mkdir -p "$ROOT/logs"

sed -e "s#__NODE_BIN__#$NODE_BIN#g" \
    -e "s#__VORTEXIA_ROOT__#$ROOT#g" \
    "$ROOT/launchd/com.localagentsociety.vortexia.plist.template" > "$PLIST_DST"

DOMAIN="gui/$(id -u)"
SERVICE="$DOMAIN/$LABEL"
PORT_FILE="$ROOT/vortexia.port.json"

# pid of the launchd-managed instance, empty if the job isn't loaded/running.
launchd_pid() {
    launchctl print "$SERVICE" 2>/dev/null | awk '/^\tpid = / { print $3; exit }' || true
}

# Is <pid> a vortexia broker process (node .../src/index.js start)?
is_vortexia() {
    ps -o command= -p "$1" 2>/dev/null | grep -q "src/index.js start"
}

# Every live vortexia broker of THIS install, found by pidfile AND by the
# ports it last bound — a fallback instance from an earlier failed run may
# no longer match vortexia.pid but still hold the ports.
vortexia_pids() {
    local pids="" p port
    [ -f "$ROOT/vortexia.pid" ] && pids="$(cat "$ROOT/vortexia.pid" 2>/dev/null || true)"
    if [ -f "$PORT_FILE" ]; then
        for port in $(grep -oE '"(mqttPort|wsPort)": *[0-9]+' "$PORT_FILE" | grep -oE '[0-9]+$'); do
            pids="$pids $(lsof -ti "tcp:$port" -sTCP:LISTEN 2>/dev/null || true)"
        done
    fi
    for p in $pids; do
        if kill -0 "$p" 2>/dev/null && is_vortexia "$p"; then echo "$p"; fi
    done | sort -u
}

# kill -TERM, wait up to 5s for it to actually exit, then KILL.
stop_pid() {
    local pid="$1" i
    kill -TERM "$pid" 2>/dev/null || return 0
    for i in $(seq 1 50); do
        kill -0 "$pid" 2>/dev/null || return 0
        sleep 0.1
    done
    echo "pid $pid ignored SIGTERM for 5s — sending SIGKILL" >&2
    kill -KILL "$pid" 2>/dev/null || true
    sleep 0.5
}

# Is anything listening on the ports vortexia last bound?
broker_listening() {
    local port
    [ -f "$PORT_FILE" ] || return 1
    for port in $(grep -oE '"mqttPort": *[0-9]+' "$PORT_FILE" | grep -oE '[0-9]+$'); do
        lsof -ti "tcp:$port" -sTCP:LISTEN >/dev/null 2>&1 && return 0
    done
    return 1
}

# 1. Without a gui/<uid> domain (SSH, headless, pre-login, some sandboxes)
#    launchd can't take the job at all — bail out BEFORE touching whatever
#    vortexia is running now, so it stays up.
if ! launchctl print "$DOMAIN" >/dev/null 2>&1; then
    echo "ERROR: launchd domain $DOMAIN is not available (no logged-in GUI session" >&2
    echo "here — SSH, headless, or a sandbox). Nothing was changed: any running" >&2
    echo "vortexia was left as is. Re-run from a logged-in GUI Terminal session." >&2
    exit 1
fi

# 2. Unload the current job, if any, and WAIT for it: `launchctl bootout` is
#    asynchronous, and a bootstrap issued while the old job is still being
#    torn down fails with "5: Input/output error".
OLD_LAUNCHD_PID="$(launchd_pid)"
if launchctl print "$SERVICE" >/dev/null 2>&1; then
    launchctl bootout "$SERVICE" 2>/dev/null || true
    for i in $(seq 1 100); do
        launchctl print "$SERVICE" >/dev/null 2>&1 || break
        sleep 0.1
    done
    if [ -n "$OLD_LAUNCHD_PID" ]; then
        for i in $(seq 1 50); do kill -0 "$OLD_LAUNCHD_PID" 2>/dev/null || break; sleep 0.1; done
    fi
fi

# 3. Register the job, retrying: exit 5 can still be a late teardown.
BOOTSTRAP_STATUS=1
for attempt in 1 2 3 4 5; do
    set +e
    launchctl bootstrap "$DOMAIN" "$PLIST_DST" 2>/tmp/vortexia-bootstrap.$$.err
    BOOTSTRAP_STATUS=$?
    set -e
    [ "$BOOTSTRAP_STATUS" -eq 0 ] && break
    echo "launchctl bootstrap attempt $attempt failed (exit $BOOTSTRAP_STATUS: $(cat /tmp/vortexia-bootstrap.$$.err)) — retrying in 2s" >&2
    sleep 2
done
rm -f /tmp/vortexia-bootstrap.$$.err

if [ "$BOOTSTRAP_STATUS" -ne 0 ]; then
    echo "" >&2
    echo "ERROR: launchctl bootstrap kept failing (last exit $BOOTSTRAP_STATUS)." >&2
    if [ -n "$(vortexia_pids)" ]; then
        echo "An unmanaged vortexia is still running (pid $(vortexia_pids | tr '\n' ' ')) — left as is." >&2
    else
        # Nothing is serving — start one fully detached (new session, so it
        # isn't in the caller's process group), then verify by the port a few
        # seconds later rather than by a pid one second in.
        echo "Starting vortexia unmanaged so it isn't left down..." >&2
        rm -f "$ROOT/vortexia.pid"
        nohup perl -MPOSIX -e 'POSIX::setsid(); exec @ARGV' "$NODE_BIN" "$ROOT/src/index.js" start \
            >>"$ROOT/logs/launchd.out.log" 2>>"$ROOT/logs/launchd.err.log" </dev/null &
        disown || true
        sleep 5
        if broker_listening && [ -n "$(vortexia_pids)" ]; then
            echo "vortexia is running unmanaged (pid $(vortexia_pids | tr '\n' ' ')) — it will not restart on crash or login." >&2
            echo "If this ran inside a sandbox, it may still be killed when the sandboxed command ends." >&2
        else
            echo "vortexia is NOT running — check $ROOT/logs/launchd.err.log" >&2
        fi
    fi
    exit "$BOOTSTRAP_STATUS"
fi

launchctl enable "$SERVICE"

# 4. launchd has the job. Stop any OTHER vortexia (unmanaged, or a stale
#    fallback found only by port) — never the launchd-managed pid — and
#    wait for each to exit so the ports are free.
NEW_LAUNCHD_PID="$(launchd_pid)"
STOPPED_ANY=""
for pid in $(vortexia_pids); do
    [ "$pid" = "$NEW_LAUNCHD_PID" ] && continue
    echo "Stopping unmanaged vortexia (pid $pid) before handing off to launchd..."
    stop_pid "$pid"
    STOPPED_ANY=1
done

# The launchd instance may have exited cleanly ("already running") or failed
# on a taken port while the unmanaged one was alive — restart it now.
if [ -n "$STOPPED_ANY" ] || [ -z "$NEW_LAUNCHD_PID" ]; then
    launchctl kickstart -k "$SERVICE"
fi

for i in $(seq 1 20); do
    LAUNCHD_PID="$(launchd_pid)"
    if [ -n "$LAUNCHD_PID" ] && broker_listening; then break; fi
    sleep 0.5
done
if [ -z "$(launchd_pid)" ] || ! broker_listening; then
    echo "WARNING: launchd job registered but vortexia is not serving yet — check $ROOT/logs/launchd.err.log and 'launchctl print $SERVICE'." >&2
fi

echo "vortexia installed as a launchd service ($LABEL)."
echo "  Plist  → $PLIST_DST"
echo "  Logs   → $ROOT/logs/vortexia.log (app-level, daily rotation, 7-day retention)"
echo "           $ROOT/logs/launchd.{out,err}.log (pre-logger / crash output; capped at 10 MB by vortexia)"
echo ""
echo "Manage it with:"
echo "  launchctl kickstart -k gui/\$(id -u)/$LABEL   # restart"
echo "  launchctl bootout gui/\$(id -u)/$LABEL        # stop + unload"
echo "  node src/index.js status                     # check from inside $ROOT"
