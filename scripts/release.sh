#!/usr/bin/env bash
# Freezes working-tree code into an immutable release under /data/home/pro/solana-catalyst-scanner-release,
# runs pytest first, atomically flips `current`, restarts solana-catalyst-scanner.service, and verifies /ready.
#
# Usage:
#   bash scripts/release.sh                    # test, freeze, switch `current`, restart & verify
#   bash scripts/release.sh --rollback <stamp> # roll back `current` to an earlier stamp & verify
set -Eeuo pipefail

PROJECT="/data/home/pro/solana-catalyst-scanner"
RELEASES="/data/home/pro/solana-catalyst-scanner-release"
UNIT="solana-catalyst-scanner"
PROBE_URL="http://127.0.0.1:8795/ready"
SETTLE_S="${SETTLE_S:-20}"

cd "$PROJECT"
mkdir -p "$RELEASES"

exec 9>"$RELEASES/.lock"
flock -n 9 || { echo "another release.sh is already running"; exit 1; }

switch_to() {
    ln -sfn "$1" "$RELEASES/current.next"
    mv -T "$RELEASES/current.next" "$RELEASES/current"
    echo "current -> $(readlink "$RELEASES/current")"
}

previous="$(readlink "$RELEASES/current" 2>/dev/null || true)"

if [ "${1:-}" = "--rollback" ]; then
    stamp="${2:-}"
    [ -n "$stamp" ] && [ -d "$RELEASES/$stamp/src" ] || { echo "usage: bash scripts/release.sh --rollback <stamp>"; exit 1; }
    switch_to "$stamp"
else
    echo "Running test suite before staging release..."
    "$PROJECT/.venv/bin/pytest" -q

    stamp="$(date -u +%Y%m%dT%H%M%SZ)"
    stage="$RELEASES/.stage-$stamp"
    mkdir -p "$stage"
    cp -a src pyproject.toml "$stage/"
    chmod -R a-w "$stage/src"
    mv -T "$stage" "$RELEASES/$stamp"
    echo "Frozen immutable release: $RELEASES/$stamp"
    switch_to "$stamp"
fi

systemctl --user daemon-reload
systemctl --user enable "$UNIT.service" >/dev/null 2>&1 || true
systemctl --user restart "$UNIT.service"

restarts="$(systemctl --user show "$UNIT.service" -p NRestarts --value)"
ready_at=0
ok=0

for _ in $(seq 1 30); do
    sleep 2
    [ "$(systemctl --user show "$UNIT.service" -p NRestarts --value)" = "$restarts" ] || break
    [ "$(systemctl --user is-active "$UNIT.service" || true)" = "active" ] || break
    if [ "$ready_at" = 0 ]; then
        if curl -sf -o /dev/null --max-time 2 "$PROBE_URL"; then
            ready_at="$(date +%s)"
        fi
    elif [ $(( $(date +%s) - ready_at )) -ge "$SETTLE_S" ]; then
        ok=1
        break
    fi
done

if [ "$ok" = 1 ]; then
    echo "Released & verified $UNIT.service: active, /ready=200, and stable for ${SETTLE_S}s (0 restarts)."
else
    echo "ERROR: $UNIT.service failed readiness check!"
    echo "Rollback command: bash scripts/release.sh --rollback ${previous:-<stamp>}"
    exit 1
fi
