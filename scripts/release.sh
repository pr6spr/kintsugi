#!/usr/bin/env bash
# Freezes working-tree code (scanner + paper-trade bot) into an immutable release under
# /data/home/pro/kintsugi-release, runs pytest + paper typecheck & tests first, atomically flips
# `current`, restarts target service(s), and verifies /ready.
#
# Usage:
#   bash scripts/release.sh [unit ...]                    # test, freeze, switch `current`, restart & verify
#   bash scripts/release.sh --rollback <stamp> [unit ...] # roll back `current` to an earlier stamp & verify
set -Eeuo pipefail

PROJECT="/data/home/pro/kintsugi"
RELEASES="/data/home/pro/kintsugi-release"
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

probe_url_for() {
    case "$1" in
        kintsugi) echo "http://127.0.0.1:8795/ready" ;;
        kintsugi-paper) echo "http://127.0.0.1:8791/ready" ;;
        *) echo "unknown unit: $1" >&2; return 1 ;;
    esac
}

previous="$(readlink "$RELEASES/current" 2>/dev/null || true)"

if [ "${1:-}" = "--rollback" ]; then
    stamp="${2:-}"
    [ -n "$stamp" ] && [ -d "$RELEASES/$stamp/src" ] || { echo "usage: bash scripts/release.sh --rollback <stamp> [unit ...]"; exit 1; }
    shift 2
    UNITS=("${@:-}")
    switch_to "$stamp"
else
    UNITS=("${@:-}")
    echo "Running Python test suite before staging release..."
    "$PROJECT/.venv/bin/pytest" -q
    echo "Running Kintsugi Paper typecheck & test suite..."
    (cd "$PROJECT/paper" && npm run typecheck && npm test)

    stamp="$(date -u +%Y%m%dT%H%M%SZ)"
    stage="$RELEASES/.stage-$stamp"
    mkdir -p "$stage/paper"
    cp -a src pyproject.toml "$stage/"
    cp -a paper/src paper/package.json paper/tsconfig.json "$stage/paper/"
    ln -sfn "$PROJECT/paper/node_modules" "$stage/paper/node_modules"
    chmod -R a-w "$stage/src" "$stage/paper/src"
    mv -T "$stage" "$RELEASES/$stamp"
    echo "Frozen immutable release: $RELEASES/$stamp"
    switch_to "$stamp"
fi

if [ "${#UNITS[@]}" -eq 0 ] || [ -z "${UNITS[0]:-}" ]; then
    UNITS=(kintsugi kintsugi-paper)
fi

systemctl --user daemon-reload

for unit in "${UNITS[@]}"; do
    probe_url="$(probe_url_for "$unit")"
    systemctl --user enable "$unit.service" >/dev/null 2>&1 || true
    systemctl --user restart "$unit.service"

    restarts="$(systemctl --user show "$unit.service" -p NRestarts --value)"
    ready_at=0
    ok=0

    for _ in $(seq 1 30); do
        sleep 2
        [ "$(systemctl --user show "$unit.service" -p NRestarts --value)" = "$restarts" ] || break
        [ "$(systemctl --user is-active "$unit.service" || true)" = "active" ] || break
        if [ "$ready_at" = 0 ]; then
            if curl -sf -o /dev/null --max-time 2 "$probe_url"; then
                ready_at="$(date +%s)"
            fi
        elif [ $(( $(date +%s) - ready_at )) -ge "$SETTLE_S" ]; then
            ok=1
            break
        fi
    done

    if [ "$ok" = 1 ]; then
        echo "Released & verified $unit.service: active, /ready=200, and stable for ${SETTLE_S}s (0 restarts)."
    else
        echo "ERROR: $unit.service failed readiness check!"
        echo "Rollback command: bash scripts/release.sh --rollback ${previous:-<stamp>} ${UNITS[*]}"
        exit 1
    fi
done
