#!/usr/bin/env bash
set -euo pipefail

SESSION_NAME="${1:-catalyst-scanner}"
PROJECT_DIR="/data/home/pro/solana-catalyst-scanner"

if tmux has-session -t "$SESSION_NAME" 2>/dev/null; then
    echo "tmux session '$SESSION_NAME' is already running. Attach with: tmux attach -t $SESSION_NAME"
    exit 0
fi

tmux new-session -d -s "$SESSION_NAME" -c "$PROJECT_DIR" \
    "bash -c 'while true; do echo \"[\$(date -Iseconds)] Starting solana-catalyst-scanner...\"; .venv/bin/python -m src.main; EXIT_CODE=\$?; echo \"[\$(date -Iseconds)] Exited with code \$EXIT_CODE; restarting in 5s...\"; sleep 5; done'"

echo "Started persistent watchdog tmux session '$SESSION_NAME'."
echo "Attach anytime with: tmux attach -t $SESSION_NAME"
