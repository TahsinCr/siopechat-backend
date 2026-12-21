#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT_DIR"

KEEP_DATA=0
for arg in "$@"; do
    if [ "$arg" = "--keep-data" ]; then
        KEEP_DATA=1
    fi
done

cleanup_daemon() {
    if [ "$KEEP_DATA" -eq 1 ]; then
        return
    fi
    LOCK_FILE="$ROOT_DIR/data/daemon/daemon.lock"
    if [ -f "$LOCK_FILE" ]; then
        PID="$(tr -d '[:space:]' < "$LOCK_FILE" || true)"
        if [ -n "$PID" ] && kill -0 "$PID" 2>/dev/null; then
            kill -TERM "$PID" 2>/dev/null || true
            for _ in 1 2 3 4 5; do
                kill -0 "$PID" 2>/dev/null || break
                sleep 0.1
            done
        fi
    fi
}
trap cleanup_daemon EXIT

cargo build -p siopechat-daemon
cargo run -p siopechat-live-tests -- "$@"
