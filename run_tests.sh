#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if [ -x "$ROOT_DIR/.venv/bin/python" ]; then
    PYTHON_BIN="$ROOT_DIR/.venv/bin/python"
elif command -v python3 >/dev/null 2>&1; then
    PYTHON_BIN="python3"
else
    PYTHON_BIN="python"
fi

RUN_RUST=0
RUN_PYTHON=0

usage() {
    cat <<'EOF'
Usage: ./run_tests.sh [options]

Runs offline test suites across Rust and Python.
With no language flags, runs both suites in order.

Options:
  --rust     Run Rust workspace tests (protocol, backend, daemon, client, tests)
  --python   Run Python SDK boundary tests (bindings/python/tests/run_tests.py)
  -h, --help Show this help message
EOF
}

for arg in "$@"; do
    case "$arg" in
        --rust) RUN_RUST=1 ;;
        --python) RUN_PYTHON=1 ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "Unknown option: $arg" >&2
            usage >&2
            exit 2
            ;;
    esac
done

if [ "$RUN_RUST" -eq 0 ] && [ "$RUN_PYTHON" -eq 0 ]; then
    RUN_RUST=1
    RUN_PYTHON=1
fi

if [ "$RUN_RUST" -eq 1 ]; then
    echo "==> [1/2] Rust workspace tests"
    (cd "$ROOT_DIR" && cargo build --bin siopechat-daemon && cargo test --workspace)
fi

if [ "$RUN_PYTHON" -eq 1 ]; then
    echo "==> [2/2] Python SDK boundary tests"
    "$PYTHON_BIN" "$ROOT_DIR/bindings/python/tests/run_tests.py"
fi
