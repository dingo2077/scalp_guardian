#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Enforce running as user dng (never as root).
if [[ "$(id -un)" != "dng" ]]; then
  echo "Re-running as user dng..."
  exec sudo -u dng -- bash -lc "cd '$PROJECT_DIR' && ./start.sh"
fi

cd "$PROJECT_DIR"

LOG_DIR="$PROJECT_DIR/logs"
PID_FILE="$LOG_DIR/wall_price_closer.pid"
CONFIG_FILE="$PROJECT_DIR/config.yaml"

mkdir -p "$LOG_DIR"

if [[ -f "$PID_FILE" ]]; then
  OLD_PID="$(cat "$PID_FILE" || true)"
  if [[ -n "${OLD_PID:-}" ]] && kill -0 "$OLD_PID" >/dev/null 2>&1; then
    echo "Already running (pid=$OLD_PID)"
    exit 0
  fi
  rm -f "$PID_FILE"
fi

if [[ ! -d "$PROJECT_DIR/.venv" ]]; then
  echo "ERROR: .venv not found. Create it and install requirements first."
  exit 1
fi

if [[ ! -f "$CONFIG_FILE" ]]; then
  echo "ERROR: config.yaml not found. Copy from config.example.yaml."
  exit 1
fi

echo "Starting wall_price_closer..."

set +e
. "$PROJECT_DIR/.venv/bin/activate"
set -e

export PYTHONPATH="$PROJECT_DIR/src"

# Quick sanity check before starting a long-running process
python -m compileall -q "$PROJECT_DIR/src" || true

nohup python -m wall_closer.main --config "$CONFIG_FILE" >/dev/null 2>&1 &
PID=$!
echo "$PID" >"$PID_FILE"

echo "Started (pid=$PID)"
echo "File log:    $LOG_DIR/wall_price_closer.log"

