#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Enforce running as user dng (never as root).
if [[ "$(id -un)" != "dng" ]]; then
  echo "Re-running as user dng..."
  exec sudo -u dng -- bash -lc "cd '$PROJECT_DIR' && ./stop.sh"
fi

cd "$PROJECT_DIR"

LOG_DIR="$PROJECT_DIR/logs"
PID_FILE="$LOG_DIR/wall_price_closer.pid"

if [[ ! -f "$PID_FILE" ]]; then
  echo "Not running (pid file not found: $PID_FILE)"
  exit 0
fi

PID="$(cat "$PID_FILE" || true)"
if [[ -z "${PID:-}" ]]; then
  rm -f "$PID_FILE"
  echo "Not running (empty pid file)."
  exit 0
fi

if ! kill -0 "$PID" >/dev/null 2>&1; then
  rm -f "$PID_FILE"
  echo "Not running (stale pid=$PID)."
  exit 0
fi

echo "Stopping (pid=$PID)..."
kill "$PID" || true

for _ in {1..20}; do
  if kill -0 "$PID" >/dev/null 2>&1; then
    sleep 0.5
  else
    rm -f "$PID_FILE"
    echo "Stopped."
    exit 0
  fi
done

echo "Still running, sending SIGKILL..."
kill -9 "$PID" || true
rm -f "$PID_FILE"
echo "Stopped (SIGKILL)."

