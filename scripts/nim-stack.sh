#!/usr/bin/env bash
# Manage the PH Chrome + nim_openai wrapper stack as one unit.
#
# Usage:
#   scripts/nim-stack.sh start     # Chrome (if needed) + wrapper, waits for /health
#   scripts/nim-stack.sh status
#   scripts/nim-stack.sh stop      # stops the wrapper; Chrome stays unless NIM_STOP_CHROME=1
#   scripts/nim-stack.sh restart
#
# Wrapper log: ~/.local/share/nim-openai/wrapper.log
set -euo pipefail
cd "$(dirname "$0")/.."

DATA_DIR="$HOME/.local/share/nim-openai"
LOG_FILE="$DATA_DIR/wrapper.log"
WS_FILE="$DATA_DIR/ph-chrome.ws"
PORT="${NIM_PORT:-8000}"
PROXY="${NIM_PROXY:-http://127.0.0.1:17897}"
# Bracket trick: the pattern text never matches itself (plain "python3" absent).
WRAPPER_PAT='[p]ython3 -m nim_openai --backend playground'
HEALTH_URL="http://127.0.0.1:$PORT/health"

wrapper_pids() {
  pgrep -f "$WRAPPER_PAT" || true
}

wait_health() {
  for _ in $(seq 1 60); do
    if curl -fsS -o /dev/null "$HEALTH_URL" 2>/dev/null; then
      return 0
    fi
    sleep 0.5
  done
  return 1
}

stop_wrapper() {
  local pid
  for pid in $(wrapper_pids); do
    kill -TERM "$pid" 2>/dev/null || true
  done
  for _ in $(seq 1 40); do
    [ -z "$(wrapper_pids)" ] && break
    sleep 0.25
  done
  for pid in $(wrapper_pids); do
    kill -KILL "$pid" 2>/dev/null || true
  done
  if [ -n "$(wrapper_pids)" ]; then
    echo "wrapper still running: $(wrapper_pids)" >&2
    return 1
  fi
}

start() {
  if [ -n "$(wrapper_pids)" ]; then
    echo "wrapper already running (pid $(wrapper_pids))"
    if wait_health; then
      echo "health: OK"
    else
      echo "health: FAILED (see $LOG_FILE)" >&2
      return 1
    fi
    return 0
  fi
  # ph_chrome.py start must not run while the wrapper owns the CDP
  # connection, so this only happens with the wrapper stopped.
  python3 scripts/ph_chrome.py start
  local ws
  ws=$(cat "$WS_FILE")
  setsid nohup python3 -m nim_openai --backend playground --port "$PORT" \
    --max-concurrency 2 \
    --proxy "$PROXY" \
    --cdp-transport ws --cdp-ws "$ws" \
    >>"$LOG_FILE" 2>&1 </dev/null &
  if ! wait_health; then
    echo "wrapper failed to become healthy; see $LOG_FILE" >&2
    return 1
  fi
  echo "wrapper: started (pid $(wrapper_pids))"
}

status() {
  local pids
  pids=$(wrapper_pids)
  if [ -n "$pids" ]; then
    echo "wrapper: running (pid $pids)"
  else
    echo "wrapper: stopped"
  fi
  if curl -fsS "$HEALTH_URL" 2>/dev/null; then
    echo
  else
    echo "health: unreachable"
  fi
  python3 scripts/ph_chrome.py status | sed -n '1,3p'
}

case "${1:-}" in
  start)
    start
    ;;
  stop)
    stop_wrapper
    echo "wrapper: stopped"
    if [ "${NIM_STOP_CHROME:-0}" = "1" ]; then
      python3 scripts/ph_chrome.py stop
    else
      echo "chrome: left running (set NIM_STOP_CHROME=1 to stop it)"
    fi
    ;;
  restart)
    stop_wrapper
    start
    ;;
  status)
    status
    ;;
  *)
    echo "usage: $0 {start|stop|restart|status}" >&2
    exit 2
    ;;
esac
