#!/usr/bin/env bash
# Manage the PH Chrome + nim_openai wrapper stack as one unit.
#
# Delegates to systemd user units when they are installed/enabled
# (scripts/nim-systemd.sh), so manual stops do not fight auto-restart.
# Falls back to the legacy pgrep/nohup flow otherwise.
#
# Usage:
#   scripts/nim-stack.sh start     # Chrome (if needed) + wrapper, waits for /health
#   scripts/nim-stack.sh status
#   scripts/nim-stack.sh stop      # stops the wrapper; Chrome stays unless NIM_STOP_CHROME=1
#   scripts/nim-stack.sh restart
#
# Wrapper log: ~/.local/share/nim-openai/wrapper.log (systemd appends via journal)
set -euo pipefail
cd "$(dirname "$0")/.."

DATA_DIR="$HOME/.local/share/nim-openai"
LOG_FILE="$DATA_DIR/wrapper.log"
WS_FILE="$DATA_DIR/ph-chrome.ws"
CHROME_UNIT="nim-ph-chrome.service"
WRAPPER_UNIT="nim-openai.service"
PORT="${NIM_PORT:-8000}"
PROXY="${NIM_PROXY:-http://127.0.0.1:17897}"
# Bracket trick: the pattern text never matches itself (plain "python3" absent).
WRAPPER_PAT='[p]ython3 -m nim_openai --backend playground'
HEALTH_URL="http://127.0.0.1:$PORT/health"

systemd_units_installed() {
  systemctl --user cat "$WRAPPER_UNIT" >/dev/null 2>&1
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

wrapper_pids() {
  pgrep -f "$WRAPPER_PAT" || true
}

stop_wrapper_legacy() {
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

start_legacy() {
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

stop_all_systemd() {
  systemctl --user stop "$WRAPPER_UNIT"
  if [ "${NIM_STOP_CHROME:-0}" = "1" ]; then
    systemctl --user stop "$CHROME_UNIT"
  fi
}

start_systemd() {
  systemctl --user start "$CHROME_UNIT"
  systemctl --user start "$WRAPPER_UNIT"
  wait_health || { echo "health: FAILED (journalctl --user -u $WRAPPER_UNIT)" >&2; return 1; }
}

restart_systemd() {
  systemctl --user restart "$WRAPPER_UNIT"
  if [ "${NIM_RESTART_CHROME:-0}" = "1" ]; then
    systemctl --user restart "$CHROME_UNIT"
  fi
  wait_health || { echo "health: FAILED (journalctl --user -u $WRAPPER_UNIT)" >&2; return 1; }
}

status() {
  echo "systemd units:"
  systemctl --user is-enabled "$CHROME_UNIT" 2>/dev/null && echo "  $CHROME_UNIT"
  systemctl --user is-active "$WRAPPER_UNIT" 2>/dev/null || true
  local pids
  if systemd_units_installed; then
    echo "  wrapper: $(systemctl --user is-active "$WRAPPER_UNIT" 2>/dev/null || echo unknown)"
    echo "  chrome:  $(systemctl --user is-active "$CHROME_UNIT" 2>/dev/null || echo unknown)"
  else
    pids=$(wrapper_pids)
    echo "  wrapper (legacy): ${pids:-stopped}"
  fi
  echo "health:"
  if curl -fsS "$HEALTH_URL" 2>/dev/null; then
    echo
  else
    echo "  unreachable"
  fi
  python3 scripts/ph_chrome.py status | sed -n '1,3p'
}

if systemd_units_installed; then
  case "${1:-}" in
    start) start_systemd ;;
    stop) stop_all_systemd; echo "stopped (chrome left unless NIM_STOP_CHROME=1)" ;;
    restart) restart_systemd ;;
    status) status ;;
    *) echo "usage: $0 {start|stop|restart|status}" >&2; exit 2 ;;
  esac
else
  case "${1:-}" in
    start) start_legacy ;;
    stop) stop_wrapper_legacy; echo "wrapper: stopped"; if [ "${NIM_STOP_CHROME:-0}" = "1" ]; then python3 scripts/ph_chrome.py stop; else echo "chrome: left running"; fi ;;
    restart) stop_wrapper_legacy; start_legacy ;;
    status) status ;;
    *) echo "usage: $0 {start|stop|restart|status}" >&2; exit 2 ;;
  esac
fi
