#!/usr/bin/env bash
# Manage one instance (own Chrome + wrapper + proxy) of the nim_openai stack.
#
# Delegates to systemd user template units when installed
# (scripts/nim-systemd.sh), so manual stops do not fight auto-restart.
# Falls back to the legacy pgrep/nohup flow otherwise.
#
# Usage:
#   scripts/nim-stack.sh [--instance NAME] start    # Chrome + wrapper, waits for /health
#   scripts/nim-stack.sh [--instance NAME] status
#   scripts/nim-stack.sh [--instance NAME] stop     # wrapper only unless NIM_STOP_CHROME=1
#   scripts/nim-stack.sh [--instance NAME] restart  # wrapper only unless NIM_RESTART_CHROME=1
#   scripts/nim-stack.sh maintenance on|off|status  # unified Router fence
#
# Default instance: kimi-k3.1-pro-ph01 (port 8000).
# Wrapper log: ~/.local/share/nim-openai/instances/<name>/wrapper.log
set -euo pipefail
cd "$(dirname "$0")/.."

# Parse --instance before everything else.
INSTANCE="${NIM_INSTANCE:-kimi-k3.1-pro-ph01}"
ARGS=()
while [ $# -gt 0 ]; do
  case "$1" in
    --instance)
      INSTANCE="$2"
      shift 2
      ;;
    *)
      ARGS+=("$1")
      shift
      ;;
  esac
done
CMD="${ARGS[0]:-}"

# Router maintenance is independent of wrapper instances and their unit state.
ROUTER_URL="${NIM_ROUTER_URL:-http://127.0.0.1:8011}"
maintenance() {
  local action="${1:-}"
  case "$action" in
    on|off)
      local enabled=false
      [ "$action" = "on" ] && enabled=true
      local response
      response=$(curl --noproxy '*' --fail-with-body --silent --show-error --max-time 15 \
        -H 'Content-Type: application/json' \
        -d "{\"enabled\":$enabled}" "$ROUTER_URL/control/maintenance")
      # HTTP 2xx is not enough: prove the persisted fence matches the request.
      python3 - "$enabled" "$response" <<'PY'
import json
import sys

expected = sys.argv[1] == "true"
try:
    state = json.loads(sys.argv[2])
except json.JSONDecodeError:
    raise SystemExit(f"maintenance returned non-JSON response: {sys.argv[2][:200]}")
if not isinstance(state, dict):
    raise SystemExit("maintenance response must be an object")
if state.get("enabled") is not expected:
    raise SystemExit(f"maintenance transition did not persist: {state}")
if state.get("persistent") is not True or state.get("degraded") is not False:
    raise SystemExit(f"maintenance state is not reliably persisted: {state}")
print(json.dumps(state))
PY
      ;;
    status)
      local response
      response=$(curl --noproxy '*' --fail-with-body --silent --show-error --max-time 10 \
        "$ROUTER_URL/control/maintenance")
      python3 - "$response" <<'PY'
import json
import sys

try:
    state = json.loads(sys.argv[1])
except json.JSONDecodeError:
    raise SystemExit(f"maintenance returned non-JSON response: {sys.argv[1][:200]}")
if not isinstance(state, dict) or not isinstance(state.get("enabled"), bool):
    raise SystemExit(f"invalid maintenance status: {state}")
print(json.dumps(state))
PY
      ;;
    *)
      echo "usage: $0 maintenance {on|off|status}" >&2
      return 2
      ;;
  esac
}
if [ "$CMD" = "maintenance" ]; then
  if [ "${#ARGS[@]}" -ne 2 ] || [ "$INSTANCE" != "${NIM_INSTANCE:-kimi-k3.1-pro-ph01}" ]; then
    echo "usage: $0 maintenance {on|off|status} (no --instance or extra arguments)" >&2
    exit 2
  fi
  # Validate only this control-plane command; wrapper commands never depend on
  # the Router URL or its JSON parser.
  python3 - "$ROUTER_URL" <<'PY'
import ipaddress
import sys
from urllib.parse import urlsplit

url = urlsplit(sys.argv[1])
host = url.hostname or ""
try:
    loopback = ipaddress.ip_address(host).is_loopback
except ValueError:
    loopback = host.lower() == "localhost"
try:
    url.port
except ValueError:
    raise SystemExit(f"NIM_ROUTER_URL has an invalid port: {sys.argv[1]}")
if not (
    url.scheme == "http" and loopback and not url.username and not url.password
    and url.path in {"", "/"} and not url.query and not url.fragment
):
    raise SystemExit(f"NIM_ROUTER_URL must be a loopback http URL: {sys.argv[1]}")
PY
  ROUTER_URL="${ROUTER_URL%/}"
  maintenance "${ARGS[1]:-}"
  exit $?
fi

# Bracket trick: the pattern text never matches itself (plain "python3" absent).
WRAPPER_PAT='[p]ython3 -m nim_openai --backend playground'
INSTANCE_DIR="$HOME/.local/share/nim-openai/instances/${INSTANCE}"
LOG_FILE="$INSTANCE_DIR/wrapper.log"
if [[ "$INSTANCE" == *"__"* ]]; then
  NODE_INSTANCE="kimi-k3.1-pro-${INSTANCE%%__*}"
  WS_FILE="$HOME/.local/share/nim-openai/instances/${NODE_INSTANCE}/ph-chrome.ws"
else
  NODE_INSTANCE="$INSTANCE"
fi
WS_FILE="$HOME/.local/share/nim-openai/instances/${NODE_INSTANCE}/ph-chrome.ws"
# Port/proxy come from the instance env file; an absent proxy means direct.
INSTANCE_ENV="$INSTANCE_DIR/env"
PORT=""
PROXY=""
if [ -f "$INSTANCE_ENV" ]; then
  PORT=$(grep -E '^NIM_PORT=' "$INSTANCE_ENV" | tail -1 | cut -d= -f2-)
  PROXY=$(grep -E '^NIM_PH_PROXY=' "$INSTANCE_ENV" | tail -1 | cut -d= -f2-)
fi
PORT="${PORT:-8000}"
PROXY="${PROXY:-direct}"
case "${PROXY,,}" in
  ""|direct|none|off) PROXY="direct"; PROXY_ARGS=(--no-proxy) ;;
  *) PROXY_ARGS=(--proxy "$PROXY") ;;
esac
HEALTH_URL="http://127.0.0.1:$PORT/health"
CHROME_UNIT="nim-ph-chrome@${NODE_INSTANCE}.service"
if [[ "$INSTANCE" == *"__"* ]]; then
  WRAPPER_UNIT="nim-playground@$(systemd-escape "$INSTANCE").service"
else
  WRAPPER_UNIT="nim-openai@${INSTANCE}.service"
fi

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
    --max-concurrency 5 \
    "${PROXY_ARGS[@]}" \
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
  echo "instance: $INSTANCE"
  if systemd_units_installed; then
    echo "  chrome:  $(systemctl --user is-active "$CHROME_UNIT" 2>/dev/null || echo unknown)"
    echo "  wrapper: $(systemctl --user is-active "$WRAPPER_UNIT" 2>/dev/null || echo unknown)"
  else
    local pids
    pids=$(wrapper_pids)
    echo "  wrapper (legacy): ${pids:-stopped}"
  fi
  echo "health ($HEALTH_URL):"
  if curl -fsS "$HEALTH_URL" 2>/dev/null; then
    echo
  else
    echo "  unreachable"
  fi
}

list_instances() {
  printf "%-26s %-6s %-26s %-9s %-9s %s\n" \
    "INSTANCE" "PORT" "PROXY" "CHROME" "WRAPPER" "HEALTH"
  local env_file name port proxy chrome_st wrapper_st health
  for env_file in "$HOME/.local/share/nim-openai/instances"/*/env; do
    [ -f "$env_file" ] || continue
    name=$(basename "$(dirname "$env_file")")
    port=$(grep -E '^NIM_PORT=' "$env_file" | tail -1 | cut -d= -f2-)
    proxy=$(grep -E '^NIM_PH_PROXY=' "$env_file" | tail -1 | cut -d= -f2-)
    case "${proxy,,}" in
      ""|direct|none|off) proxy=direct ;;
    esac
    if [[ "$name" == *"__"* ]]; then
      node_name="kimi-k3.1-pro-${name%%__*}"
      chrome_st=$(systemctl --user is-active "nim-ph-chrome@${node_name}.service" 2>/dev/null || echo "-")
      wrapper_st=$(systemctl --user is-active "nim-playground@$(systemd-escape "$name").service" 2>/dev/null || echo "-")
    else
      chrome_st=$(systemctl --user is-active "nim-ph-chrome@${name}.service" 2>/dev/null || echo "-")
      wrapper_st=$(systemctl --user is-active "nim-openai@${name}.service" 2>/dev/null || echo "-")
    fi
    if curl -fsS -o /dev/null --max-time 5 "http://127.0.0.1:${port}/health" 2>/dev/null; then
      health="ok"
    else
      health="unreachable"
    fi
    printf "%-26s %-6s %-26s %-9s %-9s %s\n" \
      "$name" "${port:-?}" "${proxy:-direct}" "$chrome_st" "$wrapper_st" "$health"
  done
}

if systemd_units_installed; then
  case "$CMD" in
    start) start_systemd ;;
    stop) stop_all_systemd; echo "stopped (chrome left unless NIM_STOP_CHROME=1)" ;;
    restart) restart_systemd ;;
    status) status ;;
    list) list_instances ;;
    *) echo "usage: $0 [--instance NAME] {start|stop|restart|status|list}" >&2; exit 2 ;;
  esac
else
  case "$CMD" in
    start) start_legacy ;;
    stop) stop_wrapper_legacy; echo "wrapper: stopped"; if [ "${NIM_STOP_CHROME:-0}" = "1" ]; then python3 scripts/ph_chrome.py stop; else echo "chrome: left running"; fi ;;
    restart) stop_wrapper_legacy; start_legacy ;;
    status) status ;;
    list) list_instances ;;
    *) echo "usage: $0 [--instance NAME] {start|stop|restart|status|list}" >&2; exit 2 ;;
  esac
fi
