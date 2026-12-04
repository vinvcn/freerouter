#!/usr/bin/env bash
# Render or install FreeRouter text units for instance(s).
# Usage:
#   scripts/nim-systemd.sh --render-only      # stage units without systemctl
#   scripts/nim-systemd.sh --install [name]   # explicitly install and start
#   scripts/nim-systemd.sh --prune-disabled   # prune manual disabled-model units
# Node/model wrappers share the retained node Chrome unit.
set -euo pipefail
cd "$(dirname "$0")/.."

RENDER_ONLY=0
PRUNE_ONLY=0
INSTALL=0
SELECTED=""
case "${1:-}" in
  --render-only)
    [ "$#" -eq 1 ] || { echo "--render-only takes no instance" >&2; exit 1; }
    RENDER_ONLY=1
    ;;
  --install)
    INSTALL=1
    [ "$#" -le 2 ] || { echo "usage: --install [instance]" >&2; exit 1; }
    SELECTED="${2:-}"
    ;;
  --prune-disabled)
    [ "$#" -eq 1 ] || { echo "--prune-disabled takes no instance" >&2; exit 1; }
    PRUNE_ONLY=1
    ;;
  "")
    ;;
  *)
    SELECTED="$1"
    ;;
esac

ROOT=${FREEROUTER_ROOT:-"$HOME/services/freerouter"}
RELEASE=${FREEROUTER_RELEASE:-"$ROOT/current/text"}
COMPONENT=${FREEROUTER_COMPONENT:-text}
[ "$COMPONENT" = text ] || { echo "text renderer requires FREEROUTER_COMPONENT=text" >&2; exit 1; }
CURRENT=${FREEROUTER_CURRENT:-"$ROOT/current/text"}
RUNTIME=${FREEROUTER_RUNTIME_DIR:-"$ROOT/runtime/text"}
CONFIG=${FREEROUTER_CONFIG_DIR:-"$ROOT/config"}
LOGS=${FREEROUTER_LOGS_DIR:-"$ROOT/logs"}
STATE=${FREEROUTER_STATE_DIR:-"$ROOT/state/text"}
UNIT_DIR=${FREEROUTER_UNIT_DIR:-${TTFT_MONITOR_UNIT_DIR:-"$HOME/.config/systemd/user"}}
INSTANCES_DIR="$RUNTIME/instances"
PYTHON_BIN=${FREEROUTER_PYTHON:-${PYTHON_BIN:-"$RELEASE/.venv/bin/python"}}
RENDER_PYTHON=$PYTHON_BIN
[ -x "$PYTHON_BIN" ] || PYTHON_BIN=$(python3 -c 'import sys; print(sys.executable)')
REAL_UNIT_DIR=$(python3 -c 'from pathlib import Path; print((Path.home()/".config/systemd/user").resolve())')
if [ "$RENDER_ONLY" -eq 1 ]; then
  RESOLVED_UNIT_DIR=$(python3 -c 'from pathlib import Path; import sys; print(Path(sys.argv[1]).resolve())' "$UNIT_DIR")
  case "$RESOLVED_UNIT_DIR" in
    "$REAL_UNIT_DIR"|"$REAL_UNIT_DIR"/*)
      echo "render-only refuses to write the real user unit directory" >&2
      exit 1
      ;;
  esac
  : "${FREEROUTER_UNIT_DIR:=${TTFT_MONITOR_UNIT_DIR:-}}"
  : "${FREEROUTER_UNIT_DIR:?render-only requires an explicit isolated unit directory}"
  export FREEROUTER_UNIT_DIR
else
  if [ -z "${FREEROUTER_UNIT_DIR:-}" ]; then
    UNIT_DIR=${TTFT_MONITOR_UNIT_DIR:-"$REAL_UNIT_DIR"}
  fi
fi

model_disabled() {
  "$PYTHON_BIN" -c \
    'import sys
from nim_openai.models import model_for_instance
model = model_for_instance(sys.argv[1])
raise SystemExit(0 if model is not None and not model.enabled else 1)' \
    "$1"
}

lifecycle_managed() {
  grep -q '^NIM_LIFECYCLE_MANAGED=1$' "$1"
}

prune_disabled_units() {
  local pruned=0
  local unit_path unit_name escaped instance instance_env
  for unit_path in "$UNIT_DIR"/nim-playground@*.service; do
    [ -f "$unit_path" ] || continue
    unit_name=$(basename "$unit_path")
    [ "$unit_name" = "nim-playground@.service" ] && continue
    escaped=${unit_name#nim-playground@}
    escaped=${escaped%.service}
    instance=$(systemd-escape --unescape "$escaped")
    instance_env="$INSTANCES_DIR/$instance/env"
    if [ -f "$instance_env" ] && lifecycle_managed "$instance_env"; then
      continue
    fi
    if model_disabled "$instance"; then
      systemctl --user disable --now "$unit_name" >/dev/null 2>&1 || true
      rm -f "$unit_path"
      echo "removed disabled model unit: $unit_name"
      pruned=$((pruned + 1))
    fi
  done
  PRUNED_UNITS=$pruned
}

render_unit() {
  local source=$1 target=$2
  sed -e "s|__ROOT__|$ROOT|g" \
      -e "s|__RELEASE__|$CURRENT|g" \
      -e "s|__PYTHON__|$RENDER_PYTHON|g" \
      -e "s|__RUNTIME__|$RUNTIME|g" \
      -e "s|__CONFIG__|$CONFIG|g" \
      -e "s|__LOGS__|$LOGS|g" \
      -e "s|__STATE__|$STATE|g" \
      -e "s|__DASHBOARD_PORT__|$DASHBOARD_PORT|g" \
      -e "s|__ROUTER_PORT__|$ROUTER_PORT|g" \
      -e "s|__LIFECYCLE_PORT__|$LIFECYCLE_PORT|g" \
      -e "s|__IMAGE_PORT__|$IMAGE_PORT|g" \
      -e "s|__MONITOR_PORT__|$MONITOR_PORT|g" \
      "$source" >"$target"
  chmod 0644 "$target"
}

read -r DASHBOARD_PORT ROUTER_PORT LIFECYCLE_PORT IMAGE_PORT MONITOR_PORT <<EOF
$("$PYTHON_BIN" - <<'PY'
from nim_openai.deploy_ports import image_port_base, monitor_ports, text_port
print(text_port("dashboard"), text_port("router"), text_port("lifecycle"),
      image_port_base(), monitor_ports()["dashboard"])
PY
)
EOF

if [ "$PRUNE_ONLY" -eq 1 ]; then
  prune_disabled_units
  systemctl --user daemon-reload
  echo "pruned $PRUNED_UNITS disabled model unit(s)"
  exit 0
fi

if [ "$RENDER_ONLY" -eq 0 ]; then
  mkdir -p "$UNIT_DIR" "$RUNTIME" "$LOGS"
  systemctl --user show-environment >/dev/null 2>&1 || {
    echo "systemd user manager is not available" >&2
    exit 1
  }
  if ! systemctl --user cat graphical-session.target >/dev/null 2>&1; then
    echo "graphical-session.target not available" >&2
    exit 1
  fi
  prune_disabled_units
  if [ -n "$SELECTED" ] && model_disabled "$SELECTED"; then
    echo "$SELECTED belongs to a disabled model and cannot be installed" >&2
    exit 1
  fi
else
  mkdir -p "$UNIT_DIR"
fi

for unit in nim-xvfb.service nim-ph-chrome@.service nim-openai@.service \
  nim-playground@.service nim-dashboard.service nim-router.service \
  nim-lifecycle.service; do
  render_unit "systemd/$unit" "$UNIT_DIR/$unit"
done

# Render per-model links without creating probe credentials in render-only mode.
for env_file in "$INSTANCES_DIR"/*__*/env; do
  [ -f "$env_file" ] || continue
  name=$(basename "$(dirname "$env_file")")
  if [ -n "$SELECTED" ] && [ "$name" != "$SELECTED" ]; then
    continue
  fi
  if [ "$RENDER_ONLY" -eq 0 ] && model_disabled "$name"; then
    echo "skipping disabled model instance: $name"
    continue
  fi
  escaped=$(systemd-escape --mangle "$name")
  chrome_instance=$(sed -n 's/^NIM_CHROME_INSTANCE=//p' "$env_file" | tail -1)
  if [ -z "$chrome_instance" ]; then
    echo "$name: NIM_CHROME_INSTANCE is required" >&2
    exit 1
  fi
  unit="nim-playground@${escaped%.service}.service"
  instance_dir=$(dirname "$env_file")
  render_unit "$UNIT_DIR/nim-playground@.service" "$UNIT_DIR/$unit"
  sed -i -e "s|__CHROME_INSTANCE__|$chrome_instance|g" \
         -e "s|__INSTANCE_DIR__|$instance_dir|g" "$UNIT_DIR/$unit"
  echo "linked $unit -> nim-ph-chrome@${chrome_instance}.service"
done

# Retained Chrome/wrapper pairs are part of the same immutable Release. Do not
# infer them from live unit globs: only managed runtime env files participate.
for env_file in "$INSTANCES_DIR"/*/env; do
  [ "$RENDER_ONLY" -eq 1 ] || break
  [ -f "$env_file" ] || continue
  name=$(basename "$(dirname "$env_file")")
  [[ "$name" == *"__"* ]] && continue
  escaped=$(systemd-escape --mangle "$name")
  for template in nim-ph-chrome@.service nim-openai@.service; do
    unit=${template/@.service/@${escaped%.service}.service}
    render_unit "$UNIT_DIR/$template" "$UNIT_DIR/$unit"
  done
done
if [ "$RENDER_ONLY" -eq 1 ]; then
  echo "rendered text units in $UNIT_DIR"
  exit 0
fi

# Find all instances with env files.
INSTANCES=()
for env_file in "$INSTANCES_DIR"/*/env; do
  [ -f "$env_file" ] || continue
  name=$(basename "$(dirname "$env_file")")
  if [ -n "$SELECTED" ] && [ "$name" != "$SELECTED" ]; then
    continue
  fi
  if [[ "$name" == *"__"* ]]; then
    continue
  fi
  if model_disabled "$name"; then
    echo "skipping disabled model instance: $name"
    continue
  fi
  INSTANCES+=("$env_file")
  echo "found Chrome instance: $env_file"
done

for env_file in "$INSTANCES_DIR"/*__*/env; do
  [ -f "$env_file" ] || continue
  name=$(basename "$(dirname "$env_file")")
  if [ -n "$SELECTED" ] && [ "$name" != "$SELECTED" ]; then
    continue
  fi
  if model_disabled "$name"; then
    echo "skipping disabled model instance: $name"
    continue
  fi
  escaped=$(systemd-escape --mangle "$name")
  unit="nim-playground@${escaped%.service}.service"
  if [ -n "$SELECTED" ]; then
    echo "enabling explicitly selected $name"
    systemctl --user enable "$unit"
  fi
done

systemctl --user daemon-reload

# Xvfb must be enabled and running before Chrome instances.
systemctl --user enable nim-xvfb.service
systemctl --user start nim-xvfb.service

# Enable all instances.
for env_file in "$INSTANCES_DIR"/*/env; do
  [ -f "$env_file" ] || continue
  name=$(basename "$(dirname "$env_file")")
  if [ -n "$SELECTED" ] && [ "$name" != "$SELECTED" ]; then
    continue
  fi
  if model_disabled "$name"; then
    echo "skipping disabled model instance: $name"
    continue
  fi
  # Router and wrapper both read this private instance env; never expose
  # the credential through /v1/models, /metrics or the dashboard.
  if ! sed -n 's/^NIM_MONITOR_PROBE_KEY=//p' "$env_file" | grep -q .; then
    probe_key=$("$PYTHON_BIN" -c \
      'import secrets; print(secrets.token_hex(32))')
    (umask 077; printf '\nNIM_MONITOR_PROBE_KEY=%s\n' "$probe_key" >>"$env_file")
  fi
  chmod 0600 "$env_file"
  if [[ "$name" == *"__"* ]]; then
    # Additional models are enabled only by the lifecycle controller (or an
    # explicit single-instance install), never by a bulk reinstall.
    continue
  fi
  echo "enabling $name"
  systemctl --user enable "nim-ph-chrome@${name}.service" "nim-openai@${name}.service"
done

# Restart all instances.
systemctl --user daemon-reload
for env_file in "$INSTANCES_DIR"/*/env; do
  name=$(basename "$(dirname "$env_file")")
  if [ -n "$SELECTED" ] && [ "$name" != "$SELECTED" ]; then
    continue
  fi
  if [[ "$name" == *"__"* ]] && [ -z "$SELECTED" ]; then
    continue
  fi
  if model_disabled "$name"; then
    echo "skipping disabled model instance: $name"
    continue
  fi
  echo "restarting $name"
  if [[ "$name" == *"__"* ]]; then
    systemctl --user restart "nim-playground@$(systemd-escape --mangle "$name")" 2>/dev/null || true
  else
    systemctl --user restart "nim-ph-chrome@${name}.service" 2>/dev/null || true
    systemctl --user restart "nim-openai@${name}.service" 2>/dev/null || true
  fi
done

if [ -n "$SELECTED" ]; then
  echo "$SELECTED enabled and restarted"
  exit 0
fi

# Dashboard: enabled at boot (no display needed), only start if not running.
systemctl --user enable nim-dashboard.service >/dev/null 2>&1 || true
systemctl --user start nim-dashboard.service 2>/dev/null || true
systemctl --user enable nim-router.service >/dev/null 2>&1 || true
systemctl --user start nim-router.service 2>/dev/null || true

LIFECYCLE_CONFIG="$CONFIG/lifecycle.json"
if [ -f "$LIFECYCLE_CONFIG" ]; then
  systemctl --user enable --now nim-lifecycle.service
  echo "lifecycle controller enabled with $LIFECYCLE_CONFIG"
else
  echo "lifecycle controller installed but not enabled:"
  echo "  create $LIFECYCLE_CONFIG first (see config/lifecycle.example.json)"
fi

echo "retained instances enabled and restarted"
