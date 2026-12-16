#!/usr/bin/env bash
# Install systemd user units for instance(s).
# Usage:
#   scripts/nim-systemd.sh                    # install all enabled instances
#   scripts/nim-systemd.sh kimi-k3.1-pro-ph01 # install one instance
#   scripts/nim-systemd.sh --prune-disabled   # prune manual disabled-model units
#   scripts/nim-systemd.sh --context7-mcp     # install and start Context7 HTTP MCP only
# Node/model wrappers share the retained node Chrome unit.
set -euo pipefail
cd "$(dirname "$0")/.."

PRUNE_ONLY=0
if [ "${1:-}" = "--prune-disabled" ]; then
  PRUNE_ONLY=1
  SELECTED=""
else
  SELECTED="${1:-}"
fi

UNIT_DIR="$HOME/.config/systemd/user"
INSTANCES_DIR="$HOME/.local/share/nim-openai/instances"
PYTHON_BIN="${PYTHON_BIN:-/home/pc/.pyenv/versions/3.13.14/bin/python3}"
mkdir -p "$UNIT_DIR" "$HOME/.local/share/nim-openai"

systemctl --user show-environment >/dev/null 2>&1 || {
  echo "systemd user manager is not available" >&2
  exit 1
}
if [ "${1:-}" = "--context7-mcp" ]; then
  install -m 0644 systemd/context7-mcp.service \
    "$UNIT_DIR/context7-mcp.service"
  systemctl --user daemon-reload
  systemctl --user enable --now context7-mcp.service
  echo "Context7 MCP: http://127.0.0.1:8081/mcp"
  exit 0
fi
if ! systemctl --user cat graphical-session.target >/dev/null 2>&1; then
  echo "graphical-session.target not available" >&2
  exit 1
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

if [ "$PRUNE_ONLY" -eq 1 ]; then
  prune_disabled_units
  systemctl --user daemon-reload
  echo "pruned $PRUNED_UNITS disabled model unit(s)"
  exit 0
fi

prune_disabled_units
if [ -n "$SELECTED" ] && model_disabled "$SELECTED"; then
  echo "$SELECTED belongs to a disabled model and cannot be installed" >&2
  exit 1
fi

install -m 0644 systemd/nim-xvfb.service \
  "$UNIT_DIR/nim-xvfb.service"
install -m 0644 systemd/nim-ph-chrome@.service \
  "$UNIT_DIR/nim-ph-chrome@.service"
install -m 0644 systemd/nim-openai@.service \
  "$UNIT_DIR/nim-openai@.service"
install -m 0644 systemd/nim-playground@.service \
  "$UNIT_DIR/nim-playground@.service"
install -m 0644 systemd/nim-dashboard.service \
  "$UNIT_DIR/nim-dashboard.service"
install -m 0644 systemd/nim-router.service \
  "$UNIT_DIR/nim-router.service"
install -m 0644 systemd/nim-lifecycle.service \
  "$UNIT_DIR/nim-lifecycle.service"
install -m 0644 systemd/context7-mcp.service \
  "$UNIT_DIR/context7-mcp.service"

# Find all instances with env files
INSTANCES=()
for env_file in "$HOME/.local/share/nim-openai/instances"/*/env; do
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

for env_file in "$HOME/.local/share/nim-openai/instances"/*__*/env; do
  [ -f "$env_file" ] || continue
  name=$(basename "$(dirname "$env_file")")
  if [ -n "$SELECTED" ] && [ "$name" != "$SELECTED" ]; then
    continue
  fi
  if model_disabled "$name"; then
    echo "skipping disabled model instance: $name"
    continue
  fi
  escaped=$(systemd-escape "$name")
  chrome_instance=$(sed -n 's/^NIM_CHROME_INSTANCE=//p' "$env_file" | tail -1)
  if [ -z "$chrome_instance" ]; then
    echo "$name: NIM_CHROME_INSTANCE is required" >&2
    exit 1
  fi
  unit="nim-playground@${escaped}.service"
  instance_dir=$(dirname "$env_file")
  sed -e "s|__CHROME_INSTANCE__|$chrome_instance|g" \
      -e "s|__INSTANCE_DIR__|$instance_dir|g" \
      systemd/nim-playground@.service >"$UNIT_DIR/$unit"
  echo "linked $unit -> nim-ph-chrome@${chrome_instance}.service"
  if [ -n "$SELECTED" ]; then
    echo "enabling explicitly selected $name"
    systemctl --user enable "$unit"
  fi
done

systemctl --user daemon-reload

# Xvfb must be enabled and running before Chrome instances.
systemctl --user enable nim-xvfb.service
systemctl --user start nim-xvfb.service

# Enable all instances
for env_file in "$HOME/.local/share/nim-openai/instances"/*/env; do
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

# Restart all instances
systemctl --user daemon-reload
for env_file in "$HOME/.local/share/nim-openai/instances"/*/env; do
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
    systemctl --user restart "nim-playground@$(systemd-escape "$name").service" 2>/dev/null || true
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

LIFECYCLE_CONFIG="$HOME/.local/share/nim-openai/lifecycle.json"
if [ -f "$LIFECYCLE_CONFIG" ]; then
  systemctl --user enable --now nim-lifecycle.service
  echo "lifecycle controller enabled with $LIFECYCLE_CONFIG"
else
  echo "lifecycle controller installed but not enabled:"
  echo "  create $LIFECYCLE_CONFIG first (see config/lifecycle.example.json)"
fi

echo "retained instances enabled and restarted"
