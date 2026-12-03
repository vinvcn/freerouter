#!/usr/bin/env bash
# Render or explicitly enable only the isolated monitor's systemd user unit.
# This script never starts the monitor or restarts NIM/Clash.
set -euo pipefail
cd "$(dirname "$0")/.."

ROOT=${FREEROUTER_ROOT:-$PWD}
RELEASE=${FREEROUTER_RELEASE:-"$ROOT/current/monitor"}
COMPONENT=${FREEROUTER_COMPONENT:-monitor}
[ "$COMPONENT" = monitor ] || { printf 'monitor renderer requires FREEROUTER_COMPONENT=monitor\n' >&2; exit 1; }
CURRENT=${FREEROUTER_CURRENT:-"$ROOT/current/monitor"}
RUNTIME=${FREEROUTER_RUNTIME_DIR:-"$ROOT/runtime/monitor"}
TEXT_RUNTIME=${FREEROUTER_TEXT_RUNTIME_DIR:-"$ROOT/runtime/text"}
CONFIG=${FREEROUTER_CONFIG_DIR:-"$ROOT/config"}
LOGS=${FREEROUTER_LOGS_DIR:-"$ROOT/logs"}
PYTHON_BIN=${FREEROUTER_PYTHON:-${PYTHON_BIN:-$(python3 -c 'import sys; print(sys.executable)')}}
RENDER_PYTHON=$PYTHON_BIN
[ -x "$PYTHON_BIN" ] || PYTHON_BIN=$(python3 -c 'import sys; print(sys.executable)')
RENDER_ONLY=0
if [ "${1:-}" = "--render-only" ]; then
    [ "$#" -eq 1 ] || { printf 'usage: --render-only\n' >&2; exit 1; }
    RENDER_ONLY=1
    : "${FREEROUTER_UNIT_DIR:=${TTFT_MONITOR_UNIT_DIR:-}}"
    : "${FREEROUTER_UNIT_DIR:?render-only requires an explicit isolated unit directory}"
    export FREEROUTER_UNIT_DIR
elif [ "${1:-}" = "--install" ]; then
    [ "$#" -eq 1 ] || { printf 'usage: --install\n' >&2; exit 1; }
    case "$RELEASE" in
      */.worktree/*)
        printf 'refusing to install a service from a removable worktree: %s\n' "$RELEASE" >&2
        printf 'install a stable release and invoke its script by absolute path\n' >&2
        exit 1
        ;;
    esac
else
    printf 'usage: --render-only or --install\n' >&2
    exit 1
fi
UNIT_DIR=${FREEROUTER_UNIT_DIR:-${TTFT_MONITOR_UNIT_DIR:-"$HOME/.config/systemd/user"}}
UNIT=ttft-egress-monitor.service
TEMPLATE=ttft_monitor/systemd/$UNIT.in
TARGET=$UNIT_DIR/$UNIT
XAUTHORITY=${TTFT_MONITOR_XAUTHORITY:-"$TEXT_RUNTIME/xvfb/Xauthority"}
NODES=${TTFT_MONITOR_NODES_FILE:-"$RUNTIME/nodes.json"}
LAB=${TTFT_MONITOR_LAB:-"$RUNTIME"}
SOURCE=${TTFT_MONITOR_SOURCE:-"$CONFIG/clash-verge.yaml"}
if [ -f "$CONFIG/deployment.json" ]; then
    DEPLOYMENT_CONFIG=${FREEROUTER_DEPLOYMENT_CONFIG:-"$CONFIG/deployment.json"}
else
    DEPLOYMENT_CONFIG=${FREEROUTER_DEPLOYMENT_CONFIG:-config/deployment.example.json}
fi
REAL_UNIT_DIR=$(python3 -c 'from pathlib import Path; print((Path.home()/".config/systemd/user").resolve())')
RESOLVED_UNIT_DIR=$(python3 -c 'from pathlib import Path; import sys; print(Path(sys.argv[1]).resolve())' "$UNIT_DIR")
if [ "$RENDER_ONLY" -eq 1 ]; then
    case "$RESOLVED_UNIT_DIR" in
      "$REAL_UNIT_DIR"|"$REAL_UNIT_DIR"/*)
        printf 'render-only refuses to write the real user unit directory\n' >&2
        exit 1
        ;;
    esac
fi

read -r DASHBOARD_PORT API_PORT PROXY_PORTS CHROME_PORTS <<EOF
$(FREEROUTER_DEPLOYMENT_CONFIG="$DEPLOYMENT_CONFIG" "$PYTHON_BIN" - <<'PY'
from nim_openai.deploy_ports import monitor_ports
ports = monitor_ports()
print(ports["dashboard"], ports["api"], ",".join(map(str, ports["proxy"])),
      ",".join(map(str, ports["cdp"])))
PY
)
EOF

mkdir -p "$UNIT_DIR" "$LOGS"
"$PYTHON_BIN" - "$TEMPLATE" "$TARGET" "$CURRENT" "$RENDER_PYTHON" \
    "$RUNTIME" "$XAUTHORITY" "$NODES" "$LAB" "$SOURCE" "$DEPLOYMENT_CONFIG" \
    "$DASHBOARD_PORT" "$API_PORT" "$PROXY_PORTS" "$CHROME_PORTS" "$LOGS" <<'PY'
from pathlib import Path
import sys

(template, target, release, python, runtime, xauthority, nodes, lab, source,
 deployment_config, dashboard, api, proxies, chromes, logs) = sys.argv[1:]
replacements = {
    "__ROOT__": str(Path(release).parent.parent),
    "__RELEASE__": release,
    "__PYTHON__": python,
    "__RUNTIME__": runtime,
    "__XAUTHORITY__": xauthority,
    "__NODES__": nodes,
    "__LAB__": lab,
    "__SOURCE__": source,
    "__DEPLOYMENT_CONFIG__": deployment_config,
    "__DASHBOARD_PORT__": dashboard,
    "__API_PORT__": api,
    "__PROXY_PORTS__": proxies,
    "__CHROME_PORTS__": chromes,
    "__LOGS__": logs,
}
content = Path(template).read_text(encoding="utf-8")
for placeholder, value in replacements.items():
    content = content.replace(placeholder, value)
if any(placeholder in content for placeholder in replacements):
    raise RuntimeError("unresolved monitor unit placeholder")
Path(target).write_text(content, encoding="utf-8")
Path(target).chmod(0o644)
PY

if [ "$RENDER_ONLY" -eq 1 ]; then
    printf 'rendered %s\n' "$TARGET"
    exit 0
fi

systemctl --user daemon-reload
systemctl --user enable "$UNIT"
printf 'installed and enabled %s; it remains stopped until explicitly started\n' "$UNIT"
