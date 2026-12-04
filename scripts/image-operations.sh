#!/usr/bin/env bash
# Render-only Images monitor/retention timers; never installs or starts units.
set -euo pipefail
cd "$(dirname "$0")/.."

if [ "${1:-}" != "--render-only" ] || [ "$#" -ne 1 ]; then
    printf 'only --render-only is supported; installation requires separate authorization\n' >&2
    exit 1
fi

ROOT=${FREEROUTER_ROOT:-$PWD}
RELEASE=${FREEROUTER_RELEASE:-${NIM_IMAGE_RELEASE_DIR:-"$ROOT/current/images"}}
COMPONENT=${FREEROUTER_COMPONENT:-images}
[ "$COMPONENT" = images ] || { printf 'images renderer requires FREEROUTER_COMPONENT=images\n' >&2; exit 1; }
RUNTIME=${FREEROUTER_RUNTIME_DIR:-${NIM_IMAGE_RUNTIME_DIR:-"$ROOT/runtime/images"}}
if [ -z "${FREEROUTER_ROOT:-}" ] && [ -n "${NIM_IMAGE_RUNTIME_DIR:-}" ]; then
    DEFAULT_CONFIG_DIR=$RUNTIME
    DEFAULT_LOGS_DIR=$RUNTIME
else
    DEFAULT_CONFIG_DIR=$ROOT/config
    DEFAULT_LOGS_DIR=$ROOT/logs
fi
CONFIG=${FREEROUTER_CONFIG_DIR:-"$DEFAULT_CONFIG_DIR"}
LOGS=${FREEROUTER_LOGS_DIR:-"$DEFAULT_LOGS_DIR"}
UNIT_DIR=${FREEROUTER_UNIT_DIR:-${NIM_IMAGE_UNIT_DIR:-${TTFT_MONITOR_UNIT_DIR:-"$ROOT/.tmp/systemd/operations"}}}
PYTHON=${FREEROUTER_PYTHON:-${NIM_IMAGE_OPERATIONS_PYTHON:-${NIM_IMAGE_PYTHON:-$(python3 -c 'import sys; print(sys.executable)')}}}
PORT_BASE=${FREEROUTER_IMAGE_PORT_BASE:-${NIM_IMAGE_PORT_BASE:-}}
args=(
    --root "$RELEASE" --runtime "$RUNTIME" --config "$CONFIG" --logs "$LOGS"
    --unit-dir "$UNIT_DIR" --python "$PYTHON"
)
if [ -n "$PORT_BASE" ]; then
    args+=(--port-base "$PORT_BASE")
fi
if [ "${NIM_IMAGE_RETENTION_EXECUTE:-0}" = "1" ]; then
    args+=(--retention-execute)
fi
exec "$PYTHON" scripts/image_operations.py "${args[@]}"
