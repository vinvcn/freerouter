#!/usr/bin/env bash
# Render isolated Images systemd units; never installs or starts a unit.
set -euo pipefail
cd "$(dirname "$0")/.."

ROOT=$PWD
UNIT_DIR=${NIM_IMAGE_UNIT_DIR:-"$ROOT/.tmp/systemd/user"}
PORT_BASE=${NIM_IMAGE_PORT_BASE:-21240}
RUNTIME=${NIM_IMAGE_RUNTIME_DIR:-"$ROOT/.tmp"}
PYTHON=${NIM_IMAGE_SYSTEMD_PYTHON:-${NIM_IMAGE_PYTHON:-$(python3 -c 'import sys; print(sys.executable)')}}

if [ "${1:-}" != "--render-only" ] || [ "$#" -ne 1 ]; then
    printf 'only --render-only is supported; installation requires a separate review\n' >&2
    exit 1
fi

args=(
    --root "$ROOT"
    --runtime "$RUNTIME"
    --unit-dir "$UNIT_DIR"
    --python "$PYTHON"
    --port-base "$PORT_BASE"
    --display "${NIM_IMAGE_DISPLAY:-:13}"
)
if [ -n "${NIM_IMAGE_EGRESS_SOURCE:-}" ]; then
    args+=(--egress-source "$NIM_IMAGE_EGRESS_SOURCE")
fi
exec "$PYTHON" scripts/image_systemd.py render-only "${args[@]}"
