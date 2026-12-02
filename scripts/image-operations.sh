#!/usr/bin/env bash
# Render-only Images monitor/retention timers; never installs or starts units.
set -euo pipefail
cd "$(dirname "$0")/.."

if [ "${1:-}" != "--render-only" ] || [ "$#" -ne 1 ]; then
    printf 'only --render-only is supported; installation requires separate authorization\n' >&2
    exit 1
fi

ROOT=$PWD
RUNTIME=${NIM_IMAGE_RUNTIME_DIR:-"$ROOT/.tmp"}
UNIT_DIR=${NIM_IMAGE_UNIT_DIR:-"$ROOT/.tmp/systemd/operations"}
PYTHON=${NIM_IMAGE_OPERATIONS_PYTHON:-${NIM_IMAGE_PYTHON:-$(python3 -c 'import sys; print(sys.executable)')}}
args=(
    --root "$ROOT" --runtime "$RUNTIME" --unit-dir "$UNIT_DIR" --python "$PYTHON"
)
if [ "${NIM_IMAGE_RETENTION_EXECUTE:-0}" = "1" ]; then
    args+=(--retention-execute)
fi
exec "$PYTHON" scripts/image_operations.py "${args[@]}"
