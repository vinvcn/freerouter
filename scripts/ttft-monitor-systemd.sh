#!/usr/bin/env bash
# Install only the isolated monitor's systemd user unit; never restart NIM/Clash.
set -euo pipefail
cd "$(dirname "$0")/.."

ROOT=$PWD
PYTHON_BIN=${PYTHON_BIN:-$(python3 -c 'import sys; print(sys.executable)')}
if [ "${1:-}" != "--render-only" ]; then
    case "$ROOT" in
      */.worktree/*)
        printf 'refusing to install a service from a removable worktree: %s\n' "$ROOT" >&2
        printf 'install a stable release and invoke its script by absolute path\n' >&2
        exit 1
        ;;
    esac
fi
UNIT_DIR=${TTFT_MONITOR_UNIT_DIR:-"$HOME/.config/systemd/user"}
UNIT=ttft-egress-monitor.service
TEMPLATE=ttft_monitor/systemd/$UNIT.in
TARGET=$UNIT_DIR/$UNIT

mkdir -p "$UNIT_DIR"
python3 - "$TEMPLATE" "$TARGET" "$ROOT" "$PYTHON_BIN" <<'PY'
from pathlib import Path
import sys

template, target, root, python = map(Path, sys.argv[1:])
content = template.read_text().replace("__ROOT__", str(root)).replace(
    "__PYTHON__", str(python),
)
target.write_text(content)
target.chmod(0o644)
PY

if [ "${1:-}" = "--render-only" ]; then
    printf 'rendered %s\n' "$TARGET"
    exit 0
fi

systemctl --user daemon-reload
systemctl --user enable "$UNIT"
printf 'installed and enabled %s; start it after stopping any temporary controller\n' "$UNIT"
