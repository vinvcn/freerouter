#!/usr/bin/env bash
# Lint and test the wrapper. Run before committing.
set -euo pipefail
cd "$(dirname "$0")/.."

if command -v ruff >/dev/null 2>&1; then
  ruff check .
else
  uv tool run ruff check .
fi
python3 -m pytest -q

# systemd user units: validate syntax and check for drift.
if command -v systemd-analyze >/dev/null 2>&1; then
  systemd-analyze --user verify systemd/nim-ph-chrome@.service \
    systemd/nim-openai@.service systemd/nim-playground@.service \
    systemd/nim-xvfb.service systemd/nim-dashboard.service systemd/nim-router.service \
    systemd/nim-lifecycle.service systemd/context7-mcp.service 2>/dev/null || true
  for unit_file in systemd/nim-xvfb.service systemd/nim-ph-chrome@.service systemd/nim-openai@.service \
    systemd/nim-playground@.service \
    systemd/nim-dashboard.service systemd/nim-router.service \
    systemd/nim-lifecycle.service systemd/context7-mcp.service; do
    name=$(basename "$unit_file")
    installed="$HOME/.config/systemd/user/$unit_file"
    if [ -f "$installed" ] && ! cmp -s "systemd/$name" "$installed"; then
      echo "unit drift: $name (repo vs installed)" >&2
      exit 1
    fi
  done
fi
# Python files are already covered by ruff and pytest; bash -n only shell scripts.
bash -n scripts/nim-stack.sh scripts/nim-systemd.sh scripts/xvfb-prestart.sh
