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

# systemd user units: validate syntax (catches ordering cycles, bad Type=
# values) and assert the installed copies match the repo so runtime config
# cannot silently drift from the checked-in source of truth.
if command -v systemd-analyze >/dev/null 2>&1; then
  systemd-analyze --user verify systemd/nim-ph-chrome.service \
    systemd/nim-openai.service
  for unit in nim-ph-chrome.service nim-openai.service; do
    installed="$HOME/.config/systemd/user/$unit"
    if [ -f "$installed" ] && ! cmp -s "systemd/$unit" "$installed"; then
      echo "unit drift: $unit (repo vs installed). Run scripts/nim-systemd.sh to re-sync." >&2
      exit 1
    fi
  done
fi
bash -n scripts/nim-stack.sh scripts/nim-systemd.sh
