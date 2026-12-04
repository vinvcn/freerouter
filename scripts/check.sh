#!/usr/bin/env bash
# Lint and test the wrapper. Run before committing.
set -euo pipefail
cd "$(dirname "$0")/.."

# Local, offline secret-artifact gate. This never prints credential values.
python3 scripts/check_secret_artifacts.py --git-root "$PWD"

if command -v ruff >/dev/null 2>&1; then
  ruff check .
else
  uv tool run ruff check .
fi
python3 -m pytest -q

# systemd user units: validate rendered syntax and check for drift.
if command -v systemd-analyze >/dev/null 2>&1; then
  UNIT_CHECK_DIR=$(mktemp -d)
  trap 'rm -rf -- "$UNIT_CHECK_DIR"' EXIT
  # Placeholders have distinct semantics: __RELEASE__/__ROOT__ are directories,
  # __PYTHON__ is an executable, __CHROME_INSTANCE__ is a unit instance name.
  # Substitute accordingly, then verify all units together so cross-unit
  # Requires/PartOf references resolve. Every path exists on this host.
  for unit_file in systemd/*.service ttft_monitor/systemd/*.service.in; do
    name=$(basename "$unit_file" .in)
    sed -e "s|__RELEASE__|$PWD|g" \
      -e "s|__ROOT__|$PWD|g" \
      -e "s|__PYTHON__|$(command -v python3)|g" \
      -e 's|__RUNTIME__|/tmp|g' \
      -e 's|__CONFIG__|/tmp|g' \
      -e 's|__LOGS__|/tmp|g' \
      -e 's|__INSTANCE_DIR__|/tmp|g' \
      -e 's|__CHROME_INSTANCE__|unit-check|g' \
      -e 's|__XAUTHORITY__|/tmp/xauthority-check|g' \
      -e 's|__NODES__|/tmp/nodes-check.json|g' \
      -e 's|%i|unit-check|g' "$unit_file" >"$UNIT_CHECK_DIR/$name"
  done
  systemd-analyze --user verify "$UNIT_CHECK_DIR"/*.service
fi
# Python files are already covered by ruff and pytest; bash -n only shell scripts.
bash -n scripts/nim-stack.sh scripts/nim-systemd.sh scripts/xvfb-prestart.sh \
  scripts/image-systemd.sh scripts/image-operations.sh scripts/ttft-monitor-systemd.sh \
  scripts/install-guardrail-hooks.sh scripts/guardrail-hooks/pre-commit \
  scripts/migrate-production-data.sh

# OpenCode guard tests are offline and use mock hooks, never the live server.
if command -v node >/dev/null 2>&1 && [[ -d plugins/freerouter-production-guard ]]; then
  node --test plugins/freerouter-production-guard/test/*.test.js
fi
