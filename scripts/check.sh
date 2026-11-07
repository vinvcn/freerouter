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
