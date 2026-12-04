#!/usr/bin/env bash
# Copy persistent FreeRouter data into an explicitly selected layout without
# touching live services. Dry-run by default; --apply performs the copy.
# Never deletes or mutates the legacy directories. No production path is a
# default: tests and operators must deliberately supply every root.
set -euo pipefail

usage() {
  cat >&2 <<'EOF'
Required environment (all four paths must be explicit and absolute):
  FREEROUTER_ROOT=/home/pc/services/freerouter
  FREEROUTER_LEGACY_TEXT="$HOME/.local/share/nim-openai"
  FREEROUTER_LEGACY_IMAGES=/home/pc/services/nim-images/runtime
  FREEROUTER_LEGACY_MONITOR="$HOME/.local/share/nim-openai-lab/ttft-lab/continuous"
  FREEROUTER_RELEASE=/home/pc/services/freerouter/current/text
  # Optional test override; production uses the selected Release's own venv.
  FREEROUTER_CONFIG_PYTHON=/home/pc/services/freerouter/current/text/.venv/bin/python
Usage: scripts/migrate-production-data.sh [--dry-run|--apply [--live-systemd]]
--live-systemd is only the production filesystem interlock, not authorization.
EOF
}

for variable in FREEROUTER_ROOT FREEROUTER_LEGACY_TEXT \
  FREEROUTER_LEGACY_IMAGES FREEROUTER_LEGACY_MONITOR FREEROUTER_RELEASE; do
  if [ -z "${!variable:-}" ]; then
    echo "missing required $variable; no built-in filesystem target exists" >&2
    usage
    exit 2
  fi
done
ROOT=$FREEROUTER_ROOT
LEGACY_TEXT=$FREEROUTER_LEGACY_TEXT
LEGACY_IMAGES=$FREEROUTER_LEGACY_IMAGES
LEGACY_MONITOR=$FREEROUTER_LEGACY_MONITOR
RELEASE=$FREEROUTER_RELEASE
for path in "$ROOT" "$LEGACY_TEXT" "$LEGACY_IMAGES" "$LEGACY_MONITOR" "$RELEASE"; do
  case "$path" in
    /*) ;;
    *) echo "path must be absolute: $path" >&2; exit 2 ;;
  esac
done

MODE=dry-run
case "${1:-}" in
  ""|--dry-run)
    [ "$#" -le 1 ] || { usage; exit 2; }
    ;;
  --apply)
    MODE=apply
    # Same fail-closed interlock as build/render/deploy/rollback/lock. The CLI
    # flag is not human authorization: real migration belongs to the operator.
    LIVE_MIGRATION=0
    if [ "${2:-}" = "--live-systemd" ] && [ "$#" -eq 2 ]; then
      LIVE_MIGRATION=1
    elif [ "$#" -ne 1 ]; then
      usage
      exit 2
    fi
    PYTHONPATH="$(cd "$(dirname "$0")/.." && pwd)${PYTHONPATH:+:$PYTHONPATH}" \
      python3 - "$ROOT" "$LIVE_MIGRATION" <<'PY'
from pathlib import Path
import sys
from freerouter_release.config import require_production_opt_in
require_production_opt_in(Path(sys.argv[1]), sys.argv[2] == "1", "data migration")
PY
    ;;
  *) usage; exit 2 ;;
esac

if [ "$MODE" = dry-run ]; then
  cat <<EOF
DRY-RUN production data migration (no changes):
  $LEGACY_TEXT      -> $ROOT/runtime/text (+ selected state/config copies)
  $LEGACY_IMAGES    -> $ROOT/runtime/images
  $LEGACY_MONITOR   -> $ROOT/runtime/monitor
  $RELEASE          -> $ROOT/config/{deployment,lifecycle}.json (validated)
Rules: target must not already exist; rsync archive mode; permissions kept;
legacy sources are read-only inputs and are never deleted. Re-run with --apply
only inside the approved maintenance window after the final delta sync.
EOF
  exit 0
fi

command -v rsync >/dev/null || { echo "rsync is required" >&2; exit 1; }
for source in "$LEGACY_TEXT" "$LEGACY_IMAGES" "$LEGACY_MONITOR" "$RELEASE"; do
  [ -d "$source" ] || { echo "missing legacy/release source: $source" >&2; exit 1; }
done
for target in "$ROOT/runtime/text" "$ROOT/runtime/images" "$ROOT/runtime/monitor" \
  "$ROOT/config/deployment.json" "$ROOT/config/lifecycle.json"; do
  [ ! -e "$target" ] || { echo "refusing to overwrite existing $target" >&2; exit 1; }
done

install -d -m 0700 "$ROOT" "$ROOT/runtime" "$ROOT/state" "$ROOT/state/text" \
  "$ROOT/logs" "$ROOT/backups" "$ROOT/config"
CONFIG_PYTHON=${FREEROUTER_CONFIG_PYTHON:-"$RELEASE/.venv/bin/python"}
PYTHONPATH="$(cd "$(dirname "$0")/.." && pwd)${PYTHONPATH:+:$PYTHONPATH}" \
  "$CONFIG_PYTHON" "$(dirname "$0")/migrate_production_config.py" \
  --root "$ROOT" --legacy-text "$LEGACY_TEXT" --release "$RELEASE" \
  --destination "$ROOT/config"
# Browser profiles, instance env files and Xauthority stay byte-identical.
rsync -a --protect-args "$LEGACY_TEXT"/ "$ROOT/runtime/text/"
# Lifecycle goal state and dashboard-managed provider configuration belong to
# the same paths as their new units. No fallback to legacy defaults after the
# migration; originals and a timestamped config backup remain for rollback.
rsync -a --protect-args "$LEGACY_TEXT/lifecycle/" "$ROOT/state/text/lifecycle/"
for source in "$LEGACY_TEXT/router.env" \
  "$LEGACY_TEXT/nim-provider-settings.json" \
  "$LEGACY_TEXT/opencode-go-settings.json" \
  "$LEGACY_IMAGES/image-api-key"; do
  if [ -f "$source" ]; then
    settings=$(basename "$source")
    [ ! -e "$ROOT/config/$settings" ] || {
      echo "refusing to overwrite existing $ROOT/config/$settings" >&2
      exit 1
    }
    install -m 0600 "$source" "$ROOT/config/$settings"
    backup="$ROOT/backups/config-before-migration-$(date -u +%Y%m%dT%H%M%SZ)"
    install -d -m 0700 "$backup"
    install -m 0600 "$source" "$backup/$settings"
  fi
done
rsync -a --protect-args "$LEGACY_IMAGES"/ "$ROOT/runtime/images/"
rsync -a --protect-args "$LEGACY_MONITOR"/ "$ROOT/runtime/monitor/"

# Verify without printing secret contents: file counts and byte totals only.
python3 - "$ROOT" <<'PY'
from pathlib import Path
import sys
root = Path(sys.argv[1])
for name in ("text", "images", "monitor"):
    files = [p for p in (root / "runtime" / name).rglob("*") if p.is_file()]
    print(f"{name}: {len(files)} files, {sum(p.stat().st_size for p in files)} bytes")
for secret in (root / "runtime/images/image-api-key",):
    if secret.exists():
        secret.chmod(0o600)
        print(f"verified private key mode: {oct(secret.stat().st_mode & 0o777)} {secret.name}")
PY
printf '%s\n' 'Copied. Legacy directories preserved. Complete the final delta sync in the maintenance window before switching services.'
