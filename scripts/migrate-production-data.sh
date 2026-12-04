#!/usr/bin/env bash
# Copy persistent FreeRouter data into the unified production layout without
# touching live services. Dry-run by default; --apply performs the copy.
# Never deletes or mutates the legacy directories.
set -euo pipefail

MODE=dry-run
ROOT=${FREEROUTER_ROOT:-/home/pc/services/freerouter}
LEGACY_TEXT=${FREEROUTER_LEGACY_TEXT:-"$HOME/.local/share/nim-openai"}
LEGACY_IMAGES=${FREEROUTER_LEGACY_IMAGES:-/home/pc/services/nim-images/runtime}
LEGACY_MONITOR=${FREEROUTER_LEGACY_MONITOR:-"$HOME/.local/share/nim-openai-lab/ttft-lab/continuous"}

case "${1:-}" in
  "") ;;
  --apply) MODE=apply ;;
  --dry-run) ;;
  *) echo "usage: $0 [--dry-run|--apply]" >&2; exit 2 ;;
esac
if [ "$MODE" = apply ]; then
  # Same fail-closed interlock as build/render/deploy/rollback/lock. The CLI
  # flag is not human authorization: real migration belongs to the operator.
  LIVE_MIGRATION=0
  if [ "${2:-}" = "--live-systemd" ] && [ "$#" -eq 2 ]; then
    LIVE_MIGRATION=1
  elif [ "$#" -ne 1 ]; then
    echo "usage: $0 --apply [--live-systemd]" >&2
    exit 2
  fi
  PYTHONPATH="$(cd "$(dirname "$0")/.." && pwd)${PYTHONPATH:+:$PYTHONPATH}" \
    python3 - "$ROOT" "$LIVE_MIGRATION" <<'PY'
from pathlib import Path
import sys
from freerouter_release.config import require_production_opt_in
require_production_opt_in(Path(sys.argv[1]), sys.argv[2] == "1", "data migration")
PY
fi
if [ "$MODE" = dry-run ]; then
  cat <<EOF
DRY-RUN production data migration (no changes):
  $LEGACY_TEXT      -> $ROOT/runtime/text (+ selected state/config copies)
  $LEGACY_IMAGES    -> $ROOT/runtime/images
  $LEGACY_MONITOR   -> $ROOT/runtime/monitor
Rules: target must not already exist; rsync archive mode; permissions kept;
legacy sources are read-only inputs and are never deleted. Re-run with --apply
only inside the approved maintenance window after the final delta sync.
EOF
  exit 0
fi

command -v rsync >/dev/null || { echo "rsync is required" >&2; exit 1; }
for source in "$LEGACY_TEXT" "$LEGACY_IMAGES" "$LEGACY_MONITOR"; do
  [ -d "$source" ] || { echo "missing legacy source: $source" >&2; exit 1; }
done
for target in "$ROOT/runtime/text" "$ROOT/runtime/images" "$ROOT/runtime/monitor"; do
  [ ! -e "$target" ] || { echo "refusing to overwrite existing $target" >&2; exit 1; }
done

install -d -m 0700 "$ROOT" "$ROOT/runtime" "$ROOT/state" "$ROOT/state/text" \
  "$ROOT/logs" "$ROOT/backups" "$ROOT/config"
# Browser profiles, instance env files and Xauthority stay byte-identical.
rsync -a --protect-args "$LEGACY_TEXT"/ "$ROOT/runtime/text/"
# Lifecycle goal state and dashboard-managed provider configuration belong to
# the same paths as their new units. No fallback to legacy defaults after the
# migration; originals and a timestamped config backup remain for rollback.
rsync -a --protect-args "$LEGACY_TEXT/lifecycle/" "$ROOT/state/text/lifecycle/"
if [ -f "$ROOT/router.env" ]; then
  [ ! -e "$ROOT/config/router.env" ] || {
    echo "refusing to overwrite existing $ROOT/config/router.env" >&2
    exit 1
  }
  install -m 0600 "$ROOT/router.env" "$ROOT/config/router.env"
fi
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
