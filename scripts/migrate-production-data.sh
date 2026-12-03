#!/usr/bin/env bash
# Copy persistent FreeRouter data into the unified production layout without
# touching live services. Dry-run by default; --apply performs the copy.
# Never deletes or mutates the legacy directories.
set -euo pipefail

MODE=dry-run
ROOT=/home/pc/services/freerouter
LEGACY_TEXT="$HOME/.local/share/nim-openai"
LEGACY_IMAGES=/home/pc/services/nim-images/runtime
LEGACY_MONITOR="$HOME/.local/share/nim-openai-lab/ttft-lab/continuous"

if [ "${1:-}" = "--apply" ]; then MODE=apply; fi
if [ "$MODE" = dry-run ]; then
  cat <<EOF
DRY-RUN production data migration (no changes):
  $LEGACY_TEXT      -> $ROOT/runtime/text (+ selected state -> state/text)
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

install -d -m 0700 "$ROOT" "$ROOT/runtime" "$ROOT/state" "$ROOT/state/text" "$ROOT/logs" "$ROOT/backups"
# Browser profiles, instance env files and Xauthority stay byte-identical.
rsync -a --protect-args "$LEGACY_TEXT"/ "$ROOT/runtime/text/"
# Lifecycle goal state is configuration-adjacent and is mirrored for the new
# lifecycle.json data_root. The original runtime copy remains for rollback.
rsync -a --protect-args "$LEGACY_TEXT/lifecycle/" "$ROOT/state/text/lifecycle/"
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
