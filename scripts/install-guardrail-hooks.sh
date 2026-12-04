#!/usr/bin/env bash
# Explicit, local-only installation. The default performs no writes.
set -euo pipefail

MODE=dry-run
if [[ $# -gt 1 ]]; then
  printf 'usage: %s [--dry-run|--install]\n' "$0" >&2
  exit 2
fi
if [[ $# -eq 1 ]]; then
  case $1 in
    --dry-run) MODE=dry-run ;;
    --install) MODE=install ;;
    *) printf 'usage: %s [--dry-run|--install]\n' "$0" >&2; exit 2 ;;
  esac
fi

ROOT=$(cd "$(dirname "$0")/.." && pwd)
SOURCE="$ROOT/scripts/guardrail-hooks/pre-commit"
HOOKS_DIR=$(git -C "$ROOT" rev-parse --path-format=absolute --git-path hooks) || {
  printf 'not a git repository: %s\n' "$ROOT" >&2
  exit 2
}
TARGET="$HOOKS_DIR/pre-commit"
[[ -f "$SOURCE" ]] || { printf 'missing hook source: %s\n' "$SOURCE" >&2; exit 2; }
# The only destination is exactly git's own hooks/pre-commit. Never follow a
# user-provided output path and never overwrite an existing hook or symlink.
if [[ $TARGET != "$HOOKS_DIR"/pre-commit || $HOOKS_DIR == / || -z $HOOKS_DIR ]]; then
  printf 'refusing unexpected hook destination\n' >&2
  exit 2
fi
if [[ -e $TARGET || -L $TARGET ]]; then
  printf 'refusing to overwrite existing hook: %s\n' "$TARGET" >&2
  exit 1
fi
printf 'mode: %s\nsource: %s\ntarget: %s\n' "$MODE" "$SOURCE" "$TARGET"
printf 'scope: local secret-artifact scan plus scripts/check.sh; not production management\n'
if [[ $MODE == dry-run ]]; then
  printf 'dry-run only; rerun explicitly with --install to write this one hook\n'
  exit 0
fi
if [[ -L $HOOKS_DIR || ! -d $HOOKS_DIR ]]; then
  printf 'refusing missing or symlink hooks directory: %s\n' "$HOOKS_DIR" >&2
  exit 1
fi
# Check again immediately before creating to reduce accidental replacement.
if [[ -e $TARGET || -L $TARGET ]]; then
  printf 'refusing to overwrite existing hook: %s\n' "$TARGET" >&2
  exit 1
fi
( set -o noclobber; cat "$SOURCE" >"$TARGET" )
chmod 0755 "$TARGET"
printf 'installed local pre-commit hook: %s\n' "$TARGET"
