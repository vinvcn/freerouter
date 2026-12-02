#!/usr/bin/env bash
# Prepare only the isolated Images Xvfb display; never share production state.
set -euo pipefail

display="${NIM_DISPLAY:-${NIM_IMAGE_DISPLAY:-:13}}"
number="${display#:}"
case "$display:$number" in
  :*:*)
    case "$number" in
      ''|*[!0-9]*)
        printf 'NIM_IMAGE_DISPLAY must be a numeric display, such as :13\n' >&2
        exit 1
        ;;
    esac
    ;;
  *)
    printf 'NIM_IMAGE_DISPLAY must be a numeric display, such as :13\n' >&2
    exit 1
    ;;
esac
dir="${NIM_IMAGE_XVFB_DIR:?NIM_IMAGE_XVFB_DIR is required}"
if [ -L "$dir" ] || { [ -e "$dir" ] && [ ! -d "$dir" ]; }; then
  printf '%s must be a real directory\n' "$dir" >&2
  exit 1
fi
if [ -e "$dir" ] && [ ! -O "$dir" ]; then
  printf '%s must be owned by the service user\n' "$dir" >&2
  exit 1
fi
if [ -L "$dir/Xauthority" ]; then
  printf '%s/Xauthority must not be a symlink\n' "$dir" >&2
  exit 1
fi
socket="/tmp/.X11-unix/X$number"
lock="/tmp/.X$number-lock"
if [ -e "$socket" ] || [ -e "$lock" ]; then
  socket_error="$(python3 - "$socket" <<'PY'
import socket
import sys

client = socket.socket(socket.AF_UNIX)
client.settimeout(1)
try:
    client.connect(sys.argv[1])
except OSError as exc:
    print(exc.errno)
else:
    print(0)
finally:
    client.close()
PY
)"
  if [ "$socket_error" = 0 ]; then
    printf '%s is already in use\n' "$display" >&2
    exit 1
  fi
  # Only a refused connection plus a dead lock owner proves stale Xvfb files.
  if [ "$socket_error" != 111 ] || [ ! -f "$lock" ] || [ -L "$lock" ]; then
    printf '%s has an unverified socket or lock; refusing cleanup\n' "$display" >&2
    exit 1
  fi
  read -r owner < "$lock"
  case "$owner" in
    ''|*[!0-9]*)
      printf '%s has an invalid lock owner\n' "$display" >&2
      exit 1
      ;;
  esac
  if kill -0 "$owner" 2>/dev/null; then
    printf '%s lock owner %s is still running\n' "$display" "$owner" >&2
    exit 1
  fi
  printf 'removing stale %s socket and lock for dead pid %s\n' "$display" "$owner" >&2
  rm -f -- "$socket" "$lock"
fi

mkdir -p "$dir"
chmod 700 "$dir"
rm -f "$dir/Xauthority"
cookie="$(od -An -N16 -tx1 /dev/urandom | tr -d '[:space:]')"
(umask 077; xauth -f "$dir/Xauthority" add "$display" . "$cookie")
chmod 600 "$dir/Xauthority"
