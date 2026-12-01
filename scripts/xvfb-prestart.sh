#!/usr/bin/env bash
# Prepare a private Xvfb display before the Chrome fleet starts.
set -euo pipefail

display="${NIM_DISPLAY:-:99}"
number="${display#:}"
dir="${NIM_XVFB_DIR:-$HOME/.local/share/nim-openai/xvfb}"

x11_dir="${NIM_TEST_X11_DIR:-/tmp/.X11-unix}"
lock_dir="${NIM_TEST_X11_DIR:-/tmp}"
socket="$x11_dir/X$number"
lock="$lock_dir/.X$number-lock"
if [ -e "$socket" ] || [ -e "$lock" ]; then
  if ! socket_error="$(python3 - "$socket" <<'PY'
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
)"; then
    echo "cannot inspect $socket" >&2
    exit 1
  fi
  if [ "$socket_error" = 0 ]; then
    echo "$display is already in use" >&2
    exit 1
  fi
  # Only a refused connection plus a dead lock owner proves stale Xvfb files.
  if [ "$socket_error" != 111 ] || [ ! -f "$lock" ] || [ -L "$lock" ]; then
    echo "$display has an unverified socket or lock; refusing cleanup" >&2
    exit 1
  fi
  read -r owner < "$lock"
  case "$owner" in
    ''|*[!0-9]*)
      echo "$display has an invalid lock owner" >&2
      exit 1
      ;;
  esac
  if kill -0 "$owner" 2>/dev/null; then
    echo "$display lock owner $owner is still running" >&2
    exit 1
  fi
  echo "removing stale $display socket and lock for dead pid $owner" >&2
  rm -f -- "$socket" "$lock"
fi

mkdir -p "$dir"
chmod 700 "$dir"
rm -f "$dir/Xauthority"
cookie="$(od -An -N16 -tx1 /dev/urandom | tr -d '[:space:]')"
(umask 077; xauth -f "$dir/Xauthority" add "$display" . "$cookie")
chmod 600 "$dir/Xauthority"
