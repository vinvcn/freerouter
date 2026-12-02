#!/usr/bin/env bash
# Prepare a private Xvfb display before the Chrome fleet starts.
set -euo pipefail

display="${NIM_DISPLAY:-:99}"
number="${display#:}"
dir="${NIM_XVFB_DIR:-$HOME/.local/share/nim-openai/xvfb}"

if [ -e "/tmp/.X11-unix/X$number" ] || [ -e "/tmp/.X$number-lock" ]; then
  echo "$display is already in use" >&2
  exit 1
fi

mkdir -p "$dir"
chmod 700 "$dir"
rm -f "$dir/Xauthority"
cookie="$(od -An -N16 -tx1 /dev/urandom | tr -d '[:space:]')"
xauth -f "$dir/Xauthority" add "$display" . "$cookie"
chmod 600 "$dir/Xauthority"
