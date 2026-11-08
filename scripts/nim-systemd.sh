#!/usr/bin/env bash
# Install the two systemd user units that start the stack on graphical login.
# Chrome needs a graphical session, so this is login-time, not headless boot.
set -euo pipefail
cd "$(dirname "$0")/.."

UNIT_DIR="$HOME/.config/systemd/user"
mkdir -p "$UNIT_DIR" "$HOME/.local/share/nim-openai"

systemctl --user is-system-running >/dev/null 2>&1 || {
  echo "systemd user manager is not available; run inside a login session" >&2
  exit 1
}
if ! systemctl --user cat graphical-session.target >/dev/null 2>&1; then
  echo "graphical-session.target not available" >&2
  exit 1
fi

install -m 0644 systemd/nim-ph-chrome.service \
  "$UNIT_DIR/nim-ph-chrome.service"
install -m 0644 systemd/nim-openai.service \
  "$UNIT_DIR/nim-openai.service"
systemctl --user daemon-reload
systemctl --user enable nim-ph-chrome.service nim-openai.service
systemctl --user restart nim-ph-chrome.service
systemctl --user restart nim-openai.service
echo "enabled and started. Verify with: scripts/nim-stack.sh status"
