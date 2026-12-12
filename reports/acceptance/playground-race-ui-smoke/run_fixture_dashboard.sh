#!/usr/bin/env bash
# Run the synthetic race/smoke dashboard acceptance fixture.
#
# Starts the minimal fake router on 127.0.0.1:18011 and the dashboard on
# 127.0.0.1:18010 with temporary wrapper instance env files. It never touches
# production ports or services. Open http://127.0.0.1:18010/ to exercise the
# controls.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../../.." && pwd)"
EVIDENCE_DIR="$ROOT/reports/acceptance/playground-race-ui-smoke"
BASE="${NIM_ACCEPT_BASE:-/tmp/race-ui-accept}"

mkdir -p \
  "$BASE/instances/kimi-k3.1-pro-ph01" \
  "$BASE/instances/glm-5-3-flash-ph01" \
  "$BASE/smoke-runs"

cat > "$BASE/instances/kimi-k3.1-pro-ph01/env" <<'EOF'
NIM_INSTANCE=kimi-k3.1-pro-ph01
NIM_PORT=19000
NIM_PH_PROXY=http://127.0.0.1:17897
NIM_NODE_LABEL=PH-01
NIM_TAB_LABEL=Kimi PH-01
NIM_FREEZE_IDLE=1
EOF
cat > "$BASE/instances/glm-5-3-flash-ph01/env" <<'EOF'
NIM_INSTANCE=glm-5-3-flash-ph01
NIM_PORT=19001
NIM_PH_PROXY=http://127.0.0.1:17897
NIM_NODE_LABEL=PH-02
NIM_TAB_LABEL=GLM PH-02
NIM_FREEZE_IDLE=1
EOF

python3 "$EVIDENCE_DIR/fixture_router.py" &
FIXTURE_PID=$!
cleanup() {
  kill "$FIXTURE_PID" "${DASHBOARD_PID:-}" 2>/dev/null || true
}
trap cleanup EXIT INT TERM
sleep 0.5

env \
  NIM_DASHBOARD_PORT=18010 \
  NIM_ROUTER_PORT=18011 \
  NIM_INSTANCES_DIR="$BASE/instances" \
  NIM_SMOKE_RUNS_DIR="$BASE/smoke-runs" \
  NIM_LIFECYCLE_URL=http://127.0.0.1:1 \
  NIM_IMAGE_URL=http://127.0.0.1:1 \
  NIM_NEBULA_POLL_INTERVAL_S=3600 \
  python3 "$ROOT/scripts/nim_dashboard.py" &
DASHBOARD_PID=$!

echo "SYNTHETIC fixture dashboard: http://127.0.0.1:18010/"
echo "Fixture router: http://127.0.0.1:18011/ (kill this script to stop both)"
wait "$DASHBOARD_PID"
