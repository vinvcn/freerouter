#!/usr/bin/env bash
# Run the synthetic dashboard realtime-split acceptance fixture.
#
# Starts a fake router on 127.0.0.1:18011 and three fake wrappers on
# 18101-18103, then the dashboard on 127.0.0.1:18010 with temporary instance
# env files. It never touches production ports or services.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../../.." && pwd)"
EVIDENCE_DIR="$ROOT/reports/acceptance/dashboard-inflight-split"
BASE="${NIM_ACCEPT_BASE:-/tmp/dashboard-inflight-accept}"

mkdir -p "$BASE/instances/kimi-k3.1-pro-ph01" \
         "$BASE/instances/kimi-k3.1-pro-hk01" \
         "$BASE/instances/kimi-k3.1-pro-jp01" \
         "$BASE/smoke-runs"
for spec in "ph01:18101:PH-01" "hk01:18102:HK-01" "jp01:18103:JP-01"; do
  IFS=: read -r node port label <<< "$spec"
  cat > "$BASE/instances/kimi-k3.1-pro-$node/env" <<EOF
NIM_INSTANCE=kimi-k3.1-pro-$node
NIM_PORT=$port
NIM_PH_PROXY=http://127.0.0.1:17897
NIM_NODE_LABEL=$label
NIM_TAB_LABEL=Kimi $node
NIM_FREEZE_IDLE=1
EOF
done

python3 "$EVIDENCE_DIR/fixture_dashboard_split.py" &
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

echo "SYNTHETIC split dashboard: http://127.0.0.1:18010/"
echo "Fixture router: 18011 · wrappers: 18101-18103 (kill this script to stop)"
wait "$DASHBOARD_PID"
