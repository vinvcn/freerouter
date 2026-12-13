# Dashboard race/smoke acceptance — SYNTHETIC LOCAL FIXTURE

**This evidence is synthetic fixture data, not production observation.** No
production dashboard/router/wrapper endpoint was contacted, restarted or
modified. The fixture uses real-shaped model and node ids, but its lane
accounting is deliberately simplified (see below).

Racing is **manual only** in this branch: the automatic guard process, its
`guard_disable` settings action and the guard-disabled read-only UI/proxy block
are removed. A human enable/disable always works, except while that model's
smoke run is active. Legacy guard fields in an existing settings file are
ignored, never block enable/disable, and disappear on the next save.

## Reproduce

From the repository root of this branch:

```bash
./reports/acceptance/playground-race-ui-smoke/run_fixture_dashboard.sh
```

The script writes temporary wrapper instance env files under
`/tmp/race-ui-accept/`, starts the committed fixture
`reports/acceptance/playground-race-ui-smoke/fixture_router.py` on
`127.0.0.1:18011`, and starts `scripts/nim_dashboard.py` on `127.0.0.1:18010`
with `NIM_SMOKE_RUNS_DIR=/tmp/race-ui-accept/smoke-runs`. Kill the script to
stop both. It never binds production ports.

Then open <http://127.0.0.1:18010/> and:

1. Playground Kimi card: enable racing and set N=3 (scope=canary). Disable it
   again and confirm N stays 3, then re-enable. On the GLM card (which used to
   carry a synthetic guard disable) enable N=4 and disable it again; no guard
   note or refusal appears.
2. Click **Smoke 20** on the Kimi card; confirmation shows the canary header and
   the fixed 20-request profile. Wait for 20/20. With Kimi disabled, confirmation
   shows `单路基线（竞速未启用，保留 N=<N>）`.
3. Download the latest run JSON from the result line. This is
   `smoke-run-sample.json` (plus the synthetic markers added below).
4. For the contamination artifact:
   ```bash
   curl -s -X POST 127.0.0.1:18011/fixture/slow -d '{"slow":true}'
   curl -s -X POST 127.0.0.1:18010/api/smoke -H 'content-type: application/json' \
     -d '{"model":"playground/moonshotai/kimi-k3.1-pro"}'
   sleep 1.5
   curl -s -X POST 127.0.0.1:18011/fixture/contaminate \
     -H 'content-type: application/json' \
     -d '{"model":"playground/moonshotai/kimi-k3.1-pro"}'
   # cancel the active run from the dashboard UI or POST /api/smoke/cancel
   ```
   Download the cancelled run JSON. This is
   `smoke-race-contamination.json`.
5. Add the synthetic markers to both downloaded JSON files:
   ```json
   "synthetic": true,
   "fixture": "reports/acceptance/playground-race-ui-smoke/fixture_router.py",
   "fixture_note": "SYNTHETIC local fixture data, not a production observation. The fixture simplifies router lane-per-node accounting: for N=3 it charges one attempt to each of three distinct nodes per request."
   ```

The fixture source and this script are the authoritative reproduction path.
There are no secrets or production dependencies in either file.

## Fixture topology simplification

The real router places at most one lane on each distinct node and degrades N to
the available node count. The fixture only models the clean N=3 case:

- Model: `playground/moonshotai/kimi-k3.1-pro`
- Nodes: `kimi-k3.1-pro-ph01`, `kimi-k3.1-pro-hk01`, `kimi-k3.1-pro-jp01`
- Each raced request charges 3 attempts total and one attempt to each node,
  then selects one winner. For the 20-request sample this yields 60 attempts,
  20 attempts per node, and a plausible 7/7/6 winner split (35/35/30%).
- Other N values and GLM's single node are approximated; that limitation is
  stated here and in both JSON artifacts.

The smoke job itself is unmodified real code: it sends 20 requests through the
fixture router, parses real SSE/usage, computes TTFT/TPS/GTPS, and writes the
same JSONL/summary files used in production.

## Screenshots (local-only, not committed)

Browser screenshots from this run are intentionally **not tracked in git**.
Local copies are preserved at:

`/home/pc/services/nim-text/state/playground-race-ui-smoke-evidence/`

Files from the latest manual-only re-acceptance:
`manual-01-initial.png` (Kimi enabled N=3, GLM manually controllable N=4, no
guard banner), `manual-02-enabled-n3.png`, `manual-03-disabled-n3.png`
(disabled with N=3 preserved) and `manual-04-race-smoke.png` (raced smoke,
attempts=60, no guard text). Earlier guard-era screenshots were removed
because that UI no longer exists.

The repository ignores regenerated images at
`reports/acceptance/playground-race-ui-smoke/*.png`. Re-running
`run_fixture_dashboard.sh` and taking screenshots will not stage them.

## Observed results (synthetic)

1. **Render / initial** (local `manual-01-initial.png`): Playground cards expose
   the race checkbox and N=2..5; every base card has Smoke 20. No guard banner,
   no read-only state: the GLM card is disabled manually with N=4 and remains
   editable.
2. **Enable + N** (local screenshot 02): server enabled=true lanes=3
   scope=canary; UI “已启用 · 新请求最多 3 路 · scope=canary”.
3. **Synthetic settings error** (local screenshot 03): fixture returns
   HTTP 400 “SYNTHETIC fixture rejects this settings change”; UI shows the
   inline error and the server value remains lanes=3 (no optimistic update).
4. **Clean smoke / attribution** (local screenshot 10):
   20/20 success, usage samples 20, tokens 240, TPS 49.405, GTPS 54.257 with
   20 GTPS samples. Race available=true exclusive=true, per-model requests
   delta=20, winner delta=20, attempts=60, attempts/request=3.0. Nodes:
   hk01/jp01 7 wins each, ph01 6 wins. Start/end settings identical
   (enabled, lanes=3, scope=canary, no guard).
   `smoke-run-sample.json` is this run, with the synthetic markers above.
   Validation performed: 20 rows, every row `status=success`, HTTP 200,
   `saw_done` or `saw_finish` true, usage object present; per-node attempts sum
   to 60 and wins sum to 20.
5. **Reload persistence** (local screenshot 08): full reload restores
   enabled=true, N=3, scope=canary and the latest clean summary + download link.
6. **Shared running state / cancel** (local screenshots 04, 05, 06): tab 1 showed
   0/20 then 3/20; a fresh tab 2 showed the same 6/20 run with all other Smoke
   buttons disabled. Cancel from tab 2 produced `cancelled` with started=15,
   completed=12, cancelled=3; both tabs showed the same summary. Target race
   controls were disabled during the run and POST returned 409
   `smoke_run_active`.
7. **No guard blocker**: the retired `guard_disable` action returns HTTP 400
   `action_removed`; legacy `disabled_by_guard` fields on the settings snapshot
   are ignored by the dashboard and the proxy forwards a manual enable. The GLM
   card, previously guard-disabled, enabled and disabled normally with N=4.
8. **Disable / re-enable** (local `manual-03-disabled-n3.png`): disable kept
   lanes=3; UI “已停用 · 新请求单路（保留 N=3）”; re-enable returned enabled=true
   lanes=3. Direct router API POSTs showed enabled=true → false → true with
   lanes=3 unchanged.
9. **Concurrent-traffic attribution guard**
   (`smoke-race-contamination.json`): a synthetic concurrent race request makes
   per-model requests delta=4 while only 3 smoke requests started, so
   `race.available=false`, `exclusive=false`, reason
   “concurrent Playground traffic during run (per-model requests delta 4 !=
   started 3)”.
10. **NIM single-route baseline** (local screenshot 11): confirmation
    “当前：单路（该 Provider 不支持竞速）”; 20/20 success, mode single_route,
    UI “单路基线”, usage/TPS/GTPS populated.

## Environment artifacts

Wrapper instances under `/tmp/race-ui-accept/instances` have no listening
wrapper ports on purpose, and lifecycle/Images endpoints point at
`127.0.0.1:1`. The red lifecycle “controller unavailable” and Nebula
“unconfirmed” banners in local screenshots are expected fixture artifacts, not
feature findings.

## Files

- `EVIDENCE.md` — this synthetic, reproduction-oriented note.
- `fixture_router.py` — committed synthetic router/SSE fixture.
- `run_fixture_dashboard.sh` — starts fixture + dashboard with temp instances.
- `smoke-run-sample.json` — clean 20-request sample, marked synthetic.
- `smoke-race-contamination.json` — concurrent-traffic sample, marked synthetic.
- Browser screenshots — local-only, not tracked (see the local path above).
