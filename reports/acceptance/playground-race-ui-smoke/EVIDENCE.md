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
   again and confirm N stays 3, then re-enable. On the GLM card (which starts
   manually disabled at N=4) enable and disable again; no guard note or refusal
   appears.
2. Synthetic settings error: `curl -s -X POST 127.0.0.1:18011/fixture/reject \
   -d '{"reject":true}'`, change GLM's N, observe the inline error and that the
   server value stays N=4, then reset `/fixture/reject` to `false` and reload.
3. Click **Smoke 20** on the Kimi card; confirmation shows the canary header and
   the fixed 20-request profile. Wait for 20/20. With Kimi disabled, confirmation
   shows `单路基线（竞速未启用，保留 N=<N>）`.
4. Download the latest run JSON from the result line. This is
   `smoke-run-sample.json` (plus the synthetic markers added below).
5. For the contamination artifact:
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
6. To see the smoke lock, leave the fixture at `slow=true`, start a Kimi smoke,
   reload the dashboard, and try the race controls: they are disabled and
   `POST /api/playground-race/settings` returns 409 `smoke_run_active`. Reset
   `/fixture/slow` to `false` and cancel the run afterwards.
7. Add the synthetic markers to both downloaded JSON files:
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

Browser screenshots from the manual-only re-acceptance are saved in this
repository directory and ignored by git (`.gitignore` matches
`reports/acceptance/playground-race-ui-smoke/*.png`):

- `manual-01-initial.png` — Kimi enabled N=3, GLM manually disabled N=4,
  controls editable, no guard banner.
- `manual-02-enabled-n3.png` — enabled N=3.
- `manual-03-disabled-n3.png` — disabled with N=3 preserved.
- `manual-04-race-smoke.png` — completed raced smoke (20/20, attempts=60).
- `manual-05-settings-error.png` — fixture HTTP 400 shown inline, server N=4
  retained.
- `manual-06-reload-persistence.png` — full reload keeps Kimi enabled N=3 and
  GLM disabled N=4.
- `manual-07-smoke-lock.png` — target race controls locked during a sync smoke.
- `manual-08-nim-baseline.png` — NIM single-route smoke result.

An older directory, `/home/pc/services/nim-text/state/playground-race-ui-smoke-evidence/`,
still holds guard-era screenshots `01-*.png` through `11-*.png`. Those predate
this branch and are **not** evidence for manual-only behavior; they are left
untouched rather than represented as current.

## Observed results (synthetic)

1. **Render / initial** (`manual-01-initial.png`): Playground cards expose the
   race checkbox and N=2..5; every base card has Smoke 20. No guard banner, no
   read-only state: the GLM card is manually disabled with N=4 and remains
   editable.
2. **Enable + N** (`manual-02-enabled-n3.png`): server enabled=true lanes=3
   scope=canary; UI “已启用 · 新请求最多 3 路 · scope=canary”.
3. **Synthetic settings error** (`manual-05-settings-error.png`): fixture
   returns HTTP 400 “SYNTHETIC fixture rejects this settings change”; the UI
   shows `保存失败：…` inline, the select snaps back to N=4, and the server value
   remains lanes=4 (no optimistic update).
4. **Clean smoke / attribution** (`manual-04-race-smoke.png`):
   `smoke-run-sample.json` is run `20261213T032002862731-1dc38b`:
   20/20 success, usage samples 20, tokens 240, TPS 49.52, GTPS 54.187 with
   20 GTPS samples, TTFT p50 20.8335 ms. Race available=true exclusive=true,
   per-model requests delta=20, winner delta=20, attempts=60,
   attempts/request=3.0. Nodes: hk01/jp01 7 wins each, ph01 6 wins. Start/end
   settings identical (enabled, lanes=3, scope=canary). Validation performed:
   20 rows, every row `status=success`, HTTP 200, `saw_done` or `saw_finish`
   true, usage object present; per-node attempts sum to 60 and wins sum to 20.
5. **Reload persistence** (`manual-06-reload-persistence.png`): full reload
   restores Kimi enabled=true N=3 and GLM disabled N=4 with no stale error.
6. **Smoke target lock** (`manual-07-smoke-lock.png`): during a slow smoke the
   target's race checkbox/select are disabled with “Smoke 运行中，竞速设置已锁定”,
   and `POST /api/playground-race/settings` returns 409 `smoke_run_active`.
7. **No guard blocker**: the retired `guard_disable` action returns HTTP 400
   `action_removed`; legacy `disabled_by_guard` fields on a live settings
   snapshot are ignored by the dashboard, and the proxy forwards a manual
   enable. The GLM card enabled and disabled normally with N=4.
8. **Disable / re-enable** (`manual-03-disabled-n3.png`): disable kept
   lanes=3; UI “已停用 · 新请求单路（保留 N=3）”; re-enable returned enabled=true
   lanes=3. Direct router API POSTs showed enabled=true → false → true with
   lanes=3 unchanged.
9. **Concurrent-traffic attribution** (`smoke-race-contamination.json`):
   current run `20261213T031727141448-373698` is a cancelled synthetic run with
   3 started requests; a concurrent race request makes per-model requests delta
   4, so `race.available=false`, `exclusive=false`, reason
   “concurrent Playground traffic during run (per-model requests delta 4 !=
   started 3)”.
10. **NIM single-route baseline** (`manual-08-nim-baseline.png`): confirmation
    “当前：单路（该 Provider 不支持竞速）”; 20/20 success, mode single_route,
    UI “单路基线”. This fixture path reports `usage 缺失` for NIM (no
    usage/TPS/GTPS claim), unlike the Playground samples above.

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
- `smoke-run-sample.json` — clean 20-request sample regenerated from the
  current manual-only fixture, marked synthetic.
- `smoke-race-contamination.json` — concurrent-traffic sample regenerated from
  the same fixture, marked synthetic.
- Browser screenshots — local-only, ignored at
  `reports/acceptance/playground-race-ui-smoke/manual-*.png`.
