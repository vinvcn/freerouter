# Dashboard realtime split — SYNTHETIC LOCAL FIXTURE

**This evidence is synthetic fixture data, not a production observation.** No
production dashboard/router/wrapper endpoint was contacted, restarted or
modified. The fixture uses real-shaped model/node ids but fake race and stream
counters.

## Reproduce

From this branch's repository root:

```bash
./reports/acceptance/dashboard-inflight-split/run_fixture_dashboard.sh
```

Then open <http://127.0.0.1:18010/>. The script starts a fake router on
`127.0.0.1:18011` and three fake wrappers on `18101-18103`, seeds temporary
instances under `/tmp/dashboard-inflight-accept/instances`, and starts the
dashboard on `127.0.0.1:18010`. Kill the script to stop everything. Production
ports are never bound.

The fake router exposes:

- `playground_race.models["playground/moonshotai/kimi-k3.1-pro"]` with
  `active_races=2`, `active_lanes=6` (the smoke path adds 3 lanes per active
  request);
- enabled race settings with `lanes=3`, `scope=canary`.

The fake wrappers report `active_streams=3/2/2` (total 7 per node) and a NIM
account count that produces `inflight=1`.

## Observed synthetic state

- Playground provider summary:
  `客户端请求（竞速） · 实时 2` · `竞速 lane · 实时 6` · `上游流 · 实时 7`.
- Playground model metrics cells:
  - `客户端请求（竞速） · 实时` = `2`, sub `Router active_races · N=3`;
  - `竞速 lane · 实时` = `6`, sub `Router active_lanes · 每请求最多 N=3 · 含失败/清理 lane`;
  - `上游流 · 实时` = `7`, sub
    `wrapper active_streams · N=3 竞速时含多条 lane/失败流，非请求数`.
- Mid-smoke (slow synthetic SSE): provider/model live values become
  `5 / 15 / 7` while the smoke progress reads
  `客户端请求 3/20 · 竞速 3 路`. These are distinct client-request,
  race-lane and wrapper-stream numbers.
- Playground node table header reads `上游流 · 实时`, not “正在处理”.
- NIM keeps `正在处理 · 实时` with value `1` and sub
  `单路上游流 / 请求（该 Provider 无竞速 lane）`, preserving its single-route
  semantics instead of inventing race counters.

## Local screenshots (not committed)

Browser screenshots are local-only and ignored by git:

`/home/pc/services/nim-text/state/dashboard-inflight-split-evidence/`

- `01-split-initial.png` — initial `2 / 6 / 7` split.
- `02-split-smoke-midrun.png` — mid-smoke `5 / 15 / 7` split with
  `客户端请求 3/20`.
- `03-nim-single-route-label.png` — NIM `正在处理` semantics preserved.

`.gitignore` contains
`reports/acceptance/dashboard-inflight-split/*.png`, so regenerated evidence
images cannot be committed accidentally.

## Files

- `fixture_dashboard_split.py` — committed synthetic router/wrapper fixture.
- `run_fixture_dashboard.sh` — starts fixture and dashboard with temp instances.
- `EVIDENCE.md` — this synthetic, reproduction-oriented note.
