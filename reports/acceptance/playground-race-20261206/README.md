# Playground request racing acceptance — 2026-12-06

判定：PASS（5/5 判据，40/40 独占真实流式请求；另有 1 个浏览器流式请求）。

## Environment

- Worktree: `/home/pc/projects/intercept_nvidia_nim_web-race`, branch `feat/router-playground-race`.
- Isolated router: `127.0.0.1:18011`; production router `127.0.0.1:8011` was not changed, restarted, or used for race settings.
- Discovery contained only the ten existing `kimi-k3.1-pro-*` wrappers. Wrappers remained unchanged and owned token minting/egress.
- Router lifecycle, provider, cooldown, and race settings paths were isolated under `/tmp/nim-race-acceptance-20261206/`.
- The final exclusive measurement router had monitor probes disabled and no browser traffic. Earlier samples contaminated by monitor/browser requests are preserved only as `*-concurrent-discarded.json`; they are not evidence for the verdict.
- Each request used `stream=true`, `max_tokens=8`, `temperature=0`, one short user prompt, and a 120 s client timeout. Eight sequential samples per mode.

## Criteria and results

| # | Criterion | Result | Evidence |
|---|---|---|---|
| 1 | Canonical model hot enable/disable/readback without restart; final disabled state | PASS | `settings-disabled-browser.png`; browser fetch observed POST 200 and readback `{enabled:false, lanes:2}` |
| 2 | Disabled mode remains one normal route, zero race attempts | PASS | `samples.json`: 8/8; routes always 1, attempts/winners/cancellations always 0 |
| 3 | N=2/3/4/5 each issue exactly N attempts, one winner, N−1 cancellations | PASS | `summary.json`, `final-metrics.json`: 112 attempts, 32 winners, 80 cancellations |
| 4 | First-token winner is the only returned stream; all losing contexts close | PASS | All 32 raced samples returned HTTP 200 and terminal `[DONE]`; no all-failed races; final active requests/streams 0 |
| 5 | Aggregate statistics, not a single observation | PASS | 40/40 success; TTFT quartiles below; `samples.json` retains every raw timing and counter delta |

## Exclusive TTFT observations

TTFT means the first nonempty content, reasoning, or tool-call delta. P25/P75 use the median of the lower/upper four sorted observations for eight samples. These are sequential observational samples from live shared wrappers, not a randomized controlled benchmark.

| Mode | Success | Median | P25 | P75 | Min | Max | Routes/request | Attempts/request | Winners/request | Cancels/request |
|---|---:|---:|---:|---:|---:|---:|---|---|---|---|
| Disabled | 8/8 | 18.070 s | 13.354 s | 45.613 s | 4.715 s | 85.377 s | 1 × 8 | 0 × 8 | 0 × 8 | 0 × 8 |
| N=2 | 8/8 | 19.231 s | 15.794 s | 37.059 s | 6.937 s | 43.186 s | 1 × 8 | 2 × 8 | 1 × 8 | 1 × 8 |
| N=3 | 8/8 | 19.914 s | 10.758 s | 25.560 s | 2.200 s | 44.738 s | 1 × 8 | 3 × 8 | 1 × 8 | 2 × 8 |
| N=4 | 8/8 | 15.464 s | 9.769 s | 19.511 s | 1.266 s | 28.526 s | 1 × 8 | 4 × 8 | 1 × 8 | 3 × 8 |
| N=5 | 8/8 | 12.634 s | 10.519 s | 15.274 s | 1.886 s | 17.740 s | 1 × 8 | 5 × 8 | 1 × 8 | 4 × 8 |

N=5 has the lowest observed median and spread in this run. This does not establish a stable latency improvement or production optimum: N is confounded with time, node warmup/load, and upstream variability. Resource cost is exact: 112 raced attempts for 32 client requests (3.5 attempts/request average), plus 8 disabled requests.

## Cross-node distribution

| Node | Attempts | Wins | Cancelled | Header errors |
|---|---:|---:|---:|---:|
| hk01 | 32 | 9 | 23 | 0 |
| hk02 | 32 | 7 | 25 | 0 |
| hk03 | 24 | 13 | 11 | 0 |
| hk04 | 16 | 3 | 13 | 0 |
| hk05 | 8 | 0 | 8 | 0 |

Attempts sum to 112 and wins to 32. Racing therefore spans nodes at model-router level. hk05's zero wins are observations, not an error.

## Browser evidence

Real Chrome via `browser-use` called the isolated router's actual HTTP endpoints. There is intentionally no Dashboard racing UI.

- Hot enable N=3: POST 200; readback `{enabled:true, lanes:3}`.
- Stream: HTTP 200, `text/event-stream`, 3 chunks, first chunk 18.534 s, complete 18.828 s, terminal `data: [DONE]`.
- Hot disable: POST 200; readback `{enabled:false, lanes:2}`; screenshot visually inspected, readable and no layout defect.
- Backend race metrics corroborated the streamed request. This single browser observation is functional evidence only and is excluded from the 40-sample statistics.

## Defect found and repaired

Before the fix, the first live N=2 race selected a winner then raised `httpx.StreamConsumed` in `_deliver_winner`: probing and delivery both called `aiter_bytes()` on the same response. The fix stores one iterator, replays the exact prefix, and resumes that iterator for streaming and aggregation. The fake upstream now rejects a second read; live N=2 and all subsequent 32 races completed `[DONE]`.

Independent review also found task-batch arbitration by lane index and duplicate settings persistence. The implementation now timestamps token detection, uses lane index only as a tie-break, and saves once per update. Regression tests cover all three defects; focused fix re-review returned no findings.

## Verification

- `./scripts/check.sh`: Ruff, shell/systemd checks, and **866 passed in 99.31 s** after the last edit.
- `tests/test_playground_race.py tests/test_router.py tests/test_server.py`: **191 passed**.
- `tests/test_playground_race.py`: **33 passed**.
- `git diff --check`: passed.

## Cleanup

- Final isolated router counters: `requests_total=40`, `errors_total=0`, `active_requests=0`, `active_streams=0`.
- Race settings restored to disabled before the exclusive run; no production setting file was touched.
- The isolated acceptance router is stopped after evidence collection. Its `/tmp` configuration is disposable; existing wrappers and production router remain running under their original managers.
- Reproduction harness and complete logs are retained here. `samples-concurrent-discarded.json` and `summary-concurrent-discarded.json` document the rejected contaminated run and must not be cited for performance claims.
