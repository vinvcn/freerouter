# TTFT real-data acceptance and production rollout

Prototype acceptance: 2026-11-21, isolated.
Production rollout: 2026-11-22, revision `194d831`.

| Role | Address | Scope |
| --- | --- | --- |
| Dashboard | `127.0.0.1:21031` | worktree source; production instances read-only |
| Router | `127.0.0.1:21032` | local mock acceptance app |
| Upstream | `127.0.0.1:21033` | CRLF SSE, delayed first content token |

## Results

- Real streaming request: `ttft_ms_total ≈ 502 ms`,
  `ttft_samples_total = 1` for one completed stream.
- Non-stream request: `200`, no TTFT sample and no TTFT total change.
- Usage arrived in CRLF SSE and was counted after normalizing CRLF:
  `prompt_tokens_total=12`, `completion_tokens_total=4` in the first run.
- Dashboard read the cumulative values and produced:
  - global `ttft_ms ≈ 502`, `ttft_samples = 4`, TPS non-zero;
  - NIM account `ttft_ms_avg ≈ 502`, samples tracked per account;
  - `series.ttft` points with `[timestamp, ms, sample_count]`.
- Model and global charts: blue TPS bars and purple TTFT line both drawn;
  right axis reports `TTFT ms`.
- Integrated account/node table: 11 columns with the existing probe
  columns; no standalone measured TTFT column. The trend cell is a TPS
  bar + TTFT line combo.
- 390px viewport: no page-level horizontal overflow.
- After the 5-minute window expired, TTFT changed to `null`; no zero was
  invented.

## Tests

`python3 -m pytest -q`: 144 passed before integration; 236 passed after
merging the latest probe, lifecycle and unified-window changes.
`ruff check .`: passed.

The suite covers:

- first token from `content`, `reasoning_content`, and `tool_calls`;
- role-only, usage and finish chunks do not start TTFT;
- SSE split across byte chunks, CRLF, invalid JSON, final unterminated event;
- TTFT excludes non-stream, failed streams, and NIM client cancellation;
- sample-weighted aggregation, counter reset, missing samples, long windows;
- dashboard HTML and chart normalization for one or multiple TTFT series.

## Production isolation before rollout

- Prototype work was confined to `.worktree/ttft-metrics` and
  `.worktree/ttft-integration`.
- Production dashboard `8010` remained HTTP 200 and byte-identical to the
  captured baseline throughout prototype work.
- No production systemd unit, router, wrapper, or Chrome instance was
  restarted until the explicit rollout.

## Production rollout — 2026-11-22

- Fast-forwarded `main` from `bc232d3` to `194d831`.
- Restarted `nim-dashboard`, then rolled the four `nim-openai@…` wrappers
  one at a time, then restarted `nim-router`. Chrome, Xvfb and the
  lifecycle controller processes were not restarted.
- The lifecycle controller briefly marked Playground unavailable while it
  re-validated the restarted nodes. It returned to `ready` with all four
  nodes ready; the router probe then refreshed to healthy.
- Observed production samples:
  - NIM streaming request: first byte ~0.46 s, one account sample
    (`ttft_ms_avg` ~422 ms after a later probe/request cycle);
  - Playground streaming request: first byte ~37–48 s, two wrapper samples,
    dashboard Playground mean ~42,284 ms;
  - dashboard global mean ~28,330 ms over 3 samples at the check point.
- All four wrappers, router, dashboard, lifecycle and Xvfb returned active;
  wrapper/health ports 8000–8011 returned 200 (dashboard health is `/`,
  not `/health`).
- Verification after rollout: 236 tests passed, ruff passed.
- Rollback point: `bc232d3`. Code rollback alone does not restart services;
  service restarts would be required to unload the new code.
