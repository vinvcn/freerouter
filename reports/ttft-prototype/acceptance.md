# TTFT real-data acceptance — worktree ttft-metrics

Date: 2026-11-21. All services below are isolated from production.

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
- Account/node table: 9 columns, no standalone TTFT measured column;
  the trend cell is a TPS bar + TTFT line combo.
- 390px viewport: no page-level horizontal overflow.
- After the 5-minute window expired, TTFT changed to `null`; no zero was
  invented.

## Tests

`python3 -m pytest -q`: 144 passed.
`ruff check .`: passed.

The suite covers:

- first token from `content`, `reasoning_content`, and `tool_calls`;
- role-only, usage and finish chunks do not start TTFT;
- SSE split across byte chunks, CRLF, invalid JSON, final unterminated event;
- TTFT excludes non-stream, failed streams, and NIM client cancellation;
- sample-weighted aggregation, counter reset, missing samples, long windows;
- dashboard HTML and chart normalization for one or multiple TTFT series.

## Production isolation

- `/home/pc/projects/intercept_nvidia_nim_web` files were not modified.
- Production dashboard `8010` remained HTTP 200 and byte-identical to the
  captured baseline during prototype work.
- No production systemd unit, router, wrapper, or Chrome instance was
  restarted. Isolated services are stopped after acceptance.
