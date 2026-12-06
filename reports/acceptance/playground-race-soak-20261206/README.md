# Playground request-race stability, benefit, cost, and risk benchmark

Status: **COMPLETE_WITH_ERRORS**. All 272 planned cells and 1,256 requests are committed; 38 upstream failures remain in the analysis. See `REPORT.md` for the full report and `analysis.json` for reproducible statistics.

## Environment and scope

- Worktree: `/home/pc/projects/intercept_nvidia_nim_web-race`, branch `feat/router-playground-race`.
- The isolated worktree router listens on `127.0.0.1:18011`. Only its loopback race settings are changed.
- The existing production router on `127.0.0.1:8011` and its persisted settings are never modified. Its `/metrics` endpoint is read only to measure unrelated traffic, queueing, and capacity interference.
- The ten existing wrappers remain the only token-minting/egress services. Racing is implemented by the model-level router, not by a node.
- Model: `playground/moonshotai/kimi-k3.1-pro`; automatic, unpinned, streaming chat requests.
- Every request has exactly the same prompt, `stream=true`, `stream_options.include_usage=true`, `max_tokens=300`, `temperature=0`, and `seed=0`.
- Client request timeout: 600 seconds. Metrics sampling: every 5 seconds during a cell.

## Run design

### Paired benefit experiment

At fixed client concurrency 3, each block runs `disabled → N=2 → N=3 → N=4 → N=5 → disabled`, for 12 blocks. The two disabled cells are retained as repeated baselines; they have distinct cell IDs. There are 72 waves and 216 client requests.

For each lane count, the disabled baseline and treatment cells in the same `(concurrency, block, rep)` are paired. Within a concurrent cell, raw request timings are reduced to their median before calculating a log ratio. The reported ratio is `enabled / disabled`: less than 1 favors racing. The 95% interval is a deterministic 2,000-resample bootstrap over complete paired cells, seed `20261206`.

### Continuous stability ramp

The next phase runs all 25 `(concurrency, lanes)` combinations in lane-major order:

```text
disabled: concurrency 1, 3, 5, 7, 10
N=2:     concurrency 1, 3, 5, 7, 10
N=3:     concurrency 1, 3, 5, 7, 10
N=4:     concurrency 1, 3, 5, 7, 10
N=5:     concurrency 1, 3, 5, 7, 10
```

Every cell has eight waves. This is 200 waves and 1,040 client requests. The combined design is 272 waves and 1,256 client requests before any retries of incomplete cells.

### Safety gate and resumability

Before each wave, unrelated production inflight must be at most 10 and production queue length must be zero. Otherwise the harness waits and records `safety_gate_wait`; the guard timeout is 3,600 seconds. It does not silently lower concurrency, lane count, or sample count.

Every wave stores all request timings and protocol outcomes, cumulative-counter deltas, per-node attempts/wins/cancellations, and periodic shared-capacity snapshots. `checkpoint.json` atomically identifies committed cells. Costs are durable before the checkpoint. Only committed cells enter `committed-records.json`, `committed-snapshots.json`, and `analysis.json`; partial attempts remain in raw JSONL for diagnosis and are not silently mixed into statistics.

## Interpretation limits

- Shared production traffic and upstream health vary. Results are observational estimates, not randomized causal effects or a dedicated-capacity benchmark.
- Lane-major stability cells are sequential. Temporal load and node warmup can confound their direct comparisons. The paired repeated-baseline experiment is the primary benefit evidence.
- Throughput uses the sum of active durations within each wave. Gaps between waves, safety-gate waits, and process-resume gaps do not count as request-processing capacity.
- Race counter deltas are exact for an isolated wave, not attributable to individual clients in a concurrent wave. Capacity failover may make attempts exceed `clients × configured N`; the report must expose that rather than forcing an exact-N narrative.
- Returned usage measures the winning stream only. Wrapper aggregate token deltas include unrelated production traffic. They provide context/upper observations, not exact per-lane token attribution. Loser token counts are **unobserved** and remain null; cancellation does not prove zero upstream token spend.
- Bootstrap intervals quantify resampling variability across observed pairs. They do not establish statistical power for every lane count or concurrency level.

## Reproduction

Run from the worktree root:

```bash
python3 -m scripts.race_benchmark \
  --output reports/acceptance/playground-race-soak-20261206 \
  --benefit-concurrency 3 --benefit-blocks 12 --stability-reps 8 \
  --external-limit 10 --queue-limit 0 \
  --request-timeout 600 --guard-timeout 3600

python3 -m scripts.race_benchmark_report \
  reports/acceptance/playground-race-soak-20261206 \
  --bootstrap-samples 2000
```

The same benchmark command resumes committed cells. Use a new output directory for a different configuration. `--export-only` filters committed raw records without starting traffic.

## Results

- 72/72 benefit cells and 200/200 stability cells committed; 1,256/1,256 planned request records and 272/272 cost records present.
- Benefit TTFT geometric-mean enabled/disabled ratios (95% bootstrap CI): N=2 `0.619 [0.457, 0.833]` (11 pairs), N=3 `0.689 [0.555, 0.859]` (11), N=4 `0.645 [0.480, 0.925]` (12), N=5 `0.510 [0.397, 0.644]` (12).
- Total-duration ratios: N=2 `0.870 [0.663, 1.186]`, N=3 `0.823 [0.705, 0.967]`, N=4 `0.819 [0.657, 1.063]`, N=5 `0.738 [0.593, 0.956]`. N=2/N=4 total-duration CIs cross 1.
- Stability: 1,024/1,040 successful streams (98.46%); 16 upstream-capacity 503s. Benefit: 194/216 successful (89.81%), 21 upstream-capacity 503s and one upstream timeout 504.
- Stability cost: 3,055 attempts, 830 winners, 2,078 cancellations, 8 queue waits. Node-level header errors are retained separately (149 total); attempts can exceed `clients × N` during failover.
- Winner usage only: 307,200 completion tokens across 1,024 stability successes; cancelled-loser tokens are unavailable and remain null.
- Final isolation settings were `enabled=false`; all isolated node inflight values and queued count were zero. The isolated router was stopped. Production 8011 was not modified.
- Full table and raw evidence: `REPORT.md`, `analysis.json`, `requests.jsonl`, `costs.jsonl`, `snapshots.jsonl`, `events.jsonl`, `checkpoint.json`.

## Verification and recovery

- `./scripts/check.sh`: **877 passed**, Ruff and systemd checks passed after the final harness edits.
- Focused recovery/statistics tests: **11 passed**. They cover same-attempt recovery, corrupt-tail quarantine, duplicate costs, committed-attempt filtering, stale-analysis rejection, split SSE, usage, and protocol failures.
- Final artifact audit: 272 unique cells, 1,256 requests, 272 costs, no duplicate cell costs, no incomplete HTTP-200 records, and no uncommitted request/cost records.
- The original run was interrupted by SIGTERM after 72 benefit + 17 stability cells. It resumed from the durable checkpoint and completed without reducing the matrix. Historical `resumed_cells` entries are not reliable recovery evidence; the final checkpoint has no new-format attempts because the run used the legacy collector format.
- No production deployment or PR merge was performed.
