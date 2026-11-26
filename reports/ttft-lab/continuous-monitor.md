# Continuous TTFT/TPS monitor — frozen design

This is an isolated `ttft-lab` experiment. It does not change production
routing, production Clash, production NIM services, Main, or the two completed
batch JSONL files. On 2026-11-25 the user explicitly approved a standalone
module and systemd user service for this monitor. Its only service dependency
is the existing `nim-xvfb.service` display, never a production router or NIM
API unit. See `ttft_monitor/README.md` for installation and operations.

## Measurement

- All 36 geographic nodes; one probe per node per 30-minute wall-clock cycle.
- Cycle starts at `floor(epoch / 1800) * 1800`. Planned completion slots are
  50, 100, ... 1800 seconds after the start. A new mid-cycle run skips expired
  slots and labels that cycle partial. Existing persisted cycles resume their
  uncompleted slots after a restart.
- One request per node per cycle, fixed prompt, `max_tokens=150`,
  `reasoning_effort=low`, streaming. No separate NVIDIA warmup request.
- A probe's hard 90-second limit includes lane selection, IP verification,
  hCaptcha mint, recovery actions, response headers, first token, and full
  response. On timeout, cancel and close the attempt, record its
  phase/error/elapsed time, and do not issue another NVIDIA request until the
  next cycle. Upstream close has a bounded two-second cleanup grace period;
  it never extends sampling or retries work.
- Before the NVIDIA request is sent, the same attempt may recover monitoring
  infrastructure within that deadline: retry IP verification once using a
  second IP service on the same selected egress, and renew the Playground tab
  at most twice after `TokenUnavailable`. Recovery never changes the node.
  Once an NVIDIA request is sent, an HTTP error, timeout or interrupted stream
  is final for that cycle: no upstream retry, even if a later attempt might
  produce a better sample. Every recovery and the first/final error is
  persisted in the same attempt record.
- TTFT remains `mint_ms + first_any_ms`. A valid partial TTFT is retained even
  when the full response later fails.
- Successful TPS requires a completed stream (`[DONE]` or finish reason),
  valid server `usage.completion_tokens`, and positive generation time.
  `generation_tps = completion_tokens / (stream_end - first_any)`;
  `end_to_end_tps = completion_tokens / (mint start -> stream_end)`.
  Normal `length` completion at 150 tokens is valid. Never infer token counts
  from characters. Failed attempts have no TPS and no numeric rank advantage.

## Scheduler and isolation

- One persistent baseline Chrome, dynamically add at most two reserve Chrome
  workers when a planned completion is overdue. Reserve workers claim the
  oldest unfinished slot. One claim per slot; no duplicate catch-up request.
- One independent Mihomo process with three loopback mixed listeners and
  three separate `select` groups. Each worker owns its listener, Chrome
  profile, CDP endpoint, token broker, and BuildAPI client. Its browser and
  BuildAPI traffic share one verified egress. Never mutate another lane's
  group while it has a request.
- Reserve workers exit after their current request once no overdue pending
  slot needs them, and always close at cycle end. Only the baseline Chrome is
  kept between cycles. A later cycle cannot overlap an unfinished cycle.
- If a cycle finishes early, wait until its wall-clock end. If late, start the
  next cycle immediately after completion. Worker startup occupies a lane.
- Persist `cycle_id`, `planned_ts`, `attempt_id`, `claimed_by`, and claim
  status. On restart, unfinished running claims become `interrupted` error
  attempts; pending claims resume oldest first.

## Dashboard and data

- New runtime: `~/.local/share/nim-openai-lab/ttft-lab/continuous`.
- Historical dashboard remains on 21033. The independent monitor uses 21043,
  Mihomo API 21044, listeners 21045–21047, Chrome CDP 21048–21050, Xvfb :99.
  These monitor-only ports were approved with its user service on 2026-11-25.
- `ttft_monitor` owns configuration, measurement/selection and the dashboard.
  The old `scripts/ttft_continuous.py` entry point forwards to it. The systemd
  user unit is `ttft-egress-monitor.service`; it uses the same runtime and
  formats and never starts or stops production routing or NIM API units. The
  unit has a 15-second failure restart delay, at most five starts per five
  minutes, a 30-second graceful-stop limit and cgroup cleanup. It is enabled
  under `default.target`; lingering is enabled for this user. A final
  stop/start released all monitor ports, retained no `running` claim and
  resumed the persisted cycle without changing the historical dashboard.
- Main table lists every node with latest successful TTFT, generation TPS and
  end-to-end TPS, latest attempt, recent error, and one-hour success rate.
  Default sort: latest successful TTFT ascending; missing metrics sort last.
  User-selectable sorts: TTFT, either TPS, latest attempt, error rate.
- Expand a node for 1h/2h/6h/12h bucket charts: respectively 12x5m, 24x5m,
  36x10m, 36x20m. Left TTFT avg/p90; right selectable generation/end-to-end
  TPS avg/p90. Every bucket displays successful/total requests; empty buckets
  stay empty. Recent attempts and last 20 errors appear below the charts.
- Cycle summary stays visible. Worker details and lane transition reasons are
  collapsed by default.
- Raw JSONL is grouped by month with daily files; hourly per-node aggregate
  indexes support the charts. Raw retention 30 days, index retention 90 days,
  cleanup at most once daily. Old experiment archives are never auto-deleted.
- hCaptcha token values are never persisted or exposed by the API.
- Every attempt records a stable `error_code`, raw `exception_type`, phase,
  `request_sent`, first/final failure, recovery actions and recovery timing.
  IP verification must return a syntactically valid IP; Chrome error pages are
  `egress_verification_failed`, not an egress mismatch. Hourly error indexes
  preserve these diagnostics so new failure classes remain discoverable.
- Success rates exclude operator `cancelled` and restart `interrupted`
  records. Freshness is based on the last successful stream's end timestamp,
  not the latest failed attempt. The detail page exposes whether NVIDIA was
  actually requested and what in-cycle infrastructure recovery occurred.
- `GET /api/best?count=N[&profile=interactive|throughput|reliability]` returns
  up to N currently eligible routes without changing production routing. Count
  is required, exactly one integer from 1 through 36; profile defaults to
  `interactive`. Missing, blank, repeated or invalid parameters return HTTP
  400. The old `?count=N` form remains valid. It never fills the requested
  count with unqualified nodes.
- Eligibility remains a rolling three-hour gate: at least three valid attempts,
  at least 80% success, a successful latest valid attempt, a last success no
  older than one hour, and full latest-success TTFT/generation/end-to-end TPS.
  Operator cancellation/restart records affect neither the denominator nor the
  latest valid attempt. A newer success without full metrics cannot be hidden
  by an older complete success.
- Ranking statistics use only the most recent six cycle files with a
  `completed_ts`, ordered by that timestamp. A cycle file establishes the
  cycle-ID set only; attempts, successes and metric samples come from raw
  measurement records carrying those IDs, never from slot status. The current
  running cycle is excluded. With no completed cycles, ranking falls back to
  the rolling three-hour samples and reports
  `statistics_source=rolling_window`. A node without a cycle success rate uses
  its rolling success rate for ordering.
- `interactive` compares success rate, TTFT p90, TTFT median, freshness, then
  generation/end-to-end TPS. `throughput` compares success rate, generation TPS
  median, TTFT p90, end-to-end TPS, then freshness. `reliability` compares
  success rate, TTFT p90, freshness, then TPS. The explicit `selection.sort`
  list is authoritative for exact tie ordering; node name is the final stable
  tie-breaker.
- `nodes` is the formal Top-N, `primary` its first name and `backups` the other
  selected names. `watchlist` contains at most the next three eligible nodes
  omitted solely because of the requested count and keeps `excluded=false`.
  Ineligible nodes are returned separately in `excluded`, with a machine
  `exclusion_reason`, a Chinese explanation, recent statistics and diagnostic
  consecutive-failure count. Consecutive failures do not add an eligibility
  gate. `count=36` includes every eligible node and therefore has no hidden
  watchlist.
- Confidence is `high` only with at least six valid rolling-window attempts,
  at least three hours of covered completed cycles (or rolling time coverage
  during fallback), and records in all six recent completed cycles when cycle
  statistics are active. Otherwise it is `medium`; merely having cycle files
  is not enough.
- The response includes the selection rule/profile/source, recent and cycle
  statistics, latest success, freshness, confidence and a human-readable
  reason. The on-demand dashboard shows primary/backups, watchlist, Chinese
  exclusion reasons, confidence, source and a copyable list. The candidate API
  and controls remain loopback-only; historical batches never enter it.

## Acceptance

- Unit tests cover metric formulas, full and partial stream results, deadline
  behavior, isolated listeners, atomic slot claims, overdue scale-up/down,
  restart recovery, retention, bucket statistics, sorting, and API errors.
- Real lab smoke uses the new runtime only, verifies browser/BuildAPI lane IP
  consistency, full response usage, raw/index persistence, list/detail APIs,
  and process cleanup. No production or old-dashboard restart.
