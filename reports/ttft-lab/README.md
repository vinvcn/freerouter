# TTFT lab — Playground Kimi K3.1 Pro

Date: 2026-11-22 13:30–14:50 CST

Worktree: `.worktree/ttft-lab` (branch `ttft-lab`, not merged)

Production: untouched; no systemd unit, port, profile or config was changed.

## Question

Can the wrapper or client reduce TTFT for
`playground/moonshotai/kimi-k3.1-pro` on NVIDIA Playground?

## Isolation

- Dedicated worktree and port claim `21030-21059`.
- Dedicated runtime: `~/.local/share/nim-openai-lab/ttft-lab`.
- Dedicated Xvfb `:98`, anonymous Chrome profile, debug port `21031`.
- Upstream requests went through the Tokyo `mixed-port 7897` egress, not
  through the four production listeners (`17897-17900`).
- No production wrapper was restarted; no production profile was used.
- Production was busy during most of the run (one active stream on every
  node), so the lab was deliberately low-rate and serial.

One cross-egress check used the production MY listener for a single request
to verify that hCaptcha tokens are not IP-bound; all other variable tests
used `7897`.

## What was measured

Client-side phases:

- hCaptcha mint (`TokenBroker.acquire`)
- page wake after `Page.setWebLifecycleState("frozen")`
- BuildAPI edge connect/TLS/first byte
- time to upstream response headers
- time to first delta (reasoning or content)
- time to first content
- concurrency and hedged requests

The lab harness is `scripts/ttft_lab_bench.py`; the passive production
sampler is `scripts/ttft_lab_watch.py`. Raw records are in
`reports/ttft-lab/raw/`.

## Local overhead is small

| Phase | Measurement |
|---|---:|
| hCaptcha mint, cold | 636 ms |
| hCaptcha mint, warm | 233–777 ms (median 396 ms) |
| frozen 10 s → activate → mint | 395 ms |
| BuildAPI edge, first request via 7897 | 588 ms |
| BuildAPI edge, connection reused | 171–172 ms |
| BuildAPI edge via production exits | 0.58–0.91 s (VN 4.71 s) |
| first reasoning → first content (`low`) | +437 / +464 ms |

The wrapper path (FastAPI + semaphore + httpx) is not the bottleneck.

## Upstream queue dominates

Lab requests (n=67, 7897, short prompt, max_tokens 64 unless stated):

| Stat | TTFT |
|---|---:|
| min | 10.5 s |
| p10 | 21.9 s |
| median | 36.5 s |
| mean | 40.4 s |
| p90 | 64.8 s |
| max | 113.4 s |

Passive production sampling (n=71 real business requests, 30 minutes,
read-only counter deltas):

| Node | n | p10 | median | mean | p90 | max |
|---|---:|---:|---:|---:|---:|---:|
| Malaysia-01 | 27 | 39.5 s | 59.4 s | 59.4 s | 81.5 s | 107.2 s |
| PH-01 | 22 | 33.3 s | 48.7 s | 56.4 s | 82.9 s | 141.2 s |
| Thailand-01 | 18 | 31.3 s | 47.6 s | 48.6 s | 62.5 s | 111.6 s |
| Vietnam-01 | 4 | 54.8 s | 76.9 s | 71.5 s | 83.8 s | 85.3 s |
| **All** | **71** | **34.0 s** | **50.8 s** | **56.4 s** | **83.6 s** | **141.2 s** |

Five-minute medians stayed between 45.8 s and 80.2 s; this was a sustained
congested period, not a single spike.

Production probe snapshots during the run:

| Time | Playground probe TTFT |
|---|---:|
| 13:36 | 105.6 s |
| 13:37 | 87.3 s |
| 14:06 | 52.6 s |
| 14:36 | 48.4 s |

The earlier `20.4 s` reading was a low-congestion sample, not the typical
value during this run.

## Variables that did not produce a stable effect

- **max_tokens**: 1 / 64 / 16384 → 59.9 s / 23.4 s / 34.6 s. No monotonic
  effect; queue noise dominates. Reducing max_tokens is not a TTFT fix.
- **reasoning_effort**: `none` and `low` had no consistent first-token
  difference. `none` makes the first token content; `low` emits ~28
  reasoning characters, then content only 0.44–0.46 s later.
- **context**: long (~6k tokens) 49.2 / 37.6 s vs short 12.7 / 58.1 s.
  No reliable effect at this noise level.
- **tools**: an initial 0-vs-13 comparison looked significant
  (median 30.9 s vs 38.5 s, n=11/11, Mann-Whitney p≈0.0095), but an
  order-reversed run flipped it (`auto` 20.8/21.1 s vs `none` 42.7/54.9 s).
  The difference was time drift, not tools.
- **tool_choice**: `none` vs `auto` also flipped when the order was
  reversed. No stable effect.
- **egress**: controlled two-round comparison, same Chrome/token source:

| Egress | TTFT samples | Median |
|---|---|---:|
| Tokyo 7897 | 40.0 / 25.9 s | 33.0 s |
| PH 17897 | 37.7 / 32.4 s | 35.1 s |
| VN 17898 | 33.8 / 26.9 s | 30.3 s |
| MY 17899 | 37.3 / 27.3 s | 32.3 s |
| TH 17900 | 31.2 / 27.8 s | 29.5 s |

All egresses were within the same 26–40 s band. VN's 4.5 s TLS penalty is
real but small compared with the model queue.

## Hedged requests

Two concurrent identical requests: 54.6 s and 34.7 s.

Three concurrent: 39.6 s, 34.4 s, 38.2 s.

Two-way hedging can cut the observed tail to roughly the p10 (~35 s), but
it doubles NVIDIA load; a third request adds almost nothing. This is a
quota-costly mitigation, not a free optimization, and is not recommended
as a default.

## Conclusion

**The TTFT is dominated by NVIDIA Playground's upstream queue, not by the
wrapper or the client.** During this run the production median was ~51 s
and the p90 ~84 s. Local phases account for well under 1.5 s. No tested
payload or routing variable produced a robust, repeatable reduction.

The only remaining client-side hypothesis is that the much larger real
OpenCode prompt/tool payload adds prefill time: the lab's short prompts
median 36.5 s while production business requests median 50.8 s in the same
period. The controlled synthetic context/tool tests were too noisy to
confirm this. Resolving it would require an A/B with the real OpenCode
payload (same prompt and tools, 10+ interleaved pairs) during a stable
queue period.

## Recommendations

1. Do not implement wrapper-level TTFT changes; they cannot move a ~50 s
   upstream queue.
2. For lower latency, use a different model/provider or schedule
   latency-sensitive work outside congestion peaks.
3. If desired, run the realistic-payload A/B above before considering any
   context/tool trimming. Do not trim tools based on the synthetic result;
   it did not replicate.
4. Keep two-way hedging as an explicit, opt-in last resort only. It costs
   2× upstream requests and only helps tail latency.
5. `reasoning_effort="none"` is accepted upstream but does not reduce the
   first token. Supporting it would be a quality/latency tradeoff, not a
   TTFT optimization.

## Geographic egress batch

The serial egress runner and its loopback dashboard are
`scripts/ttft_egress.py` and `scripts/ttft_egress_dashboard.py`.
They read the production Clash YAML without modifying it, write selected
node credentials only into the lab runtime, and spawn one dedicated Chrome,
Mihomo and dashboard on lab ports 21031/21034/21035/21033. Production ports,
profiles, services and listeners are not used by the experiment.

```bash
python3 scripts/ttft_egress.py prepare --first-only
python3 scripts/ttft_egress.py serve --samples 3 --keep
# http://127.0.0.1:21033/

# View both completed batches without starting Chrome or Mihomo:
python3 scripts/ttft_egress.py serve --read-only --all-batches
# Or view only the first batch:
python3 scripts/ttft_egress.py serve --read-only --result-name egress.jsonl
```

`pause`, `resume`, `stop`, and `status` control or inspect the experiment.
`--node-limit N --result-name smoke.jsonl` isolates a small real smoke run
from the formal `egress.jsonl`. Every node has one warmup, then each measured
round uses normal, reversed or rotated order. A request record includes
hCaptcha mint, response headers, first delta, first content and total TTFT
(mint + first delta). Warmups do not contribute to latency rankings.
Finished attempts are skipped on restart, including failed attempts.

The dashboard exports the original JSONL, shows the active phase and elapsed
time, and reports attempts, success rate, latest/median/p90 and node ranks.
`serve --read-only --all-batches` combines the two disjoint batches into all
36 nodes without rewriting their raw JSONL. Its selector can show 16 first-
batch nodes, 20 second-batch nodes or all 36; exports remain available for
each original batch as well as the time-sorted combined records.
Ranks are observational, not a production routing recommendation: NVIDIA
queue congestion is shared with production and can dominate geography.
A second, separate JSONL uses 20 explicitly selected nodes (Hong Kong,
Japan, Singapore, Taiwan and United States; variants 02–05):

```bash
python3 scripts/ttft_egress.py prepare \
  --regions 香港,日本,新加坡,台湾,美国 --variants 02,03,04,05
python3 scripts/ttft_egress.py serve --samples 3 \
  --result-name egress-second.jsonl --keep
```

Re-running `serve` without the selection resumes that file and skips
finished attempts; `prepare` would select a new batch and must not be used
for a resume. Archived first-batch files remain under `raw/egress-first*`.

Two real HK/Japan smoke nodes completed four successful requests (two
warmups and two measures). The failed harness attempts are kept separately
in the runtime, not mixed into `results/egress.jsonl`. Production Clash's
SHA-256 and process remained unchanged during the smoke. No git commit or
production configuration change is part of this experiment.

### First batch result (2026-11-22 17:36–18:34 CST)

16 regions × 3 measured rounds, 48/48 successful; 16 warmups (2 warmup
failures excluded from rankings). Overall TTFT (mint + first delta):
median **41.09 s**, p90 **64.51 s**, min 7.15 s, max 87.17 s.
Round medians drifted 32.61 → 41.03 → 46.30 s, confirming time-varying
upstream congestion rather than a stable geographic advantage.

| Region | Median (s) | p90 (s) | Rounds (s) |
|---|---:|---:|---|
| Hong Kong | 12.92 | 53.57 | 63.73 / 10.36 / 12.92 |
| Germany | 31.84 | 41.64 | 44.10 / 13.24 / 31.84 |
| Netherlands | 31.89 | 59.08 | 31.89 / 24.52 / 65.88 |
| South Korea | 33.33 | 70.19 | 33.33 / 29.52 / 79.40 |
| Canada | 33.73 | 51.43 | 8.06 / 55.85 / 33.73 |
| Thailand | 34.86 | 42.68 | 17.38 / 34.86 / 44.64 |
| Philippines | 36.92 | 44.41 | 28.38 / 46.28 / 36.92 |
| Vietnam | 38.96 | 39.19 | 22.79 / 39.25 / 38.96 |
| Japan | 39.38 | 52.19 | 39.38 / 32.52 / 55.40 |
| Turkey | 42.80 | 45.65 | 30.93 / 42.80 / 46.36 |
| Great Britain | 45.37 | 46.49 | 45.37 / 46.77 / 27.94 |
| United States | 46.24 | 76.27 | 83.77 / 18.44 / 46.24 |
| Malaysia | 49.84 | 51.02 | 22.73 / 51.31 / 49.84 |
| France | 50.52 | 53.43 | 43.90 / 54.16 / 50.52 |
| Singapore | 52.94 | 80.33 | 7.15 / 52.94 / 87.17 |
| Taiwan | 63.92 | 80.16 | 63.92 / 84.22 / 54.60 |

hCaptcha mint stayed at ~0.32–0.37 s median per node, so essentially all
TTFT is upstream queue. Vietnam and Turkey were the only regions whose
three rounds stayed within a ~16 s band; every other region swung 20–80 s
between rounds. No production routing change is justified by these three
samples per node. Archived raw data: `raw/egress-first.jsonl` (64 records)
and `raw/egress-first-summary.json`; runtime `results/egress.jsonl` is the
same original JSONL.

## Continuous monitor implementation and smoke (2026-11-23)

The continuous controller, dashboard and frozen design are
`scripts/ttft_continuous.py`, `scripts/ttft_continuous_dashboard.py`, and
`continuous-monitor.md`. They implement the 36-node 30-minute schedule,
three independent Mihomo listener/select groups, one persistent baseline
Chrome plus at most two reserves, full-stream TTFT/TPS, durable cycle claims,
daily/monthly JSONL, hourly indexes, retention, and the node detail charts.
The two historical batches remain separate and unchanged.

```bash
python3 scripts/ttft_continuous.py prepare
python3 scripts/ttft_continuous.py serve
# Temporary dashboard: http://127.0.0.1:21043/
# No permanent service was installed or enabled.
```

The development runtime is
`~/.local/share/nim-openai-lab/ttft-lab/continuous`; development ports are
21043–21050. Chrome connects to the existing authenticated Xvfb `:99` through
its existing Xauthority file; the experiment does not stop or reconfigure the
production display. The runtime configuration and each lane environment are
mode `0600`, and hCaptcha tokens are not persisted or exported.

The bounded real smoke produced three successful scheduled requests in cycle
`20261123T153000Z` (United States 03/04/05). All three had identical verified
browser and BuildAPI egress IPs, server usage with 20 completion tokens,
`finish_reason=stop`, and `[DONE]`:

| Node | TTFT (s) | Generation TPS | End-to-end TPS |
|---|---:|---:|---:|
| United States 03 | 46.723 | 33.06 | 0.42 |
| United States 04 | 29.371 | 10.49 | 0.64 |
| United States 05 | 48.893 | 19.46 | 0.40 |

A separate manual Hong Kong 01 full-stream smoke also succeeded. It is marked
`cycle_id=manual-smoke`, not represented as a scheduled sample. Earlier Chrome
startup/tab-lifecycle failures are preserved byte-for-byte under the separate
`debug-runs/2026-11-23-browser-lifecycle/` archive and do not appear in active
monitor rankings. They are not mixed into either completed historical batch.
The final cycle has three successes, one network failure, one stop-triggered
cancellation and resumable pending claims. This is not a long-duration
reliability run or a successful real reserve-lane sample.

Real smoke fixes and checks included:

- The existing display requires its Xauthority; merely checking the X lock was
  insufficient for Chrome startup.
- A lane's shared CDP connection must stay open when its TokenBroker changes.
- Create the replacement Playground tab before closing the old one: Chrome
  otherwise exits when the temporary IP-verification tab becomes its last tab.
- Verify browser and BuildAPI egress IPs independently before minting.
- Persist a cancelled in-flight probe when the controller stops, without
  issuing another request; restart recovery leaves no `running` claim.
- State, 12-bucket detail, recent attempts/errors, export and pause/resume/stop
  APIs were exercised against the new raw results and rebuilt indexes.
- The full repository test suite and focused static checks pass. No continuous
  controller, Chrome, Mihomo or development port was left running.

### In-cycle recovery and error audit

The running temporary controller now keeps the hard 90-second budget while
repairing monitoring infrastructure before an NVIDIA request is sent. It can
retry IP verification once with a second IP service on the same node and
renew the Playground tab at most twice after `TokenUnavailable`. Recovery time
is inside the deadline. Once the model request is sent, HTTP errors, timeouts
and stream failures are final for that cycle: no upstream retry.

Each attempt includes `error_code`, raw `exception_type`, `request_sent`,
first/final failure, recovery actions and recovery timing. Only a syntactically
valid IP is accepted; a Chrome error page is a verification failure, not an
IP mismatch. Hourly error indexes and the node detail API preserve the audit
trail without exposing hCaptcha tokens. Success rates exclude operator
`cancelled` and restart `interrupted` records. Data freshness uses the end of
the last successful stream.

The full suite passed 291 tests. Live checks confirmed an upstream HTTP 500
(`upstream_http_error`, request sent, zero recovery) and a Singapore 02 timeout
(`deadline_exceeded`, 90.003 seconds, request sent, zero recovery). Neither was
retried. The design and diagnostic contract are documented in
`continuous-monitor.md`; real infrastructure recovery remains observable in
subsequent records when it naturally occurs.

Formal systemd units and long-term port choices are still pending separate
explicit approval. This smoke does not assert a completed 36-node cycle,
production-grade uptime, or geographic performance conclusions.

### Read-only route candidates and reload verification (2026-11-25)

`GET /api/best?count=N` now provides a read-only candidate list without
changing production routing. The count must be one integer from 1 through 36;
an optional `profile` is `interactive` (the backward-compatible default),
`throughput` or `reliability`. Invalid, blank, missing or repeated parameters
return HTTP 400. Fewer than N nodes are returned when fewer qualify.

The five eligibility gates still use valid rolling-three-hour attempts: at
least three samples, at least 80% success, latest valid attempt successful,
latest successful stream no more than one hour old, and complete metrics on
that latest success. Cancelled/interrupted records are excluded from both the
rate denominator and latest-valid-attempt decision. Ranking uses raw records
from only the six most recently completed cycles; current-cycle measurements
and cycle-slot claims do not alter the ranking statistics. With no completed
cycles it explicitly falls back to rolling-window statistics. The three
profiles, their sort order, confidence and fallback behavior are specified in
`continuous-monitor.md`.

The response separates formal Top-N (`primary` plus `backups`), at most three
eligible-but-unselected watchlist nodes, and ineligible nodes with machine and
Chinese exclusion reasons. High confidence requires sufficient valid samples
and actual time/cycle coverage rather than merely the presence of cycle files.
The dashboard exposes the source, confidence, main/backup roles, watchlist and
exclusion explanations, and a copyable candidate list. Nothing automatically
selects a proxy or writes production routing.

Verification after the final selector and UI changes:

- All **295 pytest tests passed**. `ruff check scripts tests`, Python
  `compileall`, `git diff --check`, and the dashboard JavaScript `node --check`
  also passed.
- An offline read of **1,981 raw records across 56 completed cycles** found 28
  eligible nodes in each of the three profiles and eight exclusions; no
  unqualified node was used to fill a requested count.
- The old controller was stopped through `POST /api/stop` and exited after
  four one-second checks. Ports 21043–21050 closed and no cycle retained a
  `running` claim. The revised controller was then started directly with
  `python3 scripts/ttft_continuous.py serve`, logging to
  `/tmp/opencode/ttft-continuous-serve.log`; no systemd service was installed.
- Cycle `20261125T043000Z` resumed and completed with 33 successes and three
  failures. The subsequent `20261125T050000Z` cycle sampled normally. At the
  live verification checkpoint, 53 distinct sent attempt IDs and 51 complete
  successes had been recorded since the restart, with no interrupted records
  or duplicate sent attempt IDs.
- Live HTTP checks passed for all three profiles at counts 1, 3 and 36, the
  default profile, nine invalid-query cases, current-cycle exclusion,
  independently recomputed TTFT/TPS medians, primary/backups/watchlist and
  exclusion structures, confidence/source fields, page rendering and token
  redaction. At that checkpoint `count=3` returned three candidates, three
  watchlist nodes and five exclusions (four latest-attempt failures and one
  low-success-rate node). These are transient observations, not a fixed route
  recommendation.
- The historical dashboard on **21033 remained reachable**. The production
  Clash configuration SHA-256 remained
  `cc928a5d6dec55f4e6b0168e5e926d96abf813290d9abe846ea7afac1f364e59`.

At that checkpoint the monitor was still a temporary process. The subsequent
standalone-module and systemd migration is recorded below.

### Independent module and systemd user service (2026-11-25)

The user explicitly drew the ownership boundary here: egress measurement is a
standalone service, not part of route selection. It exposes sanitized read-only
APIs and has no routing callback, write operation or production-unit dependency.
Any future route consumer must pull those APIs and own its own decisions and
rollback; removing a consumer cannot affect measurement.

The implementation is now `ttft_monitor/`:

- `config.py`: fixed schedule, loopback ports, retention and read-only node discovery.
- `monitor.py`: durable cycle scheduler, complete-stream probes and candidate selection.
- `dashboard.py`: loopback dashboard and sanitized state/candidate/detail APIs.
- `systemd/`: the user-service template and local validation workflow.

`tests/test_ttft_monitor*.py` covers this implementation. The old
`scripts/ttft_continuous.py` and dashboard module remain forwarding entry
points; existing raw JSONL, cycle IDs and API shapes are unchanged. The
historical `ttft_egress` dashboard remains a separate process on 21033.

With the user's explicit approval, the standalone unit was installed and
enabled as **a systemd user service**:

```bash
bash scripts/ttft-monitor-systemd.sh
systemctl --user start ttft-egress-monitor.service
systemctl --user status ttft-egress-monitor.service
journalctl --user -u ttft-egress-monitor.service -f
```

It runs `python3 -m ttft_monitor serve` from this `ttft-lab` worktree, listens
only on loopback 21043–21050, restarts on failure after 15 seconds (at most
five starts per five minutes), and allows 30 seconds for graceful stop. Its
only unit dependency is the existing `nim-xvfb.service` display. It does not
install, start, stop or depend on production Clash, `nim-router`, `nim-openai@`
or `nim-lifecycle`. User lingering is enabled. See `ttft_monitor/README.md` for
operations, safe migration and disabling the unit.

Verification during migration:

- The old CLI was stopped through its API before systemd started. One reserve
  Chrome that the former manual launcher had detached was cleaned only by its
  exact monitor lane profile. A subsequent systemd stop released all monitor
  ports and left no `running` cycle claim; start resumed the existing cycle.
- Live systemd status was `active (running)` and `enabled`. The resumed service
  produced eight complete successes at the verification checkpoint and had no
  duplicate sent attempt IDs. Both the new `python3 -m ttft_monitor status` and
  the old forwarding status CLI read the same 36-node state.
- All three candidate profiles, default compatibility, invalid parameters,
  watchlist/exclusion structures and sanitized responses passed live checks.
- The full repository suite passed **297 tests** after the move. Ruff,
  `compileall`, `git diff --check`, dashboard JavaScript syntax, shell syntax
  and `systemd-analyze --user verify` passed. The installed unit matches a
  fresh installer render byte-for-byte.
- A final systemd stop/start released every monitor port, left no `running`
  claim, and resumed cycle `20261125T070000Z` with all 36 nodes present.
- Production `nim-dashboard`, `nim-lifecycle`, `nim-router` and `nim-xvfb`
  stayed active, 21033 stayed reachable, and the production Clash SHA-256
  stayed `cc928a5d6dec55f4e6b0168e5e926d96abf813290d9abe846ea7afac1f364e59`.

This is an independent persistent measurement service, not an automatic route
controller or a claim of long-term availability beyond these checks.

### Main-dashboard read-only integration and preview acceptance (2026-11-25)

`scripts/nim_dashboard.py` now has a lightweight "线路检测" navigation link to
the separate `/egress-monitor` page. The main dashboard no longer includes the
monitor markup, script or data requests. `scripts/egress_monitor_page.html` and
`scripts/egress_monitor_panel.js` render only that page, showing the three
profiles, primary/backups, watchlist/exclusions, 36-node latest measurements,
cycle counts and active lanes. The only action is refreshing candidates. There
is no pause, stop, route-switch or configuration control. The full diagnostic
log is on the same dashboard origin at `/egress-monitor/diagnostics`; one
node's time-window charts and last 20 attempts/errors are loaded only at
`/egress-monitor/node?name=...`. JSONL is fetched only when its export link is
clicked. No user-facing page links to port 21043 or exposes monitor controls.
The final 305-test suite, standalone/composed JavaScript checks and real browser
navigation passed. The diagnostics page rendered all 36 nodes without loading
node detail requests; one Taiwan node's 1-to-6-hour switch produced 12-to-36
buckets, and switching to end-to-end TPS fetched only that node's new view.
The node page retains its wide attempt/error tables in local scroll containers
at mobile width. A final visual pass unified the three pages as a quiet network
observation console, clarified primary/backup and cycle-count hierarchy, added
chart guides, grouped narrow-screen controls and made running/paused/stopped
state colors explicit. It introduced no external assets or additional requests;
the 305-test suite and desktop/mobile browser checks passed.

The server-side proxy exposes only `GET /api/egress-monitor/state` and `GET
/api/egress-monitor/best`, using `NIM_EGRESS_MONITOR_URL` (default
`http://127.0.0.1:21043`). State accepts no query; best accepts exactly one
count from 1 through 36 and one of `interactive`, `throughput` or
`reliability`. Invalid/repeated parameters and all monitor control/export
paths are rejected without reaching the monitor. The monitor page requests only
its two monitor APIs, never `/api/stats`; its refresh timer ends with the page.
Upstream errors are localized 502/503 responses; `/api/stats` and existing
main-dashboard controls are unchanged. See `ttft_monitor/README.md` for the
integration contract and `tests/test_dashboard_egress_monitor.py` for page
separation and proxy/degradation regressions.

After user feedback, the monitor was separated from the main page. The final
suite passed **303 tests**. Browser verification confirmed that the main page
contains only the monitor navigation link and fetches `/api/stats`, while
`/egress-monitor` fetches only its state/best APIs and never `/api/stats`. The
separate desktop and 390x844 layouts were reviewed without panel overlap or
page overflow. The main HTML was 83,705 bytes and the standalone monitor HTML
15,319 bytes in that check; these are markup/script sizes, not transferred API
payload totals.

The initial acceptance below covered the embedded version before this final
separation.

Acceptance used only worktree previews: healthy 21051 with upstream 21043 and
degraded 21052 with deliberately unreachable upstream `127.0.0.1:1`. Production
8010 was neither restarted nor replaced. Results:

- All **302 pytest tests passed**. Ruff, Python `compileall`, `git diff
  --check`, the standalone panel and integrated-page JavaScript `node --check`
  also passed.
- The isolated browser rendered 36 node rows, all three profile changes,
  primary/backups, a requested count of two, watchlist/exclusions and active
  lanes. The original three-row global aggregate remained present.
- At 390x844 the healthy document had no horizontal page overflow (scroll width
  382 at a 390 viewport); the wide table was contained in its own 325/950-pixel
  scroll container. Desktop and mobile screenshots showed no overlapping or
  truncated panel content.
- Instrumented browser fetches recorded healthy state/best HTTP 200 responses
  and degraded state/best HTTP 503 responses. During degradation `/api/stats`
  returned 200 with two providers and the original aggregate; a visible local
  error explained that the main dashboard and production routes were
  unaffected. No uncaught JavaScript errors or `console.error` calls were
  captured in either final healthy/degraded check.
- The temporary previews were stopped after acceptance. The formal 21043
  monitor and historical 21033 dashboard remained active. Production 8010 HTML
  SHA-256 stayed
  `71c702b1f6306dc601fb876236d7bc20580ba923aecf42c7960ec43dd34aa889`;
  production Clash SHA-256 stayed
  `cc928a5d6dec55f4e6b0168e5e926d96abf813290d9abe846ea7afac1f364e59`.

Browser/API evidence is under `/tmp/opencode/ttft-dashboard-acceptance`. This
preview acceptance does not deploy the worktree dashboard to production. Any
future deployment requires a separately confirmed code/service path and must
not point `nim-dashboard.service` at a removable worktree without migration.

### Production dashboard deployment (2026-11-26)

The dashboard on `127.0.0.1:8010` now serves the three monitor pages and their
read-only proxy. Deployment used a byte-verified snapshot of the production
`nim_dashboard.py`, preserving its then-current OpenCode Go, compact statistics,
charts and `NebulaPageCDP` / bounded-concurrency implementation. The only
server changes are the monitor resources, proxy, navigation and page routes;
`nim-dashboard.service` still starts the stable main-checkout script rather than
this removable worktree. The monitor service remains independent on 21043.

The real-HTTP regression test exposed an export-route shadowing bug: the generic
monitor API route previously caught `export.jsonl` and returned 404. The export
route now precedes that wildcard and has an HTTP-level regression test for both
its content type and query rejection.

Verification and deployment evidence:

- **378 pytest tests passed**, along with Ruff, Python `compileall`, `git diff
  --check`, and the three monitor JavaScript syntax checks. The deployed
  `scripts/nim_dashboard.py` SHA-256 is
  `f0ef4f2609789581ffdd05a65ec6556e61eaeb08911d04146e3bbcf51624362b`.
- Production 8010 returned 200 for the main page, monitor overview, diagnostics,
  node details, three candidate profiles, one-node data, compact statistics and
  OpenCode Go settings. Invalid controls/parameters were rejected, and the
  on-demand export contained 3,849 sanitized JSONL records at the checkpoint.
- Mobile browser checks rendered all 36 nodes, profile changes and node charts
  without page overflow. The main dashboard fetched compact statistics but no
  monitor resources. The degraded preview retained main page/stats HTTP 200
  while monitor data and export returned localized 503 responses.
- The original dashboard and service-unit checksums were saved under
  `/tmp/opencode/ttft-dashboard-acceptance/production-backup-20261126-final`.
  The first copy attempt stopped before installing monitor assets, so the first
  restart could not load; all six assets were then copied and the dashboard was
  restarted successfully. Its final PID was 2970947 at the acceptance checkpoint.
- Temporary previews 21051/21052 were stopped. The formal monitor (PID 1567699
  at this checkpoint), production router, lifecycle and Xvfb services remained
  active. Production Clash SHA-256 stayed
  `cc928a5d6dec55f4e6b0168e5e926d96abf813290d9abe846ea7afac1f364e59`.

The current worktree has uncommitted production-baseline and monitor changes;
no commit, merge or push is implied by this deployment. Screenshots and HTTP
acceptance evidence remain in `/tmp/opencode/ttft-dashboard-acceptance`.

### Stable monitor release and pause reaping fix (2026-11-27)

The initial stable pause release was
`~/.local/share/ttft-egress-monitor/releases/8f0153a-pause1`, based on
`origin/main` `8f0153a` plus the reviewed pause-reaping fix. The monitor now runs
from `releases/98fc23e` through the `current` symlink; its 36-file
`release-manifest.json` matches `origin/main` `98fc23e`, including paused-worker
Nebula state and browser renewal. The unit's `WorkingDirectory` remains the
stable `current` path, not a removable worktree. Raw records, cycle claims and
indexes remain under `~/.local/share/nim-openai-lab/ttft-lab/continuous` and
were neither copied nor moved. Both stable snapshots remain available for
rollback.

The deployed pause behavior had a separate defect: the controller waited on
the pause event before reaping completed probe tasks. An in-flight probe could
finish normally, but its record, slot state and worker removal stayed pending
until resume. The loop now always reaps finished probes first and pauses only
before claiming or starting another slot. Existing sampling limits, the 90-second
probe deadline, sent-request no-retry policy and success-rate denominator are
unchanged.

Verification at deployment:

- **385 pytest tests passed**, including the new regression test that pauses a
  monitor while a probe is active and requires the completed record to persist
  without starting the next pending slot. Ruff, Python `compileall` and
  `git diff --check` passed.
- Live acceptance paused the first probe of cycle `20261127T010000Z`. The probe
  completed in 62.917 seconds and was persisted while paused
  (`attempt_id 60422ab0-d6ff-4366-941f-e10bfc1e5f96`, success, 20 completion
  tokens); no next slot started; resume then continued with 35 pending slots.
- The monitor restarted as the stable release at 08:59:54 with no probe active.
  It is active on loopback 21043 with `NRestarts=0`; the previous release
  `8f0153a` and earlier releases remain available for rollback.
- Production `nim-dashboard` stayed active; its monitor page and proxy returned
  HTTP 200, and the production dashboard/Clash hashes remained unchanged.

The pause fix was pushed as `3e001b3`, followed by `98fc23e` for paused-worker
Nebula state and browser renewal. While constructing `3e001b3` from an existing
index, 14 historical experiment files under `reports/ttft-lab/raw/` were
unintentionally included. Remote history is preserved: a subsequent ordinary
cleanup commit removes those files from the current tree and ignores that
artifact directory without deleting their local copies. No force-push or
history rewrite is used. This cleanup changes no monitor source and therefore
does not require a service restart or a new runtime release.

At the cleanup checkpoint, all 36 deployed source hashes matched `origin/main`
`98fc23e`; the formal monitor and production dashboard were active. Cycle
`20261127T030000Z` completed with 36 distinct nodes and no running claim. An
offline read found 5,073 raw monitor records and 4,444 sent requests, all with
unique attempt IDs. These are checkpoint observations, not immutable totals.
Production dashboard/Clash configuration and the independent raw data were not
changed by the cleanup.

## Reproduction

```bash
cd .worktree/ttft-lab
LAB=$HOME/.local/share/nim-openai-lab/ttft-lab
WS=$(cat "$LAB/instances/lab-kimi/ph-chrome.ws")
PYTHONPATH=. python3 scripts/ttft_lab_bench.py \
  --ws "$WS" --proxy http://127.0.0.1:7897 \
  --out "$LAB/results/single.jsonl" --mode single
PYTHONPATH=. python3 scripts/ttft_lab_watch.py \
  --out "$LAB/results/passive_ttft.jsonl" --duration 1800
```

## Environment notes

- Production `nim-lifecycle`, `nim-router`, `nim-dashboard` stayed active.
- Production `8000-8003` stayed healthy throughout.
- The initial lab processes were stopped after that run. The separate
  geographic experiment owns its own processes on 21031/21033/21034/21035
  only while it is running.
- The worktree and raw results are left in place for review; nothing was
  merged into `main`.
