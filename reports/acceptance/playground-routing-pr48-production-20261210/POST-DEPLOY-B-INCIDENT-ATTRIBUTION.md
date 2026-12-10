# PR48 post-deploy B incident — attribution and verdict

- Date: 2026-12-10 (incident 21:16:19–21:17:02 +08)
- Production release: `b46f6c6` (`/home/pc/services/nim-text/releases/b46f6c6`);
  `sha256` of its `nim_openai/router.py` equals `git show b46f6c6:nim_openai/router.py`
  (verified read-only).
- Method: read-only. Evidence from `observer/` (242 natural-window samples,
  router journal, wrapper logs). No config, restart, deploy, rollback, or
  traffic was produced for this investigation.
- Code references below are `b46f6c6` line numbers.

## Verdict

1. **Attribution: automatic race lanes.** Every wrapper request in the
   incident window matches a router race placement 1:1. There were **zero
   pinned `@node` client requests** and **zero direct wrapper clients**. The
   only unmatched wrapper request is a capacity-failover replacement lane.
   Probes are accounted separately (`probe_inflight`) and were not on the
   incident nodes at the queue moment.
2. **B has a real gap, not a load-bypass.** The queued work was admitted by
   `_select_race_lanes` because `_load` undercounted occupancy: lanes released
   at their race's win (A) leave `reserved` immediately, while their wrapper
   slot is freed later; if those lanes were dispatched after the last
   `/health` sample, neither term of
   `in_use + max(0, reserved - baseline)` counts them until the next sample.
   The 21:16:16 placements used a 2.7 s old sample, admitted three lanes onto
   a 5-slot wrapper that already held lanes from earlier races, and the sixth
   handler waited in the wrapper queue. This is automatic traffic, so it is
   in scope for B.
3. **A works on the router side.** Canary before/after winner selection:
   router reservations 16→12 and `losers_cancelled` +4 with the winner keeping
   one slot (observer report, A section); five post-token snapshots held
   4/12/12, so loser reservations are released at win, not at stream end. In
   the incident the router's per-node reservations were *below* wrapper
   `in_use` (e.g. hk01 r1/w5, hk04 r3/w5, hk05 r3/w5+1): A released losers
   promptly, but the *wrapper's* semaphore slot survives until the wrapper
   notices the disconnect (seconds here, and longer for capacity retries).
   That lag is the exposure B must model — it is not an A failure.
4. **C and D pass** (observer report), and the guard correctly stayed silent:
   max sustained wrapper queue was 40.45 s, below the 60 s rule; there were no
   queue timeouts and no cleanup failures.
5. **Production should stay on `b46f6c6`.** Rollback would restore the
   pre-PR behavior (losers holding all N slots for the whole generation, no
   wrapper-aware admission, no wrapper queue observability), which is
   materially worse. The residual B gap needs a targeted follow-up fix
   (proposed below), not a rollback.

## Evidence: placement ↔ wrapper-arrival match

Window 21:15:45–21:16:45. Placements parsed from
`observer/router-journal-window.log` (`playground race route ... instances=[...]`);
arrivals parsed from each wrapper's
`~/.local/share/nim-openai/instances/kimi-k3.1-pro-<node>/wrapper.log`
(`chat request req-... messages=... tools=...`). A placement matches an arrival
on the same node within ±2 s.

| node | placements | wrapper arrivals | matched | unmatched |
|---|---:|---:|---:|---|
| ph01 | 7 | 7 | 7 | 0 |
| vietnam01 | 7 | 7 | 7 | 0 |
| thailand01 | 6 | 6 | 6 | 0 |
| hk01 | 5 | 6 | 5 | **1** |
| hk02 | 7 | 7 | 7 | 0 |
| hk03 | 8 | 8 | 8 | 0 |
| hk04 | 6 | 6 | 6 | 0 |
| hk05 | 6 | 6 | 6 | 0 |
| jp01 | 7 | 7 | 7 | 0 |
| malaysia01 | 0 | 0 | 0 | 0 |

The single unmatched arrival is `hk01 req-7bed7e9a8555` at 21:16:00.562,
0.6 s after `hk01 req-28fb3a353a63` at 21:16:00.000, with the same payload
shape (`messages=282 tools=10`), and 6 ms after the router logged
`POST http://127.0.0.1:8007/v1/chat/completions "HTTP/1.1 503 ..."`. That is a
`_race_select_replacement` lane (`router.py:2196`), i.e. automatic race work
that goes through `_slot_free` and is counted in `_inflight`.

No pinned traffic: `grep -E "chat request req-[0-9a-f]+ model=[^ ]*@"`
over the full 10-minute router journal returns **0**.

The Kimi model probe in the window (`monitor probe route` at 21:14:48,
result `target=@hk02` at 21:16:11, TTFT 80 s) is a separate, accounted
reservation on hk02 (`_probe_inflight`) and is not part of the 21:16 queue
entries.

## Timeline

Router `/health` probes for the whole fleet (the sample every selection uses)
ran at `21:15:54.12, 21:15:59.98, 21:16:06.63, 21:16:13.55, 21:16:19.06,
21:16:24.14, 21:16:29.30`. Successes are cached 5 s, so the four races at
`21:16:16.229/.247` selected against the **21:16:13.55 samples** (age 2.7 s).

Four client requests at 21:16:16 (`req-f1357bd2f52f`, `req-76623c086703`,
`req-b1e24d8aeb87`, `req-e82bf364df9a`, all unpinned) started four races; their
placements put three lanes on **hk05** at the same instant (one lane per race,
distinct within each race — allowed by C):

```
21:16:16,229  [jp01, vietnam01, hk01, hk03, hk04]
21:16:16,247  [hk02, hk04, hk05, jp01, ph01]
21:16:16,247  [hk05, jp01, ph01, thailand01, vietnam01]
21:16:16,247  [thailand01, vietnam01, hk02, hk04, hk05]
```

hk05's wrapper arrivals in that second: `16.253, 16.253, 16.254` plus the
earlier `16:00.001, 16:03.359, 16:13.571` = **6 handlers for 5 slots**, so one
was queued; the wrapper mints tokens serially at `16.608, 16.938, 18.725`.

Observed samples (`observer/observations.jsonl`, per-node
`r`=router `inflight`, `w`=wrapper `queue.in_use`, `q`=wrapper `queue.queued`):

```
21:16:14.170  hk05 r2/w2
21:16:16.636  hk05 r4/w2  (health read may precede the 16.25x arrivals)
21:16:19.141  router_q 0 | hk01 r1/w5  hk02 r3/w5  hk04 r3/w5
                            hk05 r3/w5+1  thailand01 r3/w5
21:16:21.642  router_q 2 | hk05 r3/w5+1  jp01 r5/w3  ph01 r5/w3  vietnam01 r4/w4
21:16:26.742  router_q 0 | hk05 r2/w5+1  jp01 r5/w5+1  ph01 r5/w5+1
                            vietnam01 r4/w5+1  hk01 r1/w5  hk04 r3/w5
                            (hk02 r3/w4, thailand01 r3/w4, hk03 r3/w3)
21:17:04.576  aggregate wrapper queued 0 (drained; incident ≈43 s)
```

At 21:16:26.74, `jp01/ph01/vietnam01` each had a lane placed at
`21:16:23.557` (race `[vietnam01, jp01, ph01]`, arrivals `23.559/.560`) while
their wrappers were already at 5 slots: the sixth handler queued. The same
pattern repeats: the router's live reservations on a node are below the
wrapper's true occupancy because earlier lanes were released at their race
wins but had not yet disappeared from the wrapper.

## Why B undercounted (exact mechanism)

`router.py:961-985`:

```python
reserved = self._reserved(name)                # _inflight + _probe_inflight
in_use   = queue["in_use"]                     # last successful /health sample
baseline = self._wrapper_baseline.get(name)    # reserved at probe dispatch
return max(reserved, in_use + max(0, reserved - baseline))
```

The second term assumes every reservation made after the sample is still in
`reserved`. A cancelled race lane is released from `_inflight` by
`_release` (`router.py:2395`) at winner selection (A), but the wrapper keeps
its semaphore slot until it observes the disconnect — measured at seconds in
this incident (`r2/w4` at 21:16:09–11 on hk05, drained by 21:16:14; wrapper
capacity-error retries at 21:16:17.9/21.1/30.0 hold slots even longer). When a
baseline reservation is released that way, `reserved - baseline` loses it
even though the wrapper still runs it, and the estimate undercounts by
`min(live_post_sample, released_baseline)`. When a post-sample reservation is
released before the next sample, it is invisible to both terms.

hk05 at the 21:16:16.247 placements: the 21:16:13.55 sample reported
`in_use≈2` (the two lanes from 21:16:00.001/03.359) with `baseline=2`. Those
two had been released at their races' wins before 16.247 — the router held
only the 13.556 lane — yet the wrapper's `w2` sample at 16.636 shows released
lanes still holding slots; the 13.556 lane plus the new lanes were live
post-sample reservations. The
formula read `in_use(2) + max(0, reserved - baseline)`; with `reserved`
dropping to 1 after the two releases it estimated 2 (true 3) before the
first new lane, 3 (true 4) before the second, and 4 (true 5) before the
third — so the third was admitted although the wrapper had reached its
5-slot limit. The 21:16:19.06
sample then reported `in_use=5`, but the extra handler was already queued
inside the wrapper.

This is a **residual of the RC3 drift window**, not pinned/direct bypass:
`queued` is sampled every 5 s, and a lane can be admitted and released inside
that window while the wrapper still runs it. The guard's own telemetry could
not attribute it; the journals above do.

`_healthy_instances` (`router.py:883-928`) captures the baseline before
dispatch and drops stale concurrent gathers (B2 fix), so the sample age is the
remaining exposure, not the capture order.

## Secondary contributor: wrapper slot-release lag

The wrapper's request handler keeps its semaphore slot while:

- it retries upstream capacity errors (`hk05` log:
  `21:16:17.863 / 21:16:21.136 / 21:16:29.965 upstream capacity error (HTTP
  503); retry 1 in 0.5 s / 1.4 s / 0.6 s`) — the handler is pre-response, so a
  router disconnect does not cancel it through Starlette's streaming
  disconnect listener;
- a queued lane waits for a slot. `jp01/ph01/vietnam01` kept `q1` from
  `21:16:26.7` to `21:16:41.9 / 21:16:54.4 / 21:17:02.1` — the queued lane
  waits for a genuine slot and is then cancelled when its race winner appears
  elsewhere. That is why the incident lasted ~43 s with only `+1` queue wait
  per node.

## Counters and guard

- Wrapper `queue_waits_total` +1 on each of hk01, hk04, hk05, jp01, ph01,
  vietnam01 (+6 total); max aggregate `queued=4`; max router FIFO `queued_now=2`.
- No `queue_timeouts`, no `cleanup_failures`; metrics `errors_total` +2
  classified `client_cancelled`.
- Guard: max sustained wrapper queue 40.454 s < 60 s rule → `action: none` is
  correct for the deployed threshold. Settings unchanged (N=5, all, degraded).

## Confidence

| Claim | Confidence |
|---|---|
| All wrapper work in the window was automatic race lanes (one replacement; no pins/direct) | **High** — 1:1 placement match, 0 `@` requests, payload/probe evidence |
| B undercounted via post-sample released lanes | **High** — formula analysis + probe timestamps + per-sample `r<w` drift; exact lane-level release mapping inferred (releases are not logged) |
| A released loser reservations at win | **High** — canary counters and incident drift |
| Wrapper-side slot lag (capacity retries) extended the incident | Medium-High — log evidence, not per-request attribution |

## Proposed targeted fix (not implemented)

Count **gross reservations made since the sample dispatch**, not only the
live ones, until a fresh `/health` sample covers them. Per node:

- `reserve_seq[name]` increments on every slot reservation (`_choose_free`,
  `_race_select_replacement`, the probe reservation, and the pinned-request
  increment in `proxy_chat`);
- at probe dispatch store `mark[name] = reserve_seq[name]`;
- on a successful payload store (the generation-guarded newest gather),
  `sample_mark[name] = mark[name]`; wrappers without a `queue` block keep the
  router-only path;
- `_load`: `max(reserved, in_use + max(0, reserve_seq[name] - sample_mark[name]))`
  (equivalently `in_use@sample + all reservations made since the sample`), with
  the difference capped at `max_concurrency`;
- `_release` / `_release_probe` do not change `reserve_seq`, so a released lane
  cannot lower the estimate; rollback in `_race_rollback_selection` must not
  increment it (tentative lanes never reach a wrapper).

For hk05 at 21:16:16.247: `in_use=2`, `mark=2`, `reserve_seq=3` (the 13.556
lane) → load 3 → admit; load 4 → admit; load 5 → the third lane is refused.
The wrapper stays at 5 handlers (2 released-running + 1 live + 2 new) and the
queue never forms. The cost is a conservative ≤ one sample interval (5 s) for
lanes that completed since the sample.

Regression test sketch (real `RouterBackend`, fake `/health`):

```python
# cap 5; sample in_use=2 with two reservations
router._inflight[node] = 2
expire cache; await router._healthy_instances([...])       # baseline=2, in_use=2
router._release(node); router._release(node)              # lanes still in wrapper
router._inflight[node] = 1                                # one post-sample lane lives
admitted = 0
while router._choose_free([node], key, now) is not None:
    admitted += 1
assert admitted <= 2            # current code admits 4 -> wrapper would exceed 5
assert router._load(node) >= 5
# a fresh sample reporting the true occupancy clears the reservation debt
```

Also worth a wrapper-side follow-up (separate from PR48 B): short-circuit
`open_stream` retries when the client has disconnected (pre-response
`request.is_disconnected()` check) so cancelled lanes release semaphore slots
promptly. Out of scope for this router admission fix.

## Recommendation

- **Stay on `b46f6c6`.** No rollback: no timeouts, no failures, self-drained in
  ~43 s; A/C/D and the release are working, and rollback reintroduces the much
  larger RC1/RC2 waste.
- Open a follow-up PR with the released-lanes admission fix + regression tests,
  re-run the production acceptance B gate, and keep the guard in `--apply`
  mode. Do not lower the 60 s guard threshold before the admission fix: it
  would disable racing for a transient that the fix removes.
