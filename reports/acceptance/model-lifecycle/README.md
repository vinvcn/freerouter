# Playground model lifecycle — isolated acceptance

Date: 2026-11-21
Worktree: `.worktree/model-lifecycle` (branch `model-lifecycle`, base `67f9348`)
Port claim: `21150–21179`

## Isolation

- Production did not move: `8000–8003`, `8010`, `8011`, `7911–7914`,
  `9333–9336` and the systemd units were not used by this test.
- Test processes used ports `21150–21164` only.
- Browser profiles were copied to `/tmp/opencode/model-lifecycle-runtime`;
  production Chrome profiles and tabs were not opened or modified.
- The existing Clash listeners `17897–17900` were shared read-only. Clash
  was not restarted, reloaded or reconfigured.
- The test stack used a separate desired/status store and was stopped after
  the acceptance run.

## Results

### 1. Kimi four-exit bring-up

- Controller enabled Kimi from the isolated desired state.
- All four nodes started Chrome and a wrapper, created or adopted a model tab,
  completed a real streamed request, and passed the observation window.
- Final state: `ready`, four of four nodes ready.
- Router listed the automatic model and all four `@node` exits.
- Wrapper business counters were `requests_total=0` after the four control
  validation requests, proving `x-nim-control-probe: 1` isolation.

### 2. Kimi business traffic

Four concurrent streamed requests used the four pinned exits:

| Exit | HTTP | Completion | Wrapper requests |
|---|---:|---|---:|
| `@ph01` | 200 | `[DONE]` | 1 |
| `@vietnam01` | 200 | `[DONE]` | 1 |
| `@malaysia01` | 200 | `[DONE]` | 1 |
| `@thailand01` | 200 | `[DONE]` | 1 |

Router failure counters stayed empty and all inflight gauges returned to zero.

### 3. Step 5 enable and release

- Step 5 enabled while Kimi stayed ready.
- All four Step wrappers started, all four nodes passed real streamed
  validation, and the model reached `4/4 ready`.
- Four pinned Step requests all returned HTTP 200 with `[DONE]`.
- Disabling Step drained first, then removed all four Step wrappers and tabs.
- After release:
  - Step ports `21157–21160`: closed.
  - Step tabs: absent from every node.
  - Kimi wrappers `21153–21156`: still listening.
  - Node Chrome ports `21161–21164`: still listening.
  - Router: Step automatic and fixed names absent.

### 3.1 Runtime Step enable regression found and fixed

A later UI acceptance run enabled Step after Kimi was already running. Chrome
was started while Step was still disabled, so no Step tab existed; the
controller then started the wrapper before creating the tab and waited for a
health check that could never pass. All four nodes entered retry/blocked state
without exposing Step, while Kimi stayed healthy.

The repair order is now tab first, wrapper second:

```text
ensure node Chrome/CDP
→ ensure model context/tab + hCaptcha widget
→ start or restart wrapper
→ real streamed request validation
```

A missing tab is classified as a `tab` failure. A non-external validation
failure gets one fresh context attempt before retry backoff. After restarting
only the test controller, Malaysia and Thailand recovered automatically; the
two blocked nodes recovered through the retry action. Final state was Step
`4/4 ready`, with all four Step tabs present. Three of four concurrent pinned
requests succeeded; Malaysia hit one upstream timeout after about 5m23s, then
the same pinned exit succeeded in 2.2s. The single timeout did not degrade the
node, matching the three-failure policy.

### 3.2 Reverse-order lifecycle acceptance

With Step disabled and Kimi ready, Kimi was disabled. Both models then had no
wrapper, tab, Chrome or router entry; the shared runtime released completely.

Kimi was enabled again from cold state and reached `4/4 ready` in about
3m55s, with all four Chrome processes and Kimi tabs recreated. While Kimi
continued serving, Step was enabled again and reached `4/4 ready` in about
2m35s. Each node then had exactly two model tabs (Kimi and Step), all four
Kimi wrappers remained healthy, and the router listed both automatic names
plus all eight fixed exits.

This confirms the repaired tab-first order works both for a model added after
Chrome startup and for a full cold start.

### 4. Single-node crash recovery

The `ph01` Kimi wrapper was killed with `SIGKILL`.

Observed state transitions:

```text
degraded → ph01 retry_wait → starting_wrapper → validating → observing → ready
```

The node recovered in about 57 seconds, reused the existing Playground tab,
and the full model returned to `4/4 ready`. Other nodes were not restarted.

### 5. Full disable and shared resource release

Disabling the final model produced:

- `models: []` from `/v1/models`.
- No listeners on `21153–21160`.
- No Chrome listeners on `21161–21164`.
- No wrapper or `ph_chrome.py serve` processes for this runtime.
- Router lifecycle state: all managed models `disabled`.

The first disable run took about 96 seconds because the controller waited
for already-exited child processes. `_pid_alive` now treats zombie children
as dead, reaps them, and PID files carry a process start time plus process
group id. A second four-node Kimi run on the final code (including the PID
check, CDP `/json/version` probe and atomic state file) reached `4/4 ready`
and then disabled all four nodes in **6 seconds**, with no remaining worker
or Chrome listeners.

### 6. Controller-down router restart

The controller wrote `router-state.json` atomically. The controller was then
stopped and the router was restarted using only that file:

- `/v1/models` returned `[]`.
- Both models remained `disabled`.
- No lifecycle state was lost without a controller.

### 7. Dashboard

The real isolated dashboard at `http://127.0.0.1:21150/` rendered:

- One Kimi control row and one Step row.
- Four node chips per model with phase labels.
- Desired state (`期望启用` / `期望停用`).
- Enable/disable actions and blocked-node retry action.

The page JS posted `{"model":"playground/moonshotai/kimi-k3.1-pro","action":"enable"}`
to `/api/control/models` when the button was activated. The dashboard then
forwards the action to the lifecycle controller.

## Model restart action

The controller now supports a model-level restart operation: drain and
release the model, then re-enable it through the normal four-node readiness
path. Restart is accepted only for a `ready` or `degraded` model with no
other active operation, and has a 30-second backend cooldown. The dashboard
shows a restart button in each model card, freezes it unless the model is
ready/degraded and idle, and freezes enable/disable while an operation is
running.

Restart tests verify the full four-node recycle and the cooldown guard. It is
not a workaround for upstream NVIDIA 500/504 responses; the controller only
recreates local resources.

## Final review hardening

The final review found and fixed these release-blocking details:

- Once a versioned lifecycle state has been published, Router fails closed for
  absent models instead of treating them as legacy/unmanaged.
- Failure signatures use the normalized category, not the request stage, so
  captcha failures from stream and non-stream paths accumulate together.
- Bulk systemd installation no longer enables or restarts `node__model`
  wrappers; those remain owned by the lifecycle controller.
- The Chrome tab healer stops once a controller-managed page list exists.
- Drain uses one 120-second model deadline and no longer holds the node lock
  while polling in-flight requests.
- Router non-stream upstream errors are counted as errors in wrapper/server
  metrics, and cancellation paths release router inflight slots.
- Shared Chrome restart clears `preserve_tab` before rebuilding model tabs.
- Business-failure detection no longer consumes one of the three repair
  attempts; repair backoff now allows three actual failed repairs.

After these fixes, the test Router and Controller were restarted on the final
code while both models were ready. Both stayed `4/4 ready`; Router still
listed both automatic names and all eight fixed exits, and the persisted state
file carried `version: 1`.

## Automated checks

`./scripts/check.sh` passes: `159 passed`, ruff clean.

## Not covered

- Production migration or production service changes.
- Full machine reboot.
- Clash reconfiguration or restart.
- A real interactive CAPTCHA challenge (the isolated copies had valid login
  sessions; hCaptcha minting and streamed validation were exercised).
