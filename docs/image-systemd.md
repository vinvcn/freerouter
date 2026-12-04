# Images systemd production-readiness runbook

## Status and non-negotiable boundary

**Design and render-only implementation; not a production deployment.** This
manual does not authorize installing, enabling, starting, stopping, or
restarting any unit. `scripts/image-systemd.sh` supports only `--render-only`
and refuses the real user unit directory. No production unit is supplied by
this change.

The Images service remains separate from the text router on `8010`, the
original preview on `21480/21481`, production Chrome, production proxy, and
production systemd. The VCS rehearsal allocation is **21240–21269**; display
`:13` and all runtime files are independently owned. Do not reuse the legacy
runtime or its key, Chrome profiles, page registries, or state.

Do not reduce the design to one Chrome, one page, or one worker. Do not kill a
production browser to save memory. The two-worker lock, cancellation, timeout,
late-result accounting, and idle-freeze lifecycle are unchanged.

## Unit graph and intended lifecycle

There are eight units, not eight independent production entry points:

| Unit | Purpose | Direct lifecycle dependencies |
| --- | --- | --- |
| `nim-image-xvfb.service` | Private display `:13` and Xauthority | `PartOf` frontend; start-post starts both Chromes |
| `nim-image-mihomo@{1,2}.service` | Per-worker Hongkong 2 egress | `PartOf` frontend; start-post starts same-index Chrome |
| `nim-image-chrome@{1,2}.service` | Per-worker persistent Chrome and two FLUX contexts | `PartOf` frontend; `BindsTo` Xvfb and same-index mihomo; start-post starts same-index worker |
| `nim-image-worker@{1,2}.service` | Single-task browser API | `PartOf` frontend; `BindsTo` same-index Chrome |
| `nim-image-frontend.service` | Bounded queue and two-worker dispatch | `Wants` both workers; `After` both |

Intended behavior, **to be proved by rehearsal rather than inferred from unit
text**:

- Stopping the frontend propagates a stop to all seven children, including
  Xvfb. Restarting it also propagates to all children; `Wants` alone must not
  be mistaken for restart propagation.
- A mihomo or display loss stops the bound Chrome through `BindsTo`;
  Chrome loss stops its bound worker. The proxy is mandatory, so this chain
  must not silently fall back to a direct network connection.
- A worker failure does not bind or stop the frontend or the other worker. The
  existing frontend watchdog can exclude the failed worker; connection failure
  failover semantics remain as documented in `image-provider.md`.
- Recovery follows the forward start chain after the owning process is ready:
  Xvfb `ExecStartPost` starts both Chromes; mihomo `ExecStartPost` starts its
  Chrome; Chrome `ExecStartPost` prepares the
  pages and then starts its worker. `Restart=on-failure` recovers an exited
  mihomo or Chrome; Xvfb and workers also use `Restart=on-failure` for their
  own unexpected exits. This avoids the destructive transaction seen when
  `Upholds` tried to start a worker while its bound mihomo still had a stop
  job queued. `BindsTo` handles dependency loss; `Upholds` is not used.
  Mihomo's clean SIGTERM is intentionally not restarted: `BindsTo` stops its
  dependent branch. Rehearsal must verify both directions of every
  failure/recovery transaction.
- All services use `KillMode=control-group`, `TimeoutStopSec=30`, and
  `SendSIGKILL=yes`. Chrome deliberately has no asynchronous CDP `ExecStop`:
  systemd synchronously terminates the whole owned cgroup and escalates after
  the stop timeout. No script may claim a clean browser exit without observing
  the main process and cgroup disappear.
- `PrivateTmp` is intentionally disabled: Xvfb and Chrome must share the host
  `/tmp/.X11-unix` socket. The independent display, Xauthority, runtime
  directory, and loopback-only listeners provide the isolation boundary.
  `image-xvfb-prestart.sh` is Images-only; the production
  `scripts/xvfb-prestart.sh` and `nim-xvfb.service` are unchanged. Xvfb and
  mihomo `ExecStartPost` commands wait for the owned X socket/proxy listener
  before starting downstream units.
- Only the frontend has `WantedBy=default.target`. If an installation is later
  approved, only that root is enabled. No `graphical-session.target` dependency
  is introduced.

`systemd-analyze --user verify` checks unit syntax and some static references;
it does **not** prove dependency transactions, Chrome cleanup, proxy recovery,
page health, or rollback.

## Render into a staging directory only

Run from an immutable candidate checkout after review. Paths embedded in unit
commands must not contain whitespace. Use an explicit staging unit directory
and an empty, independently owned runtime; do not install a unit that points
into a removable worktree for production.

```bash
export IMAGE_ROOT=/srv/nim-images/releases/CANDIDATE   # reviewed stable release
export IMAGE_UNIT_DIR="$IMAGE_ROOT/.tmp/systemd/user"
export IMAGE_RUNTIME="$IMAGE_ROOT/.tmp/systemd-runtime"
export NIM_IMAGE_PORT_BASE=21240                       # VCS rehearsal only
export NIM_IMAGE_DISPLAY=:13
export NIM_IMAGE_UNIT_DIR="$IMAGE_UNIT_DIR"
export NIM_IMAGE_RUNTIME_DIR="$IMAGE_RUNTIME"
export NIM_IMAGE_PYTHON="$IMAGE_ROOT/.venv/bin/python"
cd "$IMAGE_ROOT"
bash scripts/image-systemd.sh --render-only
```

The renderer:

1. Reuses `image_node.py`'s port layout and fixed Hongkong 2 egress selection,
   reads but never changes/reloads the source subscription, and writes two
   private mihomo configurations. `NIM_IMAGE_EGRESS_SOURCE` is an optional
   explicit source-path override for a controlled rehearsal fixture.
2. Creates an independent random local key at `IMAGE_RUNTIME/image-api-key`
   with mode `0600`, without printing it. An existing key is retained; a
   symlink, non-regular file, wrong owner, empty file, or group/other access
   fails closed.
3. Creates private output, browser, probe, and state directories. It never
   installs or reloads units. A unit directory equal to or under the real
   `~/.config/systemd/user` is rejected. Runtime/output paths and rendered
   unit files must be owned real directories/files, never symlinks.
4. Passes only `--local-api-key-file PATH`; the key is not in unit environment
   assignments or command argument values. `NIM_IMAGE_API_KEY_FILE` provides
   the same file-based source for a manually launched provider. The opened
   file must be owned by the service user, have mode `0600`, and not be a
   symlink. A simultaneous `NIM_IMAGE_API_KEY`/CLI key and key file,
   unreadable file, or empty file fails closed.

The three provider processes use separate `--state-dir` values
(`state/frontend`, `state/worker-1`, `state/worker-2`). Page registries and
metrics follow that directory, so worker restarts cannot overwrite frontend
or peer-worker desired state. All three intentionally share only the generated
image output directory. The legacy launcher remains on its original layout
when no `--state-dir` is supplied.

Before any later installation approval, review every rendered file, record the
release and hashes outside Git, check all claimed ports/display are unused,
and verify the stable release/runtime ownership. Rendering may create a new
local key even when no service starts; that is not evidence of readiness.

## Passive probe and alert policy

```bash
python3 scripts/image_probe.py \
  --base-url http://127.0.0.1:21240 \
  --key-file "$IMAGE_RUNTIME/image-api-key"
```

The probe reads **only** `GET /api/state`, `GET /metrics`, and
`GET /api/resources` with loopback HTTP, a five-second request timeout, and
`trust_env=False`. It never calls `/health` or `/healthz`, never sends CDP
commands, never focuses/wakes/reloads a page, and never generates an image.
It prints aggregate topology/resource values, not the key or page registry.

Default mode requires two workers, two distinct available FLUX models per
worker, enabled pages without cached page errors, no worker error, valid
non-negative activity metrics, and two complete worker resource snapshots. It
allows active/frozen-free pages because normal traffic is not an outage.
`--require-idle` additionally requires all activity counters to be zero;
`--require-idle --require-frozen` also requires 4/4 frozen pages. Both are for
an unused rehearsal stack, not production traffic monitoring. The frontend
`ExecStartPost` uses default mode, so ordinary in-flight work cannot make a
frontend crash recovery fail its startup probe; idle/frozen checks are separate
rehearsal commands.

The state endpoint is a passive cache refreshed by the frontend watchdog,
normally every five seconds. The resource endpoint is a passive, low-frequency
process-tree sample. A successful probe is therefore a **cached topology and
resource check**, not a live composer/CDP/egress transaction. Do not replace it
with `/health`: that would violate the passive boundary. Functional readiness
and real Hongkong egress require separately authorized rehearsal evidence. A
stopped mihomo does not appear in the frontend or worker process-resource
scope; cached page/worker state can therefore remain green after a clean proxy
exit. Alerting must also inspect candidate unit state and owned listener/socket
health. Do not present the passive probe as an egress-liveness check.

Recommended host alert rules, **not installed by this change**:

| Signal | Condition / timing | Action |
| --- | --- | --- |
| Frontend | Not `active`, repeated start failure, or probe fails for 3 consecutive 30-second checks | Page the operator; keep the original preview untouched |
| Degraded worker | Either worker has an error or is inactive for 60 seconds while frontend is active | Investigate that worker; do not restart the healthy worker |
| Page/session | Fewer than four distinct assigned pages, page error, or repeated token/session errors for 5 minutes | Review model availability/session state; no CAPTCHA bypass |
| Queue | `waiting_requests > 0` for 5 minutes, or repeated deadline/client timeouts | Stop admission/canary expansion; inspect latency and worker saturation |
| Resources | `complete:false`, missing process tree, or stale sample for 60 seconds | Treat measurements as unavailable, never as zero memory |
| Capacity | Baseline from rehearsal exceeded by 30% for 15 minutes, or host headroom below the agreed reserve | Stop rollout and reduce load through normal queue admission; never kill production Chrome |

Use errors and latency deltas between probes rather than alerting on a single
lifetime counter. `active_requests` is running plus waiting; inspect both
`running_requests` and `waiting_requests`. Aggregate `peak_*` sums per-component
lifetime maxima, not a simultaneous whole-stack peak. Worker history retention
is at most 900 samples (75 minutes at five seconds), with at most 120 returned;
frontend history is intentionally empty. Historical generation sampling
measured **1457.41 MiB PSS / 1252.82 MiB USS / 5356.05 MiB RSS across 39
processes**. This is not a current systemd capacity measurement and must not be
used as a host limit without a new rehearsal and an agreed headroom reserve.

`scripts/image_monitor.py` implements the passive stack checks, including all
candidate units and the frontend/mihomo/worker API loopback listeners. With a
`--state-file`, three identical consecutive non-healthy observations produce a
journal-only `alert` event; a recovery after an alert produces one `recovered`
event. The default manual invocation has no state file and performs one check.
No observation restarts a service, kills a process, wakes a page, or sends an
external notification.

`bash scripts/image-operations.sh --render-only` renders monitor and retention
service/timer files into a staging directory. The monitor timer runs every 30
seconds after a 60-second boot delay. The retention timer runs hourly and is
**dry-run by default**. `NIM_IMAGE_RETENTION_EXECUTE=1` at render time is the
explicit opt-in that adds `--execute` to the rendered retention service; review
that change separately before any installation. The renderer refuses the real
user unit directory and requires the existing private key; it never starts,
enables, or reloads anything. An isolated fixture render and retention dry-run
on 2026-12-02 found one expired fixture and deleted zero files; this is not a
production-output or timer-installation rehearsal.

Installation of either timer and a dry-run against the real candidate output
require separate authorization. Journal output is not active notification:
until an operator configures and tests a notification channel, nobody is
paged. External notifications and production alerting remain production gates.

## Logs, sensitive data, and retention

Read only the candidate units when authorized; never use a broad production
unit glob. `journalctl --user-unit=<candidate-unit>` retains logs under the
existing user-journal policy. This change does not add a log shipping service,
change system journal retention, or promise centralized log deletion.

Do not paste the key file, `Authorization` header, browser session cookie,
source proxy subscription, mihomo configuration, remote proxy URL with user
information, or CDP WebSocket URL into tickets, Git, reports, or alerts. Before
sharing a log, redact credential-shaped fields and remote endpoint credentials;
do not log request prompts or image bytes. Existing token logging reports only
length, not the token. The passive probe does not include error bodies or
secret files in its success output. A page error may include upstream/UI text,
so inspect it locally before export.

**Image retention policy:** generated images are private user output. Unless a
different written requirement applies, retain them for **24 hours**, then
remove them; do not keep images indefinitely as acceptance evidence. This is a
production-run policy. `scripts/image_retention.py` implements the deletion
boundary and defaults to dry-run. The render-only daily timer also defaults to
dry-run; installation and explicit execute rendering are separate gates.
Before production, record a dry-run against the exact generated-output
directory and prove the intended retention window. The tool rejects symlink
path components, traverses no subdirectories, verifies file identity, and
isolates candidates before unlinking so a concurrent replacement is not
deleted. Only complete `.jpg`/`.png` files older than the retention cutoff are
eligible. Temporary `*.tmp` files are not served and are outside this tool's
scope. Rollback does not delete images or keys implicitly.

Runtime state, keys, profiles, page registries, logs, probe output, and images
remain outside Git. Images, screenshots, and acceptance reports must not be
added to a PR. Store authorized rehearsal evidence in ignored local storage
with access restricted to the operator.

## Isolated rehearsal result — 2026-12-01

> Note (2026-12-03): "isolated" here refers to process/port isolation for the
> images stack. After the 2026-12-03 incident (a rehearsal Deploy applied to
> live user units — see `reports/incidents/2026-12-03-nim-stack-restart.md` in
> the main checkout), all `freerouter-release` deploys run in sandbox mode by
> default and never call `systemctl --user` unless the explicit
> `--live-systemd` interlock is set. That interlock is not human authorization:
> production changes must be run by a person in a separate session. Unit files
> are installed only under the configured install dir; the legacy live
> environment variable no longer enables this path.

A zero-generation rehearsal was authorized and completed in this worktree using
`21240–21269`, display `:13`, and the independent
`.tmp/systemd-rehearsal/runtime`. Candidate unit files were installed only for
the rehearsal and were removed afterward. Evidence is retained locally under
`.tmp/systemd-rehearsal/evidence/`; it is not part of the PR.

Passed current-candidate checks:

- eight units started; two workers owned two distinct FLUX pages each;
- repeated passive probes kept 4/4 pages frozen with zero active requests;
- root restart replaced all seven children, and root stop left no owned
  process, cgroup, listener, X socket, or lock;
- mihomo stop/recovery and SIGKILL rebuilt only the affected worker branch;
  frontend and peer-worker PIDs remained unchanged;
- Chrome and worker SIGKILL recovered their own branches without restarting
  the peer, proxy, or frontend;
- Xvfb SIGKILL cleaned its refused socket/dead-PID lock, restarted the display,
  and recovered both workers; frontend stayed active;
- both loopback proxies completed a non-generating HTTPS public-egress check;
- final rollback stopped and removed all candidate units, preserved runtime
  evidence, and left the original `8010`/`21480`/`21481` PIDs unchanged;
- generated image count remained **0** throughout.

The rehearsal initially falsified two designs. `Upholds` attempted a destructive
worker start while its bound mihomo had a stop job queued; replacing it with
`Requires` alone did not fail closed when a proxy disappeared. The final graph
uses `BindsTo` for dependency loss and forward `ExecStartPost` start chains for
recovery. Xvfb stale-file cleanup and its forward Chrome start were also added
only after the real failure exposed them. The final passing result does not
erase these earlier failed iterations.

A focused review rehearsal on **2026-12-02** revalidated startup, mihomo
stop/recovery, Xvfb SIGKILL recovery, frozen pages, and complete teardown after
moving stale-display handling to the Images-only prestart and adding listener
readiness waits. The original production prestart was restored byte-for-byte.
Key-file and rendered-path checks now fail closed on symlinks, ownership, and
permissions; non-default display selection and pre-egress-write symlink checks
have focused regression coverage. This rehearsal also generated **0 images**
and removed all candidate units afterward.

Observed complete zero-generation samples ranged from **1012.66 to 1643.60 MiB
PSS**, **873.50 to 1469.87 MiB USS**, and **4497.20 to 5484.91 MiB RSS**, with
**36–39 processes**. These are isolated rehearsal samples, not production-load
limits or a capacity approval.

## Authorized rehearsal plan — completed as described above

This is a checklist for a later, explicitly authorized **zero-generation**
run, confined to `21240–21269`, display `:13`, and the independent runtime.
It is not permission to execute it now. No request to generation/edit endpoints
is allowed.

1. Record the original `8010`/`21480`/`21481` listener identities and confirm
   that VCS ports and display are unused. Snapshot only candidate unit state;
   do not stop the original stack. Install the reviewed staging files only
   after separate approval, then `systemctl --user daemon-reload`.
2. Start only `nim-image-frontend.service`; capture start transactions for all
   eight units. Run the passive probe with `--require-idle --require-frozen`.
   Confirm four persistent FLUX pages (two distinct models per worker),
   independent proxies/profiles, and complete resource measurements. Do not
   interpret process existence as composer or egress correctness.
3. Verify intended stop/restart propagation: the root restart recreates all
   seven children; root stop leaves no owned Xvfb/mihomo/Chrome/provider
   process, cgroup, listener, X socket, or lock. Inspect actual cgroup and
   process identities, not merely `ActiveState`.
4. Fail one worker's mihomo. Prove that its Chrome/worker stop without direct
   egress, the peer continues its unchanged lifecycle, and the forward start
   chain recreates and readopts only the affected branch. Repeat for a
   Chrome crash and worker exit. Record frontend error-to-recovery timing and
   never issue a generation request.
5. Verify idle pages remain frozen during all probe/monitor polls. Capture
   PSS/USS/RSS and process counts before and after restart; establish new
   capacity baselines and disk/journal growth. Historical measurements are
   not a substitute.
6. Exercise the rollback below and verify the same no-orphan checks. Save
   redacted evidence outside Git, then leave the candidate stopped unless a
   separate instruction says otherwise.

Hongkong egress must be verified by an explicitly authorized, non-generating
network check through the owned proxy and compared with the configured route;
a proxy listening socket alone does not establish the required exit. If no
such check is authorized, record egress as unverified.

## Rollback and production gates

**Rehearsal rollback, after authorization:** stop only
`nim-image-frontend.service`; its `PartOf` children must stop. Confirm all
owned cgroups, listeners, processes, display socket, and lock are gone. Disable
only the frontend if it was enabled, run `daemon-reload`, and leave runtime
state/images intact for diagnosis. Remove rendered staging unit files only
after evidence is saved and ownership is rechecked. Never run a wildcard
`pkill`, kill a PID from an unverified file, restart production Clash, or touch
the original preview/systemd units.

**Production rollback:** no production switch exists in this change. Before a
future canary, document the exact routing/admission switch that disables new
Images traffic and restores the original path without changing `8010`, then
stop only the Images root after active work drains or reaches its documented
deadline. Preserve state and output; do not delete profiles or keys during an
emergency rollback. Verify the original listener identities again and record
rollback timing and orphaned-process results.

Production remains **blocked** until all of the following have current evidence:

- functional: dual-worker parallelism, four-page persistence, timeout/cancel
  accounting, freezing, and authorized generation acceptance;
- failure recovery: worker/Chrome/mihomo/Xvfb failures, restoration, and no
  duplicate or unowned processes;
- security: loopback/auth/session/origin behavior, private files, redacted
  logs, and independent runtime ownership;
- capacity: new systemd PSS/USS/RSS measurements, host reserve, disk and
  journal growth, and tested retention;
- reliability: restart/reboot recovery, bounded queue behavior, repeated idle
  cycles, and no unexpected page wakeup;
- operability: tested alerts, a real passive probe, readable runbook, and
  named operator ownership;
- rollback: exercised routing restore, stack teardown, no-orphan proof, and
  preserved production/original-preview identities.

A canary requires separate authorization after all gates pass. It is never a
consequence of rendering units or passing unit-file verification.
