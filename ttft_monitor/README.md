# Isolated TTFT egress monitor

`ttft_monitor` is a read-only geographic egress measurement service. It owns
only its dedicated Mihomo, Chrome profiles and runtime data. It never writes
production routing, production Clash/NIM configuration or production systemd
units. There is no route-selection callback: any future consumer must pull the
loopback API and remain responsible for its own decisions and rollback.

## Layout

- `config.py`: fixed schedule, loopback ports, retention and read-only node discovery.
- `monitor.py`: durable cycle scheduler, complete-stream probes and candidate selection.
- `dashboard.py`: loopback dashboard and sanitized state/candidate/detail APIs.
- `systemd/`: the user-service template; no production unit is installed or changed.

The old `scripts/ttft_continuous.py` and dashboard module remain forwarding
compatibility entry points. Existing raw JSONL, cycle IDs and API shapes are
unchanged.

## Run and inspect

For the deployed service, run commands from the stable `current` directory. For
source development, run them from the repository worktree instead:

```bash
cd ~/.local/share/ttft-egress-monitor/current
python3 -m ttft_monitor prepare  # only on a new runtime or deliberate reconfiguration
python3 -m ttft_monitor serve
python3 -m ttft_monitor status
python3 -m ttft_monitor pause
python3 -m ttft_monitor resume
python3 -m ttft_monitor stop
```

Dashboard: `http://127.0.0.1:21043/`.

`pause` stops claiming or starting new slots. Probes already in flight continue
to their normal deadline, and their completed records are still persisted while
paused. `resume` then continues the remaining pending slots. Pause does not
cancel an active NVIDIA request; use a service stop when cancellation is the
intended operation.

```text
GET /api/state
GET /api/best?count=3&profile=interactive
GET /api/best?count=3&profile=throughput
GET /api/best?count=3&profile=reliability
GET /api/node?name=<URL-encoded-node>&hours=6&tps=generation
GET /api/export.jsonl
```

The candidate service is advisory and read-only. It never changes a proxy.

## Main-dashboard read-only integration

`scripts/nim_dashboard.py` has a lightweight "线路检测" navigation link to the
separate `/egress-monitor` page. The main dashboard does not include the monitor
markup, script or data requests. `scripts/egress_monitor_page.html` and
`scripts/egress_monitor_panel.js` render only that page, showing the three
candidate profiles, primary/backups, watchlist and exclusions, all 36 nodes,
and cycle/lane status, with links back to the main dashboard and this full
diagnostic page. `/egress-monitor/diagnostics` provides the full cycle/node/lane
log and on-demand JSONL export. `/egress-monitor/node?name=...` provides one
node's time-window charts and last 20 attempts/errors, fetched only on opening
or changing that node page. None of these pages has pause, stop, route-switch
or configuration controls.

The main dashboard uses two narrow server-side GET proxies, not browser access
to the monitor's control API:

```text
GET /api/egress-monitor/state
GET /api/egress-monitor/best?count=3&profile=interactive
```

`NIM_EGRESS_MONITOR_URL` selects the monitor upstream and defaults to
`http://127.0.0.1:21043`. `state` accepts no query. `best` requires exactly one
`count` from 1 through 36 and accepts only one of the three profiles; unknown
or repeated parameters are rejected. `node` accepts exactly one node name,
`hours=1|2|6|12` and `tps=generation|end_to_end`; `export.jsonl` is fetched only
when explicitly requested. Monitor controls are never proxied. The monitor
overview requests only its two monitor APIs, never `/api/stats`; its
5-second state refresh stops with the page. An unavailable monitor produces a
localized 502/503 panel error while the main `/api/stats` API remains
independent.

Runtime data remains in
`~/.local/share/nim-openai-lab/ttft-lab/continuous`; raw retention is 30 days
and hourly-index retention is 90 days.

## systemd user service

`nim-xvfb.service` supplies only the already-authenticated `:99` display used
by the isolated Chrome profiles. The monitor has no dependency on the NIM
router, NIM API instances, production Clash or historical `21033` dashboard.

```bash
bash ~/.local/share/ttft-egress-monitor/current/scripts/ttft-monitor-systemd.sh
systemctl --user start ttft-egress-monitor.service
systemctl --user status ttft-egress-monitor.service
journalctl --user -u ttft-egress-monitor.service -f
```

The installer enables but deliberately does not start the unit. Stop any
manually started controller before starting systemd so two controllers never
own the same ports or cycle claims. Normal stop/restart persists cancellation
or restart interruption without retrying a sent NVIDIA request.

To render and validate without installing:

```bash
TTFT_MONITOR_UNIT_DIR=/tmp/opencode/ttft-monitor-unit \
  bash ~/.local/share/ttft-egress-monitor/current/scripts/ttft-monitor-systemd.sh \
  --render-only
systemd-analyze --user verify \
  /tmp/opencode/ttft-monitor-unit/ttft-egress-monitor.service
```

To disable the monitor without removing any data:

```bash
systemctl --user disable --now ttft-egress-monitor.service
```

This does not uninstall or stop any production service.

### Stable release directory and migration

The deployed source is independent of a removable worktree. Each release is an
immutable source snapshot under:

```text
~/.local/share/ttft-egress-monitor/releases/<revision>/
~/.local/share/ttft-egress-monitor/current -> releases/<revision>
```

A release contains `ttft_monitor/`, `nim_openai/`, `scripts/ph_chrome.py`,
`scripts/ttft_lab_bench.py` and the monitor systemd installer. These are source
files only: browser profiles, cycle claims, logs, raw JSONL and hourly indexes
are neither copied nor moved. They always remain under
`~/.local/share/nim-openai-lab/ttft-lab/continuous`. The unit's
`WorkingDirectory` is the stable `current` symlink; `nim-dashboard.service` is
not changed by a monitor release.

Create a release from a clean, verified source commit, then check imports and
read-only CLI status before changing the running service. If a deployment needs
verified uncommitted fixes, archive the base commit first, copy only the
reviewed paths and record the extra paths and hashes in a local release manifest;
never label that snapshot as the unmodified base commit. For example:

```bash
SOURCE=/path/to/source-worktree
REV=$(git -C "$SOURCE" rev-parse --short HEAD)
DEST=$HOME/.local/share/ttft-egress-monitor
RELEASE=$DEST/releases/$REV
mkdir -p "$RELEASE"
git -C "$SOURCE" archive HEAD \
  ttft_monitor nim_openai scripts/ph_chrome.py scripts/ttft_lab_bench.py \
  scripts/ttft-monitor-systemd.sh | tar -x -C "$RELEASE"
cd "$RELEASE"
PYTHONDONTWRITEBYTECODE=1 python3 -m ttft_monitor status
TTFT_MONITOR_UNIT_DIR=/tmp/opencode/ttft-monitor-unit \
  bash "$RELEASE/scripts/ttft-monitor-systemd.sh" --render-only
systemd-analyze --user verify \
  /tmp/opencode/ttft-monitor-unit/ttft-egress-monitor.service
```

Do not run two controllers concurrently. For a planned migration, pause the
running monitor through its loopback control endpoint and wait for its active
worker to finish before stopping the unit. Check that no persisted cycle slot
has `status: running`, render the unit against the new release, daemon-reload
and start once. Start paused for verification, check the existing cycle and
raw record counts, then resume exactly once. A controller restart may persist
an unfinished claim as `cancelled` or `interrupted`; neither is retried and
neither enters a success-rate denominator. Never force a completed slot back
to pending to resume a migration.

After a release passes verification, atomically replace `current` with a
relative symlink. Keep the previous release for rollback. To roll back, follow
the same pause/no-running-claim procedure, point the unit at `current` after
restoring the previous symlink, daemon-reload and start once. If the prior
release cannot be started safely, leave the monitor disabled; the production
dashboard remains independent and serves its localized monitor-unavailable
state. Raw measurement data must not be restored, duplicated or rewritten as
part of either path.

### Current release and history cleanup (2026-11-27)

The verified monitor release is `releases/98fc23e`, selected by `current`. Its
36-file source manifest matches `origin/main` `98fc23e`; it includes pause-time
probe persistence, thread-safe HTTP controls and paused-worker Nebula state.
The earlier `8f0153a-pause1` snapshot remains a rollback point. The follow-up
repository cleanup is documentation-only for the running service and does not
require a monitor restart or a new release.

Commit `3e001b3` accidentally added 14 local files under
`reports/ttft-lab/raw/` while creating the pause fix from a populated index.
A later ordinary commit removes those experiment artifacts from the current
Git tree and ignores that directory; it deliberately preserves both commits in
remote history. This is not a history rewrite or force-push, and it does not
delete the independent local experiment files. Continuous measurements remain
only in the runtime directory above, never in this report-artifact directory.
