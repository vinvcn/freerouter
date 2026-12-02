# Isolated Playground Images provider

This worktree provides a separate OpenAI-style image API and management UI. It
never attaches to the production text router, production Chrome, production
Clash listener, or systemd services.

## Capability matrix (live acceptance, 2026-11-27)

| Public model | Generate | Edit NVIDIA reference | Arbitrary local image |
| --- | --- | --- | --- |
| `playground-image/black-forest-labs/flux-3-image-klein` | Verified | Verified, `reference=0..3` | Not exposed; explicit `capability_unsupported` |
| `playground-image/black-forest-labs/flux.2-klein-4b` | Verified | Verified, `reference=0..2` | Not exposed; explicit `capability_unsupported` |
| `playground-image/qwen/qwen-image` | Blocked upstream | Blocked upstream | Blocked upstream |
| `playground-image/qwen/qwen-image-edit` | Blocked upstream | Blocked upstream | Blocked upstream |

The two Qwen URLs currently render only their respective Model Cards: no image
composer, hCaptcha widget, or Preview function id is available. They remain in
`/v1/models` with `available: false`; generation returns `model_unavailable`.
The main management UI shows only the two verified FLUX models and creates no
Qwen diagnostic pages. The provider does not substitute another model or reuse
the stale FLUX-shaped Qwen spec.

## systemd production-readiness design

The [systemd production-readiness runbook](image-systemd.md) documents the
render-only eight-unit design, independent key/state/runtime ownership,
passive monitoring, retention policy, rehearsal gates, and rollback. It does
not install or start production units. Use the existing isolated launcher below
unless a separate installation and rehearsal has been explicitly authorized.

## Run the isolated node

From an Images worktree, assign a port base within that worktree's claimed
range. The default remains `21480`, preserving the original isolated runtime.
The versioned `nvidia-image-provider-vcs` checkout owns `21240-21269`, so use:

```bash
NIM_IMAGE_PORT_BASE=21240 python3 scripts/image_node.py start
python3 scripts/image_node.py status
python3 scripts/image_node.py stop
```

`NIM_IMAGE_PORT_BASE` must leave room through offset 29. It is read only by
`start`; `status` and `stop` continue to use the recorded process ownership.

`start` is fail-closed when the recorded node is already running. The default
two-worker stack creates:

- two mihomo processes, each pinned only to `🇭🇰 Hong Kong丨02`;
- one shared Xvfb display and two worktree-owned Chrome instances;
- two ready FLUX contexts per worker, four FLUX pages in total, and no Qwen
  diagnostic contexts;
- two worker API processes, each with its own single-task lock;
- one frontend API process with parallelism 2 and a bounded waiting queue of 16.

Set `NIM_IMAGE_WORKERS=1` before `start` to use the single-worker fallback. The
HTTP API remains synchronous: a response is held until generation completes or
fails. Independent workers execute two requests at the same time; additional
requests wait for a worker rather than merely being submitted concurrently and
then serialized behind one browser lock.

Listeners are loopback-only. The table shows the original default base and the
VCS base; these are two alternative layouts, not a claim that both stacks run.

| Purpose | Default `21480` | VCS `21240` |
| --- | --- | --- |
| Frontend API and management UI | `21480` | `21240` |
| Global-dashboard preview | `21481` | `21241` |
| Worker 1 API | `21484` | `21244` |
| Worker 2 API | `21485` | `21245` |
| Worker 1 independent Hongkong 2 mixed proxy | `21482` | `21242` |
| Worker 2 independent Hongkong 2 mixed proxy | `21486` | `21246` |
| Worker 1 / 2 proxy controllers | `21483` / `21487` | `21243` / `21247` |
| Worker 1 / 2 Chrome CDP | `21509` / `21507` | `21269` / `21267` |

The optional preview browser lane uses base+28 (`21508` by default, `21268` for
VCS); it is not a worker and must not be adopted. Proxy credentials are copied
only into ignored per-worker files under `.tmp/egress/` (mode `0600`). The source Clash configuration is read but never
modified or reloaded. No production listener is reused.

Generated files, Chrome profiles, metrics, desired model states, logs, and
process ownership records live under `.tmp/`; these runtime artifacts are not
tracked in Git.

## Standalone and global management UI

Open the frontend (`http://127.0.0.1:21480/` by default,
`http://127.0.0.1:21240/` for VCS) and enter the key from `.tmp/image-api-key` to
unlock the standalone management UI. The browser exchanges it for an HttpOnly,
SameSite=Strict session; model data, metrics, controls, generation, and generated
file downloads accept either that session or the local bearer key. Unauthenticated
file requests return 401. Cross-site generation/edit/control requests are rejected.

The same shared template is rendered in two explicit modes:

- standalone: empty API prefix and `EMBEDDED=false`, with the local-key login;
- global `/images`: `/images` API prefix and `EMBEDDED=true`, with no key prompt.

The global dashboard exposes only allowlisted routes. When
`NIM_IMAGE_CLIENT_KEY_FILE` is set, every `/images` page, API, generation,
control, and download request requires that separate client key via Bearer or
browser Basic authentication; the file must be a non-symlink regular file owned
by the service user with no group/other permissions. The upstream Images key
remains server-side and is never used as the browser credential. Keep this
shared-image trust domain restricted to authorized users. It proxies `/api/state`,
`/metrics`, `/api/resources`, `/v1/models`, generation, predefined-reference
editing, and model controls to the fixed loopback Images provider. It injects
the local key server-side, never forwards browser cookies or arbitrary upstream
paths, does not expose `/health` or `/api/session` through `/images`, and rewrites
returned image URLs to `/images/v1/images/files/{name}`. Passive polling uses
only state/metrics/resources so it does not wake frozen pages through `/health`.

For an isolated global-dashboard preview in this worktree:

```bash
NIM_DASHBOARD_PORT=21241 \
NIM_IMAGE_URL=http://127.0.0.1:21240 \
  python3 scripts/nim_dashboard.py
```

Then open `http://127.0.0.1:21241/images`. This command is a preview, not a
production `8010` deployment. `NIM_IMAGE_URL` must point to this stack's Images
frontend, never the original preview; `NIM_IMAGE_API_KEY_FILE` defaults to this
worktree's `.tmp/image-api-key`.

## API

The management page includes copyable cURL, Python, and OpenAI SDK examples.
They use the current page origin and API prefix automatically: `/v1` on the
standalone port and `/images/v1` through the global dashboard. Standalone
examples use `NIM_IMAGE_API_KEY`; global proxy examples rely on server-side
authentication and never embed the key in the page.

The default stack generates a local bearer key in `.tmp/image-api-key` (mode
`0600`). The legacy launcher passes the key to provider processes via the
environment; it is not printed in process arguments or status output. Direct
launches and the systemd design may instead use `--local-api-key-file PATH` or
`NIM_IMAGE_API_KEY_FILE=PATH`, keeping the key itself out of process arguments
and unit environment assignments. Empty/unreadable files and simultaneous key
sources fail closed. The [systemd runbook](image-systemd.md) covers ownership,
permissions, and independent per-worker state directories.

```bash
NIM_IMAGE_API_KEY="$(cat .tmp/image-api-key)"
export NIM_IMAGE_API_KEY

curl -s http://127.0.0.1:21480/v1/models \
  -H "Authorization: Bearer $NIM_IMAGE_API_KEY"
curl -s http://127.0.0.1:21480/health \
  -H "Authorization: Bearer $NIM_IMAGE_API_KEY"

curl -s http://127.0.0.1:21480/v1/images/generations \
  -H "Authorization: Bearer $NIM_IMAGE_API_KEY" \
  -H 'content-type: application/json' \
  -d '{
    "model": "playground-image/black-forest-labs/flux.2-klein-4b",
    "prompt": "A ceramic fox on an oak table",
    "size": "1024x1024",
    "steps": 4,
    "response_format": "url"
  }'

curl -s http://127.0.0.1:21480/v1/images/edits \
  -H "Authorization: Bearer $NIM_IMAGE_API_KEY" \
  -H 'content-type: application/json' \
  -d '{
    "model": "playground-image/black-forest-labs/flux-3-image-klein",
    "prompt": "Make it a winter night",
    "size": "1024x1024",
    "steps": 16,
    "reference": 0,
    "response_format": "url"
  }'
```

Also available: `GET /metrics`, `GET /api/resources`, `GET /api/state`,
`POST /api/models/action`, and `GET /v1/images/files/{name}`. Set
`NIM_IMAGE_API_KEY` when running `nim_openai.image_main` directly to require a
local bearer key. The default stack generates and requires this key and binds
to loopback. Without a configured key, both login and direct API access fail
closed with 401; this is not an unauthenticated development mode.

Only `n=1` is supported. Use `reference`, not `image`, for verified editing.
Passing an arbitrary local image fails closed until the hosted path actually
exposes and verifies upload support. No login or CAPTCHA bypass is attempted;
each request mints a fresh token in the model's own browser context. A transient
page-navigation/token failure or NVIDIA token rejection causes one page
revalidation and a fresh-token retry within the same worker lock; a second
failure is returned to the caller. At most two upstream attempts are made.

The waiting queue is bounded at 16 in both single- and dual-worker modes, and
the request deadline includes waiting time. A distributed client timeout returns
504 without pretending that the worker stopped: its lock and running/active
metrics remain until the forwarded request actually finishes. `client_timeouts_total`
records this separately from the worker's final success/error outcome. An HTTP
disconnect cancels the caller and releases a queued slot; an already-forwarded
worker still records its eventual real outcome. Caller cancellation does not
record a success or service failure.

A worker connection failure (`httpx.ConnectError`) releases that worker's lock
and retries once on an untried healthy worker. The request is settled only once.
Ambiguous response failures such as `httpx.ReadError` are not retried, to avoid
duplicate generation. The watchdog marks failed workers and returns them to the
candidate set after a successful state poll.

`active_requests` is running plus waiting work. Use `running_requests` and
`waiting_requests` to distinguish execution from the queue. `queued_total` is a
cumulative counter, not the current queue depth. Model controls affect that
model on every worker and reject changes while work is active. If a later worker
fails, already-applied workers are restored to their prior desired state; a
rollback failure returns `worker_control_inconsistent`.

Frontend and worker metrics use separate files. The launcher opts the frontend
into legacy-summary inheritance; workers never inherit that summary. Manually
running multiple independent providers over one output directory requires a
unique `--node-label` for every worker instance. Per-model latency windows retain
at most 200 samples.

`probe_image_playgrounds.py` refuses any existing matching page instead of
reusing, focusing, or closing it. It creates and cleans up only its own browser
context. Use a dedicated isolated Chrome with no matching production tabs.

## Resource controls

The browser adapter pauses only the observed Nebula rAF chunks and leaves other
rAF callbacks alone. Requests wake frozen pages; idle pages freeze after 120
seconds. Passive dashboard reads do not inspect or wake pages. Each worker
exposes its own API process and owned Chrome process tree on `/api/resources`.
The frontend aggregates **frontend API + every worker API + every worker-owned
Chrome**, so the same Chrome is not counted once locally and again remotely.
These measurements exclude unrelated processes, NVIDIA quota, and text-provider
TPS/Tokens.

Memory is reported in MiB using three distinct Linux process-tree measurements:

- **PSS**: proportional set size; shared pages are apportioned between their
  sharers, making it the preferred estimate of physical memory attributable to
  the complete Images stack;
- **USS**: unique set size; private memory only, excluding all shared pages;
- **RSS**: resident set size; includes shared pages in every process that maps
  them and therefore overstates the sum for multi-process Chrome.

A dedicated low-frequency thread samples `/proc` every five seconds and
publishes cached snapshots; HTTP reads never perform the memory scans on the
synchronous event loop. Sampling starts only after provider startup and page
adoption have completed. The first sample then establishes a process baseline
and is not recorded as a peak; subsequent complete samples are retained.
Incomplete local samples do not advance history or lifetime peaks, and their
current totals are withheld rather than presenting a partial sum as complete.
The UI shows current PSS/USS/RSS, per-component details, and peaks retained since each
process started. For the dual-worker frontend, `peak_*` is the sum of each
component's lifetime maximum, **not** a simultaneous whole-stack historical
peak; `peak_scope` and the UI state this explicitly. The frontend contributes
only its own API component's peak, not its local API+both-Chrome aggregate
peak, so worker Chrome trees are never counted twice. On both worker and
frontend snapshots, `complete: false` and `errors` indicate missing process
trees or sampling failures. Stale samples after a polling failure are explicitly
incomplete; missing measurements are not presented as a complete zero-memory
total. Its history is intentionally empty because summing
independent worker histories would fabricate a time-aligned series. Resource
polling never calls `/health` and does not wake frozen pages.

The earlier single-worker 30-second process-tree sample measured 1.266% of one
CPU with idle active pages (Nebula paused) and 0.866% with both FLUX pages
frozen, a 31.6% reduction in that run. This is a small historical sample, not a
guaranteed saving or a measurement of the current two-Chrome stack. The image
composers had no active Nebula canvas; no separate Nebula-only saving is
claimed.

## Tests

```bash
python3 -m pytest -q
ruff check .
```

Final full-suite result: **551 passed**; Ruff passed. Generated images and
runtime acceptance artifacts are intentionally excluded from this repository.
