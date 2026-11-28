# Playground Images acceptance — updated 2026-11-28

Worktree: `nvidia-image-provider`  
Environment: isolated local stack; no production router, Chrome, proxy, or
systemd integration.  
Standalone API/UI: `http://127.0.0.1:21480`  
Isolated global-dashboard preview: `http://127.0.0.1:21481/images`  
Egress: two independent mihomo listeners `127.0.0.1:21482` / `21486`, each
pinned to `🇭🇰 Hong Kong丨02`.

## Current verdict

**PASS for the two FLUX models, two-worker parallel provider, standalone UI,
and restricted global-dashboard integration. Both Qwen models remain BLOCKED
upstream and are not shown in the main UI. Arbitrary local-image editing is not
claimed.**

| # | Current criterion | Result | Evidence |
| --- | --- | --- | --- |
| 1 | Two verified FLUX models with truthful capability boundaries | PASS | `failure-paths.json`, capability checks in `global-ui/desktop.png` |
| 2 | Four simultaneous synchronous requests execute on two independent workers; excess work queues | PASS, post-fix 4/4 | [`parallel-2/`](parallel-2/README.md) |
| 3 | Global `/images` real generation, URL rewrite, proxy preview, desktop/mobile UI | PASS | [`global-ui/`](global-ui/README.md) |
| 4 | Standalone template rendering, authenticated management UI and Cookie-session generation | PASS | [`review-remediation/`](review-remediation/README.md) |
| 5 | Two Chrome instances, four FLUX contexts, per-worker controls and recovery | PASS | `.tmp` runtime checks summarized below; final `global-ui/final-state.json` |
| 6 | Qwen generation/editing | BLOCKED upstream | `qwen-image-diagnostic.png`, `qwen-image-edit-diagnostic.png`, `probe/` |
| 7 | Arbitrary local-image editing | NOT EXPOSED by verified hosted path | `failure-paths.json` |
| 8 | Accurate RSS/PSS/USS, two-worker resource aggregation and component peaks | PASS | [`resource-peaks/`](resource-peaks/README.md) |

The resource acceptance observed two real parallel generations and a
synchronized PSS maximum of **1299 MiB**. Its final post-fix idle snapshot was
**1001 MiB PSS / 824 MiB USS / 4469 MiB RSS**; the separately labelled sum of
non-simultaneous component maxima was **1337 MiB PSS**. See the resource report
for the different semantics and full evidence.

## Two-worker execution model and live result

Each worker owns a Chrome, CDP endpoint, Hongkong 2 egress, two FLUX contexts,
and a single-task lock. The frontend holds each HTTP request until completion,
runs at most two jobs simultaneously, and bounds the waiting queue at 16.
`active_requests` includes running and waiting work; `running_requests` and
`waiting_requests` separate the two states.

The initial successful acceptance submitted four requests simultaneously and observed:

- **4/4 success**, four unique images and verified SHA-256 hashes;
- peak `running=2`, `waiting=2`, and both workers busy;
- wall time **23.640 seconds** and mean client request duration **13.391 seconds**;
- final health HTTP 200 and no remaining active/waiting work.

After the code-review remediation, a fresh four-request run also passed **4/4**,
with the same `running=2` / `waiting=2` peaks, **14.330 seconds** wall time, and
zero final active work. See [`review-remediation/`](review-remediation/README.md)
for its separately preserved report; this is not a controlled speed comparison.

The first run was 2/4 because two initial hCaptcha token operations encountered
page-navigation/Promise failures. The fix revalidates the page and mints a fresh
token once within the same worker lock; it does not bypass hCaptcha, switch
models, or repeat an upstream generation indefinitely. See
[`parallel-2/README.md`](parallel-2/README.md) and the preserved first-failure
summary.

[`concurrency-4/`](concurrency-4/README.md) is the **old single-worker serial
baseline** (4/4, 21.465 seconds, pairwise batches), not the current behavior or
a controlled performance comparison. Different prompts and upstream conditions
mean no speedup ratio is claimed.

## Global dashboard integration

The global page uses the same template as the standalone UI, rendered with an
`/images` prefix. The global dashboard:

- keeps Images metrics separate from text TPS/Tokens;
- polls only `/api/state`, `/metrics`, and `/api/resources`, not `/health`;
- injects the Images key only on the fixed loopback upstream connection;
- allows only explicit state/metrics/resource/model, generation/edit/control,
  and generated-file routes;
- never forwards browser cookies or arbitrary upstream URLs;
- rewrites `images` and `data` URLs to `/images/v1/images/files/{name}`;
- hides Qwen and does not claim arbitrary local-image editing.

A real global-UI FLUX.2 request returned HTTP 200 and one 1024×1024 image. The
rewritten image URL returned HTTP 200; proxy bytes matched the backend file and
SHA-256 exactly. Desktop and 390px mobile screenshots were visually checked.
The final mobile root content width is 375px with no horizontal page overflow;
long request tables scroll inside their own containers and output hashes wrap.

See [`global-ui/README.md`](global-ui/README.md) for the five-criterion PASS
report, DOM/Network/backend evidence, and screenshots.

## Earlier real generation/editing evidence

The following single-worker results remain valid capability evidence, but their
UI/layout/process counts describe the older stack rather than the current two-
worker implementation.

| Task | HTTP | Elapsed | Dimensions | Bytes | Evidence |
| --- | ---: | ---: | --- | ---: | --- |
| FLUX.2 text-to-image | 200 | 4.677 s | 1024×1024 | 91,110 | `flux2-generate.json`, `images/flux2-generate.jpg` |
| FLUX.3 text-to-image | 200 | 4.751 s | 1024×1024 | 115,370 | `flux3-generate.json`, `images/flux3-generate.jpg` |
| FLUX.2 predefined reference 0 edit | 200 | 5.523 s | 1024×1024 | 194,102 | `flux2-edit-reference0.json`, `images/flux2-edit-reference0.jpg` |
| FLUX.3 predefined reference 0 edit | 200 | 7.140 s | 1024×1024 | 287,193 | `flux3-edit-reference0.json`, `images/flux3-edit-reference0.jpg` |
| FLUX.3 generation submitted from management UI | 200 | 4.816 s | 1024×1024 | 81,780 | `ui-dom.json`, `images/flux3-ui-generation.jpg` |
| Final FLUX.2 authenticated generation after earlier lifecycle fixes | 200 | 7.710 s | 1024×1024 | 113,511 | `final-generation.json`, `images/final-flux2-authenticated.jpg` |

All listed images were decoded and visually checked. Files in `images/` were
copied from the worktree output directory; their hashes were recomputed and
match the API metadata. `artifacts.json` is the machine-readable index.

## Lifecycle, metrics, and isolation

- `image_node.py` owns two mihomo processes, one Xvfb display, two Chrome
  instances, two worker APIs, and the frontend by PID, process start time,
  working directory, and ownership token.
- Full two-worker stop/start succeeded. Four FLUX pages were recreated and both
  worker health checks returned 200. Qwen pages are not created.
- Cross-worker Disable, Enable, and Retry/Rebuild were exercised for FLUX.3;
  FLUX.2 state was unchanged. Control requests reject changes while work is
  active.
- Legacy frontend metrics are inherited before the first new write; worker
  metrics remain separate. The observed legacy file with 8 requests / 6 successes
  / 6 images was preserved and displayed after the fix.
- NVIDIA page reloads clear DOM ownership markers. Adoption accepts only a
  matching marker or exact registered target/context pair, never a URL alone.
  Stale pages are reloaded and checked for a real composer/widget before token
  use.
- Unauthenticated API reads return 401; cross-site generation/control requests
  return 403. The standalone browser exchanges the key for an HttpOnly session
  and clears the password input.
- Unknown arbitrary-image uploads are rejected before browser/token use with
  `capability_unsupported`.

## Qwen limitation (upstream, not a hidden fallback)

Both live Qwen pages render their respective, correct Model Cards. Neither
exposes an image composer or hCaptcha widget; the inspected public metadata has
no Preview function id. `/playground` is not a valid alternate route.
Consequently both models return HTTP 503 `model_unavailable` and remain in the
API catalog with `available: false`. The provider never routes these calls to
FLUX or to the stale FLUX-shaped Qwen schema. Current startup does not create
Qwen diagnostic contexts and the main UI does not show Qwen.

## Historical Nebula and idle CPU sample

Targeted rAF instrumentation matched only the verified Nebula chunks and left
other rAF callbacks on the native path. On these image composers there was no
active Nebula canvas; Nebula callback deltas were zero in both native and paused
20-second windows. **No Nebula-only CPU saving is claimed.**

The earlier one-Chrome 30-second sample measured 1.266% of one CPU with idle
active pages and 0.866% with both FLUX pages frozen (31.6% reduction in that
run). It is a small historical measurement, not a promised saving or current
two-Chrome resource baseline. See `nebula-cpu.json` and `idle-cpu.json`.

## Verification

- Baseline before image changes: 299 tests passed.
- Current full suite: **385 tests passed**; `ruff check .` passed.
- Standalone and embedded dashboard JS passed `node --check`; both render modes
  have no unresolved template placeholders.
- Final health was 200, with four enabled FLUX page contexts across two workers
  and `running=0`, `waiting=0` (`review-remediation/final-metrics.json`).
- Cookie-authenticated standalone generation and image preview were verified
  end-to-end; unauthenticated image download returns 401
  (`review-remediation/standalone-generation.json`, `image-auth-and-hash.json`).
- Credential-pattern scan of source and JSON evidence from the earlier review
  found no NVIDIA API keys, bearer tokens, or private keys. New UI evidence
  contains no local image key or session cookie.
- Raw public specs, hCaptcha material, Chrome data, proxy configuration,
  process logs, and provider metrics remain in ignored `.tmp/`, not committed
  as evidence.

## Cleanup / retained state

The isolated stack is left running for user inspection at
`http://127.0.0.1:21480`; the global preview remains at
`http://127.0.0.1:21481/images`. Stop the Images stack with:

```bash
python3 scripts/image_node.py stop
```

No production resources were installed or removed. Acceptance images and this
report are intentionally retained. Worktree teardown, port release, and
credential-bearing `.tmp` deletion were not requested and were not performed.
