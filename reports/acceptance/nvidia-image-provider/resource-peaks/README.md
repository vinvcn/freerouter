# Images resource and parallel-generation acceptance — 2026-11-28

Worktree: `nvidia-image-provider`. This is an isolated loopback preview, not a
production deployment. No additional images were generated after the two
requests documented below.

## Verdict

**PASS** for accurate current RSS/PSS/USS reporting, non-duplicated two-worker
aggregation, truthful component-peak semantics, real two-worker generation,
and standalone/global resource rendering. Qwen limitations and arbitrary-local
image restrictions are unchanged and are covered in the parent report.

## Accounting model

The complete current total is exactly:

> frontend API + each worker API + each worker-owned Chrome process tree

It does not add the frontend's local API+both-Chrome aggregate on top of the
worker totals. The frontend contribution to historical peaks is likewise only
its own API component. Missing or pending measurements produce `complete:
false`/`errors`; they do not become a complete zero-memory total.

- **PSS** apportions shared pages and is the preferred physical-memory estimate.
- **USS** counts private pages only.
- **RSS** counts mapped shared pages in each process and overstates a summed
  multi-process Chrome footprint.

Sampling runs on a low-frequency background thread after provider startup and
page adoption. HTTP handlers read cached snapshots. The first sample establishes
a baseline rather than a peak. Frontend `history` remains empty because worker
histories are not time-aligned. `peak_*` is the sum of each component's lifetime
maximum, **not a simultaneous whole-stack historical peak**.

## Real parallel generation

`run.json` records the completed, budgeted two-request run:

- FLUX.2 and FLUX.3 each returned one 1024×1024 JPEG successfully;
- both workers were observed running simultaneously;
- synchronized samples rose from **1163.62 MiB PSS** to a sampled maximum of
  **1299.00 MiB PSS**, then fell to **1251.35 MiB PSS** in the final recorded
  sample;
- both downloaded images were decoded, visually inspected, dimension-checked,
  and SHA-256 verified.

| Image | Content checked | Bytes | SHA-256 |
| --- | --- | ---: | --- |
| `parallel-1.jpg` | Blue glass cube beside brushed aluminum sphere | 57,942 | `f6b05f5b0ff6c1470389e9b3fe9283c3c55753f3ec2c7bdc30bec082e3b035a4` |
| `parallel-2.jpg` | Red paper crane on dark slate | 104,345 | `684a70018f7719f64a9389d00c32bacef9cd02a1361d4f54a1f21d43d6cd0637` |

The 1299 MiB value is the synchronized sampling maximum for that run, not the
sum of independent component maxima and not a guaranteed capacity limit.

## Final post-fix runtime

After the final full isolated stop/start, `final-resources.json` and
`final-components.json` were captured from all three APIs. At that instant:

| Measurement | Complete stack |
| --- | ---: |
| PSS | **1001.31 MiB** |
| USS | **824.04 MiB** |
| RSS | **4469.25 MiB** |
| Processes | **36** |
| Sum of component PSS maxima (not simultaneous) | **1336.6 MiB** |
| Sum of component USS maxima (not simultaneous) | **1087.7 MiB** |
| Sum of component RSS maxima (not simultaneous) | **4827.4 MiB** |

Exact current and component-peak sums were asserted. All four FLUX pages were
present and frozen, both workers were idle, and the process counts differ from
the earlier 37-process run because Chrome helper process lifetimes are dynamic.

Earlier intermediate readings around 2.5–2.8 GiB PSS are **rejected as aggregate
acceptance data**: the frontend was adding its local whole-tree peaks, which
already included both Chrome trees, to both workers' peaks. The corrected test
uses such an inflated local value explicitly and proves it is not reused.

## UI evidence

`ui-dom.json` records the real rendered values and component details for both
origins. Standalone authentication used a fresh HttpOnly session; the key was
not written to evidence. Desktop and 390px mobile checks both reported no
horizontal page overflow.

- `standalone-resources.png`, `standalone-mobile.png`
- `global-resources.png`, `global-mobile.png`

All four screenshots were read after capture. The global page's cURL example
still targets `/images/v1/images/generations`; existing controls and generation
forms were not changed.

## Verification and isolation

- Latest source full suite: **510 passed**. The preserved runtime numbers were
  captured before the subsequent review-only completeness/peak-semantics
  hardening; no new generation or new runtime peak claim was made.
- `ruff check .`: passed.
- Standalone and embedded JavaScript: `node --check` passed; rendered embedded
  template has no unresolved placeholders.
- Images frontend/worker/global preview were run only on their isolated
  loopback ports. Production `127.0.0.1:8010` remained owned by its original
  process and was not restarted or reconfigured.
- No commit, push, merge, production deployment, or extra NVIDIA generation was
  performed.
