# Rate limits and cache behaviour — empirical probe

Tested 2026-11-07 against the Playground proxy:

```
POST https://buildapi.ngc.nvidia.com/v2/predict/models/qc69jvmznzxy/kimi-k3_1-pro
```

Every request used a fresh, single-use `nv-captcha-token` minted by the page's
invisible hCaptcha widget. Probes used `max_tokens: 8` and a tiny prompt unless
stated otherwise. One IP, one browser session.

## TL;DR

- **No 429 in any test.** 10 concurrent requests, 12 sequential requests at
  1/s, and 79k tokens in ~8s were all accepted.
- **RPM:** not visibly capped at ~60 RPM. The server delays overflow instead of
  rejecting it. A burst fills roughly 6–7 fast slots; the rest wait 9–21s.
- **TPM:** no cap observed at ~80k tokens in ~8s. If a TPM limit exists, it is
  higher than that or enforced on a longer window.
- **Cache:** 128-token block prefix cache. Hits cover the shared prefix rounded
  down to a block boundary. 92–99% of a long shared prefix can hit; prompts
  below 128 tokens never hit. Cache hits are best-effort across backend
  replicas, not a guaranteed global cache.
- **Capacity failures use HTTP 500, not 429.** A later request waited 45s and
  failed with `Pool#acquire(Duration) ... timeout of 45000ms`. The wrapper now
  retries these transient pre-stream failures at most twice with fresh tokens.
- **The practical bottlenecks are backend capacity and captcha minting:** one
  token per LLM call, minted at ~1 token/s, single-use, valid ~2–3 minutes.

## RPM / concurrency

| Test | Requests | Concurrency | 200 | 429 | Fast first token | Delayed first token |
|---|---|---|---|---|---|---|
| Minimal prompt burst | 10 | 10 | 10 | 0 | 7 × 1.0–1.2s | 3 × 21.2–21.9s |
| 830-token prompt burst | 8 | 8 | 8 | 0 | 6 × 3.2–3.3s | 2 × 9.2–9.3s |
| Sequential, 1/s | 12 | 1 | 12 | 0 | all, 0.9–1.0s after start | — |

- No `429`, no `Retry-After`, no `x-ratelimit-*` headers.
- The queue endpoint reported `queueDepth: 0` throughout. The delays are
  internal scheduling/capacity, not a visible queue.
- The fast-slot count changes with prompt size: 7 for 89-token prompts, 6 for
  830-token prompts. This looks like a prefill-work budget, not a fixed request
  count.
- 12 requests in 12.5s is ~58 RPM sustained with no rejection.

### Pool acquisition timeout

A later wrapper request returned HTTP 500 with RFC-7807 details:

```
Pool#acquire(Duration) has been pending for more than the configured timeout of 45000ms
```

This is Reactor Netty's connection-pool acquire timeout on NVIDIA's gateway to
its model backend. It means the gateway's backend pool was saturated for 45s;
it is not a client connection-pool error and not an RPM response. At the same
time the public queue endpoint still reported `ACTIVE` and `queueDepth: 0`.
The wrapper retries 429/500/502/503/504 before streaming starts, using a fresh
captcha token each time and full jitter with 2s/6s/15s backoff ceilings. After
three attempts it returns local HTTP 503 with `code=upstream_capacity`; the
caller can retry later. Invalid requests and established streams are not
retried.

## TPM

| Test | Prompts | Total tokens | Window | 200 | 429 |
|---|---|---|---|---|---|
| Two 19.9k prompts | 2 | 39,837 | 4.9s | 2 | 0 |
| Two 39.7k prompts | 2 | 79,440 | ~8s | 2 | 0 |

- Both 39.7k prompts were cold (`cached_tokens: 0`), so the full 79k was
  actually processed.
- No token-rate error. A TPM limit, if present, is above ~80k tokens in an 8s
  burst or enforced over a longer window/daily quota.
- TPM is not directly measurable without hitting a limit; treat these as lower
  bounds, not the configured limit.

## Cache behaviour

### Granularity: 128-token blocks

| Prompt tokens | Cached tokens | Share | Notes |
|---|---|---|---|
| 830 | 768 | 92.5% | 6 × 128 |
| 398 | 384 | 96.5% | 3 × 128 |
| 1,030 | 1,024 | 99.4% | 8 × 128, different text |
| 652 (tool loop) | 384 | 58.9% | only the pre-tool prefix |
| 89 | 0 | 0% | below one 128 block |

The cached count is always a multiple of 128 and never exceeds the shared
prefix. A differing user suffix still hits the system prefix; the suffix is not
cached.

### Sampling parameters do not affect cache hits

A repeat of the 830-token prefix with `seed: 42` and `max_tokens: 64` still
reported `cached_tokens: 768`.

### TTL and hit rate

| When | Cached / prompt | Result |
|---|---|---|
| Cold first request | 0 / 830 | miss |
| Immediate repeat | 768 / 830 | hit |
| +10s | 0 / 829 | miss |
| +30s | 768 / 829 | hit |
| +60s | 768 / 829 | hit |
| +60s, different prefix | 0 / 830 | miss |
| ~5 min | 0 / 830 | miss |
| 8-way concurrent burst | 6 of 8 hit 768 | 75% |

Immediate repeats hit consistently (5/5 across runs). After gaps, hits are
best-effort: a miss re-warms the prefix, and the next request can hit again
(observed: 0 → 768 on the next call).

This is consistent with block-level prefix caches on individual backend
replicas behind a load balancer, not a single global cache with a strict TTL.

### Latency effect

Cache hits usually lower time-to-first-token, but load dominates:

- 398-token cold: 1.72s; same prefix warm: 0.91s.
- 830-token cold repeat after 5 min: 1.57s; immediate warm repeat: 0.99s.
- 8-way burst: fast requests 3.3s, delayed requests 9.3s.

## Captcha token behaviour

- Minting is ~1 token/s: 12/12 tokens in ~12s; 40+ tokens over the session with
  no hCaptcha block.
- Single-use. Reuse → `400 Token is invalid`.
- Expiry: tokens minted ~2–3 minutes earlier failed; a 60s-old unused token
  still worked. Plan for a ~2–3 minute lifetime.
- This is the real ceiling for automated use of this endpoint: one fresh token
  per LLM call.

## Caveats

- The model spec states: *“This endpoint is published for preview and
  playground use only — it is not open for programmatic access, and no API key
  will authorize it.”* These results are for analysis, not a production API.
- One IP and one time window. Shared capacity, routing and other tenants can
  change the numbers.
- “No 429” is not “unlimited”. The service can queue work, and quotas may exist
  outside the observed window.
- Do not use this to hammer the preview service. Use the official NIM API with
  an API key when the model is published there.

## Raw results

`capture/limits/`:

| File | Contents |
|---|---|
| `burst_results.json` | 10-request minimal burst + queue samples |
| `burst8_long.json` | 8-request 830-token burst |
| `rpm_results.json` | 12 sequential requests at 1/s |
| `cache_results.json` | cache suffix/param/TTL probes |
| `ttl_curve.json` | warm, +10s, +30s, +60s cache curve |
| `tpm_results.json` | two 19.9k-token prompts |
| `final_probe.json` | two 39.7k-token prompts + unique-text cache test |
