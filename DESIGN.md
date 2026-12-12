# Design — OpenAI-compatible wrapper for the NVIDIA Playground

Local OpenAI-compatible surface over the `build.nvidia.com` Playground backend.
Two interchangeable backends:

- `playground`: `buildapi.ngc.nvidia.com` + browser-minted hCaptcha token (no NVIDIA key)
- `nim`: `integrate.api.nvidia.com` + `nvapi-` key (official route)

The OpenAI surface stays identical; only the backend changes.

The unified router adds a third, optional upstream: OpenCode Go. It forwards
the single registered Chat Completions model with a server-side subscription
key, a stable `x-opencode-session`, and the same public model-name restoration
as the NIM pool. It never uses the Playground captcha token broker or payload
normalization, and it does not fail over to another provider.

Non-goals: multi-tenant service, captcha solving, server-side tool execution,
cross-provider failover, production SLA.

## 1. Component diagram

```mermaid
flowchart LR
  SDK["OpenAI client<br/>base_url=http://127.0.0.1:8000/v1"]

  subgraph W["Local wrapper"]
    API["OpenAIServer<br/>FastAPI /v1"]
    AD["ChatAdapter"]
    BE{"Backend"}
    PG["PlaygroundBackend"]
    NIM["NimBackend"]
    TB["TokenBroker"]
    UC["UpstreamClient"]
    SP["SSEParser"]
  end

  subgraph B["Chrome"]
    CDP["CDPClient"]
    TAB["Playground tab"]
    HC["invisible hCaptcha widget"]
  end

  UP["buildapi.ngc.nvidia.com"]
  NIMUP["integrate.api.nvidia.com"]

  SDK -->|HTTP| API
  API --> AD
  API --> BE
  BE --> PG
  BE --> NIM
  PG --> TB
  PG --> UC
  TB --> CDP
  CDP -->|CDP WS| TAB
  TAB --> HC
  UC --> SP
  UC -->|HTTPS SSE| UP
  NIM -->|HTTPS SSE| NIMUP
```

## 2. Class diagram

```mermaid
classDiagram
  class OpenAIServer {
    +local_api_key: str
    +models()
    +chat_completions(req)
  }

  class ChatAdapter {
    +to_upstream(req) UpstreamRequest
    +to_openai_chunk(ev) ChatCompletionChunk
    +aggregate(chunks) ChatCompletion
    +error(status, message) OpenAIError
  }

  class Backend {
    <<interface>>
    +models()
    +stream(req) AsyncIterator
    +complete(req) ChatCompletion
  }

  class PlaygroundBackend {
    -broker: TokenBroker
    -upstream: UpstreamClient
    +models()
    +stream(req) AsyncIterator
    +complete(req) ChatCompletion
  }

  class NimBackend {
    -api_key: str
    -base_url: str
    +models()
    +stream(req) AsyncIterator
    +complete(req) ChatCompletion
  }

  class TokenBroker {
    -lock: Lock
    -cdp: CDPClient
    -page: PageRef
    +acquire() TokenLease
    +health() Health
    +reconnect() void
  }

  class CDPClient {
    +connect(ws_url) void
    +find_page(url) PageRef
    +evaluate(session, js) Any
    +close() void
  }

  class UpstreamClient {
    -url: str
    -function_id: str
    +stream_chat(payload, token) AsyncIterator
  }

  class SSEParser {
    +feed(line) Event
    +flush() Event
  }

  class Config {
    +model_aliases: dict
    +cdp_ws: str
    +max_concurrency: int
    +timeouts: Timeouts
    +expose_reasoning: bool
  }

  class TokenLease {
    +value: str
    +minted_at: float
    +consumed: bool
  }

  class PageRef {
    +target_id: str
    +session_id: str
    +widget_id: str
  }

  OpenAIServer --> ChatAdapter
  OpenAIServer --> Backend
  PlaygroundBackend ..|> Backend
  NimBackend ..|> Backend
  PlaygroundBackend --> TokenBroker
  PlaygroundBackend --> UpstreamClient
  TokenBroker --> CDPClient
  TokenBroker --> TokenLease
  CDPClient --> PageRef
  UpstreamClient --> SSEParser
  ChatAdapter --> Config
```

## 3. Sequence — streaming chat completion

```mermaid
sequenceDiagram
  autonumber
  actor C as OpenAI client
  participant S as OpenAIServer
  participant A as ChatAdapter
  participant B as PlaygroundBackend
  participant T as TokenBroker
  participant D as CDPClient
  participant P as Playground tab
  participant U as BuildAPI

  C->>S: POST /v1/chat/completions (stream=true)
  S->>A: validate + map
  A-->>S: UpstreamRequest
  S->>B: stream(req)
  B->>T: acquire()
  T->>D: evaluate hcaptcha.execute(widgetId)
  D->>P: Runtime.evaluate
  P-->>D: P1_ token
  D-->>T: token
  T-->>B: TokenLease
  B->>U: POST /v2/predict/... (SSE)
  U-->>B: data: chat.completion.chunk
  B-->>S: ChatCompletionChunk
  S-->>C: data: chat.completion.chunk
  Note over B,U: repeat until finish_reason
  U-->>B: data: [DONE]
  B-->>S: end
  S-->>C: data: [DONE]
```

## 4. Sequence — non-streaming chat completion

```mermaid
sequenceDiagram
  autonumber
  actor C as OpenAI client
  participant S as OpenAIServer
  participant B as PlaygroundBackend
  participant T as TokenBroker
  participant U as BuildAPI

  C->>S: POST /v1/chat/completions (stream=false)
  S->>B: complete(req)
  B->>T: acquire()
  T-->>B: TokenLease
  B->>U: POST /v2/predict/... (stream=true internally)
  U-->>B: SSE chunks
  B->>B: aggregate content, tool_calls, usage
  B-->>S: ChatCompletion
  S-->>C: application/json
```

The unified router uses the same protocol adaptation for NIM, OpenCode Go and
Playground wrapper upstreams. A downstream `stream=false` request is sent
upstream as SSE with final usage requested, then aggregated into one JSON
completion. This avoids applying the HTTP read timeout to the whole generation:
`read_timeout` remains the limit between upstream reads (default 300 s), not a
total-generation deadline. Upstream timeouts before a response are returned as
`504 timeout_error/upstream_timeout`; incomplete streams, stream errors and
invalid chunks are never returned as partial successful answers.

## 5. Sequence — client-side tool loop

```mermaid
sequenceDiagram
  autonumber
  actor C as Agent / OpenAI client
  participant S as OpenAIServer
  participant T as TokenBroker
  participant U as BuildAPI

  C->>S: messages + tools (request 1)
  S->>T: acquire()
  T-->>S: token 1
  S->>U: POST with tools
  U-->>S: tool_calls + finish_reason=tool_calls
  S-->>C: assistant.tool_calls
  C->>C: execute tool locally
  C->>S: assistant.tool_calls + role=tool (request 2)
  S->>T: acquire()
  T-->>S: token 2
  S->>U: POST with tool result
  U-->>S: content + finish_reason=stop
  S-->>C: final answer
```

The wrapper is stateless. It never executes client tools, and each upstream call
consumes one fresh token.

## 6. State — browser and token broker

```mermaid
stateDiagram-v2
  [*] --> Disconnected
  Disconnected --> Connecting: start / reconnect
  Connecting --> Ready: page + widget found
  Connecting --> Backoff: CDP / page error
  Backoff --> Connecting: delay elapsed
  Ready --> Minting: acquire()
  Minting --> Ready: token returned
  Minting --> NeedsHuman: interactive challenge
  NeedsHuman --> Ready: user solved in tab
  Minting --> Backoff: CDP error
  Ready --> Disconnected: tab closed / WS lost
```

## 7. State — token lease

```mermaid
stateDiagram-v2
  [*] --> Minted
  Minted --> InFlight: attached to request
  InFlight --> Consumed: upstream 200
  InFlight --> Invalid: upstream 400 Token is invalid
  Invalid --> Minted: retry once with new token
  InFlight --> Expired: TTL exceeded
  Consumed --> [*]
  Expired --> [*]
```

## 8. Deployment diagram

```mermaid
flowchart TB
  subgraph H["localhost"]
    SDK["OpenAI client"]
    API["uvicorn wrapper<br/>127.0.0.1:8000"]
    CH["Chrome<br/>DevToolsActivePort"]
    subgraph TAB["Playground tab"]
      PG["build.nvidia.com/.../playground"]
      HC["invisible hCaptcha widget"]
    end
  end

  UP["buildapi.ngc.nvidia.com"]

  SDK -->|HTTP| API
  API -->|CDP WS| CH
  CH --> PG
  PG --> HC
  API -->|HTTPS SSE| UP
```

Chrome 147+ returns 404 on `/json/version`; the wrapper reads
`DevToolsActivePort` and connects to the `ws://…/devtools/browser/…` URL
directly.

## 9. Error mapping

| Condition | HTTP | OpenAI error type | Retry |
|---|---|---|---|
| Browser or widget unavailable | 503 | `server_error` | reconnect |
| `Token is invalid` | 502 after one retry | `upstream_error` | yes, once |
| `Captcha required` | 502 | `upstream_error` | no |
| Playground upstream 429 | 429 | `rate_limit_error` | two retries, jittered backoff |
| NIM pool 429 | 429 | upstream body / `account_pool_exhausted` | no inline retry; cool `(model, account)` and recover by timed probe |
| Upstream capacity 500/502/503/504/529 | 503 after three wrapper attempts | `server_error` / `upstream_capacity` | two wrapper retries, full jitter up to 2s/6s; router then fails over to one other node |
| Upstream timeout | 504 | `timeout_error` | maybe |
| Router queue wait expired | 503 | `server_error` / `queue_timeout` | yes, after capacity frees |
| Router queue at `NIM_ROUTER_QUEUE_MAX` | 503 | `server_error` / `router_busy` | yes, later |
| Unsupported field | 400 | `invalid_request_error` | no |
| Client disconnect | — | — | cancel upstream |

## 10. Invariants

1. One token per upstream call. Never reuse a token.
2. The broker lock covers mint and attach, not the whole stream.
3. The wrapper never executes tools.
4. Cancel the upstream request when the client disconnects.
5. Do not log tokens or prompt content by default.
6. Bind to `127.0.0.1`; add a local bearer token only for LAN use.
7. Playground retries only pre-stream capacity failures (429/5xx), at most twice;
   never reuse a token across attempts. Exhausted attempts return 503 with
   `code=upstream_capacity`.
8. NIM business requests never retry inline. A 429 cools only its
   `(model, account)` pair, evicts automatic affinity and excludes that pair
   from later automatic selection. Fixed account pins never fail over. Timed
   recovery probes clear the cooldown only on a complete HTTP 200 completion;
   transport/5xx does not alter quota evidence. The durable ledger never
   contains API keys.
9. Automatic router traffic reserves a slot before dispatch. When every
   candidate wrapper is at its local limit the request waits in the router, so
   the first freed slot is assigned to the oldest waiter regardless of node.
   A monitor probe's reservation counts toward that limit because it shares the
   wrapper semaphore: an in-flight probe holds one occupied wrapper slot, so
   business admission treats it as occupied and diverts to another node or
   waits in the router instead of overfilling the wrapper. Ordering among
   free nodes still prefers the node with less business traffic; probe
   reservations affect capacity, not balance. Pinned `@node` traffic and
   monitor probes themselves never wait in the router: they keep their
   existing dispatch semantics and may still queue inside one wrapper.
10. Upstream overload is not a node failure. A pre-stream capacity error
    (429/500/502/503/504/529 with a capacity marker) is retried once on a
    different node, skipping the failed node and dropping its sticky
    affinity; the retry never joins the admission queue. If no spare node is
    available the original upstream error is returned. Pinned `@node` requests
    never fail over. The lifecycle controller never demotes or blocks a node
    for capacity errors, and a capacity failure during repair validation does
    not count as a failed repair attempt.
11. NIM rate-limit recovery probes wait as long as the model needs to answer.
    Slow models (measured TTFT above the fast default) use
    `NIM_RECOVERY_PROBE_TIMEOUT_S` instead of the 10 s fast-model probe, so a
    slow-but-healthy account is not held in cooldown forever.
    `NIM_RECOVERY_PROBE_MAX_INTERVAL_S` optionally caps the backoff schedule.

## 11. Implementation notes

- HTTP layer: **Starlette 1.x** (FastAPI is not installed; Starlette is the
  same ASGI layer and already present).
- CDP transport: `CDPTransport` has two implementations:
  - `CDPClient` — direct Chrome browser WebSocket.
  - `HarnessCDPClient` — one-shot JSON over the browser-use daemon's Unix
    socket. `auto` prefers this when the socket exists because Chrome 147+ may
    accept only one browser-level CDP connection.
- The token broker scans all matching Playground tabs and picks the first one
  where `typeof hcaptcha === "object"` and
  `iframe[data-hcaptcha-widget-id]` exists.
- Verified live on 2026-11-07:
  - `/healthz` reports the chosen target and widget.
  - Non-stream, stream, system message, and `temperature` requests.
  - Custom `get_weather` tool with `tool_choice=required`.
  - Streaming tool-call deltas.
  - Tool-result round trip: `Paris … 21°C`.
  - OpenAPI 3.0.3 document served at `/openapi.json`, validated with
    `openapi-spec-validator`; Swagger UI at `/docs`, ReDoc at `/redoc`.
  - OpenCode v2.2.5 as a client: text, streaming, `--thinking`, single and
    parallel tool calls (Read), and a Write tool call. `max_tokens: 65536`
    with `reasoning_effort: "max"` was accepted upstream.
- OpenCode needs `compatibility.reasoningField = "reasoning_content"` and
  `maxTokensField = "max_tokens"`; `streamUsage` stays enabled so the final
  usage chunk is requested. The model advertises 248,576 context /
  65,536 output tokens.
- `openapi.py` owns the hand-written spec. A test asserts its request schema
  matches every `ChatRequest` field so documentation cannot drift.
- Optional upstream routing: `--proxy` is passed only to `UpstreamClient`.
  When set, `httpx.AsyncClient` uses it and `trust_env=False`, so an inherited
  `HTTPS_PROXY` cannot override it. `--no-proxy` (and the `direct` sentinel)
  also sets `trust_env=False` but omits the proxy, which forces direct egress
  even when the systemd user manager exports `HTTP_PROXY`/`ALL_PROXY`.
  `/health` reports the effective explicit proxy, `direct`, or `env` when no
  explicit egress setting exists.
- The PH setup uses a Clash Verge `listeners` entry forced to
  `🇵🇭 Philippines丨01` on `127.0.0.1:17897`, plus a dedicated Chrome launched
  with `--proxy-server=http://127.0.0.1:17897`. The browser and the Python
  upstream client therefore share the same egress IP, which keeps hCaptcha
  token validation consistent. Tabs are labeled with their purpose and node;
  `scripts/ph_chrome.py` manages the lifecycle and stores the CDP WS URL.
- The default Chrome profile's Playground tab was stuck in a Next.js suspense
  state (`<template>` placeholders, no React content). An incognito tab
  renders and loads hCaptcha in about 3 seconds; keep that tab open for the
  wrapper.
