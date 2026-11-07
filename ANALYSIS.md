# What the NVIDIA Playground actually sends (kimi-k3.1-pro)

Captured on 2026-11-07 from
`https://build.nvidia.com/moonshotai/kimi-k3_1-pro/playground` by wrapping
`window.fetch` in the page and confirming with CDP `Network.*` events.

Prompt used:

> Use the name_a_color tool with color_hex #7B68EE, then tell me the color name
> it returns. Keep the answer short.

Tools enabled in the **Tools** panel:

- `describe_harry_potter_character(name)`
- `name_a_color(color_hex)`

## TL;DR

The Playground is **not** calling `integrate.api.nvidia.com` with an `nvapi-`
key. It calls NVIDIA's Build API proxy:

```
POST https://buildapi.ngc.nvidia.com/v2/predict/models/qc69jvmznzxy/kimi-k3_1-pro
```

The auth is an **invisible-hCaptcha token** in the `nv-captcha-token` header.
It is minted by the page right before each send, is **single-use**, and expires
in minutes.

A single user prompt produces **two** LLM requests because the model calls a
client-side tool in between:

```
user prompt
   │
   ├─ POST #1  (tools + tool_choice=auto)
   │     └─ SSE: reasoning_content → tool_calls → finish_reason=tool_calls
   │
   ├─ GET https://api.color.pizza/v1/?values=7B68EE      (tool execution)
   │
   └─ POST #2  (same tools + assistant.tool_calls + role=tool message)
         └─ SSE: reasoning_content → content "Medium Slate Blue" → finish_reason=stop
```

## Request anatomy

### Endpoint and headers

| Header | Value |
|---|---|
| `accept` | `text/event-stream` |
| `content-type` | `application/json` |
| `nv-function-id` | `b79234a1-64e1-479e-87e7-1c8e3af74262` |
| `nv-captcha-token` | `P1_…` (single-use hCaptcha token) |

No `Authorization`, no API key, and no cookies are sent to `buildapi`. The CDP
`Network.requestWillBeSent` event confirms there is no `Cookie` header either.
The captcha token is the gate.

`nv-function-id` is stable for this model. The queue endpoint returns:

```json
{"functionId":"b79234a1-64e1-479e-87e7-1c8e3af74262",
 "queues":[{"functionVersionId":"1f911b53-233b-4f24-b69e-74d247d21a33",
            "functionName":"ai-kimi-k3_1-pro","functionStatus":"ACTIVE","queueDepth":0}]}
```

### Body (request #1, 1432 bytes)

```json
{
  "reasoning_effort": "low",
  "stream": true,
  "model": "moonshotai/kimi-k3.1-pro",
  "seed": 0,
  "max_tokens": 16384,
  "tool_choice": "auto",
  "tools": [ … the two demo tool schemas … ],
  "messages": [
    {"role": "user", "content": "Use the name_a_color tool …"}
  ],
  "stream_options": {
    "include_usage": true,
    "continuous_usage_stats": true
  }
}
```

These values come from the Playground **Parameters** panel:
Stream on, Reasoning Effort `low`, Max Tokens `16384`, Seed `0`.

### Body (request #2, 2144 bytes)

The only changes are the two appended messages:

```json
{"role": "assistant",
 "tool_calls": [{
   "index": 0,
   "id": "name_a_color:0",
   "type": "function",
   "function": {"name": "name_a_color",
                "arguments": "{\"color_hex\":\"#7B68EE\"}"}
 }]}

{"content": "{\"paletteTitle\":\"Medium Slate Blue\",\"colors\":[…]}",
 "role": "tool",
 "tool_call_id": "name_a_color:0",
 "name": "name_a_color"}
```

Note the tool message content is **compact JSON** and the page **removes the
`swatchImg` field** from every color object before sending it back. The raw
color.pizza response does include `swatchImg`; the model never sees it.

## Response anatomy

`content-type: text/event-stream`, standard OpenAI chunk JSON with SSE `data:`
lines and a final `data: [DONE]`.

Request #1 (70 network chunks, 28,254 bytes):

- `delta.reasoning_content` streamed first:
  `"I'll call name_a_color with #7B68EE then short response."`
- then `delta.tool_calls`:
  `{"index":0,"id":"name_a_color:0","type":"function","function":{"name":"name_a_color","arguments":"{\"color_hex\":\"#7B68EE\"}"}}`
- `finish_reason: "tool_calls"`
- usage: `425` prompt / `70` completion / `65` reasoning

Request #2 (28 network chunks, 11,721 bytes):

- reasoning: `"Kimi needs a short answer. \"Medium Slate Blue.\""` (18 tokens)
- content: `Medium Slate Blue`
- `finish_reason: "stop"`
- usage: `652` prompt / `28` completion / `18` reasoning (384 cached prompt tokens)

The Playground UI reported `5.65 s`, `971.5 ms TTFT`, `5.77 TPS`.

Captured timeline (from the fetch wrapper):

| t | event |
|---|---|
| +0.000 s | POST #1 (1432 B) |
| +0.023 s | GET queue status (parallel, non-blocking) |
| +2.447 s | GET `api.color.pizza` for `7B68EE` (520 B) |
| +4.508 s | POST #2 (2144 B) |

## The captcha token

The page loads `js.hcaptcha.com/1/api.js` and renders an **invisible** hCaptcha
widget. Before each send the chat component calls its `getToken()`, which
executes hCaptcha and returns a `P1_…` response token; the request layer maps
that to the `nv-captcha-token` header.

Replay experiments from Python:

| Test | Result |
|---|---|
| Fresh token, never used by the page, ~23 s old | **200 OK**, streamed normally |
| Same token a second time | **400** `Token is invalid` |
| Token 15 min old | **400** `Token is invalid` |
| No token but `Authorization: Bearer nvapi-…` | **401** `Jwt is not in the form of Header.Payload.Signature` (expects an NGC JWT, not a NIM API key) |
| No token | **400** `Captcha required` |

So the token is the only barrier to replaying the exact proxy request, but it
is single-use and short-lived. `kimi_k3_1_pro.py` consumes one token per LLM
call.

The invisible widget stays mounted with
`<iframe data-hcaptcha-widget-id="…">`, and
`hcaptcha.execute(widgetId, {async: true})` returns a fresh
`{response, key}` object directly. That is how the final validation run minted
tokens without routing a request through the chat UI. A new widget id is issued
per page load.

## Why not use the official NIM API?

`https://integrate.api.nvidia.com/v1/chat/completions` uses
`Authorization: Bearer nvapi-…`, but at capture time the public catalog only
listed `moonshotai/kimi-k2.6` for Moonshot:

```
GET https://integrate.api.nvidia.com/v1/models
→ kimi models: ['moonshotai/kimi-k2.6']
POST … model=moonshotai/kimi-k3.1-pro → 404 page not found
```

The Playground model is a preview exposed only through the Build API proxy.

## Reproducing it

`kimi_k3_1_pro.py` sends the same two requests, executes `name_a_color` against
`api.color.pizza`, strips `swatchImg`, and prints the streamed reasoning,
content, tool calls and usage.

Validated end-to-end output:

```
=== LLM request #1 ===
I'll call name_a_color with #7B68EE then short response.
--- finish=tool_calls | tokens=425p/70c(reasoning 65) | ttft=945ms | total=3006ms | chunks=71 ---

[tool] name_a_color({"color_hex":"#7B68EE"})
[tool] -> {"paletteTitle":"Medium Slate Blue","colors":[…]}

=== LLM request #2 ===
Kimi needs a short answer. "Medium Slate Blue."Medium Slate Blue
--- finish=stop | tokens=652p/28c(reasoning 18) | ttft=1118ms | total=1644ms | chunks=29 ---

Final answer: Medium Slate Blue
```

`652p/28c` matches the browser capture. The constructed request #2 also
compares equal to `capture/request_2.json` as a Python dict, including the
compact `swatchImg`-stripped tool message.

## Rate limits and cache

A separate probe (see [LIMITS.md](LIMITS.md)) found no `429` up to 10
concurrent requests, 12 sequential requests at 1/s, or ~80k tokens in an 8s
burst. Overflow requests are delayed, not rejected. The prompt cache is a
128-token block prefix cache: a long shared prefix hits 92–99%, while prompts
below 128 tokens never hit. Cache hits are best-effort across backend replicas.

## Files

| File | Contents |
|---|---|
| `capture/request_1.json` | first LLM body, pretty-printed |
| `capture/request_2.json` | tool-loop follow-up body |
| `capture/response_1.sse` | raw SSE of the tool-call turn |
| `capture/response_2.sse` | raw SSE of the final answer |
| `capture/tool_name_a_color.raw.json` | raw color.pizza response |
| `capture/tool_name_a_color.sent.json` | what the page actually sent back to the model |
| `capture/request_headers.json` | headers with the token redacted |

Captcha tokens themselves were deliberately not saved.

## Caveats

- The token is an anti-automation control. Do not build a production client
  around replaying Playground tokens; use the official NIM API with an API key
  when the model is published there.
- Function IDs, model IDs, default parameters and tool schemas can change
  without notice.
- `describe_harry_potter_character` is a demo tool served from the Playground
  bundle; the Python repro returns a stub for it.
