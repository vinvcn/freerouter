# NVIDIA Playground / NIM OpenAI-compatible router

## Model proxy

In the router Dashboard, open **模型代理** (`/model-proxy.html`), create a
name, and select internal models in priority order. Use the resulting
`proxied/<name>` ID with the same Chat Completions endpoint. The router can
retry and switch targets until the first meaningful output. The default
180-second wait budget covers all attempts. Set it to zero to apply only
the per-attempt timeout. Manual tests send a short request to the selected
upstream and can consume provider quota.

The router CLI stores configuration and cumulative statistics in
`~/.local/share/nim-openai/model-proxy.json`. Override the path with
`--model-proxy-file` or `NIM_MODEL_PROXY_FILE`. Restarting clears live
circuit breakers. The main Dashboard aggregate table and trends count only
direct traffic. The separate Proxied section tracks client requests and attempts.
Provider details retain actual load, including forwarded calls. Upgrade the
Playground wrappers alongside the router and Dashboard so each wrapper reports
direct traffic separately. The router connects to wrappers over loopback.
The aggregate excludes older wrappers without traffic origin data and reports
their count during an upgrade. The router stores rolling numeric aggregates for up to
48 hours alongside the configuration in `<model-proxy-file>.history.sqlite3`.
History starts with the first recorded request after upgrade. See [模型代理 V1](docs/model-proxy.md) for behavior and
acceptance cases.

## OpenAI provider (ChatGPT OAuth)

The unified router includes an optional `openai/` provider backed by one
dashboard-managed official ChatGPT OAuth account (Plus/Pro quota). It exposes
`openai/<model>` (and `openai/<alias>`) IDs through the existing
`/v1/models` and `/v1/chat/completions` endpoints, translates requests to the
ChatGPT Codex Responses protocol, and never falls back to NIM, Playground,
OpenCode Go or a platform API key. Configure it from the dashboard at
`/openai-settings.html`: OAuth login/logout/re-authorization, model sync,
aliases, capabilities, independent concurrency/rate-limit/timeout limits and
a quota-warning minimal test prompt. Credentials and settings live under
`~/.local/share/nim-openai/` with mode `0600`; official quota is unknown and
never estimated. See [OpenAI provider](docs/openai-provider.md) for behavior,
defaults and acceptance cases.

## Isolated image provider (this worktree)

The Images worktrees include a separate Playground Images API,
a two-FLUX management UI, two independent browser workers with Hongkong 2
egress, and a restricted global-dashboard integration. It is not connected to
the production text router.

- [Image provider usage and capabilities](docs/image-provider.md)
- [Images systemd production-readiness runbook](docs/image-systemd.md) (render-only design; not deployed)

Start only from an Images worktree after assigning non-conflicting isolated
ports: `python3 scripts/image_node.py start`. See `docs/image-provider.md`.

Reverse-engineered the network interaction of
`https://build.nvidia.com/moonshotai/kimi-k3_1-pro/playground` (with **Tools**
enabled) and reproduced it from Python.

Read [ANALYSIS.md](ANALYSIS.md) for the full capture: headers, payloads, SSE
format, the tool-call loop, and the captcha-token experiments.

## OpenAI-compatible wrapper

`nim_openai/` serves the Playground as a local OpenAI-compatible API. It uses
the Playground tab only to mint one fresh hCaptcha token per upstream call; the
request itself goes to `buildapi`.

```bash
python -m nim_openai --backend playground --port 8000
```

The wrapper finds a Chrome tab matching the Playground URL. If the default
profile is stuck behind AWS WAF, open the Playground in an incognito window;
the broker picks the first matching tab that has a loaded hCaptcha widget.
`/healthz` reports the chosen tab and widget.

OpenAI SDK:

```python
from openai import OpenAI

client = OpenAI(base_url="http://127.0.0.1:8000/v1", api_key="dummy")
r = client.chat.completions.create(
    model="playground/moonshotai/kimi-k3.1-pro",
    messages=[{"role": "user", "content": "Say OK."}],
)
print(r.choices[0].message.content)
```

Endpoints: `GET /v1/models`, `POST /v1/chat/completions` (stream and
non-stream), `GET /healthz` (also `/health`), plus `GET /openapi.json`
(OpenAPI 3.0.3), `GET /docs` (Swagger UI), and `GET /redoc` (ReDoc).
Streaming includes `reasoning_content` unless `--no-reasoning` is passed.
Client tools are passed through; the wrapper never executes them.

Interactive docs are at <http://127.0.0.1:8000/docs>. The Swagger UI and ReDoc
pages load their JS from a CDN; the spec itself is fully local.

Tool calls work with arbitrary schemas:

```python
tools = [{"type": "function", "function": {
    "name": "get_weather",
    "description": "Get the current weather for a city.",
    "parameters": {"type": "object", "properties": {"city": {"type": "string"}},
                   "required": ["city"]},
}}]
r = client.chat.completions.create(
    model="playground/moonshotai/kimi-k3.1-pro",
    messages=[{"role": "user", "content": "Check Paris weather."}],
    tools=tools,
    tool_choice="required",
)
print(r.choices[0].message.tool_calls)
```

CDP transport: `auto` uses the browser-harness daemon socket when present,
otherwise Chrome's `DevToolsActivePort`. Force with `--cdp-transport ws` or
`--cdp-transport harness`; override the endpoint with `--cdp-ws` or
`--harness-socket`.

The official NIM backend uses an API key and the public `kimi-k2.6` model:

```bash
python -m nim_openai --backend nim --nim-api-key "$NVIDIA_API_KEY"
```

## Use with OpenCode

Register the wrapper as a custom OpenAI-compatible provider in
`~/.config/opencode/opencode.json` (OpenCode V2 shape):

```jsonc
{
  "$schema": "https://opencode.ai/config.json",
  "providers": {
    "nimlocal": {
      "name": "NVIDIA Playground / OpenCode Go (local)",
      "package": "@opencode/ai/providers/openai-compatible",
      "settings": {
        "baseURL": "http://127.0.0.1:8000/v1",
        "apiKey": "dummy",
        "headerTimeout": 600000
      },
      "models": {
        "playground/moonshotai/kimi-k3.1-pro": {
          "name": "Kimi K3.1 Pro (Playground)",
          "capabilities": {
            "tools": true,
            "input": ["text"],
            "output": ["text"],
            "reasoning": {
              "supported": true,
              "effort": ["low", "medium", "high", "max"]
            }
          },
          "compatibility": {
            "reasoningField": "reasoning_content",
            "requireReasoning": false,
            "maxTokensField": "max_tokens",
            "streamUsage": true
          },
          "settings": { "reasoningEffort": "low" },
          "limit": { "context": 248576, "output": 65536 }
        },
        "opencode-go/deepseek-v4.1-flash": {
          "name": "DeepSeek V4.1 Flash 1017 (OpenCode Go)",
          "capabilities": {
            "tools": true,
            "input": ["text"],
            "output": ["text"],
            "reasoning": {
              "supported": true,
              "effort": ["low", "high", "max"]
            }
          },
          "compatibility": {
            "reasoningField": "reasoning_content",
            "requireReasoning": false,
            "maxTokensField": "max_tokens",
            "streamUsage": true
          },
          "settings": { "reasoningEffort": "max" },
          "limit": { "context": 1000000, "output": 384000 }
        }
      }
    }
  }
}
```

The installed `nimlocal_ph1` provider uses the unified router at
`http://127.0.0.1:8011/v1`. Its default model is unchanged. Step 5 is disabled
in the model registry by default; the lifecycle controller can opt it in
explicitly. While disabled, the router hides Step 5 and rejects calls with
`model_disabled`. Config changes reload automatically.

Pick a configured model in `/models`, or select one for a single run:

```bash
opencode run --model nimlocal_ph1/playground/moonshotai/kimi-k3.1-pro "Explain this repo"
opencode run --model nimlocal_ph1/opencode-go/deepseek-v4.1-flash "Explain this repo"
```

Reasoning variants append `#low`, `#medium`, `#high`, or `#max` to the configured OpenCode model id
(forwarded as upstream `reasoning_effort`). Config changes reload automatically.
OpenCode Go models are available only when a key has been saved in the local
[dashboard settings](http://127.0.0.1:8010/opencode-go-settings.html), the
model has been added, and the provider is enabled. The dashboard catalog lists
all supported Chat Completions models; register additional selected models in
your OpenCode client using their `opencode-go/<upstream-model-id>` public id.

Use this model directly through the local OpenAI-compatible API at
`http://127.0.0.1:8011/v1`. The optional `x-opencode-session` header is
forwarded to Go; when it is absent, the router derives a stable session hash
from the initial messages and tools. The Go key remains in this router and is
never sent to clients.

Verified through OpenCode v2.2.5 on 2026-11-07 against the live Playground:

```
"Reply with exactly: opencode-ok"                -> opencode-ok
read tool (README.md)                            -> Read used, correct heading
parallel read calls (README.md + LIMITS.md)      -> two Read calls in one turn
write tool (/tmp/opencode/opencode-write-test.txt) -> file contained "write-ok"
--thinking                                       -> reasoning_content displayed
all HTTP responses                               -> 49 × 200, no errors
```

Keep the wrapper and the Playground tab running while OpenCode uses it.
OpenCode polls `/health` and `/v1/models`; a 503 from `/health` means the tab
lost its hCaptcha widget and chat calls will fail until it is reloaded.

Verified through OpenCode v2.2.5 on 2026-11-19 with Step: exact text,
streaming reasoning/usage, a 1,871-character response, and mid-generation
cancellation all passed. Cancellation released both wrapper and router
inflight slots. A narrowly scoped read-only task used one `read` and returned
the correct function; a broader exploration repeatedly investigated for over
8 minutes without converging, so broad agent-task stability is not claimed.

Pinned-node concurrency checks observed two active streams plus one queued
request; all three returned 200 with correct content and usage, with no
cross-node/model failover. Long reasoning can delay response headers for
minutes, so retain the provider's 600-second `headerTimeout` rather than
lowering it to a short smoke-test timeout.

## Route upstream through Clash Verge (PH 01)

The wrapper can send its upstream NVIDIA calls through a specific Clash node.
This setup uses a dedicated Clash listener pinned to
`🇵🇭 Philippines丨01` and a separate Chrome whose entire traffic uses the same
listener, so the Playground, hCaptcha, and `buildapi` requests share one egress
IP.

### Clash listener

Add to the profile extension config
`~/.local/share/io.github.clash-verge-rev.clash-verge-rev/profiles/mYZ1FZ38iupG.yaml`:

```yaml
listeners:
  - name: nim-openai-out
    type: mixed
    listen: 127.0.0.1
    port: 17897
    proxy: "🇵🇭 Philippines丨01"
```

Mirror the same block into the running `clash-verge.yaml`, then reload:

```bash
SOCK="$HOME/.local/share/io.github.clash-verge-rev.clash-verge-rev/verge-mihomo.sock"
curl -s --unix-socket "$SOCK" -X PUT 'http://localhost/configs?force=true' \
  -H 'content-type: application/json' \
  -d '{"path":"/home/pc/.local/share/io.github.clash-verge-rev.clash-verge-rev/clash-verge.yaml"}'
```

`listeners` replaces the listener list from the base profile (currently none).
The listener is profile-specific, so switching away from this subscription
disables it. If the subscription renames the PH node, update `proxy:` too.
Reloading Clash briefly drops active proxy connections.

### Direct egress (no proxy)

Use `direct` as the proxy setting to bypass every mihomo/Clash listener:

- `NIM_PH_PROXY=direct` (an empty value is equivalent) makes
  `scripts/ph_chrome.py` start Chrome with `--no-proxy-server` and skip the
  listener readiness check.
- The wrapper units pass `--no-proxy`, which ignores
  `HTTP_PROXY`/`HTTPS_PROXY`/`ALL_PROXY` instead of silently using the
  systemd user manager's inherited proxy environment.
- A lifecycle node uses `"proxy": "direct"`; a missing `proxy` field is also
  direct. Any number of nodes may be direct, while explicit proxy endpoints
  must still be unique.
- `/health` reports `"proxy": "direct"` for direct egress.

Direct and proxied nodes may coexist. Keep the explicit URL for any node that
must retain a pinned egress.

### Dedicated Chrome

```bash
python3 scripts/ph_chrome.py start     # launch + open labeled tabs
python3 scripts/ph_chrome.py status
python3 scripts/ph_chrome.py stop
python3 scripts/ph_chrome.py recreate-tabs  # rebuild stuck tabs (stop the wrapper first)
```

It launches a separate Chrome with:

- `--user-data-dir=~/.local/share/nim-openai/chrome-ph-profile`
- `--remote-debugging-port=9333`
- `--proxy-server=http://127.0.0.1:17897`

Tabs are labeled with their public model and node. `NIM_PLAYGROUND_PAGES`
selects enabled registry models; unverified models stay disabled. `start`
closes leftover blank tabs and an older "PH-CHROME" landing tab, never a
matching or other model's active Playground tab.

Nebula rAF control is **enabled by default for every new Playground tab**. Set
`nebula_pause: false` on a lifecycle node or `NIM_NEBULA_PAUSE=0` in a Chrome
launcher environment to opt out. A present legacy `nebula_pause_models` /
`NIM_NEBULA_PAUSE_PAGES` list remains an exact allow-list; leave it absent for
all current and future Playground models. New tabs install the reversible
controller before navigation; existing tabs are adopted without a reload.

The controller matches only the verified current and legacy Nebula chunks
(`27ux9loe0rq5z.js`, `2byb0u2k1gvgd.js`, `0zm327vdmyxvy.js`,
`1-6pvhbnk6lq-.js`, `42fbteaand2v2.js` and `2pu-5ges11duc.js`). Unknown chunks
fail open through native rAF; a site redeploy requires a fresh trace. Other rAF callbacks,
hCaptcha and model requests are not intercepted. Explicit `pause`, `resume` and
`restore` operations require an intentionally selected WebSocket and model:

```bash
python3 scripts/ph_chrome.py nebula pause \
  --ws ws://127.0.0.1:PORT/devtools/browser/UUID \
  --model playground/moonshotai/kimi-k3.1-pro
# Use resume to keep instrumentation, or restore to return native rAF APIs.
```

The browser WebSocket URL is saved to
`~/.local/share/nim-openai/ph-chrome.ws`. Run `start` before starting the
wrapper. While the wrapper is attached it owns the browser-level CDP
connection, so use `status` rather than `start` until the wrapper is stopped.

### Start the wrapper

One script manages both processes. It stops the wrapper first (only the
wrapper must not hold the CDP connection), starts Chrome, then starts the
wrapper and waits for `/health`:

```bash
scripts/nim-stack.sh start      # idempotent: no-op when already running
scripts/nim-stack.sh status
scripts/nim-stack.sh stop       # Chrome stays; set NIM_STOP_CHROME=1 to stop it too
scripts/nim-stack.sh restart
```

Wrapper log: `~/.local/share/nim-openai/wrapper.log`.

Manual equivalent:

```bash
cd /home/pc/projects/intercept_nvidia_nim_web
WS=$(cat ~/.local/share/nim-openai/ph-chrome.ws)
python3 -m nim_openai --backend playground --port 8000 \
  --max-concurrency 5 \
  --proxy http://127.0.0.1:17897 \
  --cdp-transport ws --cdp-ws "$WS"
```

`/health` now includes `"proxy": "http://127.0.0.1:17897"` (or `"direct"`
when `--no-proxy`/`--proxy direct` is used). Without an explicit setting, the
wrapper keeps using `HTTPS_PROXY`/`ALL_PROXY` as before.

### Hidden production display (Xvfb)

Production Chrome instances run on a private Xvfb display instead of the
desktop. `nim-xvfb.service` owns `:99`, generates a private Xauthority file,
listens only on the Unix socket (`-nolisten tcp`), and restarts independently.
Per-instance env selects it with `NIM_DISPLAY=:99` and
`NIM_XAUTHORITY=~/.local/share/nim-openai/xvfb/Xauthority`. Chrome units use
`Wants=nim-xvfb.service`; the desktop display and normal browser remain
untouched.

This is not headless Chrome: CDP, hCaptcha, and headed-page behavior remain in
the normal path. The Xvfb GPU reports Mesa `llvmpipe`, so CPU is validated
from cgroup samples rather than assumed. On 2026-11-19 all four nodes were
migrated and all eight pinned Kimi/Step SSE requests passed; idle CPU in each
Chrome cgroup was near zero. Hidden windows also mean an interactive CAPTCHA
challenge is not visible on the desktop; if one appears, temporarily expose
that node (for example with a local VNC server) or return its `NIM_DISPLAY`
to `:0` before restarting that node.

### systemd user units (multi-instance, autostart on graphical login)

Each node = one headed Chrome (profile, CDP port, tab labels), one Clash
listener, and up to three independent model wrappers. Runtime directories
are under `~/.local/share/nim-openai/instances/<name>/`. Retained Kimi
directories own the Chrome process; new `node__model` wrappers share it.

Template units live in `systemd/` (source of truth) and are installed to
`~/.config/systemd/user/` by `scripts/nim-systemd.sh`. Per-instance config
lives in `~/.local/share/nim-openai/instances/<name>/env`:

| Var | Meaning |
|---|---|
| `NIM_INSTANCE` | instance name, `<model>-<proxy-node>` |
| `NIM_PORT` | wrapper listen port (`8000`, `8001`, …) |
| `NIM_PH_CHROME_PORT` | Chrome CDP port (`9333`, `9334`, …) |
| `NIM_PH_PROXY` | proxy URL for this instance's Chrome and wrapper; `direct` (or empty) forces direct egress |
| `NIM_NODE_LABEL` | proxy node display name (tab title, health) |
| `NIM_TAB_LABEL` | Playground tab title |
| `NIM_CHROME_HEADLESS` | `0` (headed, default) or `1` (headless probe) |
| `NIM_DISPLAY` | Chrome display (default `:0`; production nodes use Xvfb `:99`) |
| `NIM_XAUTHORITY` | X authority file for `NIM_DISPLAY` |
| `NIM_FREEZE_IDLE` | idle freeze + per-model keeper (default `1`; set `0` to opt out) |
| `NIM_IDLE_FREEZE_AFTER_S` | idle seconds before freezing non-keeper pages (default `300`) |
| `NIM_IDLE_KEEPER_DIR` | per-model keeper lease directory (default `~/.local/share/nim-openai/idle-keeper`) |
| `NIM_PUBLIC_MODEL` | explicit public id for a new `node__model` wrapper |
| `NIM_CHROME_INSTANCE` | retained Kimi instance that owns the shared Chrome |
| `NIM_CDP_WS_FILE` | shared Chrome's CDP WebSocket file |
| `NIM_PLAYGROUND_PAGES` | optional comma-separated enabled public model ids for the launcher |
| `NIM_PLAYGROUND_PAGES_FILE` | controller-managed JSON allow-list for tabs on this node (default `<instance>/playground-models.json`) |
| `NIM_NEBULA_PAUSE` | `0` opts out of the default Nebula pause for every new Playground tab on this Chrome (default `1`) |
| `NIM_NEBULA_PAUSE_PAGES` | optional legacy exact model allow-list; when absent, all new Playground tabs pause. Unknown chunks fail open and existing tabs are not reloaded |
| `NIM_MONITOR_PROBE_KEY` | private signed-probe credential shared by router and wrapper |
| `NIM_ALLOW_UNVERIFIED_MODEL` | `1` lets the lifecycle controller start a registry-disabled model |
| `NIM_LIFECYCLE_MANAGED` | `1` marks a controller-owned wrapper env; bulk pruning preserves it |

### Public model names and multi-model topology

Names use `<provider>/<release>/<model-name>`, with provider `playground`,
`nim`, or `opencode-go`. Append `@ph01`, `@vietnam01`, `@thailand01`, or
`@malaysia01` to pin a Playground node; append `@account-N` to pin an official
NIM account. OpenCode Go has a single credential and no account alias. No
legacy model aliases or cross-model/provider failover are retained.

Automatic NIM routing is sticky per session, like the Playground default:
the initial context/tools hash selects one account, and every hit renews
the affinity for `NIM_ROUTER_AFFINITY_TTL_S` (default 300 s, sliding).
An active session therefore keeps its account — and its prompt-cache
locality — for as long as it keeps requesting; normal affinity expiry
requires idling past the TTL (a 429 or an unavailable account still
releases it immediately). Monitor probes never create or refresh affinity.

| Public model | Status | Wrapper ports (PH / VN / TH / MY) |
|---|---|---|
| `playground/moonshotai/kimi-k3.1-pro` | enabled | 8000 / 8001 / 8002 / 8003 |
| `playground/z-ai/glm-5-3-flash` | disabled: upstream 504; no production wrappers | reserved 7901 / 7902 / 7903 / 7904 |
| `playground/stepfun-ai/step-5-preview` | disabled by default; controller opt-in | 7911 / 7912 / 7913 / 7914 |
| `playground/thinkingmachines/inkling-2-small` | disabled by default; controller opt-in | reserved 7921 / 7922 / 7923 / 7924 |
| `nim/z-ai/glm-5.3-flash` | official NIM API pool | router only |
| `nim/moonshotai/kimi-k3.1-pro` | official NIM API pool | router only |
| `nim/nvidia/nemotron-3.5-super-vl-120b-a12b` | official NIM API pool | router only |
| `nim/nvidia/nemotron-3.5-lightning-30b-a3b` | official NIM API pool | router only |
| `nim/nvidia/nemotron-3-ultra-550b-a55b` | official NIM API pool | router only |
| `nim/nvidia/nemotron-3-nano-omni-30b-a3b-reasoning` | official NIM API pool | router only |
| `nim/google/gemma-4-31b-it` | official NIM API pool | router only |
| `nim/minimaxai/minimax-m3.1-flash` | official NIM API pool | router only |
| `nim/mistralai/mistral-large-4-1t-a52b` | official NIM API pool | router only |
| `nim/stepfun-ai/step-5-preview` | official NIM API pool | router only |
| `nim/thinkingmachines/inkling-2-small` | official NIM API pool | router only |
| `opencode-go/<upstream-model-id>` | dashboard-selected official Chat Completions models | router only |

The Step, GLM, and Inkling endpoints and function ids come from each page's
public `/v2/endpoints/qc69jvmznzxy/<artifact>/spec` response and are recorded
in `nim_openai/models.py`. Inkling reserves ports but remains disabled until a
lifecycle rollout verifies it. Step was previously verified but is disabled in
the registry by default. A controller-managed Step wrapper opts in with
`NIM_ALLOW_UNVERIFIED_MODEL=1`; its env also carries
`NIM_LIFECYCLE_MANAGED=1`, so bulk installers prune only unmanaged Step units.
Each model page must use a dedicated browser context, including when the
broker automatically recreates a missing page; creating model pages in the
shared default context caused hydration failures.

GLM's page and CAPTCHA passed, but both the initial minimal Build API request
and a later controlled retry returned a real `504 Gateway Timeout` from the
invocation backend after about 294 seconds. It therefore remains disabled;
its ports are reserved, not running. Do not expand the rollout until a fresh
isolated `ph01` request succeeds.

Each new wrapper uses `nim-playground@<escaped-node__model>.service`, with
`NIM_CHROME_INSTANCE` selecting its node's retained Chrome. Every wrapper has
its own CDP connection, TokenBroker and five-request semaphore. Each active
model adds 4 nodes × 5 in-flight slots; beyond that, automatic requests wait in
the router queue, while pinned or direct clients can still queue inside one
wrapper.

Current Chrome-owning instances:

| Instance | Wrapper | Chrome CDP | Proxy listener |
|---|---:|---:|---|
| `kimi-k3.1-pro-ph01` | `8000` | `9333` | `17897` → 🇵🇭 Philippines丨01 |
| `kimi-k3.1-pro-vietnam01` | `8001` | `9334` | `17898` → 🇻🇳 Vietnam丨01 |
| `kimi-k3.1-pro-malaysia01` | `8002` | `9335` | `17899` → 🇲🇾 Malaysia丨01 |
| `kimi-k3.1-pro-thailand01` | `8003` | `9336` | `17900` → 🇹🇭 Thailand丨01 |

| Unit | Type | Role |
|---|---|---|
| `nim-ph-chrome@<name>.service` | `simple` (`ph_chrome.py serve`) | Launches this instance's Chrome, validates hCaptcha readiness, then monitors it; a background thread retries (15s, then every 60s) by rebuilding only the tabs that still have no hCaptcha widget in a fresh browser context. Exits non-zero when Chrome dies so `Restart=on-failure` relaunches. `ExecStop` runs `ph_chrome.py stop`. |
| `nim-openai@<name>.service` | `simple` | Starts the retained Kimi wrapper once its WS file exists. `Restart=on-failure`. |
| `nim-playground@<escaped-node__model>.service` | `simple` | Starts an additional model wrapper against the same node Chrome; the installer supplies the shared Chrome unit and literal instance directory (escaped `%i` is not a filesystem path). |
| `nim-lifecycle.service` | `simple` | Desired-state controller for Playground model enable/disable, readiness, failure recovery and resource release. |

Chrome and wrapper units are enabled under `graphical-session.target.wants`, so the stack starts
after **graphical login** (Chrome is headed; this is not headless boot
autostart). Account has `Linger=yes`.

```bash
scripts/nim-systemd.sh                          # install units + start retained Kimi only
scripts/nim-systemd.sh --prune-disabled        # prune manually installed disabled-model units
# Enable Step through the lifecycle API/dashboard; the controller creates its
# unit and preserves it with NIM_LIFECYCLE_MANAGED=1.
systemctl --user status 'nim-openai@*' 'nim-ph-chrome@*'
```

`nim-stack.sh` takes `--instance NAME` (default `kimi-k3.1-pro-ph01`) and
delegates to `systemctl` instead of its legacy pgrep/nohup flow:

```bash
scripts/nim-stack.sh status
scripts/nim-stack.sh --instance kimi-k3.1-pro-vietnam01 status
scripts/nim-stack.sh --instance kimi-k3.1-pro-vietnam01 restart
scripts/nim-stack.sh list   # one line per instance: port, proxy, unit states, health
scripts/nim-stack.sh maintenance on      # reject new Router business traffic
scripts/nim-stack.sh maintenance status  # persistent fence state only
scripts/nim-stack.sh maintenance off     # explicitly resume business traffic
```

The maintenance command controls the single unified Router, not `--instance`.
Enabling the fence leaves in-flight requests running; poll `GET /metrics` until
`active_requests=0`, then restart Router/wrappers. It does not stop Chrome or
alter model lifecycle. A fence survives Router restart, so `off` is always an
explicit recovery step. The default control URL is `http://127.0.0.1:8011`; a
non-default local deployment may set `NIM_ROUTER_URL` to another loopback URL.

`restart` restarts only the wrapper by default; set `NIM_RESTART_CHROME=1`
to restart Chrome too. Chrome launcher logs: `journalctl --user -u
'nim-ph-chrome@*'`; wrapper logs:
`~/.local/share/nim-openai/instances/<name>/wrapper.log`.

Verified 2026-11-08: both instances active; per-instance hCaptcha chains
split across PH/VN nodes in Clash connections; chat smoke passed on both
ports (`ph01-ok`, `vietnam01-ok`); stopping `vietnam01` left `ph01`
healthy.

Verified 2026-11-09: Malaysia and Thailand listeners on `17899`/`17900`
exit MY `163.61.102.163` and TH `103.40.119.250`; both new instances
passed non-stream and stream chat smoke. Clash connections showed
hCaptcha and NVIDIA API traffic split across MY/TH nodes. Dashboard
auto-discovered all four instances without a restart; PH/VN wrappers
were not restarted during the addition.

`check.sh` also runs `systemd-analyze --user verify` on the templates and
fails if the installed unit files drift from the repo copies. The dashboard
may instead be deployed from a versioned release directory; inspect its
`ExecStart` before restarting it for source changes.

Verified live on 2026-11-07:

```
PH listener exit IP                 -> 61.245.11.7 (PH)
build.nvidia.com / api.hcaptcha.com -> 🇵🇭 Philippines丨01
buildapi.ngc.nvidia.com             -> 🇵🇭 Philippines丨01
chat "ph-proxy-ok"                  -> 200, content ph-proxy-ok
OpenCode read tool via PH           -> 200, correct heading
```

The dedicated Chrome is independent of the normal desktop browser. Do not
close it; `ph_chrome.py start` can reopen it and prints a new WS URL. Restart
the wrapper with that URL. `start` also deletes any stale `ph-chrome.ws` from a
previous boot before waiting for Chrome, so the wrapper's `ExecStartPre` cannot
bind to a dead browser WebSocket UUID (that made every CDP call 404 after a
reboot until the wrapper was restarted). If the wrapper loses its endpoint at
runtime, `CDPClient` re-resolves the current URL from `/json/version` once
before failing.

If a Playground tab renders but never loads hCaptcha (AWS WAF challenge loop or
an incomplete React stream), `ph_chrome.py serve` rebuilds it automatically: a
background thread re-checks every model tab after 15s and then every 60s,
closing and recreating only the stuck tabs in a fresh browser context. Manual
tabs already loaded are left untouched. To recover immediately instead of
waiting, stop that node's wrappers and rebuild the tabs yourself:

```bash
systemctl --user stop 'nim-openai@*' 'nim-playground@*'   # wrappers for this node
NIM_INSTANCE=kimi-k3.1-pro-ph01 \
NIM_INSTANCE_DIR=~/.local/share/nim-openai/instances/kimi-k3.1-pro-ph01 \
NIM_PH_CHROME_PORT=9333 NIM_PH_PROXY=http://127.0.0.1:17897 \
scripts/ph_chrome.py recreate-tabs
```

### Declarative Playground model lifecycle

`nim-lifecycle.service` owns a model-level desired state and reconciles all
configured nodes (four in the baseline deployment; temporary capacity may add
more with unique ports). The dashboard only sets desired state; the controller is the sole
component allowed to start/stop wrappers, rebuild model tabs, restart a node
Chrome, or drain before release.

Rules:

- An enabled model is listed once one node is ready. Partial availability is
  reported as degraded. Ready means locally routable, with no guarantee of
  upstream capacity or response time.
- Request timeouts, capacity errors and upstream 5xx responses are warnings.
  They do not remove a healthy node. After such a validation failure or a
  persisted block of these types, both wrapper and page health must pass
  before admission. The dashboard distinguishes recent request errors from
  the last validation warning. A later successful request clears the warning.
- Authentication failures still block immediately. Local failures still
  trigger repair and can block a node after three failed attempts. Repair
  targets the wrapper or model tab first and only restarts shared Chrome
  when CDP itself is broken.
- Recovery reuses healthy tabs and wrappers. It never restarts all healthy
  nodes to satisfy one switch.
- Disable removes the model from routing first, waits for all in-flight
  requests (120s cap), then stops wrappers and closes only that model's tabs.
  Shared Chrome stops only when no desired model remains on that node.
- Restart is a model-level drain → disable → enable cycle. It is accepted
  only for a `ready` or `degraded` model with no active operation and has a
  30-second cooldown. The dashboard freezes restart and enable/disable
  controls while an operation is running.
- Goal state, the current operation and retry state are persisted under
  `~/.local/share/nim-openai/lifecycle/`. The router keeps only runtime state;
  if the controller is offline, the data plane continues on its last state.
- Control-plane requests carry `x-nim-control-probe: 1` and are excluded from
  business request counts, errors, tokens, TPS and affinity. Wrappers expose
  `active_requests` for drain; `active_streams` alone is not sufficient.
- The dashboard writes no state directly. It forwards actions to the
  controller on `127.0.0.1:8012`; first-version control is loopback-only and
  intentionally has no login/token layer.

Install and inspect:

```bash
cp config/lifecycle.example.json ~/.local/share/nim-openai/lifecycle.json
scripts/nim-systemd.sh                          # installs units; enables controller when config exists
systemctl --user status nim-lifecycle.service
curl http://127.0.0.1:8012/api/models
```

A bulk install only enables the retained Kimi units. Additional
`node__model` units are generated but left disabled; enabling them remains
the lifecycle controller's job unless a single instance is explicitly
selected on the command line.

Step 5 keeps its registry default `enabled=False`. A controller-managed
wrapper receives `NIM_ALLOW_UNVERIFIED_MODEL=1` in its private env, so an
explicit model enable can still start it and attach it to the lifecycle.
The signed `NIM_MONITOR_PROBE_KEY` is generated per instance and used by
both TPS probes and lifecycle validation, keeping those requests out of
business request/TPS/error counters.

The dashboard's Playground model switch reads this API. Lifecycle endpoints:

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/api/models` | desired state, actual phase, configured node states and errors |
| `POST` | `/api/models/action` | `{"model": "...", "action": "enable"\|"disable"}` |
| `POST` | `/api/models/action` | `{"model": "...", "action": "restart"}` |
| `POST` | `/api/models/action` | `{"model": "...", "action": "retry", "node": "ph01"}` |
| `GET` | `/api/operations/<id>` | progress for one accepted action |

Router control is an internal endpoint, not part of the OpenAI API:
`POST 127.0.0.1:8011/control/lifecycle` accepts the controller's model/node
state and is loopback-only. `GET/POST /control/maintenance` requires a direct
loopback peer and loopback Host (ProxyHeaders are disabled), rejects cross-site
browser requests and DNS-rebinding Hosts, and accepts POST only as
`application/json` with exactly `{"enabled": true}` or `{"enabled": false}`.

While enabled, new business chat requests return HTTP 503 with error code
`router_maintenance` and `Retry-After: 5`, without entering request/error/TPS
metrics, routing queues or usage events. Existing streams finish normally;
health, metrics, background monitor probes and Lifecycle control remain
available. Router monitor probes call wrappers directly; a per-node probe key
never bypasses the Router HTTP fence or hides business traffic from metrics.
State is atomically persisted with mode 0600 at
`~/.local/share/nim-openai/router-maintenance.json` (override with
`NIM_ROUTER_MAINTENANCE_STATE` / `--router-maintenance-state`). Every
transition is appended to a durable JSON-lines journal before its atomic
snapshot commit; startup replays the last complete intent, while corrupt or
incomplete evidence fails closed. A process lock prevents a second Router
from sharing the state file. An unreadable, missing-after-use or unwritable
state returns `degraded: true` and rejects further transitions until storage
is repaired and the Router restarted. Do not delete state/journal files to
force traffic open. A total storage failure that leaves no durable trace
cannot be reconstructed after restart; degraded status is a stop signal.

Tests:

```bash
./scripts/check.sh              # ruff + pytest
python scripts/live_smoke.py    # wrapper must be running
```

The `check` GitHub Actions workflow runs `./scripts/check.sh` on every pull
request and push to `main`, using Python 3.12, Node.js 22, Xvfb and systemd
validation. It needs no production credentials or live NVIDIA services.

The live smoke test was verified with non-stream, stream, a custom tool call,
and a tool-result round trip.

Verified live on 2026-11-07:

```
GET /health          -> ok, target 8275…, widget 0tcn…, hcaptcha object
non-stream "Say OK." -> "OK", usage 89p/34c (26 reasoning), 1.9s
stream "1 to 5"      -> "1, 2, 3, 4, 5", usage 94p/59c, 4.4s
tool call            -> get_weather({"city":"Paris"}), finish=tool_calls
tool result          -> "Paris is currently 21°C with clear skies."
two concurrent       -> both 200 in ~3.0s
```

Latency varies with backend scheduling; one non-stream run took 15.8s.

### Unified gateway — one endpoint, model picks the node

`nim-router.service` runs a thin OpenAI-compatible gateway on
`127.0.0.1:8011` (`nim_openai --backend router`). It selects a wrapper in
the request model's own group and rewrites only the model field between
public and upstream ids. Metrics stay per-wrapper — the dashboard still
polls the wrappers directly, nothing is counted twice. New models are scoped
to text chat, streaming, health and usage until further validation.

```bash
curl http://127.0.0.1:8011/v1/chat/completions \
  -H 'content-type: application/json' \
  -d '{"model":"playground/moonshotai/kimi-k3.1-pro@ph01","messages":[{"role":"user","content":"你好"}]}'

curl http://127.0.0.1:8011/v1/chat/completions \
  -H 'content-type: application/json' \
  -H 'x-opencode-session: ses_example' \
  -d '{"model":"opencode-go/deepseek-v4.1-flash","messages":[{"role":"user","content":"你好"}]}'
```

#### Playground request racing (router only)

The unified router can race one **automatic, unpinned** Playground chat request
across multiple wrapper calls. This is entirely a `RouterBackend` feature: each
Playground node remains a single-request token-minting/egress wrapper, and no
wrapper-side racing or `backend.py` change is involved. Official NIM and
OpenCode Go requests do not race. A pinned model such as
`playground/moonshotai/kimi-k3.1-pro@ph01` always bypasses racing and keeps the
existing pinned behavior, including no cross-node failover. Disabled models
also retain the original single-lane behavior.

**Cost warning:** N lanes multiply wrapper calls and fresh hCaptcha-token
consumption by up to N for every raced request (plus a bounded capacity retry
when applicable). Use the minimum lane count that provides the desired latency
benefit, and account for the additional upstream load and token spend.

Racing is configured independently per canonical public Playground model. It is
**off by default**, with `lanes: 2`; valid enabled lane counts are integers
**2 through 5**. Read and update it through the loopback router HTTP API:

```http
GET /control/playground-race/settings
```

```json
{
  "version": 1,
  "persistent": true,
  "models": {
    "playground/moonshotai/kimi-k3.1-pro": {
      "enabled": false, "lanes": 2, "admission": "degraded",
      "scope": "canary"
    }
  }
}
```

The actual `models` object contains every supported public Playground model.
Update exactly one model with the required fields. `admission` is optional and
defaults to `degraded`; other extra or missing fields are rejected:

```http
POST /control/playground-race/settings
Content-Type: application/json
```

```json
{
  "action": "set_model",
  "model": "playground/moonshotai/kimi-k3.1-pro",
  "enabled": true,
  "lanes": 2,
  "admission": "degraded",
  "scope": "canary"
}
```

The model must be a canonical public id: no `@node` suffix and no upstream-only
`moonshotai/kimi-k3.1-pro` id. `enabled` must be a JSON boolean; `lanes` must
be a JSON integer from 2 through 5 (booleans are not integers here). `admission`
must be `degraded` or `strict`; `scope` must be `canary` or `all` and defaults
to `canary`. Existing saved entries and POST payloads without `admission` or
`scope` retain their defaults. Successful
GET and POST responses return the full settings snapshot with
`cache-control: no-store`. A failed validation or persistence write retains
the previous active configuration.

Settings are saved atomically with mode `0600` at
`~/.local/share/nim-openai/playground-race-settings.json`. Override the path
with `NIM_PLAYGROUND_RACE_SETTINGS_FILE` or
`--playground-race-settings-file`. Each file belongs to one running router;
do not point concurrent routers at it. Updates take effect for **new requests
only**: an in-flight request keeps its original lane count and enabled state.

`scope=canary` only races requests that send `x-nim-race-canary: 1`;
`scope=all` races every unpinned request for that model. The dashboard shows
these settings on every Playground base model card (enable/disable and N=2..5),
using this HTTP API as the source of truth. Its Smoke action sends the canary
header for an enabled snapshot, so a canary-scoped run really uses the recorded
N-lane setting. Racing is controlled **only** by a human through this API or the
dashboard: no process automatically disables or blocks it. Disabling preserves
the configured N and enabling reuses it. The retired `guard_disable` action is
rejected; the only disable path is `set_model` with `"enabled": false`.

Settings files written by the retired automatic guard may still contain
`disabled_by_guard`, `guard_disabled_reason` and `guard_disabled_at`. They are
accepted while loading so an upgrade cannot brick the router, but they are
ignored, carry no behavior, never block enable/disable, and are dropped the
next time any model setting is saved.

Smoke runs are fixed-profile, operator-confirmed background jobs through the
router: 20 client requests, one prompt, stream with usage requested,
`temperature=0`, `max_tokens=32`, concurrency 3, no client retries, and one
global job at a time. They store raw request JSONL plus a summary under
`~/.local/share/nim-openai/smoke-runs/<model>/<run>/` and keep the last 20
runs per model. Playground race attribution is reported **only** when the
before/after per-model `requests_total` delta equals the number of started
smoke requests, the winner delta also matches, and the race settings did not
change during the run. Any concurrent Playground racing traffic, counter reset,
or a mid-run settings change marks `race.available=false` and
`race.exclusive=false` with a reason; never treat those global deltas as
per-run attribution. Core request/TTFT/TPS statistics remain usable in that
case. NIM and OpenCode Go runs are always single-route baselines.

##### Dashboard realtime counts

Playground model cards keep three realtime values distinct; they are never
interchangeable:

- **客户端请求（竞速） · 实时** reads
  `routing.playground_race.models[model].active_races` and counts only the
  router's race branch, not every client request.
- **竞速 lane · 实时** reads the same model's `active_lanes`. At N=3 one request
  can hold multiple lanes while losers, capacity retries or cancellation
  cleanup are still winding down.
- **上游流 · 实时** reads the wrapper's `active_streams`/`in_use` counters.
  Playground racing can make this several times the client-request count.

If the router race metrics are unavailable, or an `active_races`/`active_lanes`
field is missing, the dashboard shows `–` with an explanation; it never
substitutes wrapper streams for a missing request or lane count. The
Playground provider summary shows the same three values. The aggregate table
and Playground node table label their wrapper figure **上游流**, and NIM /
OpenCode Go keep the existing single-route **正在处理** label because their
request and stream counts coincide. Smoke progress is explicitly labelled
**客户端请求**. Synthetic local browser evidence and its fixture live under
`reports/acceptance/dashboard-inflight-split/`; screenshots there are local-only
and ignored.

##### Retiring the automatic race guard (manual deployment step)

The automatic guard process is retired in this codebase. A deployed host may
still run it from an older release; stopping it is an explicit operator step and
is **not** performed by code or by restarting the router.

**Stop the guard before restarting the router on this release.** If the new
router starts first, the old guard's `guard_disable` POST is rejected with
HTTP 400 `action_removed`; systemd restarts the guard every 5 s while its
trigger persists. That cannot corrupt settings once the new router is
listening, but it creates restart/log noise until the unit is removed.

Persisted `enabled` and `lanes` values are preserved across the upgrade and
cleanup. A model the old guard disabled stays `enabled=false` after its marker
is dropped: it remains disabled until a human enables it. Stopping or removing
the guard never auto-enables racing. To re-enable after cleanup, only if
intended, use the dashboard checkbox or the manual API, for example:

```bash
curl -s -X POST http://127.0.0.1:8011/control/playground-race/settings \
  -H 'content-type: application/json' \
  -d '{"action":"set_model","model":"playground/moonshotai/kimi-k3.1-pro","enabled":true,"lanes":3,"admission":"degraded","scope":"all"}'
```

Run these steps as the service user after the new release is checked out
(they are idempotent):

```bash
# 1. Stop and disable the unit.
systemctl --user stop nim-race-guard.service
systemctl --user disable nim-race-guard.service

# 2. Preserve rollback material BEFORE deleting anything. The live drop-in
#    is the only copy outside the unit state directory and is deleted below.
#    A unit backup also exists at
#    /home/pc/services/nim-text/state/pre-pr48-b46f6c6/units/nim-race-guard.service
BACKUP=~/.local/share/nim-openai/removed-nim-race-guard
mkdir -p "$BACKUP/nim-race-guard.service.d"
cp ~/.config/systemd/user/nim-race-guard.service "$BACKUP/"
cp ~/.config/systemd/user/nim-race-guard.service.d/*.conf "$BACKUP/nim-race-guard.service.d/"
ls -la "$BACKUP" "$BACKUP/nim-race-guard.service.d"

# 3. Remove the unit, its drop-in directory, and the enablement symlink.
rm -f  ~/.config/systemd/user/nim-race-guard.service
rm -rf ~/.config/systemd/user/nim-race-guard.service.d
rm -f  ~/.config/systemd/user/default.target.wants/nim-race-guard.service

# 4. Reload unit state and verify nothing remains.
systemctl --user daemon-reload
systemctl --user reset-failed nim-race-guard.service 2>/dev/null || true
systemctl --user list-unit-files 'nim-race-guard*'   # expected: no rows
systemctl --user status nim-race-guard.service       # expected: unit not found
pgrep -af 'scripts/race_guard.py'                    # expected: no output
```

The guard's historical snapshot files under
`~/.local/share/nim-openai/` or a release state directory are inert logs and may
be archived or deleted separately; they are not read by the router. Verify the
settings file still has the intended manual values before and after cleanup,
for example:

```bash
jq '.models[] | {enabled, lanes, admission, scope}' \
  ~/.local/share/nim-openai/playground-race-settings.json
```

Rollback restores the exact unit and drop-in saved in step 2. The drop-in
(`20-pr48-release.conf`) is required: it overrides the unit's older
`WorkingDirectory`/`ExecStart` with the PR48 release, so restoring only the unit
would start an older guard build.

```bash
BACKUP=~/.local/share/nim-openai/removed-nim-race-guard
mkdir -p ~/.config/systemd/user/nim-race-guard.service.d
cp "$BACKUP/nim-race-guard.service" ~/.config/systemd/user/nim-race-guard.service
cp "$BACKUP/nim-race-guard.service.d/20-pr48-release.conf" \
  ~/.config/systemd/user/nim-race-guard.service.d/20-pr48-release.conf
systemctl --user daemon-reload
systemctl --user enable --now nim-race-guard.service
systemctl --user status --no-pager nim-race-guard.service
pgrep -af 'scripts/race_guard.py'
```

This restores only the retired guard process; it does not change the manually
persisted race settings. Rollback is never needed to re-enable racing: a human
`set_model` call does that directly.

The browser acceptance evidence under
`reports/acceptance/playground-race-ui-smoke/` is **synthetic fixture data**,
not a production observation. Its committed router fixture simplifies
lane-per-node accounting (for N=3 it charges one attempt to each of three
distinct nodes per request; other lane counts are approximate). The attribution
conditions above are unchanged and are tested against a separate fixture that
increments per-model `requests_total` like the real race branch. The tracked
acceptance files are `EVIDENCE.md`, the fixture, its run script and the marked
JSON artifacts; browser screenshots are local-only and ignored in that
directory.

##### Admission, winners, and cleanup

- In `degraded` admission (the default), the race uses
  `k = min(N, H, D)` distinct lanes, where H is the healthy-node count and D
  the distinct nodes that currently have a free slot and no wrapper waiter.
  A short fleet therefore races fewer distinct lanes (one lane when k=1)
  instead of queueing for N or stacking lanes on one wrapper. `strict`
  admission requires at least N healthy nodes, preserves the HTTP 503
  `race_nodes_unavailable` response otherwise, and starts only a full N-lane
  race on N distinct nodes: when fewer are selectable it waits in the FIFO.
  With no healthy nodes, either mode returns the normal `no_healthy_instances`
  error.
- Lane selection follows the existing least-loaded/active/sticky ordering, but
  one race never places two lanes on the same node. Repeated lanes would share
  that wrapper's page, captcha broker and egress, paying for another upstream
  call without adding an independent attempt. Every selection observes
  reservations made by preceding lanes and the wrapper's published
  `queue.in_use`/`queue.queued`.
- The router reserves the effective lane count atomically on distinct nodes
  before starting any upstream lane. `degraded` reserves `k` lanes as soon as
  `k >= 1` distinct nodes are selectable and starts that `k`-lane race;
  `strict` reserves all N lanes or keeps the whole request in the existing
  per-model FIFO, queue limit, and timeout. A reservation that cannot be
  completed is rolled back, never partially started, and N is never faked by
  stacking lanes.
- The winner is the first lane with a nonempty `delta.content`, a nonempty
  `delta.reasoning_content` or `delta.reasoning`, or a nonempty
  `delta.tool_calls`. Role-only events, usage, heartbeats, finish events, and
  `[DONE]` do not win. SSE boundaries and UTF-8 code points may be split across
  transport chunks.
- Every raw upstream byte received before the winner's first token is buffered.
  The response then replays that exact prefix and continues the same winning
  stream; losing bytes are never mixed in. Expected losers are cancelled as
  soon as the winner is selected — for streaming clients this happens while
  the winner's body is still being delivered, so a raced request holds one
  wrapper slot, not N, for the rest of its generation. Losing HTTP contexts
  and router slots are closed/released exactly once. Downstream cancellation
  closes all lanes. Expected loser cancellation is health-neutral; genuine
  transport/upstream failures use normal health reporting.
- A failed lane does not prevent a sibling from winning. There is no additional
  whole-race round, but each lane retains the existing single capacity failover
  to a different node where capacity permits. If all lanes fail, a capacity
  error is preferred, then the last real error. If every lane completes
  normally without a token, an empty stream never wins early: the router
  returns the first completed lane's raw stream only after all lanes finish.
- A non-stream client still races upstream SSE streams. Only the winner is
  aggregated into the JSON Chat Completion; losers are never aggregated into
  the response or business usage.
- Only the winner writes session affinity. Losing selection affinity/counters
  are rolled back. Business metrics count one client request, one normal route,
  and only winner usage/TTFT. `GET /metrics` exposes separate
  `routing.playground_race` totals and per-model/per-node counters for
  requests, attempts, winners, loser cancellation, all-failed races, client
  cancellation, and winner TTFT; these counters do not add business usage.

- **OpenCode Go.** `opencode-go/deepseek-v4.1-flash` forwards to
  `https://opencode.ai/inference/go/openai/v1/chat/completions` with the
  upstream model id `deepseek-v4.1-flash`. The Go key stays in the router;
  clients keep using the local `dummy` key. The router sends a stable
  `x-opencode-session` (the caller's value when present, otherwise a hash of
  the initial context) and identifies itself with
  `User-Agent: nim-openai-router/1.0`. There is no account pin or fallback.
  Go `401`/`403`/`429` and normal upstream errors are returned unchanged,
  including `retry-after`, without trying NIM or Playground. For every router
  provider, downstream non-streaming chat is sent upstream as SSE and aggregated
  into one JSON completion, preserving reasoning, tool calls and final usage.
  The default 300-second read timeout limits gaps between upstream reads rather
  than total generation time; a timeout before the response returns `504` with
  code `upstream_timeout`. There is no additional router retry or concurrency
  increase for this aggregation.
  Configure the key, provider toggle and models at
  `http://127.0.0.1:8010/opencode-go-settings.html` (also linked from the
  permanent dashboard navigation and the Go provider card). The dashboard is
  the **only** Go key source: `OPENCODE_GO_API_KEY` is not read. Saved keys
  never appear in GET responses, metrics, logs or browser storage. One key is
  shared by every added Go model; there is no key pool or cross-provider
  failover. Disabling the provider preserves its key and models, while
  removing the last model or clearing the key disables it automatically.
  New requests for disabled or removed models stop immediately; an active
  stream may finish, including across a key rotation. Probes for disabled or
  removed models stop and their old results leave current business views.

  Use **同步最新模型** after saving the Go key to fetch the subscription's
  current catalog from `https://opencode.ai/inference/go/v1/models`. The router
  authenticates this public metadata request with the saved key and returns
  only models that account can use; the key is never included in snapshots,
  UI responses or browser storage. The router keeps the account's text chat
  models and relies on Go's documented translation to Chat Completions for
  models whose native API is Responses or Anthropic Messages. It persists
  their names and limits in the settings JSON and uses the refreshed catalog
  for validation after restart. If the
  upstream catalog no longer contains an already-added model, that model is
  removed; removing the last model disables the provider while preserving the
  key. A bundled catalog is used until the first successful sync and if the
  persisted file predates catalog synchronization. Each added model has a
  **测试** button; while the provider is enabled it sends one explicit
  32-token non-streaming request through that model and reports latency and
  token usage without returning response text or the key. Tests have a
  20-second timeout; upstream error bodies are not returned by the test API
  or recorded as test error metrics. Failed catalog activation restores the
  previous settings file and in-memory configuration before probes are reset.

  The router writes the dashboard configuration atomically to
  `~/.local/share/nim-openai/opencode-go-settings.json` with mode `0600` and
  restores it after restart. Set `NIM_OPENCODE_GO_SETTINGS_FILE` or pass
  `--opencode-go-settings-file` to use another private location. Each settings
  file belongs to exactly one running router process; do not point concurrent
  routers at the same JSON file. The dashboard
  forwards only its same-origin `/api/opencode-go/settings` resource to the
  loopback router's `/control/opencode-go/settings`; it binds to `127.0.0.1`
  and must not be exposed to a wider audience.

- **Context7 MCP cache proxy.** Caches `resolve-library-id` and `query-docs`
  in SQLite and keeps the upstream API key on the proxy server. The recommended
  stateless Streamable HTTP endpoint is `http://127.0.0.1:8081/mcp`; stdio
  remains available for compatible local clients. For launch commands,
  mcporter/OMP configuration, the loopback-only security boundary, and systemd
  deployment/rollback, see [context7_mcp/README.md](context7_mcp/README.md).

  **CodeGraph MCP.** An optional project-local `opencode.jsonc` enables the
  `codegraph` server through `/home/pc/.codegraph/current/bin/codegraph`. Run
  `codegraph init` once to build the local index; it stays current through the
  server's file watcher. Use `codegraph_explore` first for symbols, call flows
  and blast-radius questions. It indexes symbols rather than arbitrary text:
  use grep for string literals and Read/Grep for HTML, JSON and other content
  it does not index. Keep the machine-specific MCP configuration out of Git.

- **Official NIM provider console.** Manage NIM keys, enabled models and the
  model catalog at
  [http://127.0.0.1:8010/nim-settings.html](http://127.0.0.1:8010/nim-settings.html)
  (also linked from the dashboard). Every key shares the same enabled model
  list; public model ids remain `nim/<upstream-model-id>` and `@account-N`
  pins an account. On first use the console imports `NIM_API_KEYS` from the
  separate env-style router credential file and seeds the catalog from the
  built-in models. The first successful save takes ownership of NIM settings:
  the router persists them atomically with mode `0600` at
  `~/.local/share/nim-openai/nim-provider-settings.json` and restores that file
  after restart; the env key list is no longer a configuration source. Override
  the location with `NIM_PROVIDER_SETTINGS_FILE` or
  `--nim-provider-settings-file`. **Back up the settings file before a
  production deployment.** Each settings file belongs to exactly one running
  router process; do not point concurrent routers at the same JSON file.

  Full keys are never returned to the browser, written to logs or stored in
  browser storage. Adding or removing a key renumbers the `@account-N` aliases;
  deletion and reordering are rejected while the affected account is busy, so
  wait for in-flight work to finish before changing the pool. Catalog
  synchronization reads public model metadata once without a Bearer token; it
  does not validate credentials. Synchronization is non-destructive: it updates
  available metadata without
  deleting saved keys or manually selected models. A model absent from the
  catalog can be added by entering its upstream model id manually.

  Use the console's key-validation and model-test actions to check a credential
  or an enabled model before relying on it. Key validation requires an added
  model and sends a one-token chat completion directly to the NIM chat endpoint;
  only a complete upstream success reports HTTP 200. Rejected credentials use
  401/403, rate limiting uses 429 (the key is not marked invalid), unreachable
  upstreams use 502 and timeouts use 504. Tests are isolated from business
  statistics and rate-limit cooldowns. Model tests may take a long time on slow
  models; wait for the result rather than submitting duplicates. The page and
  its same-origin dashboard `/api/nim/*`
  proxy do not accept arbitrary upstream URLs or cross-origin control access;
  the dashboard forwards them to the loopback router's
  `/control/nim/settings`, `/control/nim/test` and `/control/nim/test-key`
  actions. Keep the dashboard bound to `127.0.0.1` and do not expose it to a
  wider audience.

  For the initial env import only, install the template as a private file,
  fill `NIM_API_KEYS` without putting real keys in the repository, and configure
  the router service:

  ```bash
  install -m 600 config/router.env.example ~/.local/share/nim-openai/router.env
  # Fill NIM_API_KEYS locally only if the first-run env import is needed.
  systemctl --user edit nim-router.service
  # [Service]
  # Environment=NIM_ROUTER_API_KEYS_FILE=%h/.local/share/nim-openai/router.env
  # Optional: Environment=NIM_PROVIDER_SETTINGS_FILE=%h/.local/share/nim-openai/nim-provider-settings.json
  systemctl --user restart nim-router.service
  ```

  After the first console save, later edits to `NIM_API_KEYS` do not overwrite
  or extend the saved settings. Existing keys in the env file are **not**
  deleted automatically; remove those legacy secrets separately after checking
  the imported settings and retaining any required backup.

  NIM account/model 429s use a durable cooldown ledger at
  `~/.local/share/nim-openai/nim-rate-limit-state.json` (override with
  `NIM_RATE_LIMIT_STATE_FILE` or `--nim-rate-limit-state-file`). The ledger
  contains account labels, model ids and timestamps only, never API keys.
  A 429 never retries inline: automatic routing drops affinity for that
  account/model and skips it on later requests. Recovery probes run at
  5m, 15m, 30m, 1h, 2h, 4h, 8h and 12h; after 12h they continue every 6h
  until a complete HTTP 200 completion. Transport errors and 5xx responses
  neither clear the cooldown nor reset its quota-derived schedule. A fast
  recovery probe waits 10 s, but a slow model (measured TTFT above that,
  currently `nim/moonshotai/kimi-k3.1-pro`) waits
  `NIM_RECOVERY_PROBE_TIMEOUT_S` (default 120 s, capped by the model probe
  timeout) so a slow-but-healthy account is not held in cooldown forever.
  `NIM_RECOVERY_PROBE_MAX_INTERVAL_S` optionally caps the backoff schedule
  (default `0` = uncapped historical schedule); when set, both the checkpoint
  intervals and the persistent cadence are bounded by it. Fixed
  `@account-N` requests remain pinned. Metrics and the dashboard expose
  `rate_limit_state`, `rate_limit_age_s`, `consecutive_rate_limits`,
  `next_recovery_probe_in_s` and the last recovery result. If every automatic
  account is cooling, the router returns local 429 `account_pool_exhausted`
  without an upstream call.

  Do not add the Go subscription key to that NIM credential file. Disabled
  models disappear from `/v1/models` and current dashboard business views.
  DeepSeek V4.1 Flash metadata is 1,000,000 context and 384,000
  output tokens, with `low`, `high`, and `max` reasoning effort. A `403`
  means the workspace subscription or privacy/region policy does not allow
  the model; fix it in the OpenCode Console rather than retrying locally.
- **Pinned model.** `<public-model>@ph01` → wrapper on port
  8000, `@vietnam01` → 8001, `@malaysia01` → 8002,
  `@thailand01` → 8003. Equivalent 79XX assignments apply to future models.
- **Default model** `playground/moonshotai/kimi-k3.1-pro` uses short-lived sticky routing across
  all healthy configured wrappers. The initial system/user context and tools
  form a SHA-256 session key; the router stores only that hash and a node name.
  Repeated turns prefer the same node for prefix-cache locality while spare
  active capacity remains. Automatic routing selects the active node with
  the least business traffic and a free slot (5 local in-flight requests).
  A single request wakes a healthy frozen node only when no active free slot
  remains. A raced request needs one slot per lane on distinct nodes, so when
  the active pool cannot host every lane it wakes one frozen node per
  remaining lane. There is no round-robin distribution. A full active node
  spills to another active free node before considering frozen capacity.
  Affinity expires after 5 minutes, so frozen/idle nodes lose old stickiness
  naturally; no keepalive or special frozen health check is needed.
  Before automatic selection, the router probes candidate `/health`
  endpoints in parallel (2 s timeout), caching only successful results for
  5 s; failures are retried on the next request. Unhealthy nodes, including
  stale affinity targets, are skipped. If none are healthy, the router
  returns 503 with `{"error":{"code":"no_healthy_instances", …}}`.
  `NIM_ROUTER_AFFINITY_TTL_S` changes the
  affinity expiry (default 300 s, aligned with idle page freezing).
  Explicit `@node` requests never fail over to another country.
  A pre-stream upstream **capacity** error (429/500/502/503/504/529 with a
  capacity marker) is retried once on a different healthy node: the failed
  node is skipped, its sticky affinity is dropped so the session does not
  stick back onto it, and the retry never joins the admission queue. If no
  spare node is available the original upstream error is returned unchanged.
  Pinned `@node` requests never fail over.
  When every candidate is already at its local in-flight limit, the router
  keeps the request in its own admission queue instead of forwarding it to a
  wrapper semaphore. A slot released by any candidate wakes one waiter, which
  re-selects under the same lock, so the first freed slot serves the oldest
  waiting request whichever country frees it. The wait is bounded by
  `NIM_ROUTER_QUEUE_TIMEOUT_S` (default 300 s, `0` disables the timeout) and
  returns `503 queue_timeout` when it expires. At most `NIM_ROUTER_QUEUE_MAX`
  requests may wait at once (default 64, `0` = unlimited); the next one gets
  `503 router_busy`. Pinned `@node` requests and monitor probes never wait
  here: pins stay on their node and probes keep their existing dispatch
  behavior, though a probe dispatched when every candidate is full may still
  queue inside a wrapper. A running probe holds one of the shared wrapper
  slots and is counted as occupied capacity for admission: business traffic
  is diverted to another free node or waits here instead of overfilling
  that wrapper.
  Each wrapper publishes a `queue` block in `/health` and `/metrics`
  (`max_concurrency`, `in_use`, `free`, `queued`, `queue_waits_total`,
  `queue_wait_samples_total`, `queue_wait_ms_avg`). The router reads
  `max_concurrency` for admission (older wrappers default to 2), and reserves
  slots for both business traffic and its own monitor probes: a running probe
  holds one of the shared wrapper slots, so business admission counts it and
  sends the next request to another free node or to the router queue instead
  of overfilling that wrapper. It also reads the published `in_use` and
  `queued`: a node whose wrapper reports any waiter is treated as saturated,
  and the reported in-use count raises effective occupancy. Effective
  occupancy is the wrapper's last reported `in_use` plus every slot
  reservation the router made after that `/health` probe was dispatched —
  live or already released. Released reservations keep counting because a
  cancelled race lane stays in the wrapper's semaphore until the wrapper
  observes the disconnect (and while it retries upstream capacity errors),
  which can outlast the next selection. A local release never lowers the
  last reported occupancy, and each node's reservation mark is snapshotted
  before the probe is dispatched, so lanes admitted while another probe is
  still in flight are counted as new. The cost is conservative admission for
  at most one health-cache interval (5 s) after a lane completes. Older
  wrappers without a queue block keep the router-local counters and the
  historical capacity of 2. Direct wrapper
  clients still use the local semaphore, so cross-process admission is not a
  hard guarantee. Waiting averages count only completed or cancelled waits.
  `排队 N` therefore means those waiters inside that wrapper — pinned `@node`
  or direct wrapper clients, or the brief window while cancelled race lanes
  are torn down; because the router refuses to add a lane while the wrapper
  reports waiters, such queues stay transient. The dashboard shows `排队 N`
  beside a full node and a queue card on the instance detail page.
  `GET /metrics` exposes `routing.wrapper_queue` (per node: `in_use`,
  `queued`, `max_concurrency`, `queue_waits_total`, `queue_wait_ms_avg`) and
  `routing.wrapper_queue_totals` (`in_use`, `queued`, `nodes`, `nodes_queued`,
  `queue_waits_total`). The Dashboard aggregate shows `节点排队 N` next to
  `router 排队 N`. Sustained wrapper queueing is observability only; it never
  disables racing. `active_streams` still counts
  accepted requests, so `6 / 5` means one request is waiting inside that
  wrapper (typically a pinned or direct client).
- **Model probes.** Every enabled unified model (not every fixed
  `@node`/`@account`) is probed through automatic routing every 300 s.
  This includes configured NIM and OpenCode Go models. Go probes use a
  dedicated `ses_probe_*` session and do not alter affinity or business
  counters. Valid Go samples use the same independent `probe_history` and
  dashboard probe aggregation as the other providers.
  The probe streams a fixed short prompt with `max_tokens=100` and a
  250 s timeout. Its TPS is `usage.completion_tokens / total elapsed`;
  TTFT is measured from dispatch to the first generated reasoning,
  content or tool-call delta. The selected target is reported with the
  result. Probe requests do not change affinity, route counters,
  request/error totals or business TPS/TTFT, but their reserved wrapper slot
  counts toward business admission while the probe runs. Valid samples have
  an independent `probe_history`; dashboard probe TPS/TTFT use the selected
  window and the same absolute-time buckets as business charts. Model results
  aggregate into Provider results, and the global probe card aggregates those
  Provider results only, with one global TPS series and one sample-weighted
  global TTFT series. Missing usage or a failed probe leaves TPS/TTFT blank
  rather than inserting zero, and results older than two probe cycles plus
  the 250 s timeout are treated as unknown. Playground probes also carry
  raw stage timings from the wrapper (`x-nim-timings`): wake, queue,
  CAPTCHA mint and upstream response headers; the router adds response
  header and first-token stages. If headers never arrive, the router
  reads the already-completed stages from the target's `/metrics` before
  its timeout, so a timeout can still show that CAPTCHA completed and the
  request was waiting upstream. They are diagnostic numbers, not a
  success/slow threshold.
  `NIM_PROBE_INTERVAL_S`, `NIM_PROBE_TIMEOUT_S` and
  `NIM_PROBE_MAX_TOKENS` override the defaults. `scripts/nim-systemd.sh`
  provisions a private per-instance `NIM_MONITOR_PROBE_KEY` for signed
  probe requests. Upgrade and restart wrappers before the router so a
  running router reloads those credentials only after verification works.
- `GET /v1/models` lists enabled model groups, `@node` aliases, and
  configured API-provider models; `GET /health` returns wrapper health plus
  `nim` and `opencode_go` provider state. Controller-disabled nodes remain
  visible in `inactive_instances` but are not probed and do not make overall
  health fail; enabled unhealthy nodes still return 503. Unknown names return
  `model_not_found`; a registered model without wrappers returns `no_instances`.
- Discovery: scans `~/.local/share/nim-openai/instances/*/env` at start
  and every 15 s (lazy, on request), so adding an instance needs no
  router restart. Instance directory: `NIM_ROUTER_INSTANCES_DIR` /
  `--router-instances-dir`.
- `nim-router.service` (installed + enabled by `nim-systemd.sh`) runs
  on `127.0.0.1:8011` under `default.target`, `Restart=on-failure`.
  It needs no browser or proxy; `trust_env=False` and **no inherited HTTP
  proxy** apply to API-provider calls. NIM credentials come from the provider
  console settings file after its first save; before that, the initial import
  reads `NIM_API_KEYS` from `NIM_ROUTER_API_KEYS_FILE` (default `./.env`).
  OpenCode Go credentials remain dashboard-owned. The repository includes a
  blank template at `config/router.env.example`; keep the real file mode `0600`
  outside git. Wrappers keep their own Clash listener. The maintenance state
  lives under `~/.local/share/nim-openai/`, never inside a versioned release;
  it is loaded synchronously before the new Router process accepts traffic.

Verified live on 2026-11-10: `/v1/models` lists all four instances;
non-stream default model → PH01 (`好的`, 114 tokens); stream via
`…-thailand01` returns full SSE ending `[DONE]`; explicit
`…-vietnam01` returns `vn-ok` from that node only; router-side
`active_streams` stays 0 while wrappers report traffic (no
double-counting).



Each wrapper exposes `GET /metrics` — sliding-window token/throughput
stats recorded in-process: token deltas are counted as stream chunks
arrive, so TPS is live during generation, not only after a request
finishes. Request totals count each accepted request once when it arrives;
completion only updates its success/error status. In-flight requests remain
included in request totals and are also shown separately as active streams.
The `queue` block reports local admission: `max_concurrency`, `in_use`,
`free`, `queued`, `queue_waits_total`, `queue_wait_samples_total` and
`queue_wait_ms_avg`. Only completed or cancelled waits contribute to the
average. `queued` counts requests that have not reached upstream because every
local slot was busy; automatic router traffic normally waits in the router
instead, so this is mostly pinned or direct clients.
One aggregator serves a realtime panel for every instance:

TTFT is measured from request entry to the first token-bearing delta
(`content`, `reasoning_content`, or `tool_calls`); role-only, usage and
finish chunks do not start the clock. Only normally completed streaming
requests contribute a sample. Non-stream requests, monitor probes,
upstream failures and cancellations are excluded. `/metrics` exposes
`ttft_ms_total` and `ttft_samples_total`, plus `ttft_ms_avg_1s`,
`ttft_ms_avg_10s` and `ttft_ms_avg_60s`. The dashboard converts those
cumulative counters into sample-weighted window means per node/account,
model, provider and globally; missing samples stay `null` and are never
drawn as zero. TPS and TTFT share one chart: TPS bars use the left
axis, TTFT is a purple line on the right `ms` axis.

TTFT limits: it is measured inside the serving process, so it excludes
the client→proxy network hop; queueing and captcha/token work before the
first token are included. Only completed streams contribute, so a stream
that is cancelled after its first token never enters the average.
The legacy trend uses sample-weighted means and keeps its existing
one-second counter quantization. The separate completed-request cards use
`GET /request-metric-events?since=<seq>` for exact completion-time buckets.
That endpoint retains up to 20,000 successful requests or 48 hours, returns
only new sequence numbers, and never includes monitor probes, failures or
cancellations. A restart or expired cursor discards incompatible local event
history. Older wrappers without this endpoint retain counter-based GTPS/TPS
and TTFT mean/sigma over the precise 30-minute history; their P90 is `null`,
not inferred from bucket averages. Cumulative counters and event rows recorded
by a pre-clamp wrapper keep their old, unclamped values until that wrapper is
upgraded and restarted, because a sum of old GTPS values cannot be
reconstructed. API-provider usage events are sampled by the dashboard and use
the new clamp immediately; wrapper instance counters require the rollout.

New request-metric definitions:

- **GTPS** = completion tokens / generation time, where generation time is
  `max(1 second, request end − first valid token)`. Sub-second post-TTFT
  delivery is below the declared one-second resolution, so it is clamped to
  that resolution; GTPS is a conservative rate at this resolution, not an
  exact sub-second measurement. The clamp is applied when each sample is
  recorded, including its stored generation denominator, so bucket overall
  and per-request averages remain consistent. Its numerator includes only
  streaming requests with a measured first token and positive total duration.
  The overall value is the sum of those tokens divided by the sum of clamped
  generation intervals; the per-request average is the arithmetic mean of
  individual clamped GTPS values. TTFT and TPS keep their real measured
  values and are not clamped. A sub-second request can therefore show a lower
  GTPS than TPS even though GTPS excludes TTFT; that is the intended effect
  of the one-second floor, not a calculation error.
- **TPS** = completion tokens / full request duration. It includes TTFT but
  excludes idle time between requests. Successful non-stream requests enter
  TPS only. Overall and per-request averages use their corresponding raw
  totals, never averages of bucket or provider averages.
- **TTFT** cards show total wait, sample-weighted mean, population sigma
  (`÷ n`), P30 and P90 with linear interpolation. GTPS, TPS and TTFT share
  the window-throughput bucket grid: `max(1, ceil(window_seconds / 96))`
  seconds per bucket (1s/4s/19s/75s/225s for 60s/5min/30min/2h/6h). Each
  bucket shows the mean bar, mean±sigma interval, P30 dashed line/circle, P90
  diamond and sample count as applicable. Sigma intervals are omitted for
  `n < 2`. Raw TTFT samples across all selected nodes and providers are
  combined before P30/P90; bucket percentiles are never averaged.
- Every request belongs wholly to the bucket containing its `end_ts`.
  Empty buckets stay empty. The existing time-attributed chart remains
  labelled **窗口吞吐** for comparison; it is not the new per-request TPS.
  Hovering a new bucket exposes its raw token/time/sample totals and formula.

When integrating with the monitor-probe feature, keep the signed probe
exclusion so synthetic health probes never enter business TTFT samples.

```bash
systemctl --user status nim-dashboard.service   # installed by nim-systemd.sh
firefox http://127.0.0.1:8010/                  # realtime panel
curl -s http://127.0.0.1:8010/api/stats | python3 -m json.tool
```

- `scripts/nim_dashboard.py` (stdlib-only) scans
  `~/.local/share/nim-openai/instances/*/env`, polls each wrapper's
  `/metrics` + `/health` once per second (one thread per instance;
  re-scans every 15s for new instances), and serves `/` (dark HTML
  table with per-instance sparklines) and `/api/stats` on port 8010
  (`NIM_DASHBOARD_PORT` to change). The web page requests
  `/api/stats?view=compact`, which reuses the same aggregation while omitting
  raw probe history and duplicate legacy fields; per-window responses share a
  short-lived serialized cache and concurrent builds are coalesced. The page
  refreshes every 2 seconds, pauses while hidden, and never aborts a slower
  in-flight request. Plain `/api/stats` retains the full diagnostic payload.
- API business TPS uses the router's bounded, in-memory final-usage events.
  `GET /usage-events?since=<seq>` returns only new events, a process
  `generation`, and an explicit dropped-event count; full event history is
  never added to the one-second `/metrics` polling response. Streamed output
  is evenly attributed from the measured first token to the end of the
  request; non-stream output uses the full request interval, including TTFT.
  This is an interval average, not an instantaneous per-token speed. Long
  answers are backfilled only when their final usage arrives. Playground
  continues to record incremental token deltas as described above.
- API events retain 48 hours in memory, up to 20,000 requests in the router,
  and disappear on restart. A changed generation or expired cursor clears
  incompatible API history and marks a gap; the dashboard never mixes the old
  completion-second counter delta back into TPS. If `/usage-events` is not
  available, API TPS remains blank and the page asks for a router upgrade.
  Deploy the router before the dashboard. The displayed window total counts
  only output generated during that window, not the whole final response.
- Per-instance columns: health, TPS over 1s/10s/60s, active streams,
  requests/errors in 60s, prompt/completion token totals, last error.
  For node rows the active column reads `<business in-flight> /
  <local cap> 条` — the business in-flight count only, never probe
  reservations — and appends ` · 排队 N` when the wrapper reports waiters
  and ` · 检测 N` when N monitor probes hold slots (router-reported
  `probe_inflight` from its `/metrics`; omitted when the router does not
  send it). The status line repeats the same badges beside **已满**, which
  is decided by business + probe occupancy against `active_cap`, not by
  business alone. Older dashboards ignore the `probe_inflight` field;
  routers without it display no `检测` badge and the **已满** check falls
  back to business in-flight, as before. A node without a `queue` block
  (older wrapper) keeps the historical cap of 2.
- Provider hierarchy includes **OpenCode Go** as a separate single-credential
  provider whenever it has an active dashboard key and at least one enabled
  model. Its cards, probe,
  TPS/TTFT, tokens, request/error counts and global trend series reuse the
  provider presentation without mixing provider totals.
- Playground node status includes the wrapper's idle-freeze snapshot from
  `/health.idle_freezer`: **已冻结**, **活动** / **活动 · keeper**,
  **冻结未启用** (the instance explicitly set `NIM_FREEZE_IDLE=0`), or
  **状态未上报** (freeze is enabled but health has not returned a snapshot
  yet). Frozen is an independent page-lifecycle state; it does not turn the
  node's health dot red. Raw probe stage timings (wake / queue / CAPTCHA /
  upstream headers / first token) remain available in router metrics for
  diagnostics but are hidden from the dashboard; no subjective slow threshold
  is added.
- Each model endpoint table starts with an **automatic route** business
  aggregate row. Every row's `TPS 检测` is its business-window aggregate and
  `TTFT` is its business-sample-weighted mean; neither column contains probe
  measurements. The virtual row uses the model's business aggregate, while
  real node/account rows use their own business history. Missing business
  samples show `–`; model-level data is not copied onto real nodes.
- **Terminal panel**: `scripts/nim_dashboard.py terminal` — curses UI
  reading the same aggregator data (no extra wrapper traffic). Keys:
  `↑/↓` or `j/k` select instance, `Enter/d` open details, `b/Esc` back,
  `q` quit. Detail view shows full connection info, health, throughput,
  TPS trend, and last error.
- `/api/instance/<name>` returns one instance's complete cached health
  + metrics + history (no extra wrapper traffic). Unknown names → 404.
- **Web detail page**: clicking an instance name on the overview (or
  opening `/instance/<name>`) shows a per-instance page: status/TPS
  cards, full 1s/10s/60s window stats, cumulative counters, playground
  health (page URL, hCaptcha, widget, CDP target), 3-minute trend
  charts for TPS and active streams, and links to that wrapper's
  `/health`, `/metrics` and `/docs`. Served from the same cached data
  (no extra wrapper traffic); the HTML shell loads for any name and
  shows "unknown instance" client-side when the API 404s.
  charts for TPS and active streams, and links to that wrapper's
  `/health`, `/metrics` and `/docs`. Served from the same cached data
  (no extra wrapper traffic); the HTML shell loads for any name and
  shows "unknown instance" client-side when the API 404s.
  When the wrapper publishes `health.queue`, the page adds a
  **排队** card and Concurrency / Queue waits rows.
- **Connection info**: the overview has a unified-entry block
  (Base URL `http://127.0.0.1:8011/v1/chat/completions`, a
  `/v1/models` link, the default model → instance mapping, unknown →
  `model_not_found`, and a live `x/y routes ready` counter). A new
  Model column shows each instance's public model name, and each
  detail page has a **Call this node** card: Base URL, Model, direct
  wrapper URL, default-routing note, and a copyable curl example.
  (`NIM_ROUTER_PORT`, `NIM_ROUTER_DEFAULT`, `NIM_ROUTER_DEFAULT_INSTANCE`
  env vars mirror the router config.)
- The `nim-dashboard.service` unit has no display dependency and is
  enabled under `default.target` (starts at boot, not at login).

Verified live on 2026-11-08: during a streamed generation the panel's
TPS climbed in real time (ctok 122 → 128 → 134 → … with
`active_streams=1`), and PH instance traffic from a real client showed
`tps_10s ≈ 9.4` without any synthetic load.

### Idle page freeze — save ~60% CPU per idle instance

Each Playground tab runs hCaptcha + React JS continuously (~45–57% CPU in
the renderer + ~18% in the GPU process, even with no traffic). Idle freeze
and the per-model keeper are enabled by default. Each wrapper freezes its
tab via CDP `Page.setWebLifecycleState {frozen}` after
`NIM_IDLE_FREEZE_AFTER_S` (default 300s) without requests, and activates it
again just before minting the next captcha token. Set
`NIM_FREEZE_IDLE=0` in an instance env to opt that node out; `--no-freeze-idle`
does the same for a manual CLI run.

A per-model lease prevents every page of one model from freezing. One wrapper
is elected keeper globally, heartbeats every 5s and remains active; other
wrappers freeze when idle. A lease older than 15s can be replaced by another
wrapper, which immediately wakes its page. Keepers participate in normal
routing with no reserved capacity, and single-instance models remain active.
`/health` reports `idle_freezer.state`, `is_keeper`, heartbeat age, takeover
count and last transition age. Coordination and lifecycle operations are
best-effort and never block the request-path wakeup.

Verified live on 2026-11-19 for Kimi and Step: after 300s, ph01 was the sole
active Step keeper while idle Vietnam/Thailand/Malaysia pages were frozen.
Stopping ph01 led Vietnam to acquire the keeper lease and activate; its next
pinned request returned 200 with SSE and usage. A separate pinned request
also woke frozen Thailand without changing keeper ownership. Restarting ph01
did not steal the lease back.

Measured (15s `/proc/stat` sampling): idle tab renderer drops from
~45–57% to **~0%**; the first request after a freeze wakes the page
(`playground page activated` in the wrapper log) and completes normally.
Freeze is best-effort: any CDP failure is logged at debug level and never
fails a request. Note `ps` `%CPU` shows the **process-lifetime average**,
so a long-lived frozen renderer still displays ~50% — sample `/proc/stat`
deltas (or check `page frozen after … idle` in the wrapper log) to see
the real state.

**Do not use headless Chrome to save CPU** (tested on this machine,
2026-11-10): `--headless=new` forces SwiftShader software rendering, so
the gpu-process alone burns 54–96% CPU — worse than headed. Functional
smoke (captcha + completion) does pass in headless; it is only a CPU
regression.

## What the page does

1. Mints a single-use invisible-hCaptcha token (`P1_…`) and puts it in
   `nv-captcha-token`.
2. `POST https://buildapi.ngc.nvidia.com/v2/predict/models/qc69jvmznzxy/kimi-k3_1-pro`
   with an OpenAI-style body (`tools`, `tool_choice: auto`, `stream: true`,
   `reasoning_effort: low`, `max_tokens: 16384`, `seed: 0`).
3. Streams SSE: `reasoning_content` → `tool_calls` → `finish_reason=tool_calls`.
4. Executes `name_a_color` against `https://api.color.pizza/v1/?values=…`,
   strips `swatchImg`, appends `assistant.tool_calls` + `role=tool`, and sends a
   second LLM request with a **new** captcha token.
5. Streams the final `content` (`Medium Slate Blue`) with `finish_reason=stop`.

The public `integrate.api.nvidia.com` route is not used: at capture time it did
not expose `kimi-k3.1-pro` (only `moonshotai/kimi-k2.6`), and the Playground
proxy does not accept `nvapi-` keys.

## Quick start

```bash
pip install requests

# One fresh token per expected LLM call (this prompt needs two).
export NV_CAPTCHA_TOKENS="P1_xxx,P1_yyy"

python3 kimi_k3_1_pro.py \
  "Use the name_a_color tool with color_hex #7B68EE, then tell me the color name it returns. Keep the answer short."
```

Options:

```
--token P1_…            repeatable; one per LLM call
--tokens-file FILE      JSON list of tokens or captured request objects
--reasoning-effort      low|medium|high|max   (default low)
--max-tokens INT        default 16384
--seed INT              default 0
--show-payload          print each request body
--hide-reasoning        don't echo reasoning_content
```

`--tokens-file` accepts either `["P1_…", "P1_…"]` or the captured objects with
`headers["nv-captcha-token"]`.

## Getting a fresh, unused token

Tokens are **single-use**, so copying one from a request the page already sent
will fail with `Token is invalid`. The page's invisible hCaptcha widget can
mint a fresh one on demand without sending a request:

```js
// DevTools console, on the Playground page (window.hcaptcha is defined once
// the chat mounts).
const widget = document.querySelector("iframe[data-hcaptcha-widget-id]")
  .dataset.hcaptchaWidgetId;
const { response } = await hcaptcha.execute(widget, { async: true });
copy(response); // P1_…
```

Run `hcaptcha.execute(...)` once per LLM call. If `window.hcaptcha` is still
`undefined`, the page is probably still behind the AWS WAF challenge — wait for
the composer to render and retry.

Alternative without touching the hCaptcha API: arm a one-shot blocker, click
**Send**, and read the token from the request the page was about to make:

```js
window.__blocked = null;
const orig = window.fetch;
window.fetch = async function (input, init) {
  const url = typeof input === "string" ? input : input?.url || "";
  if (url.includes("buildapi.ngc.nvidia.com/v2/predict/models")) {
    window.fetch = orig;
    const headers = {};
    new Headers(init?.headers || {}).forEach((v, k) => (headers[k] = v));
    window.__blocked = { headers, body: init?.body };
    return new Response("data: [DONE]\n\n", {
      status: 200,
      headers: { "content-type": "text/event-stream" },
    });
  }
  return orig.apply(this, arguments);
};
// now click Send, then:
// copy(window.__blocked.headers["nv-captcha-token"])
```

That fake response leaves the chat UI in an error state, so reload afterwards.

Tokens are short-lived (a 15-minute-old token was rejected) and single-use, so
run the script right away. Mint two up front if the model is expected to make a
tool call.

> The captcha is an anti-automation control. This repo is for request analysis
> and local experimentation; use the official NIM API with an API key for
> production workloads once the model is published there.

## Validated run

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

`652p/28c` matches the browser capture exactly, and the script's request #2
payload compares equal to `capture/request_2.json` (including the compact
`swatchImg`-stripped tool message).

## Limits and caching

See [LIMITS.md](LIMITS.md). No `429` appeared up to 10 concurrent requests,
12 requests at 1/s, or ~80k tokens in an 8s burst. Overflow requests are
delayed, not rejected. The prompt cache is 128-token block granular, and cache
hits are best-effort across backend replicas.

## Files

```
kimi_k3_1_pro.py                 repro / tool-loop client
nim_openai/                      OpenAI-compatible wrapper (Starlette)
nim_openai/router.py             unified gateway backend (model → wrapper / provider)
nim_openai/opencode_go.py        OpenCode Go single-key upstream + usage accounting
nim_openai/opencode_go_settings.py dashboard-owned Go config, catalog and persistence
reports/router/opencode-go-settings.html local provider settings UI
scripts/live_smoke.py            OpenAI SDK smoke test
scripts/nim-stack.sh             per-instance Chrome + wrapper management
scripts/nim-systemd.sh           install units; all, or one selected instance
scripts/probe_playground.py      isolated page/CAPTCHA/endpoint diagnostics
scripts/nim_dashboard.py         aggregated live TPS panel (port 8010)
scripts/ph_chrome.py             per-instance Chrome launcher / token factory
systemd/                         systemd user units (source of truth)
systemd/nim-router.service       unified gateway (port 8011)
tests/                           unit tests
tests/                           unit tests
DESIGN.md                        UML/Mermaid design
ANALYSIS.md                      full interaction write-up
LIMITS.md                        RPM, TPM, concurrency and cache probe
capture/request_1.json           POST #1 body
capture/request_2.json           POST #2 body (tool-loop follow-up)
capture/response_1.sse           raw SSE, tool-call turn
capture/response_2.sse           raw SSE, final answer
capture/tool_name_a_color.raw.json    raw color.pizza payload
capture/tool_name_a_color.sent.json   payload after swatchImg stripping
capture/request_headers.json     headers, token redacted
capture/limits/                  raw probe results
```

## Maintenance

[Local admission barrier, legacy migration blockers and isolated recovery drill](docs/maintenance-window.md)
