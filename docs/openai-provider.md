# OpenAI provider (ChatGPT OAuth)

One dashboard-managed OpenAI provider backed by a single official ChatGPT
OAuth account (Plus/Pro quota). Clients call the existing unified router with
`openai/` model IDs; the provider translates Chat Completions to the ChatGPT
Codex Responses protocol and streams Chat Completions back. It never falls
back to NVIDIA NIM, Playground, OpenCode Go or a platform API key.

## Public surface

- `GET /v1/models` lists enabled `openai/<model>` and `openai/<alias>` IDs when
  the account is signed in and the provider is enabled.
- `POST /v1/chat/completions` accepts `openai/...` models only. IDs without the
  prefix, unknown IDs, `@` suffixes, disabled models/aliases and disabled
  providers return `404 model_not_found`. A disabled alias target returns
  `503 alias_target_unavailable`.
- OpenAI models cannot be added as targets of `proxied/` model-proxy aliases;
  the model proxy rejects them so a failed OpenAI request cannot silently
  switch to another provider.
- Existing gateway auth behavior is unchanged (router `/v1` auth is not
  enabled by this change; dashboard POST routes keep the existing same-origin
  guard). NIM, Playground and OpenCode Go providers are untouched.

## OAuth account

- Default official endpoints/client: `https://auth.openai.com/oauth/authorize`,
  `https://auth.openai.com/oauth/token`, `https://auth.openai.com/oauth/revoke`,
  redirect `http://localhost:1455/auth/callback`, client
  `app_EMoamEEZ73f0CkXaXp7hrann`, scopes
  `openid profile email offline_access`. Override with
  `NIM_OPENAI_OAUTH_CLIENT_ID`, `NIM_OPENAI_OAUTH_AUTHORIZE_URL`,
  `NIM_OPENAI_OAUTH_TOKEN_URL`, `NIM_OPENAI_OAUTH_REVOKE_URL`,
  `NIM_OPENAI_OAUTH_REDIRECT_URI`, `NIM_OPENAI_OAUTH_SCOPES`.
- Login is authorization-code + PKCE (S256), single active pending state,
  10-minute expiry. When the redirect URI is a localhost HTTP URL the router
  briefly binds that callback listener; if the bind fails the dashboard still
  accepts the pasted callback URL. When the redirect URI points at the
  intercept application port, traffic can be forwarded to
  `GET /oauth/openai/callback`.
- `POST /control/openai/oauth/start` returns `authorize_url`, `state`,
  `redirect_uri` and listener status. `POST /control/openai/oauth/complete`
  accepts `{"callback_url": "..."}` or `{"code": "...", "state": "..."}`.
  `POST /control/openai/oauth/logout` attempts an upstream refresh-token
  revocation and always deletes local credentials.
- Credentials are stored with mode `0600` at
  `~/.local/share/nim-openai/openai-provider-credentials.json` (override
  `NIM_OPENAI_PROVIDER_CREDENTIALS_FILE` or
  `--openai-provider-credentials-file`). Existing provider settings use the
  same 0600 plaintext JSON convention.
- Expired tokens refresh single-flight (60 s skew or on upstream 401, one
  retry). Rotated refresh tokens are persisted atomically. Definite rejection
  of refresh credentials marks the account `reauth_required`: later requests
  fail with `401 openai_reauth_required` without calling upstream until the
  account is signed in again. Network/5xx refresh failures return 502/504
  without discarding credentials.
- Tokens, authorization codes, PKCE verifiers and account email/ID never
  appear in snapshots or logs; uvicorn access logs redact OAuth query secrets.

## Models, aliases and capabilities

- Settings live at `~/.local/share/nim-openai/openai-provider-settings.json`
  (mode 0600; override `NIM_OPENAI_PROVIDER_SETTINGS_FILE` or
  `--openai-provider-settings-file`). Credentials are stored separately.
- Catalog sync calls
  `https://chatgpt.com/backend-api/codex/models?client_version=1.0.0`
  (override with `NIM_OPENAI_MODELS_CLIENT_VERSION`) with the account bearer
  token. The catalog runs automatically after login when the router loop is
  running, periodically per `auto_sync_interval_s` (default 6 h), and on
  demand via `{"action": "sync_models"}`. Failed syncs keep the previous
  catalog and persist `last_sync` with `ok=false` and the error.
  Sync and `/v1/models` never spend inference quota.
- New models default to enabled; known models keep their enable/disable flag
  across syncs. Delisted models leave the catalog; aliases remain visible with
  `target_available=false` until fixed or deleted.
- Aliases use public IDs `openai/<alias>` and point at one catalog model.
  Conflicts with catalog model IDs return `409 alias_conflict`; duplicates
  return `409 alias_exists`. Model/alias enable, alias add/delete and
  capability changes take effect for new requests immediately.
- Capability metadata (`streaming`, `multi_turn`, `images`, `tools`,
  `structured_output`, `reasoning`) comes from the synced catalog entry when
  present or is derived from its explicit fields (`input_modalities`,
  `tool_mode`, `supports_parallel_tool_calls`, `supported_reasoning_levels`);
  anything not stated (`structured_output` by default) stays disabled on the
  conservative default (`streaming` + `multi_turn`). The settings page
  capability chips toggle declarations, or call:
  `{"action": "set_model_capabilities", "model": "gpt-x", "capabilities": {"tools": true}}`.
- Unsupported capabilities return `400 invalid_request_error` with code
  `unsupported_capability`; unsupported parameters/extra fields return `400`
  with code `unsupported_parameter` (never silently ignored). Structured
  `response_format` is accepted only for `openai/` models and only when the
  model declares `structured_output`.

## Upstream translation

- Incoming messages map to `instructions` (system/developer) and stateless
  `input` items (`store: false`): user text/images, assistant messages and
  `function_call` items, tool outputs as `function_call_output`.
- Tools map to Responses function tools; `tool_choice`, `parallel_tool_calls`,
  `max_tokens`/`max_completion_tokens` → `max_output_tokens`,
  `temperature`, `top_p`, `response_format` → `text.format`,
  `reasoning_effort` → `reasoning.effort` are translated when declared.
- `n != 1`, `stop`, `seed`, `presence_penalty`, `frequency_penalty`,
  `logprobs`, `top_logprobs` and unknown fields are rejected with clear 400s.
- Upstream Responses SSE events are converted to Chat Completions chunks (text,
  `reasoning_content`, tool-call deltas, finish reason, optional usage chunk)
  and `[DONE]`; non-stream requests aggregate the same stream internally.
- Errors: 401 after one refresh attempt → `openai_reauth_required`; 429 →
  `rate_limit_exceeded` with `Retry-After` when supplied; 400 →
  `upstream_bad_request`; 5xx/transport → 502 `upstream_error`; timeouts →
  504 `upstream_timeout`.

## Independent limits (defaults)

| Limit | Default |
|---|---|
| `max_concurrency` | 2 |
| `queue_max` / `queue_wait_s` | 64 / 300 s (queue full → `503 server_overloaded`, wait timeout → `503 queue_timeout`) |
| `rpm` / `tpm` | 60 requests/min / 0 (unlimited); over limit → `429 rate_limit_exceeded` + `Retry-After` |
| `connect_timeout_s` / `read_timeout_s` / `total_timeout_s` | 15 / 300 / 600 s |
| `refresh_timeout_s` | 15 s |
| `auto_sync_interval_s` | 21600 s |
| `proxy_url` | `http://127.0.0.1:7897` (explicit, `trust_env=False`) |

Limits are stored with the provider settings; updates apply to new requests.

## Usage statistics, quota and logs

- Official quota is unknown and never estimated: no quota bars, remaining
  quota, cost estimates or budgets. Token counts come only from upstream
  usage; missing usage is counted as missing, never synthesized.
- Provider snapshot `usage` reports `pending` (in-flight requests whose final
  usage is not settled), `delayed_events_total` (streaming usage arriving only
  at stream end; usage events carry `usage_delayed=true`),
  `backfilled_events_total`, `missing_usage_total`, `errors_by_category`
  (`auth`, `rate_limit`, `timeout`, `unsupported`, `overloaded`, `upstream`,
  `target_unavailable`, `cancelled`) and separate test counters.
- Minimal test prompt: `POST /control/openai/test` with `{"model": "openai/..."}`
  sends one non-stream request (`Reply with exactly OK.`, `max_tokens=16`).
  It uses `proxy_test` context so business counters stay unchanged; its
  counters are reported separately and the response marks `consumed_quota`.
  The dashboard requires explicit confirmation with the cost warning.
- OAuth fields, request headers and upstream error bodies are not logged;
  account email/ID are masked in snapshots.

## Dashboard and control endpoints

- Standalone settings page: `/openai-settings.html` (served by the dashboard;
  source `reports/router/openai-settings.html`). It covers the provider switch,
  OAuth login/logout/manual callback, model sync and enable/disable, alias
  add/delete/toggle, clickable capability declarations, limits form,
  minimal test confirmation
  and usage/error markers. The main dashboard shows an OpenAI provider card
  with its settings link when signed in; Smoke is not offered for OpenAI models.
- Router control endpoints: `GET/POST /control/openai/settings` (actions
  `set_enabled`, `set_model_enabled`, `add_alias`, `delete_alias`,
  `set_alias_enabled`, `update_limits`, `set_model_capabilities`,
  `sync_models`), `POST /control/openai/test`,
  `POST /control/openai/oauth/start`, `POST /control/openai/oauth/complete`,
  `POST /control/openai/oauth/logout`, `GET /oauth/openai/callback`.
- Dashboard API routes proxy only these fixed loopback paths:
  `/api/openai/settings`, `/api/openai/test`, `/api/openai/oauth/start`,
  `/api/openai/oauth/complete`, `/api/openai/oauth/logout`; every POST is
  protected by the existing same-origin guard.

## Verification

- Offline tests: `tests/test_openai_provider_settings.py`,
  `tests/test_openai_provider.py`, `tests/test_openai_dashboard.py`; full
  gate is `./scripts/check.sh`.
- Live prerequisites (not claimed by offline tests): outbound access to
  `auth.openai.com` and `chatgpt.com` through the configured proxy, a real
  interactive ChatGPT OAuth login plus minimal per-capability requests
  (human-triggered, consuming some Plus/Pro quota), and the intercept
  integration contract (gateway auth pass-through, callback route, SSE
  buffering disabled).
