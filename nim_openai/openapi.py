"""OpenAPI 3.0 description of the local OpenAI-compatible wrapper.

FastAPI is not installed, so the document is built by hand. Keeping it in one
module makes it easy to review against ``adapter.ChatRequest``; a unit test
asserts that every request field is documented so the two cannot drift.
"""

from __future__ import annotations

from typing import Any

from . import __version__
from .config import Config


def _server_url(cfg: Config) -> str:
    host = cfg.host
    if host in ("0.0.0.0", "::", ""):
        host = "127.0.0.1"
    return f"http://{host}:{cfg.port}"


def _model_name(cfg: Config) -> str:
    return cfg.model_aliases[0] if cfg.model_aliases else cfg.model


def build_openapi(cfg: Config) -> dict[str, Any]:
    model = _model_name(cfg)

    error_schema = {"$ref": "#/components/schemas/ErrorResponse"}

    common_errors = {
        "400": {
            "description": (
                "Invalid request. Covers malformed JSON, schema violations, "
                "`unsupported_feature` (response_format, logprobs, n > 1), and "
                "upstream 400s mapped to `upstream_bad_request`."
            ),
            "content": {"application/json": {"schema": error_schema}},
        },
        "401": {
            "description": "Only when the server was started with `--local-api-key`.",
            "content": {"application/json": {"schema": error_schema}},
        },
        "429": {
            "description": "Upstream rate limit (observed as delay rather than rejection).",
            "content": {"application/json": {"schema": error_schema}},
        },
        "502": {
            "description": "Upstream error or protocol failure.",
            "content": {"application/json": {"schema": error_schema}},
        },
        "503": {
            "description": (
                "Browser or captcha unavailable. Codes: `browser_unavailable`, "
                "`captcha_unavailable`, `captcha_challenge_required`."
            ),
            "content": {"application/json": {"schema": error_schema}},
        },
        "504": {
            "description": "Upstream timeout.",
            "content": {"application/json": {"schema": error_schema}},
        },
    }

    request_example = {
        "model": model,
        "messages": [
            {"role": "system", "content": "Answer in one short sentence."},
            {"role": "user", "content": "What is the capital of France?"},
        ],
        "max_tokens": 128,
    }

    chat_example = {
        "id": "chatcmpl-a0856c7b-ec27-4512-80a0-f194586ffb52",
        "object": "chat.completion",
        "created": 1794025055,
        "model": model,
        "choices": [
            {
                "index": 0,
                "message": {
                    "role": "assistant",
                    "content": "The capital of France is Paris.",
                    "reasoning_content": "I should answer with one short sentence.",
                },
                "finish_reason": "stop",
                "logprobs": None,
            }
        ],
        "usage": {
            "prompt_tokens": 110,
            "completion_tokens": 47,
            "total_tokens": 157,
            "prompt_tokens_details": {"cached_tokens": 0},
            "completion_tokens_details": {"reasoning_tokens": 33},
        },
    }

    tool_example = {
        "id": "chatcmpl-tool-example",
        "object": "chat.completion",
        "created": 1794025055,
        "model": model,
        "choices": [
            {
                "index": 0,
                "message": {
                    "role": "assistant",
                    "content": None,
                    "tool_calls": [
                        {
                            "id": "get_weather:0",
                            "type": "function",
                            "function": {
                                "name": "get_weather",
                                "arguments": '{"city":"Paris"}',
                            },
                        }
                    ],
                },
                "finish_reason": "tool_calls",
                "logprobs": None,
            }
        ],
        "usage": {
            "prompt_tokens": 164,
            "completion_tokens": 67,
            "total_tokens": 231,
        },
    }

    stream_example = (
        'data: {"id":"chatcmpl-a25b","object":"chat.completion.chunk",'
        '"created":1794025085,"model":"' + model + '","choices":[{"index":0,'
        '"delta":{"role":"assistant","reasoning_content":"I"},"finish_reason":null}]}\n\n'
        'data: {"id":"chatcmpl-a25b","object":"chat.completion.chunk",'
        '"created":1794025085,"model":"' + model + '","choices":[{"index":0,'
        '"delta":{"content":"1, 2, 3"},"finish_reason":"stop"}]}\n\n'
        "data: [DONE]\n\n"
    )

    return {
        "openapi": "3.0.3",
        "info": {
            "title": "NVIDIA Playground → OpenAI-compatible API",
            "version": __version__,
            "description": (
                "OpenAI-compatible facade for the NVIDIA Build Playground backend "
                "(`buildapi.ngc.nvidia.com`).\n\n"
                "**How it works**\n"
                "- The wrapper keeps no model weights. In Playground mode it needs "
                "no vendor API key; router mode may hold NIM account keys and one "
                "optional OpenCode Go subscription key server-side.\n"
                "- Playground requests mint one fresh, single-use invisible-hCaptcha "
                "token from a Chrome Playground tab over CDP, then sends the LLM "
                "request itself with Python `httpx`.\n"
                "- The browser is only a token factory; it never sends the LLM body.\n"
                "- Upstream is always requested as SSE; `stream` only controls how the "
                "wrapper answers the client. Non-streaming responses are aggregated "
                "chunks.\n"
                "- Client tools are passed through verbatim. The wrapper never "
                "executes them and never loops on tool results; that is the client's "
                "job, exactly like the OpenAI API.\n\n"
                "**Operational notes**\n"
                "- Token minting is serialized (~0.4–0.5 s per token), so sustained "
                "throughput is roughly 2 requests/second regardless of "
                "`--max-concurrency`.\n"
                "- Default in-flight limit is 5 (`--max-concurrency`). In router "
                "mode, automatic traffic waits in the router's admission queue "
                "until any node frees a slot, so the request is not bound to one "
                "wrapper's semaphore (`NIM_ROUTER_QUEUE_TIMEOUT_S`, default "
                "300 s, then `503 queue_timeout`; `NIM_ROUTER_QUEUE_MAX`, "
                "default 64, then `503 router_busy`). Pinned `@node` requests "
                "and monitor probes never wait there. Direct wrapper clients "
                "still queue on the local `--max-concurrency` semaphore; that "
                "queue is reported by `/health` and `/metrics`.\n"
                "- No 429 was observed upstream: bursts are delayed (9–21 s) rather "
                "than refused.\n"
                "- `reasoning_content` is an extension field emitted on assistant "
                "messages and deltas; suppress it with `--no-reasoning`.\n"
                "- If the Playground tab has no loaded widget, chat returns "
                "`503 captcha_unavailable`; if hCaptcha demands an interactive "
                "challenge, it returns `503 captcha_challenge_required`.\n"
            ),
            "license": {"name": "MIT"},
        },
        "servers": [
            {
                "url": _server_url(cfg),
                "description": "Local wrapper (default binds 127.0.0.1 only)",
            }
        ],
        "tags": [
            {"name": "Chat", "description": "OpenAI-compatible chat completions."},
            {"name": "Models", "description": "Model discovery."},
            {
                "name": "Health",
                "description": "Browser tab and captcha-widget readiness.",
            },
        ],
        "security": [
            {},
            {"bearerAuth": []},
        ],
        "paths": {
            "/v1/models": {
                "get": {
                    "tags": ["Models"],
                    "operationId": "listModels",
                    "summary": "List models",
                    "description": (
                        "Returns the model aliases accepted by "
                        "`POST /v1/chat/completions`. Playground aliases route to "
                        "the same upstream model; router mode also lists configured "
                        "NIM and OpenCode Go models."
                    ),
                    "responses": {
                        "200": {
                            "description": "Model list.",
                            "headers": {
                                "x-request-id": {
                                    "$ref": "#/components/headers/XRequestId"
                                }
                            },
                            "content": {
                                "application/json": {
                                    "schema": {"$ref": "#/components/schemas/ModelList"},
                                    "example": {
                                        "object": "list",
                                        "data": [
                                            {
                                                "id": model,
                                                "object": "model",
                                                "created": 0,
                                                "owned_by": "moonshotai",
                                            }
                                        ],
                                    },
                                }
                            },
                        },
                        "401": common_errors["401"],
                        "500": {
                            "description": "Internal server error.",
                            "content": {
                                "application/json": {"schema": error_schema}
                            },
                        },
                    },
                }
            },
            "/v1/chat/completions": {
                "post": {
                    "tags": ["Chat"],
                    "operationId": "createChatCompletion",
                    "summary": "Create a chat completion",
                    "description": (
                        "Accepts an OpenAI Chat Completions body and returns either a "
                        "`chat.completion` object or an SSE stream of "
                        "`chat.completion.chunk` objects.\n\n"
                        "Streaming ends with `data: [DONE]`. When "
                        "`stream_options.include_usage` is true, one final chunk with "
                        "`choices: []` and a `usage` object is emitted before "
                        "`[DONE]`.\n\n"
                        "Tool calls are returned in OpenAI shape "
                        "(`message.tool_calls`, `finish_reason: tool_calls`). Send the "
                        "result back as a `role: tool` message with the matching "
                        "`tool_call_id`; a new captcha token is minted for that "
                        "follow-up call."
                    ),
                    "parameters": [
                        {
                            "name": "x-opencode-session",
                            "in": "header",
                            "required": False,
                            "description": (
                                "Optional stable conversation id forwarded to "
                                "OpenCode Go. When absent, the router derives a "
                                "hash from the initial messages and tools."
                            ),
                            "schema": {"type": "string", "maxLength": 200},
                        }
                    ],
                    "requestBody": {
                        "required": True,
                        "content": {
                            "application/json": {
                                "schema": {
                                    "$ref": "#/components/schemas/ChatCompletionRequest"
                                },
                                "examples": {
                                    "basic": {
                                        "summary": "Minimal request",
                                        "value": request_example,
                                    },
                                    "streaming": {
                                        "summary": "Streaming request",
                                        "value": {
                                            "model": model,
                                            "messages": [
                                                {
                                                    "role": "user",
                                                    "content": "Count from 1 to 3.",
                                                }
                                            ],
                                            "stream": True,
                                            "max_tokens": 64,
                                        },
                                    },
                                    "tool_call": {
                                        "summary": "Forced tool call",
                                        "value": {
                                            "model": model,
                                            "messages": [
                                                {
                                                    "role": "user",
                                                    "content": "Check Paris weather.",
                                                }
                                            ],
                                            "tools": [
                                                {
                                                    "type": "function",
                                                    "function": {
                                                        "name": "get_weather",
                                                        "description": "Get the current weather for a city.",
                                                        "parameters": {
                                                            "type": "object",
                                                            "properties": {
                                                                "city": {
                                                                    "type": "string"
                                                                }
                                                            },
                                                            "required": ["city"],
                                                        },
                                                    },
                                                }
                                            ],
                                            "tool_choice": "required",
                                            "max_tokens": 256,
                                        },
                                    },
                                },
                            }
                        },
                    },
                    "responses": {
                        "200": {
                            "description": (
                                "Completion object, or an SSE stream when "
                                "`stream: true`."
                            ),
                            "headers": {
                                "x-request-id": {
                                    "$ref": "#/components/headers/XRequestId"
                                }
                            },
                            "content": {
                                "application/json": {
                                    "schema": {
                                        "$ref": "#/components/schemas/ChatCompletion"
                                    },
                                    "examples": {
                                        "text": {
                                            "summary": "Text answer",
                                            "value": chat_example,
                                        },
                                        "tool_calls": {
                                            "summary": "Tool-call answer",
                                            "value": tool_example,
                                        },
                                    },
                                },
                                "text/event-stream": {
                                    "schema": {
                                        "type": "string",
                                        "description": (
                                            "SSE frames. Each `data:` line is a "
                                            "ChatCompletionChunk JSON object; the "
                                            "stream terminates with `data: [DONE]`."
                                        ),
                                    },
                                    "example": stream_example,
                                },
                            },
                        },
                        **common_errors,
                        "500": {
                            "description": "Internal server error.",
                            "content": {
                                "application/json": {"schema": error_schema}
                            },
                        },
                    },
                }
            },
            "/healthz": {
                "get": {
                    "tags": ["Health"],
                    "operationId": "health",
                    "summary": "Readiness probe",
                    "description": (
                        "Reports whether the selected Playground tab has an hCaptcha "
                        "widget loaded. Returns 200 when ready and 503 otherwise. "
                        "`/health` is an alias."
                    ),
                    "responses": {
                        "200": {
                            "description": "Wrapper and browser token factory are ready.",
                            "content": {
                                "application/json": {
                                    "schema": {"$ref": "#/components/schemas/Health"},
                                    "example": {
                                        "ok": True,
                                        "backend": "playground",
                                        "model": cfg.model,
                                        "aliases": list(cfg.model_aliases),
                                        "target_id": "8275D4462BE71E0E70E45E28D7269389",
                                        "widget_id": "0tcncmcmj86",
                                        "page": {
                                            "url": (
                                                "https://build.nvidia.com/moonshotai/"
                                                "kimi-k3_1-pro/playground"
                                            ),
                                            "hcaptcha": "object",
                                            "widget": True,
                                        },
                                    },
                                }
                            },
                        },
                        "503": {
                            "description": (
                                "Browser tab missing, widget not loaded, or captcha "
                                "challenge required."
                            ),
                            "content": {
                                "application/json": {
                                    "schema": {"$ref": "#/components/schemas/Health"},
                                    "example": {
                                        "ok": False,
                                        "error": (
                                            "No matching Playground tab has a loaded "
                                            "hCaptcha widget."
                                        ),
                                    },
                                }
                            },
                        },
                    },
                }
            },
            "/": {
                "get": {
                    "tags": ["Health"],
                    "operationId": "index",
                    "summary": "Service banner",
                    "description": "Small discovery document listing endpoints.",
                    "responses": {
                        "200": {
                            "description": "Service name, backend, model and routes.",
                            "content": {
                                "application/json": {
                                    "schema": {
                                        "type": "object",
                                        "properties": {
                                            "name": {"type": "string"},
                                            "backend": {
                                                "type": "string",
                                                "enum": ["playground", "nim"],
                                            },
                                            "model": {"type": "string"},
                                            "endpoints": {
                                                "type": "array",
                                                "items": {"type": "string"},
                                            },
                                        },
                                        "additionalProperties": True,
                                    }
                                }
                            },
                        }
                    },
                }
            },
        },
        "components": {
            "securitySchemes": {
                "bearerAuth": {
                    "type": "http",
                    "scheme": "bearer",
                    "description": (
                        "Only enforced when the server is started with "
                        "`--local-api-key`. Otherwise any or no key is accepted; "
                        "the OpenAI SDK requires some non-empty string, e.g. "
                        "`api_key=\"dummy\"`."
                    ),
                }
            },
            "headers": {
                "XRequestId": {
                    "description": "Correlation id for logs.",
                    "schema": {"type": "string", "example": "req-f2b2bfcef85a"},
                }
            },
            "schemas": {
                "ChatCompletionRequest": {
                    "type": "object",
                    "required": ["model", "messages"],
                    "additionalProperties": True,
                    "properties": {
                        "model": {
                            "type": "string",
                            "description": (
                                "Model alias from `GET /v1/models`. The upstream "
                                "model is selected by the server from its explicit "
                                "public Playground model configuration."
                            ),
                            "example": model,
                        },
                        "messages": {
                            "type": "array",
                            "minItems": 1,
                            "description": (
                                "Conversation in OpenAI format. `developer` is "
                                "accepted and normalized to `system`."
                            ),
                            "items": {"$ref": "#/components/schemas/ChatMessage"},
                        },
                        "stream": {
                            "type": "boolean",
                            "default": False,
                            "description": (
                                "When true, respond with `text/event-stream` chunks. "
                                "The upstream call is always streamed; this only "
                                "changes the client-facing representation."
                            ),
                        },
                        "tools": {
                            "type": "array",
                            "description": (
                                "Client tools passed through to the model. The "
                                "wrapper never executes them."
                            ),
                            "items": {"$ref": "#/components/schemas/Tool"},
                        },
                        "tool_choice": {
                            "oneOf": [
                                {
                                    "type": "string",
                                    "enum": ["none", "auto", "required"],
                                },
                                {"$ref": "#/components/schemas/ToolChoiceFunction"},
                            ],
                            "default": "auto",
                            "description": (
                                "Only sent upstream when `tools` is present. "
                                "`required` forces at least one tool call."
                            ),
                        },
                        "max_tokens": {
                            "type": "integer",
                            "minimum": 1,
                            "default": cfg.default_max_tokens,
                            "description": (
                                "Completion token budget. Defaults to the server's "
                                "`--max-tokens` value."
                            ),
                        },
                        "max_completion_tokens": {
                            "type": "integer",
                            "minimum": 1,
                            "description": (
                                "Alias for `max_tokens`. Do not send both with "
                                "different values; that is a 400."
                            ),
                        },
                        "temperature": {
                            "type": "number",
                            "format": "float",
                            "minimum": 0,
                            "maximum": 2,
                        },
                        "top_p": {
                            "type": "number",
                            "format": "float",
                            "minimum": 0,
                            "maximum": 1,
                        },
                        "stop": {
                            "oneOf": [
                                {"type": "string"},
                                {
                                    "type": "array",
                                    "items": {"type": "string"},
                                },
                            ],
                            "description": "Stop sequence or sequences.",
                        },
                        "seed": {
                            "type": "integer",
                            "default": cfg.default_seed,
                            "description": "Sampling seed forwarded upstream.",
                        },
                        "reasoning_effort": {
                            "type": "string",
                            "enum": ["low", "medium", "high", "max"],
                            "default": cfg.default_reasoning_effort,
                            "description": (
                                "Upstream reasoning budget. The model emits "
                                "`reasoning_content` alongside `content`."
                            ),
                        },
                        "stream_options": {
                            "$ref": "#/components/schemas/StreamOptions"
                        },
                        "n": {
                            "type": "integer",
                            "enum": [1],
                            "description": "Only `1` is supported; anything else is a 400.",
                        },
                        "presence_penalty": {
                            "type": "number",
                            "format": "float",
                            "minimum": -2,
                            "maximum": 2,
                        },
                        "frequency_penalty": {
                            "type": "number",
                            "format": "float",
                            "minimum": -2,
                            "maximum": 2,
                        },
                        "parallel_tool_calls": {
                            "type": "boolean",
                            "description": "Forwarded upstream when tools are present.",
                        },
                        "response_format": {
                            "type": "object",
                            "deprecated": True,
                            "description": (
                                "Not supported by this backend. Any non-null value "
                                "returns 400 `unsupported_feature`."
                            ),
                        },
                        "logprobs": {
                            "type": "boolean",
                            "deprecated": True,
                            "description": (
                                "Not supported. Any truthy value returns 400 "
                                "`unsupported_feature`."
                            ),
                        },
                        "top_logprobs": {
                            "type": "integer",
                            "deprecated": True,
                            "description": (
                                "Not supported. Any non-zero value returns 400 "
                                "`unsupported_feature`."
                            ),
                        },
                    },
                },
                "ChatMessage": {
                    "type": "object",
                    "required": ["role"],
                    "additionalProperties": True,
                    "description": (
                        "One conversation turn. `content` is a string for system, "
                        "user and tool messages; assistant messages that call tools "
                        "may have `content: null` plus `tool_calls`."
                    ),
                    "properties": {
                        "role": {
                            "type": "string",
                            "enum": [
                                "system",
                                "developer",
                                "user",
                                "assistant",
                                "tool",
                            ],
                        },
                        "content": {
                            "type": "string",
                            "nullable": True,
                        },
                        "name": {
                            "type": "string",
                            "description": "Optional speaker name.",
                        },
                        "tool_calls": {
                            "type": "array",
                            "description": "Assistant tool calls to echo back.",
                            "items": {"$ref": "#/components/schemas/ToolCall"},
                        },
                        "tool_call_id": {
                            "type": "string",
                            "description": (
                                "Required for `role: tool`; must match the assistant "
                                "tool call id."
                            ),
                        },
                    },
                },
                "Tool": {
                    "type": "object",
                    "required": ["type", "function"],
                    "additionalProperties": False,
                    "properties": {
                        "type": {
                            "type": "string",
                            "enum": ["function"],
                        },
                        "function": {
                            "type": "object",
                            "required": ["name"],
                            "additionalProperties": False,
                            "properties": {
                                "name": {
                                    "type": "string",
                                    "pattern": "^[a-zA-Z0-9_-]{1,64}$",
                                },
                                "description": {"type": "string"},
                                "parameters": {
                                    "type": "object",
                                    "description": "JSON Schema for the arguments.",
                                    "additionalProperties": True,
                                },
                                "strict": {
                                    "type": "boolean",
                                    "description": "Forwarded unchanged if provided.",
                                },
                            },
                        },
                    },
                },
                "ToolChoiceFunction": {
                    "type": "object",
                    "required": ["type", "function"],
                    "additionalProperties": False,
                    "properties": {
                        "type": {"type": "string", "enum": ["function"]},
                        "function": {
                            "type": "object",
                            "required": ["name"],
                            "additionalProperties": False,
                            "properties": {"name": {"type": "string"}},
                        },
                    },
                },
                "ToolCall": {
                    "type": "object",
                    "required": ["id", "type", "function"],
                    "properties": {
                        "id": {"type": "string"},
                        "type": {"type": "string", "enum": ["function"]},
                        "function": {
                            "type": "object",
                            "required": ["name", "arguments"],
                            "properties": {
                                "name": {"type": "string"},
                                "arguments": {
                                    "type": "string",
                                    "description": (
                                        "JSON-encoded arguments. The upstream may "
                                        "stream these in fragments; non-streaming "
                                        "responses are fully aggregated."
                                    ),
                                },
                            },
                        },
                    },
                },
                "StreamOptions": {
                    "type": "object",
                    "additionalProperties": True,
                    "properties": {
                        "include_usage": {
                            "type": "boolean",
                            "default": False,
                            "description": (
                                "Emit one extra chunk with `choices: []` and "
                                "`usage` before `[DONE]`."
                            ),
                        },
                        "continuous_usage_stats": {
                            "type": "boolean",
                            "default": False,
                            "description": (
                                "Forwarded upstream; per-chunk usage is suppressed "
                                "by the wrapper, which emits usage once at the end."
                            ),
                        },
                    },
                },
                "Usage": {
                    "type": "object",
                    "required": [
                        "prompt_tokens",
                        "completion_tokens",
                        "total_tokens",
                    ],
                    "properties": {
                        "prompt_tokens": {"type": "integer"},
                        "completion_tokens": {"type": "integer"},
                        "total_tokens": {"type": "integer"},
                        "prompt_tokens_details": {
                            "type": "object",
                            "properties": {
                                "cached_tokens": {
                                    "type": "integer",
                                    "description": (
                                        "128-token block prefix cache hits; "
                                        "best-effort across replicas."
                                    ),
                                }
                            },
                        },
                        "completion_tokens_details": {
                            "type": "object",
                            "properties": {
                                "reasoning_tokens": {"type": "integer"}
                            },
                        },
                    },
                },
                "ChatCompletion": {
                    "type": "object",
                    "required": ["id", "object", "created", "model", "choices"],
                    "properties": {
                        "id": {"type": "string"},
                        "object": {
                            "type": "string",
                            "enum": ["chat.completion"],
                        },
                        "created": {"type": "integer", "format": "int64"},
                        "model": {"type": "string"},
                        "choices": {
                            "type": "array",
                            "items": {"$ref": "#/components/schemas/ChatChoice"},
                        },
                        "usage": {"$ref": "#/components/schemas/Usage"},
                        "system_fingerprint": {"type": "string", "nullable": True},
                    },
                },
                "ChatChoice": {
                    "type": "object",
                    "required": ["index", "message", "finish_reason"],
                    "properties": {
                        "index": {"type": "integer"},
                        "message": {"$ref": "#/components/schemas/AssistantMessage"},
                        "finish_reason": {
                            "type": "string",
                            "nullable": True,
                            "enum": ["stop", "length", "tool_calls", "content_filter"],
                        },
                        "logprobs": {"type": "object", "nullable": True},
                    },
                },
                "AssistantMessage": {
                    "type": "object",
                    "required": ["role"],
                    "properties": {
                        "role": {"type": "string", "enum": ["assistant"]},
                        "content": {"type": "string", "nullable": True},
                        "reasoning_content": {
                            "type": "string",
                            "description": (
                                "Extension: model reasoning. Omitted when the "
                                "server runs with `--no-reasoning`."
                            ),
                        },
                        "tool_calls": {
                            "type": "array",
                            "items": {"$ref": "#/components/schemas/ToolCall"},
                        },
                    },
                },
                "ChatCompletionChunk": {
                    "type": "object",
                    "required": ["id", "object", "created", "model", "choices"],
                    "properties": {
                        "id": {"type": "string"},
                        "object": {
                            "type": "string",
                            "enum": ["chat.completion.chunk"],
                        },
                        "created": {"type": "integer", "format": "int64"},
                        "model": {"type": "string"},
                        "choices": {
                            "type": "array",
                            "items": {"$ref": "#/components/schemas/ChunkChoice"},
                        },
                        "usage": {
                            "$ref": "#/components/schemas/Usage",
                            "description": (
                                "Present only on the final usage chunk when "
                                "`stream_options.include_usage` is true."
                            ),
                        },
                    },
                },
                "ChunkChoice": {
                    "type": "object",
                    "required": ["index", "delta"],
                    "properties": {
                        "index": {"type": "integer"},
                        "delta": {"$ref": "#/components/schemas/ChunkDelta"},
                        "finish_reason": {
                            "type": "string",
                            "nullable": True,
                            "enum": ["stop", "length", "tool_calls", "content_filter"],
                        },
                        "logprobs": {"type": "object", "nullable": True},
                    },
                },
                "ChunkDelta": {
                    "type": "object",
                    "properties": {
                        "role": {"type": "string", "enum": ["assistant"]},
                        "content": {"type": "string"},
                        "reasoning_content": {
                            "type": "string",
                            "description": "Extension: streamed reasoning.",
                        },
                        "tool_calls": {
                            "type": "array",
                            "description": (
                                "Tool-call fragments. Merge by `index`; concatenate "
                                "`function.arguments`."
                            ),
                            "items": {
                                "$ref": "#/components/schemas/ToolCallDelta"
                            },
                        },
                    },
                },
                "ToolCallDelta": {
                    "type": "object",
                    "properties": {
                        "index": {"type": "integer"},
                        "id": {"type": "string"},
                        "type": {"type": "string", "enum": ["function"]},
                        "function": {
                            "type": "object",
                            "properties": {
                                "name": {"type": "string"},
                                "arguments": {"type": "string"},
                            },
                        },
                    },
                },
                "Model": {
                    "type": "object",
                    "required": ["id", "object", "created", "owned_by"],
                    "properties": {
                        "id": {"type": "string"},
                        "object": {"type": "string", "enum": ["model"]},
                        "created": {"type": "integer"},
                        "owned_by": {"type": "string"},
                    },
                },
                "ModelList": {
                    "type": "object",
                    "required": ["object", "data"],
                    "properties": {
                        "object": {"type": "string", "enum": ["list"]},
                        "data": {
                            "type": "array",
                            "items": {"$ref": "#/components/schemas/Model"},
                        },
                    },
                },
                "ErrorResponse": {
                    "type": "object",
                    "required": ["error"],
                    "properties": {
                        "error": {
                            "type": "object",
                            "required": ["message", "type"],
                            "properties": {
                                "message": {"type": "string"},
                                "type": {
                                    "type": "string",
                                    "enum": [
                                        "invalid_request_error",
                                        "server_error",
                                        "upstream_error",
                                        "rate_limit_error",
                                        "timeout_error",
                                    ],
                                },
                                "code": {
                                    "type": "string",
                                    "nullable": True,
                                    "enum": [
                                        "unsupported_feature",
                                        "invalid_api_key",
                                        "browser_unavailable",
                                        "captcha_unavailable",
                                        "captcha_challenge_required",
                                        "upstream_bad_request",
                                        "upstream_protocol_error",
                                        "rate_limit_exceeded",
                                        "upstream_timeout",
                                    ],
                                },
                            },
                        }
                    },
                },
                "Health": {
                    "type": "object",
                    "required": ["ok"],
                    "additionalProperties": True,
                    "properties": {
                        "ok": {"type": "boolean"},
                        "backend": {
                            "type": "string",
                            "enum": ["playground", "nim"],
                        },
                        "model": {"type": "string"},
                        "aliases": {
                            "type": "array",
                            "items": {"type": "string"},
                        },
                        "proxy": {
                            "type": "string",
                            "description": (
                                "Explicit upstream proxy URL, `direct` when "
                                "proxy environment variables are ignored, or "
                                "`env` when they are in effect."
                            ),
                        },
                        "target_id": {
                            "type": "string",
                            "description": "CDP target id of the selected tab.",
                        },
                        "widget_id": {
                            "type": "string",
                            "description": "hCaptcha widget id used for minting.",
                        },
                        "page": {
                            "type": "object",
                            "properties": {
                                "url": {"type": "string"},
                                "hcaptcha": {"type": "string"},
                                "widget": {"type": "boolean"},
                            },
                        },
                        "error": {
                            "type": "string",
                            "description": "Present when `ok` is false.",
                        },
                    },
                },
            },
        },
    }
