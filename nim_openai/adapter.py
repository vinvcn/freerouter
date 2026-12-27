from __future__ import annotations

import json
import math
import time
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from .config import Config
from .errors import InvalidRequest, UnsupportedFeature


class ChatRequest(BaseModel):
    model_config = ConfigDict(extra="allow")

    model: str
    messages: list[dict[str, Any]] = Field(min_length=1)
    stream: bool = False
    tools: list[dict[str, Any]] | None = None
    tool_choice: str | dict[str, Any] | None = None
    max_tokens: int | None = Field(default=None, ge=1)
    max_completion_tokens: int | None = Field(default=None, ge=1)
    temperature: float | None = None
    top_p: float | None = None
    stop: str | list[str] | None = None
    seed: int | None = None
    reasoning_effort: str | None = None
    stream_options: dict[str, Any] | None = None
    n: int | None = None
    presence_penalty: float | None = None
    frequency_penalty: float | None = None
    parallel_tool_calls: bool | None = None
    response_format: dict[str, Any] | None = None
    logprobs: bool | None = None
    top_logprobs: int | None = None


VALID_ROLES = {"system", "developer", "user", "assistant", "tool"}
VALID_REASONING = {"low", "medium", "high", "max"}
UNSUPPORTED_FIELDS = {
    "response_format": "response_format is not supported by this backend",
    "logprobs": "logprobs are not supported by this backend",
    "top_logprobs": "top_logprobs are not supported by this backend",
}


def validate_request(req: ChatRequest, *, allow_structured: bool = False) -> None:
    if req.n is not None and req.n != 1:
        raise UnsupportedFeature("n > 1 is not supported")
    for field_name, message in UNSUPPORTED_FIELDS.items():
        if allow_structured and field_name == "response_format":
            continue
        value = getattr(req, field_name, None)
        if value not in (None, False):
            raise UnsupportedFeature(message)
    if req.reasoning_effort and req.reasoning_effort not in VALID_REASONING:
        raise InvalidRequest(
            f"reasoning_effort must be one of {sorted(VALID_REASONING)}"
        )
    if req.tools is not None and not isinstance(req.tools, list):
        raise InvalidRequest("tools must be a list")
    if req.tool_choice and not req.tools and req.tool_choice not in ("none", "auto"):
        raise InvalidRequest("tool_choice requires tools")
    for i, message in enumerate(req.messages):
        if not isinstance(message, dict):
            raise InvalidRequest(f"messages[{i}] must be an object")
        role = message.get("role")
        if role not in VALID_ROLES:
            raise InvalidRequest(
                f"messages[{i}].role must be one of {sorted(VALID_ROLES)}"
            )
        if role == "tool" and not message.get("tool_call_id"):
            raise InvalidRequest(f"messages[{i}] (tool) requires tool_call_id")
    if req.max_tokens is not None and req.max_completion_tokens is not None:
        if req.max_tokens != req.max_completion_tokens:
            raise InvalidRequest(
                "max_tokens and max_completion_tokens disagree; send only one"
            )


def normalize_message(message: dict[str, Any]) -> dict[str, Any]:
    role = message["role"]
    if role == "developer":
        role = "system"
    out: dict[str, Any] = {"role": role}
    for key in ("content", "name", "tool_calls", "tool_call_id"):
        if key in message:
            out[key] = message[key]
    # Drop Playground/OpenRouter extensions the upstream does not expect.
    return out


def build_upstream_payload(
    req: ChatRequest,
    cfg: Config,
    *,
    model_override: str | None = None,
) -> dict[str, Any]:
    validate_request(req)

    max_tokens = (
        req.max_tokens
        or req.max_completion_tokens
        or cfg.default_max_tokens
    )
    payload: dict[str, Any] = {
        "reasoning_effort": req.reasoning_effort or cfg.default_reasoning_effort,
        "stream": True,
        "model": model_override or cfg.model,
        "seed": req.seed if req.seed is not None else cfg.default_seed,
        "max_tokens": max_tokens,
        "messages": [normalize_message(m) for m in req.messages],
        "stream_options": {
            "include_usage": True,
            "continuous_usage_stats": True,
        },
    }

    if req.tools:
        payload["tools"] = req.tools
        payload["tool_choice"] = req.tool_choice or "auto"

    for name in (
        "temperature",
        "top_p",
        "stop",
        "presence_penalty",
        "frequency_penalty",
        "parallel_tool_calls",
    ):
        value = getattr(req, name, None)
        if value is not None:
            payload[name] = value

    return payload


def wants_usage(req: ChatRequest) -> bool:
    options = req.stream_options or {}
    return bool(options.get("include_usage"))


def normalize_chunk(chunk: dict[str, Any], *, expose_reasoning: bool) -> dict[str, Any]:
    out = dict(chunk)
    out["object"] = "chat.completion.chunk"
    choices = out.get("choices") or []
    if not expose_reasoning:
        for choice in choices:
            delta = choice.get("delta")
            if isinstance(delta, dict):
                delta.pop("reasoning_content", None)
    # Usage is emitted once, at the end, by StreamHandle.
    out.pop("usage", None)
    return out


def make_usage_chunk(meta: dict[str, Any], usage: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": meta.get("id") or "chatcmpl-usage",
        "object": "chat.completion.chunk",
        "created": meta.get("created") or int(time.time()),
        "model": meta.get("model") or "",
        "choices": [],
        "usage": usage,
    }


def _merge_tool_call(
    acc: dict[int, dict[str, Any]],
    delta: dict[str, Any],
) -> None:
    index = delta.get("index", len(acc))
    slot = acc.setdefault(
        index,
        {
            "id": None,
            "type": "function",
            "function": {"name": "", "arguments": ""},
        },
    )
    if delta.get("id"):
        slot["id"] = delta["id"]
    if delta.get("type"):
        slot["type"] = delta["type"]
    function = delta.get("function") or {}
    if function.get("name"):
        slot["function"]["name"] += function["name"]
    if function.get("arguments"):
        slot["function"]["arguments"] += function["arguments"]


def _finite_value(value: Any) -> Any:
    """Replace non-finite JSON numbers so a response can always serialize.

    Upstream usage is untrusted; ``1e309`` parses as infinity, which
    ``json.dumps(allow_nan=False)`` refuses even though the HTTP body parsed.
    """
    if isinstance(value, dict):
        return {key: _finite_value(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_finite_value(item) for item in value]
    if isinstance(value, float) and not math.isfinite(value):
        return 0
    return value


def aggregate_chunks(
    chunks: list[dict[str, Any]],
    *,
    usage: dict[str, Any] | None,
    req: ChatRequest,
    expose_reasoning: bool,
) -> dict[str, Any]:
    content = ""
    reasoning = ""
    tool_calls: dict[int, dict[str, Any]] = {}
    finish_reason: str | None = None
    meta: dict[str, Any] = {}

    for chunk in chunks:
        for key in ("id", "created", "model"):
            if chunk.get(key) is not None:
                meta[key] = chunk[key]
        for choice in chunk.get("choices") or []:
            delta = choice.get("delta") or {}
            if delta.get("content"):
                content += delta["content"]
            if delta.get("reasoning_content"):
                reasoning += delta["reasoning_content"]
            for tool_delta in delta.get("tool_calls") or []:
                _merge_tool_call(tool_calls, tool_delta)
            if choice.get("finish_reason"):
                finish_reason = choice["finish_reason"]

    message: dict[str, Any] = {"role": "assistant"}
    if tool_calls:
        message["content"] = content or None
        message["tool_calls"] = [
            tool_calls[i] for i in sorted(tool_calls)
        ]
    else:
        message["content"] = content
    if reasoning and expose_reasoning:
        message["reasoning_content"] = reasoning

    if finish_reason is None:
        finish_reason = "tool_calls" if tool_calls else "stop"

    result: dict[str, Any] = {
        "id": meta.get("id") or f"chatcmpl-{int(time.time() * 1000)}",
        "object": "chat.completion",
        "created": meta.get("created") or int(time.time()),
        "model": req.model,
        "choices": [
            {
                "index": 0,
                "message": message,
                "finish_reason": finish_reason,
                "logprobs": None,
            }
        ],
    }
    if usage:
        result["usage"] = _finite_value(usage)
    return result


def sse_event(data: dict[str, Any]) -> str:
    return f"data: {json.dumps(data, ensure_ascii=False, separators=(',', ':'))}\n\n"
