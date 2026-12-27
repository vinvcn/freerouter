"""OpenAI ChatGPT OAuth provider backend.

Incoming Chat Completions requests for ``openai/...`` models are translated to
the ChatGPT Codex Responses protocol and streamed back as standard Chat
Completions chunks. A single OAuth account is used; failures never fall back
to NVIDIA NIM, Playground, OpenCode Go or a platform API key.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
import uuid
from collections import deque
from typing import Any
from urllib.parse import urlencode

import httpx
from starlette.responses import JSONResponse, StreamingResponse

from .errors import OpenAIError
from .nim_pool import _Leaf
from .openai_oauth import OpenAIOAuthManager, openai_reauth_error
from .openai_provider_settings import (
    OpenAIProviderSettings,
    catalog_from_upstream,
    normalize_model_id,
    public_model,
)
from .probe import proxy_test
from .request_metrics import (
    add_request_metrics,
    request_metric_sample,
    request_metrics_totals,
)
from .sse import complete_sse_events
from .usage_events import UsageEventLog

log = logging.getLogger(__name__)

OPENAI_RESPONSES_URL = "https://chatgpt.com/backend-api/codex/responses"
OPENAI_MODELS_URL = "https://chatgpt.com/backend-api/codex/models"
OPENAI_MODELS_CLIENT_VERSION = os.environ.get(
    "NIM_OPENAI_MODELS_CLIENT_VERSION", "1.0.0",
)
OPENAI_ORIGINATOR = "codex_cli_rs"
OPENAI_USER_AGENT = "nim-openai-router/1.0"
TEST_PROMPT = "Reply with exactly OK."
TEST_MAX_TOKENS = 16
_ACCOUNT_LABEL = "account-1"
_ALLOWED_FIELDS = {
    "model",
    "messages",
    "stream",
    "tools",
    "tool_choice",
    "max_tokens",
    "max_completion_tokens",
    "temperature",
    "top_p",
    "response_format",
    "reasoning_effort",
    "parallel_tool_calls",
    "stream_options",
}
_REJECTED_FIELDS = (
    "stop",
    "seed",
    "presence_penalty",
    "frequency_penalty",
    "logprobs",
    "top_logprobs",
)


def _fail(
    message: str,
    status: int = 400,
    code: str = "invalid_request",
    error_type: str | None = None,
    headers: dict[str, str] | None = None,
) -> OpenAIError:
    if error_type is None:
        error_type = "invalid_request_error" if status < 500 else "server_error"
    return OpenAIError(
        message, status_code=status, error_type=error_type, code=code,
        headers=headers,
    )


def _unsupported_capability(public_model_id: str, capability: str) -> OpenAIError:
    return _fail(
        f"The capability `{capability}` is not supported by `{public_model_id}`.",
        400,
        "unsupported_capability",
    )


def _unsupported_parameter(parameter: str, message: str) -> OpenAIError:
    return _fail(
        f"{parameter}: {message}", 400, "unsupported_parameter",
    )


def _invalid(message: str) -> OpenAIError:
    return _fail(message, 400, "invalid_request")


def _not_found(model: str) -> OpenAIError:
    return _fail(
        f"The model `{model}` does not exist.", 404, "model_not_found",
    )


def _safe_text(value: Any, limit: int = 300) -> str:
    if not isinstance(value, str):
        return ""
    text = " ".join(value.split())
    return text[:limit]


def _retry_after(headers: Any) -> str | None:
    if not headers:
        return None
    try:
        value = headers.get("retry-after")
    except Exception:  # noqa: BLE001
        return None
    if isinstance(value, str) and value.strip().isdigit():
        return value.strip()
    return None


def _map_usage(payload: Any) -> dict[str, Any] | None:
    """Convert Responses usage to Chat Completions usage without inventing values."""
    if not isinstance(payload, dict):
        return None
    prompt = payload.get("input_tokens", payload.get("prompt_tokens"))
    completion = payload.get("output_tokens", payload.get("completion_tokens"))
    total = payload.get("total_tokens")
    if prompt is None and completion is None:
        return None
    input_details = payload.get("input_tokens_details")
    if not isinstance(input_details, dict):
        input_details = payload.get("prompt_tokens_details")
    if not isinstance(input_details, dict):
        input_details = {}
    output_details = payload.get("output_tokens_details")
    if not isinstance(output_details, dict):
        output_details = payload.get("completion_tokens_details")
    if not isinstance(output_details, dict):
        output_details = {}
    usage: dict[str, Any] = {}
    if isinstance(prompt, (int, float)) and not isinstance(prompt, bool):
        usage["prompt_tokens"] = max(0, int(prompt))
    if isinstance(completion, (int, float)) and not isinstance(completion, bool):
        usage["completion_tokens"] = max(0, int(completion))
    if isinstance(total, (int, float)) and not isinstance(total, bool):
        usage["total_tokens"] = max(0, int(total))
    elif "prompt_tokens" in usage and "completion_tokens" in usage:
        usage["total_tokens"] = usage["prompt_tokens"] + usage["completion_tokens"]
    cached = input_details.get("cached_tokens")
    reasoning = output_details.get("reasoning_tokens")
    if isinstance(cached, (int, float)) and not isinstance(cached, bool):
        usage["prompt_tokens_details"] = {"cached_tokens": max(0, int(cached))}
    if isinstance(reasoning, (int, float)) and not isinstance(reasoning, bool):
        usage["completion_tokens_details"] = {
            "reasoning_tokens": max(0, int(reasoning)),
        }
    return usage or None


def _parse_sse_event(event: bytes) -> tuple[str | None, Any | None]:
    try:
        text = event.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise _fail(
            "OpenAI upstream returned invalid UTF-8 SSE data.",
            502, "upstream_protocol_error", "upstream_error",
        ) from exc
    name: str | None = None
    data_lines: list[str] = []
    for line in text.replace("\r\n", "\n").split("\n"):
        if not line:
            continue
        if line.startswith(":"):
            continue
        field, separator, value = line.partition(":")
        if separator and value.startswith(" "):
            value = value[1:]
        if field == "event":
            name = value.strip() or None
        elif field == "data":
            data_lines.append(value)
    if not data_lines:
        return name, None
    raw = "\n".join(data_lines).strip()
    if not raw:
        return name, None
    if raw == "[DONE]":
        return name, "[DONE]"
    try:
        payload = json.loads(raw)
    except ValueError as exc:
        raise _fail(
            "OpenAI upstream returned malformed SSE JSON.",
            502, "upstream_protocol_error", "upstream_error",
        ) from exc
    return name, payload


class ResponsesTranslator:
    """Translate ChatGPT Responses SSE events into Chat Completions chunks."""

    def __init__(self, public_model: str, *, include_usage: bool = False) -> None:
        self.public_model = public_model
        self.include_usage = include_usage
        self.response_id: str | None = None
        self.created = int(time.time())
        self._fallback_id = f"chatcmpl-{uuid.uuid4().hex[:24]}"
        self.tool_index: dict[str, int] = {}
        self.tool_items: dict[int, dict[str, Any]] = {}
        self.tool_args_seen: set[int] = set()
        self._next_tool = 0
        self.usage: dict[str, Any] | None = None
        self.finish_reason: str | None = None
        self.done = False
        self.error: str | None = None
        self.saw_tool = False
        self._saw_output_text = False
        self._saw_reasoning = False

    @property
    def chunk_id(self) -> str:
        if self.response_id:
            return f"chatcmpl-{self.response_id}"
        return self._fallback_id

    def _chunk(
        self, delta: dict[str, Any], finish_reason: str | None = None,
    ) -> dict[str, Any]:
        return {
            "id": self.chunk_id,
            "object": "chat.completion.chunk",
            "created": self.created,
            "model": self.public_model,
            "choices": [{
                "index": 0,
                "delta": delta,
                "finish_reason": finish_reason,
            }],
        }

    def _capture_response(self, resp: Any) -> None:
        if not isinstance(resp, dict):
            return
        response_id = resp.get("id")
        if isinstance(response_id, str) and response_id:
            self.response_id = response_id
        created = resp.get("created_at")
        if isinstance(created, int) and not isinstance(created, bool):
            self.created = created

    def _register_tool(self, item: dict[str, Any]) -> int:
        idx = self._next_tool
        self._next_tool += 1
        for key in (item.get("id"), item.get("call_id")):
            if isinstance(key, str) and key:
                self.tool_index[key] = idx
        call_id = item.get("call_id") or item.get("id") or f"call_{idx}"
        name = item.get("name") if isinstance(item.get("name"), str) else ""
        self.tool_items[idx] = {
            "id": str(call_id),
            "type": "function",
            "function": {"name": name, "arguments": ""},
        }
        self.saw_tool = True
        return idx

    def _tool_start_chunk(self, idx: int) -> dict[str, Any]:
        slot = self.tool_items[idx]
        return self._chunk({
            "tool_calls": [{
                "index": idx,
                "id": slot["id"],
                "type": "function",
                "function": {
                    "name": slot["function"]["name"],
                    "arguments": "",
                },
            }],
        })

    def _tool_args_chunk(self, idx: int, arguments: str) -> dict[str, Any]:
        self.tool_items[idx]["function"]["arguments"] += arguments
        self.tool_args_seen.add(idx)
        return self._chunk({
            "tool_calls": [{
                "index": idx,
                "function": {"arguments": arguments},
            }],
        })

    def _lookup_tool(self, data: dict[str, Any]) -> int | None:
        for key in ("item_id", "call_id", "id"):
            value = data.get(key)
            if isinstance(value, str) and value in self.tool_index:
                return self.tool_index[value]
        output_index = data.get("output_index")
        if isinstance(output_index, int) and output_index in self.tool_items:
            return output_index
        return None

    def _finish(self, status: str, incomplete: Any = None) -> list[dict[str, Any]]:
        if self.done:
            return []
        reason = None
        if self.saw_tool:
            reason = "tool_calls"
        elif status == "incomplete":
            detail = incomplete.get("reason") if isinstance(incomplete, dict) else None
            reason = "length" if detail in {"max_output_tokens", "max_tokens"} else "stop"
        else:
            reason = "stop"
        self.finish_reason = reason
        self.done = True
        return [self._chunk({}, reason)]

    def feed(self, event_name: str | None, data: Any) -> list[dict[str, Any]]:
        if not isinstance(data, dict):
            return []
        if data == "[DONE]":
            self.done = True
            return []
        kind = event_name or data.get("type") or ""
        if not isinstance(kind, str):
            return []
        if kind in {"response.created", "response.in_progress"}:
            self._capture_response(data.get("response"))
            return []
        if kind == "response.output_text.delta":
            delta = data.get("delta")
            if not isinstance(delta, str) or not delta:
                return []
            self._saw_output_text = True
            return [self._chunk({"content": delta})]
        if kind in {
            "response.reasoning_summary_text.delta",
            "response.reasoning_text.delta",
        }:
            delta = data.get("delta")
            if not isinstance(delta, str) or not delta:
                return []
            self._saw_reasoning = True
            return [self._chunk({"reasoning_content": delta})]
        if kind == "response.output_item.added":
            item = data.get("item")
            if not isinstance(item, dict):
                return []
            if item.get("type") == "function_call":
                idx = self._register_tool(item)
                chunks = [self._tool_start_chunk(idx)]
                arguments = item.get("arguments")
                if isinstance(arguments, str) and arguments:
                    chunks.append(self._tool_args_chunk(idx, arguments))
                return chunks
            return []
        if kind == "response.function_call_arguments.delta":
            idx = self._lookup_tool(data)
            if idx is None:
                return []
            delta = data.get("delta")
            if not isinstance(delta, str) or not delta:
                return []
            return [self._tool_args_chunk(idx, delta)]
        if kind == "response.output_item.done":
            item = data.get("item")
            if not isinstance(item, dict) or item.get("type") != "function_call":
                return []
            key = item.get("id") or item.get("call_id")
            idx = self.tool_index.get(key) if isinstance(key, str) else None
            chunks: list[dict[str, Any]] = []
            if idx is None:
                idx = self._register_tool(item)
                chunks.append(self._tool_start_chunk(idx))
            arguments = item.get("arguments")
            if isinstance(arguments, str) and arguments and idx not in self.tool_args_seen:
                chunks.append(self._tool_args_chunk(idx, arguments))
            return chunks
        if kind in {"response.completed", "response.incomplete"}:
            resp = data.get("response") if isinstance(data.get("response"), dict) else {}
            self._capture_response(resp)
            usage = _map_usage(resp.get("usage"))
            if usage is not None:
                self.usage = usage
            chunks: list[dict[str, Any]] = []
            output = resp.get("output")
            if isinstance(output, list):
                for item in output:
                    if not isinstance(item, dict):
                        continue
                    if item.get("type") == "function_call":
                        key = item.get("id") or item.get("call_id")
                        idx = self.tool_index.get(key) if isinstance(key, str) else None
                        if idx is None:
                            idx = self._register_tool(item)
                            chunks.append(self._tool_start_chunk(idx))
                            arguments = item.get("arguments")
                            if isinstance(arguments, str) and arguments:
                                chunks.append(self._tool_args_chunk(idx, arguments))
                        elif idx not in self.tool_args_seen:
                            arguments = item.get("arguments")
                            if isinstance(arguments, str) and arguments:
                                chunks.append(self._tool_args_chunk(idx, arguments))
                    elif item.get("type") == "message" and not self._saw_output_text:
                        content = item.get("content")
                        if isinstance(content, list):
                            for part in content:
                                if (
                                    isinstance(part, dict)
                                    and part.get("type") in {"output_text", "text"}
                                    and isinstance(part.get("text"), str)
                                    and part["text"]
                                ):
                                    self._saw_output_text = True
                                    chunks.append(self._chunk({"content": part["text"]}))
                    elif item.get("type") == "reasoning" and not self._saw_reasoning:
                        for field in ("summary", "content"):
                            parts = item.get(field)
                            if not isinstance(parts, list):
                                continue
                            for part in parts:
                                if (
                                    isinstance(part, dict)
                                    and isinstance(part.get("text"), str)
                                    and part["text"]
                                ):
                                    self._saw_reasoning = True
                                    chunks.append(
                                        self._chunk({"reasoning_content": part["text"]})
                                    )
            status = resp.get("status") if isinstance(resp.get("status"), str) else kind.split(".")[-1]
            chunks.extend(self._finish(status, resp.get("incomplete_details")))
            return chunks
        if kind == "response.failed":
            resp = data.get("response") if isinstance(data.get("response"), dict) else {}
            error = resp.get("error") if isinstance(resp.get("error"), dict) else {}
            self.error = _safe_text(
                error.get("message") or error.get("code") or "OpenAI response failed",
            ) or "OpenAI response failed"
            self.done = True
            return []
        if kind == "error":
            error = data.get("error") if isinstance(data.get("error"), dict) else data
            self.error = _safe_text(
                error.get("message") or error.get("code") or "OpenAI stream error",
            ) or "OpenAI stream error"
            self.done = True
            return []
        return []

    def usage_chunk(self) -> dict[str, Any] | None:
        if not self.include_usage or self.usage is None:
            return None
        return {
            "id": self.chunk_id,
            "object": "chat.completion.chunk",
            "created": self.created,
            "model": self.public_model,
            "choices": [],
            "usage": self.usage,
        }


def _aggregate_chat_chunks(
    chunks: list[dict[str, Any]],
    translator: ResponsesTranslator,
    public_model_id: str,
) -> dict[str, Any]:
    content: list[str] = []
    reasoning: list[str] = []
    tool_calls: dict[int, dict[str, Any]] = {}
    for chunk in chunks:
        for choice in chunk.get("choices") or []:
            delta = choice.get("delta") or {}
            if isinstance(delta.get("content"), str):
                content.append(delta["content"])
            if isinstance(delta.get("reasoning_content"), str):
                reasoning.append(delta["reasoning_content"])
            for tool_delta in delta.get("tool_calls") or []:
                idx = tool_delta.get("index", 0)
                slot = tool_calls.setdefault(idx, {
                    "id": None,
                    "type": "function",
                    "function": {"name": "", "arguments": ""},
                })
                if isinstance(tool_delta.get("id"), str) and tool_delta["id"]:
                    slot["id"] = tool_delta["id"]
                if isinstance(tool_delta.get("type"), str) and tool_delta["type"]:
                    slot["type"] = tool_delta["type"]
                function = tool_delta.get("function") or {}
                if isinstance(function.get("name"), str):
                    slot["function"]["name"] += function["name"]
                if isinstance(function.get("arguments"), str):
                    slot["function"]["arguments"] += function["arguments"]
    message: dict[str, Any] = {"role": "assistant"}
    text = "".join(content)
    if tool_calls:
        message["content"] = text or None
        message["tool_calls"] = [
            {
                "id": slot["id"] or f"call_{idx}",
                "type": slot["type"],
                "function": dict(slot["function"]),
            }
            for idx, slot in sorted(tool_calls.items())
        ]
    else:
        message["content"] = text
    reasoning_text = "".join(reasoning)
    if reasoning_text:
        message["reasoning_content"] = reasoning_text
    result: dict[str, Any] = {
        "id": translator.chunk_id,
        "object": "chat.completion",
        "created": translator.created,
        "model": public_model_id,
        "choices": [{
            "index": 0,
            "message": message,
            "finish_reason": (
                translator.finish_reason
                or ("tool_calls" if tool_calls else "stop")
            ),
        }],
    }
    if translator.usage is not None:
        result["usage"] = translator.usage
    return result


def _requires_multi_turn(messages: list[Any]) -> bool:
    user_count = 0
    for message in messages:
        if not isinstance(message, dict):
            continue
        role = message.get("role")
        if role in {"assistant", "tool"}:
            return True
        if role == "user":
            user_count += 1
            if user_count > 1:
                return True
    return False


def translate_chat_request(
    body: dict[str, Any],
    *,
    upstream_model: str,
    public_model_id: str,
    capabilities: dict[str, bool],
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Validate capabilities and build one stateless Responses request."""
    if not isinstance(body, dict):
        raise _invalid("request body must be a JSON object")
    for key, value in body.items():
        if key not in _ALLOWED_FIELDS and value is not None:
            raise _unsupported_parameter(
                str(key), "is not supported by the OpenAI provider",
            )
    for key in _REJECTED_FIELDS:
        value = body.get(key)
        if value not in (None, False):
            raise _unsupported_parameter(
                key, "is not supported by the OpenAI provider",
            )
    n = body.get("n")
    if n is not None:
        if isinstance(n, bool) or not isinstance(n, int) or n != 1:
            raise _unsupported_parameter("n", "only n=1 is supported")
    stream = body.get("stream", False)
    if not isinstance(stream, bool):
        raise _invalid("stream must be a boolean")
    if stream and not capabilities.get("streaming", False):
        raise _unsupported_capability(public_model_id, "streaming")
    include_usage = False
    stream_options = body.get("stream_options")
    if stream_options is not None:
        if not isinstance(stream_options, dict):
            raise _invalid("stream_options must be an object")
        for key in stream_options:
            if key != "include_usage":
                raise _unsupported_parameter(
                    f"stream_options.{key}", "is not supported",
                )
        include_usage = stream_options.get("include_usage", False)
        if not isinstance(include_usage, bool):
            raise _invalid("stream_options.include_usage must be a boolean")

    messages = body.get("messages")
    if not isinstance(messages, list) or not messages:
        raise _invalid("messages must be a non-empty list")
    if _requires_multi_turn(messages) and not capabilities.get("multi_turn", False):
        raise _unsupported_capability(public_model_id, "multi_turn")

    instructions: list[str] = []
    input_items: list[dict[str, Any]] = []

    def text_content(content: Any, index: int) -> str:
        if content is None:
            return ""
        if isinstance(content, str):
            return content
        if not isinstance(content, list):
            raise _invalid(f"messages[{index}].content is invalid")
        parts: list[str] = []
        for part in content:
            if isinstance(part, str):
                parts.append(part)
                continue
            if not isinstance(part, dict):
                raise _invalid(f"messages[{index}].content is invalid")
            if part.get("type") in {"text", "input_text", "output_text"}:
                value = part.get("text")
                if not isinstance(value, str):
                    raise _invalid(f"messages[{index}].content text is invalid")
                parts.append(value)
            else:
                raise _unsupported_parameter(
                    f"messages[{index}].content",
                    "this content part is not supported here",
                )
        return "".join(parts)

    def user_content(content: Any, index: int) -> list[dict[str, Any]]:
        if content is None:
            return []
        if isinstance(content, str):
            return [{"type": "input_text", "text": content}]
        if not isinstance(content, list):
            raise _invalid(f"messages[{index}].content is invalid")
        parts: list[dict[str, Any]] = []
        image_seen = False
        for part in content:
            if isinstance(part, str):
                parts.append({"type": "input_text", "text": part})
                continue
            if not isinstance(part, dict):
                raise _invalid(f"messages[{index}].content is invalid")
            kind = part.get("type")
            if kind in {"text", "input_text"}:
                value = part.get("text")
                if not isinstance(value, str):
                    raise _invalid(f"messages[{index}].content text is invalid")
                parts.append({"type": "input_text", "text": value})
            elif kind in {"image_url", "input_image", "image"}:
                image_seen = True
                value = part.get("image_url", part.get("url"))
                if isinstance(value, dict):
                    value = value.get("url")
                if not isinstance(value, str) or not value.strip():
                    raise _invalid(f"messages[{index}].content image URL is invalid")
                item: dict[str, Any] = {
                    "type": "input_image",
                    "image_url": value.strip(),
                }
                detail = part.get("detail")
                if isinstance(detail, str) and detail in {"low", "high", "auto"}:
                    item["detail"] = detail
                parts.append(item)
            else:
                raise _unsupported_parameter(
                    f"messages[{index}].content",
                    f"unsupported content part type `{kind}`",
                )
        if image_seen and not capabilities.get("images", False):
            raise _unsupported_capability(public_model_id, "images")
        return parts

    for index, message in enumerate(messages):
        if not isinstance(message, dict):
            raise _invalid(f"messages[{index}] must be an object")
        role = message.get("role")
        content = message.get("content")
        if role in {"system", "developer"}:
            text = text_content(content, index)
            if text:
                instructions.append(text)
        elif role == "user":
            input_items.append({
                "type": "message",
                "role": "user",
                "content": user_content(content, index),
            })
        elif role == "assistant":
            text = text_content(content, index)
            if text:
                input_items.append({
                    "type": "message",
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": text}],
                })
            tool_calls = message.get("tool_calls")
            if tool_calls is not None:
                if not isinstance(tool_calls, list):
                    raise _invalid(f"messages[{index}].tool_calls must be a list")
                for call in tool_calls:
                    if not isinstance(call, dict) or not isinstance(call.get("function"), dict):
                        raise _invalid(f"messages[{index}].tool_calls is invalid")
                    function = call["function"]
                    name = function.get("name")
                    arguments = function.get("arguments", "")
                    if not isinstance(name, str) or not name:
                        raise _invalid(f"messages[{index}].tool_calls name is invalid")
                    if not isinstance(arguments, str):
                        arguments = json.dumps(arguments, ensure_ascii=False)
                    call_id = call.get("id")
                    if not isinstance(call_id, str) or not call_id:
                        raise _invalid(f"messages[{index}].tool_calls id is invalid")
                    input_items.append({
                        "type": "function_call",
                        "call_id": call_id,
                        "name": name,
                        "arguments": arguments,
                    })
        elif role == "tool":
            call_id = message.get("tool_call_id")
            if not isinstance(call_id, str) or not call_id:
                raise _invalid(f"messages[{index}].tool_call_id is required")
            output = content
            if isinstance(output, list):
                output = text_content(output, index)
            if output is None:
                output = ""
            if not isinstance(output, str):
                raise _invalid(f"messages[{index}].content must be text")
            input_items.append({
                "type": "function_call_output",
                "call_id": call_id,
                "output": output,
            })
        else:
            raise _invalid(f"messages[{index}].role is invalid")
    if not input_items:
        raise _invalid("messages must include at least one user, assistant or tool message")

    payload: dict[str, Any] = {
        "model": upstream_model,
        "input": input_items,
        "stream": True,
        "store": False,
    }
    if instructions:
        payload["instructions"] = "\n\n".join(instructions)

    tools = body.get("tools")
    if tools is not None:
        if not isinstance(tools, list):
            raise _invalid("tools must be a list")
        if tools:
            if not capabilities.get("tools", False):
                raise _unsupported_capability(public_model_id, "tools")
            translated: list[dict[str, Any]] = []
            for idx, tool in enumerate(tools):
                if (
                    not isinstance(tool, dict)
                    or tool.get("type") != "function"
                    or not isinstance(tool.get("function"), dict)
                ):
                    raise _invalid(f"tools[{idx}] is not a function tool")
                function = tool["function"]
                name = function.get("name")
                if not isinstance(name, str) or not name:
                    raise _invalid(f"tools[{idx}].function.name is required")
                item: dict[str, Any] = {"type": "function", "name": name}
                if isinstance(function.get("description"), str):
                    item["description"] = function["description"]
                if function.get("parameters") is not None:
                    if not isinstance(function["parameters"], dict):
                        raise _invalid(f"tools[{idx}].function.parameters must be an object")
                    item["parameters"] = function["parameters"]
                if function.get("strict") is not None:
                    if not isinstance(function["strict"], bool):
                        raise _invalid(f"tools[{idx}].function.strict must be a boolean")
                    item["strict"] = function["strict"]
                translated.append(item)
            payload["tools"] = translated
    tool_choice = body.get("tool_choice")
    if tool_choice is not None:
        if isinstance(tool_choice, str):
            if tool_choice not in {"auto", "none", "required"}:
                raise _invalid("tool_choice is invalid")
            payload["tool_choice"] = tool_choice
        elif isinstance(tool_choice, dict):
            function = tool_choice.get("function")
            name = function.get("name") if isinstance(function, dict) else None
            if tool_choice.get("type") != "function" or not isinstance(name, str) or not name:
                raise _invalid("tool_choice is invalid")
            payload["tool_choice"] = {"type": "function", "name": name}
        else:
            raise _invalid("tool_choice is invalid")
    parallel_tool_calls = body.get("parallel_tool_calls")
    if parallel_tool_calls is not None:
        if not isinstance(parallel_tool_calls, bool):
            raise _invalid("parallel_tool_calls must be a boolean")
        if not tools and not capabilities.get("tools", False):
            raise _unsupported_capability(public_model_id, "tools")
        payload["parallel_tool_calls"] = parallel_tool_calls

    response_format = body.get("response_format")
    if response_format is not None:
        if not isinstance(response_format, dict):
            raise _invalid("response_format must be an object")
        format_type = response_format.get("type")
        if format_type == "text":
            pass
        elif format_type == "json_object":
            if not capabilities.get("structured_output", False):
                raise _unsupported_capability(public_model_id, "structured_output")
            payload["text"] = {"format": {"type": "json_object"}}
        elif format_type == "json_schema":
            if not capabilities.get("structured_output", False):
                raise _unsupported_capability(public_model_id, "structured_output")
            spec = response_format.get("json_schema")
            if not isinstance(spec, dict) or not isinstance(spec.get("schema"), dict):
                raise _invalid("response_format.json_schema.schema must be an object")
            name = spec.get("name") or "response"
            if not isinstance(name, str) or not name:
                raise _invalid("response_format.json_schema.name is invalid")
            format_spec: dict[str, Any] = {
                "type": "json_schema",
                "name": name,
                "schema": spec["schema"],
            }
            if "strict" in spec:
                if not isinstance(spec["strict"], bool):
                    raise _invalid("response_format.json_schema.strict must be a boolean")
                format_spec["strict"] = spec["strict"]
            payload["text"] = {"format": format_spec}
        else:
            raise _invalid(f"unsupported response_format type `{format_type}`")

    reasoning_effort = body.get("reasoning_effort")
    if reasoning_effort is not None:
        if not isinstance(reasoning_effort, str) or reasoning_effort not in {
            "low", "medium", "high",
        }:
            raise _unsupported_parameter(
                "reasoning_effort", "must be one of low, medium, high",
            )
        if not capabilities.get("reasoning", False):
            raise _unsupported_capability(public_model_id, "reasoning")
        payload["reasoning"] = {"effort": reasoning_effort, "summary": "auto"}

    for field in ("temperature", "top_p"):
        value = body.get(field)
        if value is not None:
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise _invalid(f"{field} must be a number")
            payload[field] = value
    max_tokens = body.get("max_tokens")
    if max_tokens is None:
        max_tokens = body.get("max_completion_tokens")
    if max_tokens is not None:
        if isinstance(max_tokens, bool) or not isinstance(max_tokens, int) or max_tokens < 1:
            raise _invalid("max_tokens must be a positive integer")
        payload["max_output_tokens"] = max_tokens

    meta = {
        "stream": stream,
        "include_usage": include_usage,
        "public_model": public_model_id,
    }
    return payload, meta


class OpenAIProviderBackend:
    """Single-account ChatGPT OAuth provider behind the unified router."""

    def __init__(
        self,
        cfg: Any,
        settings: OpenAIProviderSettings,
        oauth: OpenAIOAuthManager,
        usage_events: UsageEventLog | None = None,
    ) -> None:
        self.cfg = cfg
        self.settings = settings
        self.oauth = oauth
        self.usage_events = usage_events
        self._client: httpx.AsyncClient | None = None
        self._client_proxy: str | None = None
        self._retired_clients: list[httpx.AsyncClient] = []
        self._leaves: dict[str, _Leaf] = {}
        self._pending_usage: dict[str, int] = {}
        self._model_errors: dict[str, dict[str, int]] = {}
        self._errors_by_category: dict[str, int] = {}
        self._usage_delayed_total = 0
        self._usage_backfilled_total = 0
        self._usage_missing_total = 0
        self._test_requests_total = 0
        self._test_errors_total = 0
        self._active = 0
        self._queue: deque[asyncio.Future[None]] = deque()
        self._rpm_window: deque[float] = deque()
        self._tpm_window: deque[tuple[float, int]] = deque()
        self._sync_lock = asyncio.Lock()
        self._auto_sync_task: asyncio.Task[None] | None = None
        self._background_tasks: set[asyncio.Task[None]] = set()

    # -- lifecycle -------------------------------------------------------

    def _proxy_url(self) -> str:
        value = self.settings.limits.get("proxy_url")
        return str(value or "")

    def _get_client(self) -> httpx.AsyncClient:
        proxy = self._proxy_url()
        if self._client is None or self._client_proxy != proxy:
            if self._client is not None:
                self._retired_clients.append(self._client)
            kwargs: dict[str, Any] = {"trust_env": False}
            if proxy:
                kwargs["proxy"] = proxy
            self._client = httpx.AsyncClient(**kwargs)
            self._client_proxy = proxy
        return self._client

    def _http_timeout(self, override: float | None = None) -> httpx.Timeout:
        limits = self.settings.limits
        connect = float(limits["connect_timeout_s"])
        read = float(limits["read_timeout_s"])
        if override is not None:
            connect = min(connect, override)
            read = min(read, override)
        return httpx.Timeout(
            connect=connect, read=read, write=connect, pool=connect,
        )

    def _total_timeout(self, override: float | None = None) -> float:
        if override is not None:
            return float(override)
        return float(self.settings.limits["total_timeout_s"])

    async def startup(self) -> None:
        if self._auto_sync_task is None:
            self._auto_sync_task = asyncio.create_task(self._auto_sync_loop())

    def notify_login(self) -> None:
        """Trigger a background sync after login when the router is running."""
        if self._auto_sync_task is None:
            return
        task = asyncio.create_task(self._sync_after_login())
        self._background_tasks.add(task)
        task.add_done_callback(self._background_tasks.discard)

    async def _sync_after_login(self) -> None:
        try:
            await self.sync_models()
        except Exception as exc:  # noqa: BLE001 - background sync must not crash
            log.warning("OpenAI model sync after login failed: %s", type(exc).__name__)

    async def _auto_sync_loop(self) -> None:
        try:
            while True:
                interval = int(self.settings.limits.get("auto_sync_interval_s") or 0)
                if interval <= 0:
                    return
                await asyncio.sleep(interval)
                if self.oauth.signed_in and self.settings.enabled:
                    try:
                        await self.sync_models()
                    except Exception as exc:  # noqa: BLE001
                        log.warning(
                            "automatic OpenAI model sync failed: %s",
                            type(exc).__name__,
                        )
        except asyncio.CancelledError:
            pass

    async def close(self) -> None:
        if self._auto_sync_task is not None:
            self._auto_sync_task.cancel()
            try:
                await self._auto_sync_task
            except asyncio.CancelledError:
                pass
            self._auto_sync_task = None
        for task in list(self._background_tasks):
            task.cancel()
        if self._background_tasks:
            await asyncio.gather(*self._background_tasks, return_exceptions=True)
            self._background_tasks.clear()
        clients = list(self._retired_clients)
        self._retired_clients.clear()
        if self._client is not None:
            clients.append(self._client)
            self._client = None
        for client in clients:
            try:
                await client.aclose()
            except Exception:  # noqa: BLE001
                pass
        await self.oauth.close()

    # -- models ----------------------------------------------------------

    @property
    def signed_in(self) -> bool:
        return self.oauth.signed_in

    @property
    def configured(self) -> bool:
        return bool(self.settings.enabled and self.oauth.signed_in)

    def public_models(self) -> list[str]:
        if not self.configured:
            return []
        return [public_id for public_id, _ in self.settings.enabled_models()]

    def resolve(self, model: str) -> str:
        return self.settings.resolve(model)

    def model_entries(self) -> list[dict[str, Any]]:
        return [
            {
                "id": public_id,
                "object": "model",
                "created": 0,
                "owned_by": "openai",
            }
            for public_id in self.public_models()
        ]

    # -- sync ------------------------------------------------------------

    def _record_sync_error(self, message: str) -> None:
        try:
            self.settings.record_sync_error(message)
        except Exception:  # noqa: BLE001 - preserve the original error
            log.warning("cannot persist OpenAI sync failure state")

    def _headers(
        self, token: str, session: str | None = None, *,
        accept: str = "text/event-stream",
    ) -> dict[str, str]:
        headers = {
            "authorization": f"Bearer {token}",
            "content-type": "application/json",
            "accept": accept,
            "originator": OPENAI_ORIGINATOR,
            "user-agent": OPENAI_USER_AGENT,
        }
        account_id = self.oauth.credentials.account_id if self.oauth.credentials else None
        if account_id:
            headers["ChatGPT-Account-Id"] = account_id
        if session:
            headers["session_id"] = session
        return headers

    async def _fetch_models(self, token: str) -> httpx.Response:
        query = urlencode({"client_version": OPENAI_MODELS_CLIENT_VERSION})
        separator = "&" if "?" in OPENAI_MODELS_URL else "?"
        return await self._get_client().get(
            f"{OPENAI_MODELS_URL}{separator}{query}",
            headers=self._headers(token, accept="application/json"),
            timeout=self._http_timeout(
                min(self._total_timeout(), 60.0),
            ),
        )

    async def sync_models(self) -> dict[str, Any]:
        """Refresh the model catalog; failures keep the previous catalog."""
        if not self.oauth.signed_in:
            raise (
                openai_reauth_error()
                if self.oauth.credentials is not None
                else _fail(
                    "OpenAI account is not signed in; sign in from the dashboard.",
                    401, "openai_not_configured",
                )
            )
        async with self._sync_lock:
            try:
                token = await self.oauth.access_token()
            except OpenAIError as exc:
                self._record_sync_error(exc.message)
                raise
            try:
                response = await self._fetch_models(token)
                if response.status_code == 401:
                    try:
                        token = await self.oauth.access_token(force_refresh=True)
                    except OpenAIError as exc:
                        self._record_sync_error(exc.message)
                        raise
                    response = await self._fetch_models(token)
            except OpenAIError:
                raise
            except httpx.TimeoutException as exc:
                message = "OpenAI model catalog sync timed out"
                self._record_sync_error(message)
                raise _fail(message, 504, "catalog_sync_failed", "server_error") from exc
            except (httpx.HTTPError, OSError) as exc:
                message = "cannot reach the OpenAI model catalog"
                self._record_sync_error(message)
                raise _fail(message, 502, "catalog_sync_failed") from exc
            if response.status_code != 200:
                message = f"OpenAI model catalog returned HTTP {response.status_code}"
                self._record_sync_error(message)
                raise _fail(message, 502, "catalog_sync_failed")
            try:
                payload = response.json()
            except ValueError as exc:
                message = "OpenAI returned invalid model JSON"
                self._record_sync_error(message)
                raise _fail(message, 502, "catalog_sync_failed") from exc
            try:
                catalog = catalog_from_upstream(payload)
            except OpenAIError as exc:
                self._record_sync_error(exc.message)
                raise
            removed = self.settings.sync_catalog(catalog)
            log.info(
                "OpenAI model catalog synced: %d models, %d removed",
                len(self.settings.catalog), len(removed),
            )
            return {
                "catalog_count": len(self.settings.catalog),
                "removed_models": [public_model(model) for model in removed],
            }

    # -- admission and limits -------------------------------------------

    def _prune_windows(self, now: float) -> None:
        cutoff = now - 60.0
        while self._rpm_window and self._rpm_window[0] < cutoff:
            self._rpm_window.popleft()
        while self._tpm_window and self._tpm_window[0][0] < cutoff:
            self._tpm_window.popleft()

    def _check_rate_limit(self) -> None:
        limits = self.settings.limits
        now = time.monotonic()
        self._prune_windows(now)
        rpm = int(limits.get("rpm") or 0)
        if rpm > 0 and len(self._rpm_window) >= rpm:
            retry = max(1, int(60.0 - (now - self._rpm_window[0])) + 1)
            raise _fail(
                "OpenAI provider rate limit exceeded (requests per minute).",
                429, "rate_limit_exceeded", "rate_limit_error",
                {"Retry-After": str(retry)},
            )
        tpm = int(limits.get("tpm") or 0)
        if tpm > 0:
            used = sum(tokens for _, tokens in self._tpm_window)
            if used >= tpm:
                oldest = self._tpm_window[0][0] if self._tpm_window else now
                retry = max(1, int(60.0 - (now - oldest)) + 1)
                raise _fail(
                    "OpenAI provider rate limit exceeded (tokens per minute).",
                    429, "rate_limit_exceeded", "rate_limit_error",
                    {"Retry-After": str(retry)},
                )
        if rpm > 0:
            self._rpm_window.append(now)

    def _note_tokens(self, tokens: int) -> None:
        if tokens <= 0:
            return
        if int(self.settings.limits.get("tpm") or 0) <= 0:
            return
        now = time.monotonic()
        self._tpm_window.append((now, tokens))
        self._prune_windows(now)

    async def _acquire_slot(self) -> None:
        limits = self.settings.limits
        max_concurrency = int(limits["max_concurrency"])
        queue_max = int(limits["queue_max"])
        wait_s = float(limits["queue_wait_s"])
        if self._active < max_concurrency:
            self._active += 1
            return
        if queue_max <= 0 or len(self._queue) >= queue_max:
            raise _fail(
                "OpenAI provider concurrency is full; try again later.",
                503, "server_overloaded", "server_error", {"Retry-After": "5"},
            )
        loop = asyncio.get_running_loop()
        future: asyncio.Future[None] = loop.create_future()
        self._queue.append(future)
        try:
            if wait_s <= 0:
                raise TimeoutError
            await asyncio.wait_for(asyncio.shield(future), timeout=wait_s)
        except (TimeoutError, asyncio.TimeoutError):
            try:
                self._queue.remove(future)
            except ValueError:
                pass
            if future.done() and not future.cancelled():
                self._release_slot()
            raise _fail(
                "Timed out waiting for OpenAI provider capacity.",
                503, "queue_timeout", "server_error", {"Retry-After": "1"},
            ) from None
        except BaseException:
            try:
                self._queue.remove(future)
            except ValueError:
                pass
            if future.done() and not future.cancelled():
                self._release_slot()
            raise

    def _release_slot(self) -> None:
        while self._queue:
            future = self._queue.popleft()
            if not future.done():
                future.set_result(None)
                return
        self._active = max(0, self._active - 1)

    # -- accounting ------------------------------------------------------

    def _record_error_category(
        self, public_model_id: str, category: str,
    ) -> None:
        self._errors_by_category[category] = (
            self._errors_by_category.get(category, 0) + 1
        )
        model_errors = self._model_errors.setdefault(public_model_id, {})
        model_errors[category] = model_errors.get(category, 0) + 1

    def _count_early_failure(
        self, public_model_id: str, leaf: _Leaf, is_test: bool,
        category: str, error: str,
    ) -> None:
        if is_test:
            self._test_errors_total += 1
            return
        leaf.requests += 1
        leaf.record_direct(requests_total=1)
        leaf.record_result(False, error, None)
        self._record_error_category(public_model_id, category)

    def _finalize(
        self,
        public_model_id: str,
        leaf: _Leaf,
        *,
        is_test: bool,
        ok: bool,
        usage: Any,
        started: float,
        first_token_s: float | None,
        stream: bool,
        error: str | None,
        category: str | None,
        admitted: bool,
    ) -> None:
        if admitted:
            leaf.inflight = max(0, leaf.inflight - 1)
            leaf.record_direct(inflight=-1)
            self._release_slot()
        if is_test:
            if not ok:
                self._test_errors_total += 1
            return
        if admitted:
            pending = self._pending_usage.get(public_model_id, 0)
            if pending > 0:
                if pending == 1:
                    self._pending_usage.pop(public_model_id, None)
                else:
                    self._pending_usage[public_model_id] = pending - 1
        if not ok:
            self._record_error_category(public_model_id, category or "other")
        if isinstance(usage, dict):
            leaf.record_usage(usage)
            if self.usage_events is not None:
                extra: dict[str, Any] = {"usage_delayed": bool(stream)}
                if category:
                    extra["error_category"] = category
                self.usage_events.record(
                    provider="openai",
                    model=public_model_id,
                    account=_ACCOUNT_LABEL,
                    started=started,
                    first_token_s=first_token_s,
                    stream=stream,
                    status="ok" if ok else "error",
                    usage=usage,
                    extra=extra,
                )
            if stream:
                self._usage_delayed_total += 1
            self._usage_backfilled_total += 1
            if ok and "completion_tokens" in usage:
                add_request_metrics(
                    leaf.request_metrics,
                    request_metric_sample(
                        completion_tokens=int(usage.get("completion_tokens") or 0),
                        duration_s=max(0.0, time.perf_counter() - started),
                        ttft_s=first_token_s,
                        stream=stream,
                    ),
                )
            self._note_tokens(
                int(usage.get("prompt_tokens") or 0)
                + int(usage.get("completion_tokens") or 0)
            )
        elif ok:
            self._usage_missing_total += 1
        leaf.record_result(ok, error if not ok else None, first_token_s)

    # -- upstream --------------------------------------------------------

    def _session_id(self, value: str | None, body: dict[str, Any]) -> str:
        if isinstance(value, str):
            supplied = value.strip()
            if (
                supplied and len(supplied) <= 200
                and all(32 <= ord(char) < 127 for char in supplied)
            ):
                return supplied
        from .router import session_key

        return f"ses_{session_key(body)}"

    async def _open_upstream(
        self,
        payload: dict[str, Any],
        *,
        session: str,
        timeout_override: float | None,
    ) -> tuple[Any, Any]:
        token = await self.oauth.access_token()
        http_timeout = self._http_timeout(timeout_override)
        for attempt in (0, 1):
            cm = self._get_client().stream(
                "POST",
                OPENAI_RESPONSES_URL,
                json=payload,
                headers=self._headers(token, session),
                timeout=http_timeout,
            )
            try:
                upstream = await cm.__aenter__()
            except httpx.TimeoutException as exc:
                raise _fail(
                    "OpenAI upstream timed out while waiting for response headers.",
                    504, "upstream_timeout", "server_error",
                ) from exc
            except (httpx.HTTPError, OSError) as exc:
                raise _fail(
                    "Cannot reach the OpenAI upstream.",
                    502, "upstream_error", "upstream_error",
                ) from exc
            if upstream.status_code == 401 and attempt == 0:
                try:
                    await cm.__aexit__(None, None, None)
                except Exception:  # noqa: BLE001
                    pass
                token = await self.oauth.access_token(force_refresh=True)
                continue
            if upstream.status_code == 401:
                try:
                    await cm.__aexit__(None, None, None)
                except Exception:  # noqa: BLE001
                    pass
                self.oauth.mark_reauth()
                raise openai_reauth_error()
            return cm, upstream
        raise _fail(
            "OpenAI authorization failed.", 401, "openai_reauth_required",
            "invalid_request_error",
        )

    async def _upstream_error(self, upstream: Any) -> OpenAIError:
        status = int(upstream.status_code)
        body = b""
        try:
            raw = await upstream.aread()
            body = raw[:65536]
        except Exception:  # noqa: BLE001
            body = b""
        message = ""
        try:
            payload = json.loads(body)
            if isinstance(payload, dict):
                error = payload.get("error")
                if isinstance(error, dict):
                    message = _safe_text(error.get("message") or error.get("code"))
                elif isinstance(error, str):
                    message = _safe_text(error)
                else:
                    message = _safe_text(payload.get("message") or payload.get("detail"))
        except ValueError:
            message = ""
        if status == 401:
            self.oauth.mark_reauth()
            return openai_reauth_error()
        if status == 429:
            headers = {}
            retry = _retry_after(getattr(upstream, "headers", None))
            if retry:
                headers["Retry-After"] = retry
            return _fail(
                f"OpenAI rate limit reached: {message or 'HTTP 429'}",
                429, "rate_limit_exceeded", "rate_limit_error", headers,
            )
        if status == 403:
            return _fail(
                f"OpenAI refused this request (HTTP 403){': ' + message if message else ''}.",
                403, "openai_forbidden", "invalid_request_error",
            )
        if status == 400:
            return _fail(
                f"OpenAI rejected the request: {message or 'HTTP 400'}",
                400, "upstream_bad_request", "invalid_request_error",
            )
        if status >= 500:
            return _fail(
                f"OpenAI upstream returned HTTP {status}.",
                502, "upstream_error", "upstream_error",
            )
        return _fail(
            f"OpenAI upstream returned HTTP {status}.",
            status if 400 <= status < 500 else 502,
            "upstream_error", "upstream_error",
        )

    async def _iter_events(self, upstream: Any, deadline: float):
        buffer = b""
        iterator = upstream.aiter_bytes().__aiter__()
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError
            try:
                chunk = await asyncio.wait_for(anext(iterator), timeout=remaining)
            except StopAsyncIteration:
                break
            buffer += chunk
            events, buffer = complete_sse_events(buffer)
            for event in events:
                yield event
        if buffer.strip():
            yield buffer

    @staticmethod
    def _feed_events(
        translator: ResponsesTranslator, event: bytes,
    ) -> list[dict[str, Any]]:
        event_name, data = _parse_sse_event(event)
        if data is None:
            return []
        if isinstance(data, dict) and not event_name:
            event_name = data.get("type") if isinstance(data.get("type"), str) else None
        return translator.feed(event_name, data)

    @staticmethod
    async def _close_cm(cm: Any) -> None:
        if cm is None:
            return
        try:
            await cm.__aexit__(None, None, None)
        except Exception:  # noqa: BLE001
            pass

    # -- request forwarding ---------------------------------------------

    async def forward(
        self,
        body: dict[str, Any],
        *,
        started: float | None = None,
        session: str | None = None,
        timeout: float | None = None,
    ) -> JSONResponse | StreamingResponse:
        public_model_id = str(body.get("model") or "")
        upstream_model = self.settings.resolve(public_model_id)
        is_test = proxy_test.get()
        if is_test:
            leaf = _Leaf()
            self._test_requests_total += 1
        else:
            leaf = self._leaves.setdefault(public_model_id, _Leaf())
        started = time.perf_counter() if started is None else started
        capabilities = self.settings.catalog[upstream_model]["capabilities"]
        try:
            payload, meta = translate_chat_request(
                body,
                upstream_model=upstream_model,
                public_model_id=public_model_id,
                capabilities=capabilities,
            )
        except OpenAIError as exc:
            self._count_early_failure(
                public_model_id, leaf, is_test, "unsupported", str(exc),
            )
            raise
        stream = bool(meta["stream"])
        include_usage = bool(meta["include_usage"])
        session_id = self._session_id(session, body)
        try:
            await self.oauth.access_token()
        except OpenAIError as exc:
            self._count_early_failure(public_model_id, leaf, is_test, "auth", str(exc))
            raise
        try:
            self._check_rate_limit()
        except OpenAIError as exc:
            self._count_early_failure(
                public_model_id, leaf, is_test, "rate_limit", str(exc),
            )
            raise
        try:
            await self._acquire_slot()
        except OpenAIError as exc:
            self._count_early_failure(
                public_model_id, leaf, is_test, "overloaded", str(exc),
            )
            raise

        # Admission is now held for this request.
        leaf.inflight += 1
        leaf.record_direct(inflight=1, requests_total=1)
        if not is_test:
            leaf.requests += 1
            self._pending_usage[public_model_id] = (
                self._pending_usage.get(public_model_id, 0) + 1
            )
        total_timeout = self._total_timeout(timeout)
        deadline = time.monotonic() + total_timeout
        upstream_cm = None
        finalized = False

        def finish(**kwargs: Any) -> None:
            nonlocal finalized
            if finalized:
                return
            finalized = True
            self._finalize(
                public_model_id, leaf, is_test=is_test, admitted=True,
                **kwargs,
            )

        try:
            upstream_cm, upstream = await self._open_upstream(
                payload, session=session_id, timeout_override=timeout,
            )
            if upstream.status_code >= 400:
                error = await self._upstream_error(upstream)
                await self._close_cm(upstream_cm)
                upstream_cm = None
                finish(
                    ok=False, usage=None, started=started, first_token_s=None,
                    stream=stream, error=str(error), category=_category(error),
                )
                raise error
            if stream:
                translator = ResponsesTranslator(
                    public_model_id, include_usage=include_usage,
                )
                state: dict[str, Any] = {
                    "first_token_s": None,
                    "error": None,
                    "category": None,
                }

                async def event_stream():
                    try:
                        async for event in self._iter_events(upstream, deadline):
                            for chunk in self._feed_events(translator, event):
                                delta = (
                                    (chunk.get("choices") or [{}])[0].get("delta") or {}
                                )
                                if state["first_token_s"] is None and (
                                    delta.get("content")
                                    or delta.get("reasoning_content")
                                    or delta.get("tool_calls")
                                ):
                                    state["first_token_s"] = (
                                        time.perf_counter() - started
                                    )
                                yield (
                                    "data: "
                                    + json.dumps(
                                        chunk, ensure_ascii=False, separators=(",", ":"),
                                    )
                                    + "\n\n"
                                ).encode("utf-8")
                            if translator.done:
                                break
                        if translator.error:
                            raise _fail(
                                f"OpenAI upstream error: {translator.error}",
                                502, "upstream_error", "upstream_error",
                            )
                        if not translator.done:
                            raise _fail(
                                "OpenAI upstream stream ended before completion.",
                                502, "upstream_protocol_error", "upstream_error",
                            )
                        usage_chunk = translator.usage_chunk()
                        if usage_chunk is not None:
                            yield (
                                "data: "
                                + json.dumps(
                                    usage_chunk, ensure_ascii=False,
                                    separators=(",", ":"),
                                )
                                + "\n\n"
                            ).encode("utf-8")
                        yield b"data: [DONE]\n\n"
                    except (asyncio.CancelledError, GeneratorExit):
                        state["category"] = "cancelled"
                        raise
                    except Exception as exc:
                        error = (
                            exc if isinstance(exc, OpenAIError) else _fail(
                                "OpenAI upstream stream failed.",
                                502, "upstream_error", "upstream_error",
                            )
                        )
                        if state["error"] is None:
                            state["error"] = str(error)
                            state["category"] = (
                                _category(exc) if isinstance(exc, OpenAIError)
                                else "upstream"
                            )
                        raise
                    finally:
                        await self._close_cm(upstream_cm)
                        finish(
                            ok=state["error"] is None and translator.done,
                            usage=translator.usage,
                            started=started,
                            first_token_s=state["first_token_s"],
                            stream=True,
                            error=state["error"],
                            category=state["category"],
                        )

                headers = {
                    "cache-control": "no-cache",
                    "x-accel-buffering": "no",
                }
                return StreamingResponse(
                    event_stream(),
                    media_type="text/event-stream",
                    headers=headers,
                )

            translator = ResponsesTranslator(public_model_id)
            chunks: list[dict[str, Any]] = []
            first_token_s: float | None = None
            try:
                async with asyncio.timeout(total_timeout):
                    async for event in self._iter_events(upstream, deadline):
                        for chunk in self._feed_events(translator, event):
                            chunks.append(chunk)
                            delta = (
                                (chunk.get("choices") or [{}])[0].get("delta") or {}
                            )
                            if first_token_s is None and (
                                delta.get("content")
                                or delta.get("reasoning_content")
                                or delta.get("tool_calls")
                            ):
                                first_token_s = time.perf_counter() - started
                        if translator.done:
                            break
            except (TimeoutError, asyncio.TimeoutError) as exc:
                error = _fail(
                    "OpenAI upstream timed out.", 504, "upstream_timeout",
                    "server_error",
                )
                finish(
                    ok=False, usage=translator.usage, started=started,
                    first_token_s=first_token_s, stream=False,
                    error=str(error), category="timeout",
                )
                raise error from exc
            except OpenAIError as exc:
                finish(
                    ok=False, usage=translator.usage, started=started,
                    first_token_s=first_token_s, stream=False,
                    error=str(exc), category=_category(exc),
                )
                raise
            finally:
                await self._close_cm(upstream_cm)
                upstream_cm = None
            if translator.error:
                error = _fail(
                    f"OpenAI upstream error: {translator.error}",
                    502, "upstream_error", "upstream_error",
                )
                finish(
                    ok=False, usage=translator.usage, started=started,
                    first_token_s=first_token_s, stream=False,
                    error=str(error), category="upstream",
                )
                raise error
            if not translator.done:
                error = _fail(
                    "OpenAI upstream stream ended before completion.",
                    502, "upstream_protocol_error", "upstream_error",
                )
                finish(
                    ok=False, usage=translator.usage, started=started,
                    first_token_s=first_token_s, stream=False,
                    error=str(error), category="upstream",
                )
                raise error
            result = _aggregate_chat_chunks(chunks, translator, public_model_id)
            finish(
                ok=True, usage=translator.usage, started=started,
                first_token_s=first_token_s, stream=False,
                error=None, category=None,
            )
            return JSONResponse(result, status_code=200)
        except OpenAIError as exc:
            if not finalized:
                finish(
                    ok=False, usage=None, started=started, first_token_s=None,
                    stream=stream, error=str(exc), category=_category(exc),
                )
            raise
        except httpx.TimeoutException as exc:
            error = _fail(
                "OpenAI upstream timed out.", 504, "upstream_timeout",
                "server_error",
            )
            if not finalized:
                finish(
                    ok=False, usage=None, started=started, first_token_s=None,
                    stream=stream, error=str(error), category="timeout",
                )
            raise error from exc
        except Exception as exc:
            error = _fail(
                "OpenAI upstream request failed.", 502, "upstream_error",
                "upstream_error",
            )
            if not finalized:
                finish(
                    ok=False, usage=None, started=started, first_token_s=None,
                    stream=stream, error=str(error), category="upstream",
                )
            raise error from exc
        finally:
            await self._close_cm(upstream_cm)

    # -- explicit minimal test ------------------------------------------

    async def test_model(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Send one explicit minimal prompt; consumes a small amount of quota."""
        raw_model = payload.get("model")
        model_id = normalize_model_id(raw_model)
        public_id = public_model(model_id)
        self.settings.resolve(public_id)
        started = time.perf_counter()
        token = proxy_test.set(True)
        try:
            response = await self.forward(
                {
                    "model": public_id,
                    "messages": [{"role": "user", "content": TEST_PROMPT}],
                    "max_tokens": TEST_MAX_TOKENS,
                },
                timeout=20.0,
            )
        finally:
            proxy_test.reset(token)
        result: Any = {}
        raw = getattr(response, "body", None)
        if isinstance(raw, (bytes, bytearray)):
            try:
                result = json.loads(raw)
            except ValueError:
                result = {}
        usage = result.get("usage") if isinstance(result, dict) else None
        return {
            "ok": True,
            "model": public_id,
            "latency_ms": round((time.perf_counter() - started) * 1000, 1),
            "usage": usage if isinstance(usage, dict) else {},
            "consumed_quota": True,
            "quota_notice": (
                "该测试会向 OpenAI 发送一次真实请求，"
                "可能消耗你的 ChatGPT Plus/Pro 额度。"
            ),
        }

    # -- reporting -------------------------------------------------------

    def _leaf_state(self, model: str, leaf: _Leaf) -> dict[str, Any]:
        now = time.time()
        return {
            "inflight": leaf.inflight,
            "direct": dict(leaf.direct),
            "prompt_tokens_total": leaf.prompt,
            "completion_tokens_total": leaf.completion,
            "cached_tokens_total": leaf.cached,
            "requests_total": leaf.requests,
            "errors_total": leaf.errors,
            "routes_total": leaf.routes,
            "sticky_routes": leaf.sticky,
            "ttft_ms_total": round(leaf.ttft_ms_total, 3),
            "ttft_samples_total": leaf.ttft_samples,
            **request_metrics_totals(leaf.request_metrics),
            "ttft_ms_avg": (
                round(leaf.ttft_ms_total / leaf.ttft_samples, 3)
                if leaf.ttft_samples else None
            ),
            "last_error": leaf.last_error,
            "last_error_age_s": (
                round(now - leaf.last_error_ts, 1)
                if leaf.last_error_ts is not None else None
            ),
            "errors_by_category": dict(self._model_errors.get(model, {})),
            "usage_pending": int(self._pending_usage.get(model, 0)),
        }

    def snapshot(self) -> dict[str, Any]:
        """Metrics and settings for the dashboard; never contains tokens."""
        account = self.oauth.account_snapshot()
        configured = self.configured
        enabled_routes = self.settings.enabled_models() if configured else []
        models = [public_id for public_id, _ in enabled_routes]
        labels: dict[str, str] = {}
        for public_id, upstream in enabled_routes:
            meta = self.settings.catalog.get(upstream)
            name = meta["name"] if meta else upstream
            key = public_id[len("openai/"):]
            if key in self.settings.aliases:
                name = f"{name} (alias)"
            labels[public_id] = name
        models_state: dict[str, Any] = {}
        routes = sticky = 0
        for model in models:
            leaf = self._leaves.setdefault(model, _Leaf())
            account_state = self._leaf_state(model, leaf)
            models_state[model] = {
                "inflight": leaf.inflight,
                "routes_total": leaf.routes,
                "sticky_routes": leaf.sticky,
                "accounts": {_ACCOUNT_LABEL: account_state},
            }
            routes += leaf.routes
            sticky += leaf.sticky
        return {
            "configured": configured,
            "active": bool(configured and models),
            "enabled": self.settings.enabled,
            "accounts": 1 if configured else 0,
            "account": account,
            "models": models,
            "labels": labels,
            "routes_total": routes,
            "sticky_routes": sticky,
            "models_state": models_state,
            "usage": {
                "pending": sum(self._pending_usage.values()),
                "delayed_events_total": self._usage_delayed_total,
                "backfilled_events_total": self._usage_backfilled_total,
                "missing_usage_total": self._usage_missing_total,
                "errors_by_category": dict(self._errors_by_category),
                "test_requests_total": self._test_requests_total,
                "test_errors_total": self._test_errors_total,
            },
            "limits": dict(self.settings.limits),
            "sync": dict(self.settings.last_sync) if self.settings.last_sync else None,
        }

    def health(self) -> dict[str, Any]:
        newest: tuple[float, str] | None = None
        active_models = set(self.public_models())
        for model, leaf in self._leaves.items():
            if model not in active_models or leaf.last_error_ts is None:
                continue
            if newest is None or leaf.last_error_ts > newest[0]:
                newest = (leaf.last_error_ts, leaf.last_error or "?")
        account = self.oauth.account_snapshot()
        return {
            "configured": self.configured,
            "enabled": self.settings.enabled,
            "account_status": account["status"],
            "accounts": 1 if self.configured else 0,
            "models": self.public_models(),
            "last_error": newest[1] if newest else None,
            "last_error_age_s": (
                round(time.time() - newest[0], 1) if newest else None
            ),
            "last_sync": dict(self.settings.last_sync) if self.settings.last_sync else None,
            "usage": self.snapshot().get("usage"),
        }


def _category(error: OpenAIError) -> str:
    code = error.code or ""
    if code in {"openai_reauth_required", "openai_not_configured"}:
        return "auth"
    if code == "rate_limit_exceeded" or error.status_code == 429:
        return "rate_limit"
    if code in {"upstream_timeout", "queue_timeout"}:
        return "timeout"
    if code in {
        "unsupported_capability", "unsupported_parameter", "invalid_request",
    }:
        return "unsupported"
    if code in {"server_overloaded"}:
        return "overloaded"
    if code == "alias_target_unavailable":
        return "target_unavailable"
    return "upstream"
