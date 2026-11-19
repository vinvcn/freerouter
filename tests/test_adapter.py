from __future__ import annotations

import json

import pytest

from nim_openai.adapter import (
    ChatRequest,
    aggregate_chunks,
    build_upstream_payload,
    make_usage_chunk,
    normalize_chunk,
)
from nim_openai.config import Config
from nim_openai.errors import InvalidRequest, UnsupportedFeature


CFG = Config()


def request(**overrides):
    base = {
        "model": "playground/moonshotai/kimi-k3.1-pro",
        "messages": [{"role": "user", "content": "hi"}],
    }
    base.update(overrides)
    return ChatRequest.model_validate(base)


def test_default_payload() -> None:
    payload = build_upstream_payload(request(), CFG)
    assert payload["model"] == CFG.model
    assert payload["stream"] is True
    assert payload["reasoning_effort"] == "low"
    assert payload["seed"] == 0
    assert payload["max_tokens"] == 16384
    assert payload["stream_options"] == {
        "include_usage": True,
        "continuous_usage_stats": True,
    }
    assert "tools" not in payload
    assert "tool_choice" not in payload


def test_payload_with_tools() -> None:
    tools = [
        {
            "type": "function",
            "function": {
                "name": "get_weather",
                "description": "Get weather",
                "parameters": {
                    "type": "object",
                    "properties": {"city": {"type": "string"}},
                    "required": ["city"],
                },
            },
        }
    ]
    payload = build_upstream_payload(
        request(tools=tools, tool_choice="required"), CFG
    )
    assert payload["tools"] == tools
    assert payload["tool_choice"] == "required"


def test_tool_choice_without_tools_is_rejected() -> None:
    with pytest.raises(InvalidRequest):
        build_upstream_payload(request(tool_choice="required"), CFG)


def test_max_completion_tokens_alias() -> None:
    payload = build_upstream_payload(request(max_completion_tokens=256), CFG)
    assert payload["max_tokens"] == 256


def test_conflicting_token_limits_are_rejected() -> None:
    with pytest.raises(InvalidRequest):
        build_upstream_payload(
            request(max_tokens=100, max_completion_tokens=200), CFG
        )


def test_developer_role_becomes_system() -> None:
    payload = build_upstream_payload(
        request(messages=[{"role": "developer", "content": "be terse"}]),
        CFG,
    )
    assert payload["messages"][0]["role"] == "system"


def test_tool_message_requires_tool_call_id() -> None:
    with pytest.raises(InvalidRequest):
        build_upstream_payload(
            request(messages=[{"role": "tool", "content": "result"}]), CFG
        )


def test_response_format_is_rejected() -> None:
    with pytest.raises(UnsupportedFeature):
        build_upstream_payload(
            request(response_format={"type": "json_object"}), CFG
        )


def test_n_greater_than_one_is_rejected() -> None:
    with pytest.raises(UnsupportedFeature):
        build_upstream_payload(request(n=2), CFG)


def test_normalize_chunk_strips_reasoning() -> None:
    chunk = {
        "id": "c1",
        "object": "chat.completion.chunk",
        "choices": [
            {
                "index": 0,
                "delta": {"reasoning_content": "think", "content": "hi"},
                "finish_reason": None,
            }
        ],
        "usage": {"prompt_tokens": 1},
    }
    out = normalize_chunk(chunk, expose_reasoning=False)
    assert "reasoning_content" not in out["choices"][0]["delta"]
    assert "usage" not in out
    assert out["choices"][0]["delta"]["content"] == "hi"


def test_usage_chunk_shape() -> None:
    chunk = make_usage_chunk(
        {"id": "c1", "created": 123, "model": "m"},
        {"prompt_tokens": 1, "completion_tokens": 2, "total_tokens": 3},
    )
    assert chunk["object"] == "chat.completion.chunk"
    assert chunk["choices"] == []
    assert chunk["usage"]["total_tokens"] == 3


def test_aggregate_content_and_usage() -> None:
    chunks = [
        {
            "id": "c1",
            "created": 1,
            "model": "m",
            "choices": [
                {
                    "index": 0,
                    "delta": {"role": "assistant", "content": "Hel"},
                    "finish_reason": None,
                }
            ],
        },
        {
            "id": "c1",
            "created": 1,
            "model": "m",
            "choices": [
                {
                    "index": 0,
                    "delta": {"content": "lo"},
                    "finish_reason": "stop",
                }
            ],
        },
    ]
    result = aggregate_chunks(
        chunks,
        usage={"prompt_tokens": 1, "completion_tokens": 2, "total_tokens": 3},
        req=request(),
        expose_reasoning=True,
    )
    choice = result["choices"][0]
    assert choice["message"] == {"role": "assistant", "content": "Hello"}
    assert choice["finish_reason"] == "stop"
    assert result["usage"]["total_tokens"] == 3


def test_aggregate_tool_calls() -> None:
    chunks = [
        {
            "id": "c1",
            "created": 1,
            "model": "m",
            "choices": [
                {
                    "index": 0,
                    "delta": {
                        "role": "assistant",
                        "tool_calls": [
                            {
                                "index": 0,
                                "id": "call_1",
                                "type": "function",
                                "function": {
                                    "name": "get_weather",
                                    "arguments": '{"city":',
                                },
                            }
                        ],
                    },
                    "finish_reason": None,
                }
            ],
        },
        {
            "id": "c1",
            "created": 1,
            "model": "m",
            "choices": [
                {
                    "index": 0,
                    "delta": {
                        "tool_calls": [
                            {
                                "index": 0,
                                "function": {"arguments": '"Paris"}'},
                            }
                        ]
                    },
                    "finish_reason": "tool_calls",
                }
            ],
        },
    ]
    result = aggregate_chunks(
        chunks,
        usage=None,
        req=request(),
        expose_reasoning=True,
    )
    message = result["choices"][0]["message"]
    assert message["content"] is None
    assert message["tool_calls"][0]["id"] == "call_1"
    assert json.loads(
        message["tool_calls"][0]["function"]["arguments"]
    ) == {"city": "Paris"}
    assert result["choices"][0]["finish_reason"] == "tool_calls"
