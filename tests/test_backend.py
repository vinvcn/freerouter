from __future__ import annotations

import asyncio
import random
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from nim_openai.backend import PlaygroundBackend
from nim_openai.config import Config
from nim_openai.errors import UpstreamHTTPError
from tests.test_adapter import request


POOL_ERROR = (
    '{"detail":"Pool#acquire(Duration) has been pending for more than '
    'the configured timeout of 45000ms"}'
)


class FakeBroker:
    def __init__(self) -> None:
        self.tokens: list[str] = []

    async def acquire(self):
        value = f"token-{len(self.tokens)}"
        self.tokens.append(value)
        return SimpleNamespace(value=value)


class FailingContext:
    def __init__(self, error: Exception) -> None:
        self.error = error

    async def __aenter__(self):
        raise self.error


class SuccessfulContext:
    async def __aenter__(self):
        return object()

    async def __aexit__(self, *args):
        return None


class FakeUpstream:
    def __init__(self, outcomes: list[Exception | None]) -> None:
        self.outcomes = list(outcomes)
        self.tokens: list[str] = []

    def open_stream(self, payload, *, token):
        self.tokens.append(token)
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, Exception):
            return FailingContext(outcome)
        return SuccessfulContext()


def make_backend(outcomes: list[Exception | None]):
    upstream = FakeUpstream(outcomes)
    return PlaygroundBackend(Config(), broker=FakeBroker(), upstream=upstream), upstream


@pytest.mark.asyncio
async def test_capacity_error_retries_with_fresh_tokens(monkeypatch) -> None:
    backend, upstream = make_backend(
        [UpstreamHTTPError(500, POOL_ERROR), UpstreamHTTPError(500, POOL_ERROR), None]
    )
    sleeps: list[float] = []

    async def record_sleep(delay: float) -> None:
        sleeps.append(delay)

    monkeypatch.setattr(asyncio, "sleep", record_sleep)
    monkeypatch.setattr(random, "uniform", lambda low, high: high)
    handle = await backend.open_stream(request())
    await handle.close()
    assert set(handle.timings) == {
        "wake_ms", "queue_ms", "captcha_ms", "upstream_headers_ms",
    }
    assert all(value >= 0 for value in handle.timings.values())
    assert len(upstream.tokens) == 3
    assert len(set(upstream.tokens)) == 3
    assert sleeps == [2.0, 6.0]


@pytest.mark.asyncio
async def test_capacity_error_is_bounded_to_three_attempts(monkeypatch) -> None:
    backend, upstream = make_backend([UpstreamHTTPError(500, POOL_ERROR)] * 3)
    monkeypatch.setattr(asyncio, "sleep", AsyncMock())
    with pytest.raises(UpstreamHTTPError) as raised:
        await backend.open_stream(request())
    assert raised.value.is_capacity_error()
    assert len(upstream.tokens) == 3
    assert len(set(upstream.tokens)) == 3


def test_exhausted_capacity_error_is_explicit_and_retryable() -> None:
    error = UpstreamHTTPError(500, POOL_ERROR)
    assert error.status_code_for_response == 503
    assert error.to_dict()["error"]["type"] == "server_error"
    assert error.to_dict()["error"]["code"] == "upstream_capacity"


@pytest.mark.asyncio
async def test_invalid_token_after_capacity_retry_is_not_retried(monkeypatch) -> None:
    backend, upstream = make_backend(
        [
            UpstreamHTTPError(500, POOL_ERROR),
            UpstreamHTTPError(400, '{"detail":"Token is invalid"}'),
        ]
    )
    monkeypatch.setattr(asyncio, "sleep", AsyncMock())
    with pytest.raises(UpstreamHTTPError):
        await backend.open_stream(request())
    assert len(upstream.tokens) == 2


@pytest.mark.asyncio
async def test_token_error_is_still_only_retried_once(monkeypatch) -> None:
    invalid = UpstreamHTTPError(400, 'data:{"detail":"Token is invalid"}')
    backend, upstream = make_backend([invalid, invalid])
    monkeypatch.setattr(asyncio, "sleep", AsyncMock())
    with pytest.raises(UpstreamHTTPError):
        await backend.open_stream(request())
    assert len(upstream.tokens) == 2


@pytest.mark.asyncio
async def test_client_error_is_not_retried(monkeypatch) -> None:
    backend, upstream = make_backend([UpstreamHTTPError(400, "bad request")])
    monkeypatch.setattr(asyncio, "sleep", AsyncMock())
    with pytest.raises(UpstreamHTTPError):
        await backend.open_stream(request())
    assert len(upstream.tokens) == 1


@pytest.mark.asyncio
async def test_token_error_still_retries_once(monkeypatch) -> None:
    backend, upstream = make_backend(
        [UpstreamHTTPError(400, "data:{\"detail\":\"Token is invalid\"}"), None]
    )
    monkeypatch.setattr(asyncio, "sleep", AsyncMock())
    handle = await backend.open_stream(request())
    await handle.close()
    assert len(upstream.tokens) == 2
    assert len(set(upstream.tokens)) == 2
