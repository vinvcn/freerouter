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


class HealthBroker(FakeBroker):
    async def health(self) -> dict:
        return {"ok": True}


def make_limited_backend(limit: int):
    upstream = FakeUpstream([None] * 8)
    return PlaygroundBackend(
        Config(max_concurrency=limit),
        broker=HealthBroker(),
        upstream=upstream,
    )


async def wait_for_queued(backend: PlaygroundBackend, count: int) -> None:
    for _ in range(200):
        if backend.queue_snapshot()["queued"] == count:
            return
        await asyncio.sleep(0.01)
    raise AssertionError(f"queued={backend.queue_snapshot()['queued']}, want {count}")


@pytest.mark.asyncio
async def test_queue_snapshot_tracks_waiting_and_released_slot() -> None:
    backend = make_limited_backend(1)
    first = await backend.open_stream(request())
    snapshot = backend.queue_snapshot()
    assert snapshot["in_use"] == 1 and snapshot["queued"] == 0
    assert snapshot["free"] == 0 and snapshot["max_concurrency"] == 1

    second_task = asyncio.create_task(backend.open_stream(request()))
    await wait_for_queued(backend, 1)
    snapshot = backend.queue_snapshot()
    assert snapshot["in_use"] == 1 and snapshot["queue_waits_total"] == 1
    assert snapshot["queue_wait_samples_total"] == 0
    assert snapshot["queue_wait_ms_avg"] == 0.0  # no completed wait sample yet

    await first.close()
    second = await asyncio.wait_for(second_task, timeout=1)
    snapshot = backend.queue_snapshot()
    assert snapshot["in_use"] == 1 and snapshot["queued"] == 0
    assert snapshot["queue_wait_ms_avg"] >= 0

    await second.close()
    snapshot = backend.queue_snapshot()
    assert snapshot["in_use"] == 0 and snapshot["free"] == 1
    assert snapshot["releases_total"] == 2
    assert snapshot["slot_hold_samples_total"] == 2
    assert snapshot["slot_hold_ms_avg"] >= 0.0


@pytest.mark.asyncio
async def test_five_concurrent_streams_queue_sixth_until_release() -> None:
    backend = make_limited_backend(5)
    handles = [await backend.open_stream(request()) for _ in range(5)]
    snapshot = backend.queue_snapshot()
    assert snapshot["max_concurrency"] == 5
    assert snapshot["in_use"] == 5
    assert snapshot["free"] == 0
    assert snapshot["queued"] == 0

    sixth_task = asyncio.create_task(backend.open_stream(request()))
    await wait_for_queued(backend, 1)
    assert not sixth_task.done()
    snapshot = backend.queue_snapshot()
    assert snapshot["in_use"] == 5
    assert snapshot["free"] == 0
    assert snapshot["queued"] == 1

    await handles[0].close()
    handles.append(await asyncio.wait_for(sixth_task, timeout=1))
    for handle in handles[1:]:
        await handle.close()
    snapshot = backend.queue_snapshot()
    assert snapshot["in_use"] == 0
    assert snapshot["free"] == 5


@pytest.mark.asyncio
async def test_cancelled_waiter_leaves_no_queue_or_slot_behind() -> None:
    backend = make_limited_backend(1)
    first = await backend.open_stream(request())
    waiter = asyncio.create_task(backend.open_stream(request()))
    await wait_for_queued(backend, 1)
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter
    snapshot = backend.queue_snapshot()
    assert snapshot["queued"] == 0 and snapshot["in_use"] == 1
    assert snapshot["queue_wait_samples_total"] == 1
    assert snapshot["queue_waits_total"] == 1
    await first.close()
    snapshot = backend.queue_snapshot()
    assert snapshot["in_use"] == 0 and snapshot["free"] == 1


@pytest.mark.asyncio
async def test_new_waiter_during_release_handoff_is_counted() -> None:
    backend = make_limited_backend(1)
    first = await backend.open_stream(request())
    second = asyncio.create_task(backend.open_stream(request()))
    await wait_for_queued(backend, 1)
    await first.close()
    third = asyncio.create_task(backend.open_stream(request()))
    for _ in range(100):
        if backend.queue_snapshot()["queue_waits_total"] == 2:
            break
        await asyncio.sleep(0)
    else:
        raise AssertionError("third request was not recorded as queued")
    snapshot = backend.queue_snapshot()
    assert snapshot["queued"] == 1  # second resumed; third is still waiting
    assert snapshot["queue_waits_total"] == 2
    second_handle = await asyncio.wait_for(second, 1)
    await second_handle.close()
    third_handle = await asyncio.wait_for(third, 1)
    await third_handle.close()
    assert backend.queue_snapshot()["in_use"] == 0


@pytest.mark.asyncio
async def test_health_reports_queue_snapshot() -> None:
    backend = make_limited_backend(2)
    health = await backend.health()
    assert health["queue"] == {
        "max_concurrency": 2,
        "in_use": 0,
        "free": 2,
        "queued": 0,
        "queue_waits_total": 0,
        "queue_wait_samples_total": 0,
        "queue_wait_ms_avg": 0.0,
        "releases_total": 0,
        "slot_hold_samples_total": 0,
        "slot_hold_ms_avg": 0.0,
    }


@pytest.mark.asyncio
async def test_cancellation_before_semaphore_acquire_records_finished_wait() -> None:
    backend = make_limited_backend(1)
    await backend.open_stream(request())
    async def cancelled_acquire():
        raise asyncio.CancelledError
    backend._semaphore.acquire = cancelled_acquire
    with pytest.raises(asyncio.CancelledError):
        await backend._acquire_slot()
    snapshot = backend.queue_snapshot()
    assert snapshot["queued"] == 0
    assert snapshot["in_use"] == 1  # first stream still owns its slot
    assert snapshot["queue_wait_samples_total"] == 1


@pytest.mark.asyncio
async def test_failed_open_releases_the_slot(monkeypatch) -> None:
    backend, _ = make_backend([UpstreamHTTPError(400, "bad request")])
    monkeypatch.setattr(asyncio, "sleep", AsyncMock())
    with pytest.raises(UpstreamHTTPError):
        await backend.open_stream(request())
    assert backend.queue_snapshot()["in_use"] == 0


class BlockingBroker:
    """Captcha mint that parks until cancelled."""

    def __init__(self) -> None:
        self.calls = 0
        self.started = asyncio.Event()
        self.cancelled = False

    async def acquire(self):
        self.calls += 1
        self.started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            self.cancelled = True
            raise


class BlockingHeaderContext:
    def __init__(self) -> None:
        self.started = asyncio.Event()
        self.cancelled = False

    async def __aenter__(self):
        self.started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            self.cancelled = True
            raise

    async def __aexit__(self, *args):
        return None


class BlockingHeaderUpstream:
    """Upstream whose response headers never arrive."""

    def __init__(self) -> None:
        self.context = BlockingHeaderContext()
        self.tokens: list[str] = []

    def open_stream(self, payload, *, token):
        self.tokens.append(token)
        return self.context


@pytest.mark.asyncio
async def test_cancelled_captcha_mint_releases_slot_without_upstream_post() -> None:
    broker = BlockingBroker()
    upstream = FakeUpstream([None])
    backend = PlaygroundBackend(Config(), broker=broker, upstream=upstream)
    task = asyncio.create_task(backend.open_stream(request()))
    await asyncio.wait_for(broker.started.wait(), timeout=2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    snapshot = backend.queue_snapshot()
    assert snapshot["in_use"] == 0
    assert snapshot["queued"] == 0
    assert snapshot["releases_total"] == 1
    assert broker.calls == 1
    assert broker.cancelled is True
    assert upstream.tokens == []


@pytest.mark.asyncio
async def test_cancelled_header_wait_releases_slot_and_closes_context() -> None:
    upstream = BlockingHeaderUpstream()
    backend = PlaygroundBackend(Config(), broker=FakeBroker(), upstream=upstream)
    task = asyncio.create_task(backend.open_stream(request()))
    await asyncio.wait_for(upstream.context.started.wait(), timeout=2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    snapshot = backend.queue_snapshot()
    assert snapshot["in_use"] == 0
    assert snapshot["queued"] == 0
    assert snapshot["releases_total"] == 1
    assert upstream.context.cancelled is True
    assert len(upstream.tokens) == 1


@pytest.mark.asyncio
async def test_cancelled_capacity_backoff_stops_further_attempts(monkeypatch) -> None:
    backend, upstream = make_backend(
        [UpstreamHTTPError(500, POOL_ERROR), None],
    )
    sleep_started = asyncio.Event()

    async def blocking_sleep(delay: float) -> None:
        sleep_started.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(asyncio, "sleep", blocking_sleep)
    task = asyncio.create_task(backend.open_stream(request()))
    await asyncio.wait_for(sleep_started.wait(), timeout=2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    snapshot = backend.queue_snapshot()
    assert snapshot["in_use"] == 0
    assert snapshot["queued"] == 0
    assert snapshot["releases_total"] == 1
    # The cancelled backoff must not mint another token or retry upstream.
    assert len(upstream.tokens) == 1
