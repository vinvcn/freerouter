from __future__ import annotations

import asyncio
import random
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from nim_openai.backend import PlaygroundBackend
from nim_openai.config import Config
from nim_openai.errors import UpstreamHTTPError, UpstreamProtocolError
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


class FakeResponse:
    def __init__(self, lines=None) -> None:
        self.lines = lines if lines is not None else [
            'data: {"id":"1","created":1,"model":"moonshotai/kimi-k3.1-pro",'
            '"choices":[{"index":0,"delta":{"content":"ok"},'
            '"finish_reason":"stop"}]}',
            "",
            'data: {"choices":[],"usage":{"prompt_tokens":3,'
            '"completion_tokens":2,"total_tokens":5}}',
            "",
            "data: [DONE]",
            "",
        ]

    async def aiter_lines(self):
        for line in self.lines:
            if isinstance(line, Exception):
                raise line
            yield line


class SuccessfulContext:
    def __init__(self, response=None) -> None:
        self.response = response or FakeResponse()

    async def __aenter__(self):
        return self.response

    async def __aexit__(self, *args):
        return None


class FakeUpstream:
    def __init__(self, outcomes: list[Exception | FakeResponse | None]) -> None:
        self.outcomes = list(outcomes)
        self.tokens: list[str] = []

    def open_stream(self, payload, *, token):
        self.tokens.append(token)
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, Exception):
            return FailingContext(outcome)
        return SuccessfulContext(outcome)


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
    snapshot = backend.attempts.snapshot()
    assert snapshot["raw_attempts_total"] == 2
    assert snapshot["raw_attempts_by_status"] == {"400": 1, "200": 1}
    assert snapshot["retry_backoff_total"] == 0


@pytest.mark.asyncio
async def test_ledger_records_three_capacity_attempts_and_terminal_failure(
    monkeypatch,
) -> None:
    backend, upstream = make_backend(
        [UpstreamHTTPError(503, "capacity")] * 3,
    )
    monkeypatch.setattr(asyncio, "sleep", AsyncMock())
    with pytest.raises(UpstreamHTTPError):
        await backend.open_stream(request())
    snapshot = backend.attempts.snapshot()
    assert len(upstream.tokens) == 3
    assert snapshot["raw_attempts_total"] == 3
    assert snapshot["raw_attempts_by_status"] == {"503": 3}
    assert snapshot["raw_attempts_by_result"] == {"http_error": 3}
    assert snapshot["mint_acquire_total"] == 3
    assert snapshot["mint_succeeded_total"] == 3
    assert snapshot["retry_backoff_total"] == 2
    assert snapshot["wrapper_requests_failed_total"] == 1
    assert snapshot["window"]["attempts_per_finished_request"] == 3.0
    assert snapshot["window"]["attempts_per_completed_request"] is None
    assert backend.queue_snapshot()["in_use"] == 0


@pytest.mark.asyncio
async def test_ledger_records_capacity_retry_success_cost(monkeypatch) -> None:
    backend, _ = make_backend(
        [UpstreamHTTPError(503, "capacity")] * 2 + [None],
    )
    monkeypatch.setattr(asyncio, "sleep", AsyncMock())
    handle = await backend.open_stream(request())
    snapshot = backend.attempts.snapshot()
    assert snapshot["raw_attempts_total"] == 3
    assert snapshot["raw_attempts_by_status"] == {"503": 2, "200": 1}
    assert snapshot["raw_attempts_by_source"] == {"business": 3}
    assert snapshot["retry_backoff_total"] == 2
    assert snapshot["window"]["raw_accept_rate"] == 0.3333
    await handle.close()
    snapshot = backend.attempts.snapshot()
    # close() without consuming the body is cancellation, not a goodput success.
    assert snapshot["wrapper_requests_cancelled_total"] == 1
    assert snapshot["wrapper_requests_completed_total"] == 0


@pytest.mark.asyncio
async def test_ledger_records_transport_without_retry(monkeypatch) -> None:
    backend, upstream = make_backend(
        [UpstreamProtocolError("synthetic transport failure")],
    )
    monkeypatch.setattr(asyncio, "sleep", AsyncMock())
    with pytest.raises(UpstreamProtocolError):
        await backend.open_stream(request())
    snapshot = backend.attempts.snapshot()
    assert len(upstream.tokens) == 1
    assert snapshot["raw_attempts_total"] == 1
    assert snapshot["raw_attempts_by_status"] == {"transport": 1}
    assert snapshot["raw_attempts_by_result"] == {"transport": 1}
    assert snapshot["retry_backoff_total"] == 0
    assert snapshot["wrapper_requests_failed_total"] == 1
    event = backend.attempts._events[0]
    assert event["error_type"] == "UpstreamProtocolError"
    assert event["failure_category"] == "transport"
    assert "synthetic transport failure" not in str(snapshot)


@pytest.mark.asyncio
async def test_ledger_separates_business_and_monitor_probe() -> None:
    backend, _ = make_backend([None, None])
    business = await backend.open_stream(request())
    probe = await backend.open_stream(request(), timings={})
    assert set(probe.timings) == {
        "wake_ms", "queue_ms", "captcha_ms", "upstream_headers_ms",
    }
    await business.close()
    await probe.close()
    snapshot = backend.attempts.snapshot()
    assert snapshot["raw_attempts_by_source"] == {
        "business": 1, "monitor_probe": 1,
    }
    assert snapshot["window"]["by_source"] == {
        "business": 1, "monitor_probe": 1,
    }


@pytest.mark.asyncio
async def test_mint_failure_is_not_an_upstream_attempt() -> None:
    class FailingBroker(FakeBroker):
        async def acquire(self):
            raise RuntimeError("synthetic mint failure")

    upstream = FakeUpstream([])
    backend = PlaygroundBackend(
        Config(), broker=FailingBroker(), upstream=upstream,
    )
    with pytest.raises(RuntimeError, match="synthetic mint failure"):
        await backend.open_stream(request())
    snapshot = backend.attempts.snapshot()
    assert snapshot["raw_attempts_total"] == 0
    assert snapshot["mint_acquire_total"] == 1
    assert snapshot["mint_failed_total"] == 1
    assert snapshot["mint_succeeded_total"] == 0
    assert snapshot["wrapper_requests_failed_total"] == 1


@pytest.mark.asyncio
async def test_cancelled_upstream_wait_is_not_transport_error() -> None:
    class WaitingContext:
        async def __aenter__(self):
            await asyncio.Event().wait()
            raise AssertionError("unreachable")

    class WaitingUpstream(FakeUpstream):
        def open_stream(self, payload, *, token):
            self.tokens.append(token)
            return WaitingContext()

    upstream = WaitingUpstream([])
    backend = PlaygroundBackend(
        Config(), broker=FakeBroker(), upstream=upstream,
    )
    task = asyncio.create_task(backend.open_stream(request()))
    for _ in range(100):
        if upstream.tokens:
            break
        await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    snapshot = backend.attempts.snapshot()
    assert snapshot["raw_attempts_by_status"] == {"cancelled": 1}
    assert snapshot["raw_attempts_by_result"] == {"cancelled": 1}
    assert snapshot["wrapper_requests_cancelled_total"] == 1
    assert backend.queue_snapshot()["in_use"] == 0


@pytest.mark.asyncio
async def test_slow_200_completion_is_separate_from_accepted_headers() -> None:
    class SlowResponse(FakeResponse):
        async def aiter_lines(self):
            await asyncio.sleep(0.01)
            async for line in super().aiter_lines():
                yield line

    backend, _ = make_backend([SlowResponse()])
    result = await backend.complete(request())
    assert result["choices"][0]["message"]["content"] == "ok"
    snapshot = backend.attempts.snapshot()
    assert snapshot["raw_attempts_by_result"] == {"accepted": 1}
    assert snapshot["wrapper_requests_completed_total"] == 1
    assert snapshot["wrapper_requests_failed_total"] == 0
    assert snapshot["window"]["attempts_per_completed_request"] == 1.0


@pytest.mark.asyncio
async def test_accepted_200_then_stream_failure_is_not_goodput() -> None:
    response = FakeResponse([
        'data: {"choices":[{"index":0,"delta":{"content":"partial"}}]}',
        "",
        UpstreamProtocolError("synthetic mid-stream failure"),
    ])
    backend, _ = make_backend([response])
    handle = await backend.open_stream(request())
    chunks = []
    with pytest.raises(UpstreamProtocolError):
        async for chunk in handle.chunks():
            chunks.append(chunk)
    assert chunks
    snapshot = backend.attempts.snapshot()
    assert snapshot["raw_attempts_by_result"] == {"accepted": 1}
    assert snapshot["wrapper_requests_completed_total"] == 0
    assert snapshot["wrapper_requests_failed_total"] == 1
    assert snapshot["window"]["attempts_per_completed_request"] is None


@pytest.mark.asyncio
async def test_missing_done_eof_is_not_completed_goodput() -> None:
    response = FakeResponse([
        'data: {"choices":[{"index":0,"delta":{"content":"truncated"},'
        '"finish_reason":"stop"}]}',
        "",
    ])
    backend, _ = make_backend([response])
    result = await backend.complete(request())
    # Existing response behavior remains tolerant of the legacy EOF form.
    assert result["choices"][0]["message"]["content"] == "truncated"
    snapshot = backend.attempts.snapshot()
    assert snapshot["raw_attempts_by_result"] == {"accepted": 1}
    assert snapshot["wrapper_requests_completed_total"] == 0
    assert snapshot["wrapper_requests_failed_total"] == 1


@pytest.mark.asyncio
async def test_never_iterated_handle_close_records_cancel_once() -> None:
    backend, _ = make_backend([None])
    handle = await backend.open_stream(request())
    iterator = handle.chunks()
    # Do not start the iterator: close() owns cancellation in this case.
    await handle.close()
    await handle.close()
    await iterator.aclose()
    snapshot = backend.attempts.snapshot()
    assert snapshot["wrapper_requests_cancelled_total"] == 1
    assert snapshot["wrapper_requests_completed_total"] == 0
    assert snapshot["wrapper_requests_failed_total"] == 0
    assert snapshot["active_wrapper_requests"] == 0


@pytest.mark.asyncio
async def test_concurrent_close_does_not_overwrite_done_completion() -> None:
    class PausingResponse(FakeResponse):
        def __init__(self) -> None:
            super().__init__([])
            self.release = asyncio.Event()

        async def aiter_lines(self):
            yield "data: [DONE]"
            yield ""
            await self.release.wait()

    response = PausingResponse()
    backend, _ = make_backend([response])
    handle = await backend.open_stream(request())
    chunks = []

    async def consume():
        async for chunk in handle.chunks():
            chunks.append(chunk)

    consumer = asyncio.create_task(consume())
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    await handle.close()
    response.release.set()
    await consumer
    snapshot = backend.attempts.snapshot()
    assert snapshot["wrapper_requests_completed_total"] == 1
    assert snapshot["wrapper_requests_cancelled_total"] == 0


@pytest.mark.asyncio
async def test_close_after_paused_consumption_records_cancel_without_resume() -> None:
    class PausingResponse(FakeResponse):
        def __init__(self) -> None:
            super().__init__([])
            self.started = asyncio.Event()
            self.release = asyncio.Event()

        async def aiter_lines(self):
            self.started.set()
            await self.release.wait()
            yield "data: [DONE]"
            yield ""

    response = PausingResponse()
    backend, _ = make_backend([response])
    handle = await backend.open_stream(request())
    iterator = handle.chunks()
    pending = asyncio.create_task(anext(iterator))
    await response.started.wait()
    await handle.close()
    pending.cancel()
    with pytest.raises(asyncio.CancelledError):
        await pending
    await iterator.aclose()
    snapshot = backend.attempts.snapshot()
    assert snapshot["wrapper_requests_cancelled_total"] == 1
    assert snapshot["wrapper_requests_completed_total"] == 0
    assert snapshot["active_wrapper_requests"] == 0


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
