"""Arbitrate independent Playground streams without altering their bytes."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from dataclasses import dataclass, field
from typing import Any, Protocol

import httpx
from starlette.responses import JSONResponse, StreamingResponse

from .drain import tracked_task
from .completion import SseCompletionAggregator
from .errors import OpenAIError, upstream_timeout_error
from .probe import wrapper_origin_headers
from .sse import SseTokenDetector, complete_sse_events, observe_sse_event, sse_done

log = logging.getLogger(__name__)


class _BytesStream:
    def __init__(self, chunks: list[bytes], remaining: Any = None) -> None:
        self.chunks = chunks
        self.remaining = remaining

    async def aiter_bytes(self):
        for chunk in self.chunks:
            yield chunk
        if self.remaining is not None:
            async for chunk in self.remaining:
                yield chunk


class RaceRouter(Protocol):
    cfg: Any
    instances: dict[str, dict[str, str]]
    _route_lock: asyncio.Lock

    def _get_client(self) -> httpx.AsyncClient: ...
    def _release(self, name: str) -> None: ...
    def _drop_affinity(self, model: str, name: str) -> None: ...
    def _note_route_result(self, name: str, ok: bool, **kwargs: Any) -> None: ...
    def _observe_sse(self, chunk: bytes) -> str | None: ...
    def _record_usage(self, payload: Any) -> None: ...
    def _race_record_attempt(self, model: str, name: str) -> None: ...
    def _race_rollback_attempt(self, lane: "Lane") -> None: ...
    def _race_select_replacement(
        self, body: dict[str, Any], exclude: set[str]
    ) -> tuple[str, dict[str, str]] | None: ...
    def _race_commit(self, model: str, lanes: list["Lane"], winner: "Lane") -> None: ...
    def _race_rollback(self, lanes: list["Lane"]) -> None: ...
    def _race_headers_error(
        self, model: str, name: str, response: JSONResponse, category: str | None
    ) -> None: ...
    def _race_empty_fallback(self, model: str, lane: "Lane") -> None: ...
    def _race_failures(self, model: str, lanes: list["Lane"]) -> None: ...
    def _race_winner(self, model: str, lane: "Lane", elapsed_ms: float) -> None: ...
    def _race_client_cancelled(self, model: str) -> None: ...
    def _race_lane_closed(self, model: str) -> None: ...
    def _race_record_cleanup_failure(self, model: str) -> None: ...
    def _race_internal_error(self, model: str) -> None: ...


def _is_internal_fault(exc: BaseException) -> bool:
    """True for race faults that are not expected transport/cancel outcomes.

    Upstream HTTP and timeout errors surface as ``httpx.HTTPError`` or
    ``OpenAIError``; client disconnects are ``CancelledError``. Anything else
    escaping a lane is a race-internal bug worth counting in the race metrics.
    """
    return not isinstance(
        exc,
        (
            asyncio.CancelledError, httpx.HTTPError, OpenAIError, OSError,
            TimeoutError,
            # Expected upstream data faults: malformed JSON/UTF-8 is an
            # upstream failure, not a race bug, so it must not count as internal.
            json.JSONDecodeError, UnicodeDecodeError,
        ),
    )


@dataclass
class Lane:
    name: str
    inst: dict[str, str]
    model: str
    router: RaceRouter
    body: dict[str, Any]
    index: int
    attempts: int = 0
    prefix: list[bytes] = field(default_factory=list)
    detector: SseTokenDetector = field(default_factory=SseTokenDetector)
    task: asyncio.Task[None] | None = None
    cm: Any = None
    upstream: Any = None
    byte_stream: Any = None
    response: Any = None
    reserved: bool = True
    closed: bool = False
    exhausted: bool = False
    token: bool = False
    token_at: float | None = None
    failed: bool = False
    failover_used: bool = False
    error: BaseException | JSONResponse | None = None
    capacity_response: JSONResponse | None = None
    empty_at: float | None = None
    active_error: bool = False
    stream_started: bool = False
    cancelled_recorded: bool = False
    aggregate_result: JSONResponse | None = None
    sticky: bool = False
    overflow: bool = False
    route_counted: bool = True
    cancel_requested: bool = False
    active: bool = False
    request_id: str = ""
    cancel_logged: bool = False

    def release(self) -> None:
        if self.reserved:
            self.reserved = False
            self.router._release(self.name)

    async def close_http(self) -> None:
        if self.closed:
            return
        self.closed = True
        cm, self.cm, self.upstream = self.cm, None, None
        self.byte_stream = None
        if self.active:
            self.active = False
            self.router._race_lane_closed(self.model)
        try:
            if cm is not None:
                await cm.__aexit__(None, None, None)
        except Exception:
            record_cleanup = getattr(self.router, "_race_record_cleanup_failure", None)
            if record_cleanup is not None:
                record_cleanup(self.model)
            raise
        finally:
            self.release()

    async def cancel(self, *, reason: str = "loser") -> None:
        """Cancellation is expected for losers and must not affect health."""
        if self.task is None and not self.reserved and self.closed:
            return
        status = ""
        if self.failed and self.error is not None:
            status = f"{type(self.error).__name__}"
            if isinstance(self.error, JSONResponse):
                status = f"HTTP {self.error.status_code}"
        self.response = None
        self.error = None
        self.cancel_requested = True
        task = self.task
        if task is not None and not task.done():
            task.cancel()
        if task is not None:
            await asyncio.gather(task, return_exceptions=True)
        await self.close_http()
        self.release()
        self.task = None
        if not self.cancel_logged:
            self.cancel_logged = True
            log.info(
                "playground race loser cancelled request_id=%s model=%s "
                "node=%s reason=%s status=%s",
                self.request_id or "-", self.model, self.name, reason,
                status or "-",
            )

    async def close_after_success(self) -> None:
        try:
            await self.close_http()
        except Exception:
            log.exception("Playground race winner close failed model=%s node=%s", self.model, self.name)


class PlaygroundRace:
    """One request owns all lane tasks until its response body has finished."""

    def __init__(
        self,
        router: RaceRouter,
        body: dict[str, Any],
        lanes: list[Lane],
        *,
        started: float,
        request_id: str | None = None,
    ) -> None:
        self.router = router
        self.body = body
        self.lanes = lanes
        self.started = started
        self.request_id = request_id or ""
        self.model = str(body.get("model") or "")
        self.aggregate = not body.get("stream")
        self.winner: Lane | None = None
        self.committed = False
        self.cancelled = False
        self.usage: dict[str, Any] | None = None
        self._finished = False
        # Winning a streaming race starts loser cancellation immediately;
        # _deliver_winner awaits it so every cleanup exception is observed.
        self._loser_cleanup: asyncio.Task[None] | None = None
        self.payload = dict(body)
        if self.aggregate:
            self.payload["stream"] = True
            options = dict(self.payload.get("stream_options") or {})
            options["include_usage"] = True
            self.payload["stream_options"] = options

    async def run(self) -> JSONResponse | StreamingResponse:
        log.info(
            "playground race start request_id=%s model=%s lanes=%d nodes=%s",
            self.request_id or "-", self.model, len(self.lanes),
            [lane.name for lane in self.lanes],
        )
        try:
            for lane in self.lanes:
                lane.task = tracked_task(
                    self._run_lane(lane),
                    name=f"playground-race-{self.model}-{lane.index}",
                )
            while self.winner is None:
                pending = [lane.task for lane in self.lanes if lane.task and not lane.task.done()]
                if not pending:
                    return await self._all_finished()
                done, _ = await asyncio.wait(
                    pending, return_when=asyncio.FIRST_COMPLETED
                )
                # Task completion batches do not preserve token arrival order.
                # Detection time breaks batches correctly; lane index is only a
                # deterministic tie-break for genuinely indistinguishable times.
                for task in sorted(done, key=lambda item: (
                    self.lanes[self._lane_index(item)].token_at or time.monotonic(),
                    self._lane_index(item),
                )):
                    lane = self.lanes[self._lane_index(task)]
                    try:
                        task.result()
                    except asyncio.CancelledError:
                        lane.failed = True
                        lane.sticky = lane.overflow = False
                        lane.error = lane.error or OpenAIError(
                            "Playground race lane was cancelled",
                            status_code=502, error_type="upstream_error",
                            code="race_lane_cancelled",
                        )
                    except BaseException as exc:
                        lane.failed = True
                        lane.sticky = lane.overflow = False
                        lane.error = exc
                    if lane.token and not lane.failed:
                        self.winner = lane
                        break
            return await self._win(self.winner)
        except asyncio.CancelledError:
            if not self.cancelled:
                self.cancelled = True
                self.router._race_client_cancelled(self.model)
            self._finish("client_cancel")
            await self._cancel_lanes(reason="client_cancel")
            if not self.committed:
                self.router._race_rollback(self.lanes)
            raise
        except BaseException as exc:
            self._finish("error", error=type(exc).__name__)
            await self._cancel_lanes(reason="race_aborted")
            if not self.committed:
                self.router._race_rollback(self.lanes)
            raise

    def _lane_index(self, task: asyncio.Task[Any]) -> int:
        return next(lane.index for lane in self.lanes if lane.task is task)

    def _observe_usage(self, usage: Any) -> None:
        if isinstance(usage, dict):
            self.usage = usage

    def _completion_tokens(self) -> int | None:
        if not isinstance(self.usage, dict):
            return None
        try:
            return int(self.usage.get("completion_tokens") or 0)
        except (TypeError, ValueError, OverflowError):
            return None

    def _finish(self, status: str, *, error: str | None = None) -> None:
        """Emit exactly one terminal race line for this request."""
        if self._finished:
            return
        self._finished = True
        tokens = self._completion_tokens()
        log.info(
            "playground race finish request_id=%s model=%s status=%s "
            "duration_ms=%.1f completion_tokens=%s%s",
            self.request_id or "-", self.model, status,
            (time.perf_counter() - self.started) * 1000,
            tokens if tokens is not None else "-",
            f" error={error}" if error else "",
        )

    async def _run_lane(self, lane: Lane) -> None:
        while True:
            lane.attempts += 1
            self.router._race_record_attempt(self.model, lane.name)
            lane.active = True
            lane.cm = self.router._get_client().stream(
                "POST", lane.inst["url"] + "/v1/chat/completions",
                json=self.payload,
                headers={
                    **wrapper_origin_headers(),
                    **({"x-request-id": self.request_id} if self.request_id else {}),
                } or None,
            )
            lane.closed = False
            try:
                lane.upstream = await lane.cm.__aenter__()
            except BaseException as exc:
                if isinstance(exc, asyncio.CancelledError):
                    await lane.close_http()
                    raise
                if _is_internal_fault(exc):
                    self.router._race_internal_error(self.model)
                if isinstance(exc, httpx.TimeoutException):
                    error = upstream_timeout_error(
                        exc,
                        read_timeout=self.router.cfg.read_timeout,
                        connect_timeout=self.router.cfg.connect_timeout,
                        stage="waiting for response headers",
                    )
                    self.router._note_route_result(
                        lane.name, False, error=str(error), stage="stream_connect"
                    )
                    lane.error = error
                else:
                    if isinstance(exc, Exception):
                        self.router._note_route_result(
                            lane.name, False,
                            error=f"{type(exc).__name__}: {exc}", stage="stream_connect",
                        )
                    lane.error = exc
                lane.failed = True
                if lane.route_counted:
                    async with self.router._route_lock:
                        self.router._drop_affinity(self.model, lane.name)
                        self.router._race_rollback_attempt(lane)
                await lane.close_http()
                return
            if lane.upstream.status_code >= 400:
                response, category = await self._headers_error(lane)
                lane.error = response
                lane.failed = True
                if lane.cancel_requested:
                    return
                if (category != "capacity" or lane.failover_used) and lane.route_counted:
                    async with self.router._route_lock:
                        self.router._drop_affinity(self.model, lane.name)
                        self.router._race_rollback_attempt(lane)
                if category == "capacity" and not lane.failover_used:
                    lane.failover_used = True
                    lane.capacity_response = response
                    excluded = {other.name for other in self.lanes} | {lane.name}
                    failed_sticky, failed_overflow = lane.sticky, lane.overflow
                    async with self.router._route_lock:
                        self.router._drop_affinity(self.model, lane.name)
                        self.router._race_rollback_attempt(lane)
                        replacement = self.router._race_select_replacement(
                            self.body, excluded
                        )
                    if replacement is not None:
                        original_node = lane.name
                        lane.name, lane.inst = replacement
                        log.info(
                            "playground race replacement request_id=%s "
                            "model=%s original_node=%s replacement_node=%s "
                            "reason=upstream_capacity",
                            self.request_id or "-", self.model,
                            original_node, lane.name,
                        )
                        lane.reserved = True
                        lane.response = None
                        lane.error = None
                        lane.capacity_response = response
                        lane.sticky, lane.overflow = failed_sticky, failed_overflow
                        lane.route_counted = True
                        lane.failed = False
                        if lane.cancel_requested:
                            lane.failed = True
                            await lane.close_http()
                            return
                        lane.closed = False
                        continue
                return
            observed = b""

            def observe(chunk: bytes) -> str | None:
                nonlocal observed
                events, observed = complete_sse_events(observed + chunk)
                error: str | None = None
                for event in events:
                    sse_error, _ = observe_sse_event(event)
                    if sse_error is not None:
                        error = sse_error
                return error

            try:
                lane.byte_stream = lane.upstream.aiter_bytes()
                error_text: str | None = None
                async for chunk in lane.byte_stream:
                    lane.prefix.append(chunk)
                    error_text = observe(chunk) or error_text
                    if lane.detector.observe(chunk):
                        lane.token = True
                        lane.token_at = time.monotonic()
                        return
                if lane.detector.finish():
                    lane.token = True
                    lane.token_at = time.monotonic()
                    return
                if observed:
                    final_error, _ = observe_sse_event(observed)
                    error_text = final_error or error_text
                if error_text is not None:
                    lane.active_error = True
                    lane.failed = True
                    lane.error = OpenAIError(
                        error_text,
                        status_code=502,
                        error_type="upstream_error",
                        code="upstream_error",
                    )
                    if lane.route_counted:
                        async with self.router._route_lock:
                            self.router._drop_affinity(self.model, lane.name)
                            self.router._race_rollback_attempt(lane)
                    self.router._note_route_result(
                        lane.name, False, error=error_text, stage="stream"
                    )
                else:
                    lane.empty_at = time.monotonic()
                    lane.exhausted = True
                await lane.close_http()
                # A normal empty response never wins while another lane lives.
                return
            except asyncio.CancelledError:
                await lane.close_http()
                raise
            except BaseException as exc:
                if isinstance(exc, httpx.TimeoutException):
                    exc = upstream_timeout_error(
                        exc,
                        read_timeout=self.router.cfg.read_timeout,
                        connect_timeout=self.router.cfg.connect_timeout,
                        stage="stream response",
                    )
                if _is_internal_fault(exc):
                    self.router._race_internal_error(self.model)
                lane.active_error = True
                lane.failed = True
                lane.error = exc
                if lane.route_counted:
                    async with self.router._route_lock:
                        self.router._drop_affinity(self.model, lane.name)
                        self.router._race_rollback_attempt(lane)
                self.router._note_route_result(
                    lane.name, False, error=f"{type(exc).__name__}: {exc}", stage="stream"
                )
                await lane.close_http()
                return

    async def _headers_error(self, lane: Lane) -> tuple[JSONResponse, str | None]:
        upstream = lane.upstream
        category: str | None = None
        try:
            try:
                data = await upstream.aread()
            except httpx.TimeoutException as exc:
                error = upstream_timeout_error(
                    exc,
                    read_timeout=self.router.cfg.read_timeout,
                    connect_timeout=self.router.cfg.connect_timeout,
                    stage="reading error response",
                )
                self.router._note_route_result(
                    lane.name, False, error=str(error), stage="stream_request"
                )
                response = JSONResponse(error.to_dict(), status_code=504)
                self.router._race_headers_error(
                    self.model, lane.name, response, "timeout"
                )
                return response, "timeout"
            status = upstream.status_code
            text = data.decode(errors="replace")
            try:
                payload: Any = json.loads(data)
            except ValueError:
                payload = {"error": {"message": text[:400]}}
            from .failures import classify_failure
            category = classify_failure(status, text[:500], stage="stream_request").category
            self.router._note_route_result(
                lane.name, False, status_code=status,
                error=text[:500], stage="stream_request",
            )
            response = JSONResponse(payload, status_code=status)
            self.router._race_headers_error(self.model, lane.name, response, category)
            return response, category
        finally:
            await lane.close_http()

    async def _win(self, lane: Lane) -> JSONResponse | StreamingResponse:
        self.committed = True
        elapsed_ms = (time.perf_counter() - self.started) * 1000
        for loser in self.lanes:
            if loser is not lane:
                if not loser.failed:
                    self.router._race_record_cancelled(self.model, loser)
                if loser.route_counted:
                    self.router._race_rollback_attempt(loser)
        self.router._race_commit(self.model, self.lanes, lane)
        self.router._race_winner(self.model, lane, elapsed_ms)
        losers = [loser for loser in self.lanes if loser is not lane]
        log.info(
            "playground race winner request_id=%s model=%s node=%s "
            "ttft_ms=%.1f losers=%s",
            self.request_id or "-", self.model, lane.name, elapsed_ms,
            [loser.name for loser in losers],
        )
        if self.aggregate:
            cancellation = asyncio.gather(
                *(loser.cancel() for loser in losers), return_exceptions=True,
            )
            lane.task = tracked_task(self._collect_winner(lane))
            await cancellation
            return await self._await_aggregate(lane)
        # Streaming clients get the winner immediately, but losing wrapper
        # slots are not part of the response: release them now instead of
        # holding N slots for the whole generation. The task is awaited by
        # _deliver_winner's finally so cleanup exceptions stay observable,
        # including downstream cancellation and never-iterated responses.
        self._loser_cleanup = tracked_task(
            self._cancel_lanes(exclude=lane)
        )
        return StreamingResponse(
            self._deliver_winner(lane), media_type="text/event-stream"
        )

    async def _collect_winner(self, lane: Lane) -> None:
        collector = SseCompletionAggregator(self.payload, started=self.started)
        try:
            async for _ in collector.iter_chunks(
                _BytesStream(lane.prefix, lane.byte_stream)
            ):
                pass
            result = collector.finish()
            self.router._record_usage(result)
            self._observe_usage(result.get("usage"))
            self.router._note_route_result(lane.name, True, stage="request")
            lane.aggregate_result = JSONResponse(result)
        except Exception as exc:
            if isinstance(exc, httpx.TimeoutException):
                exc = upstream_timeout_error(
                    exc,
                    read_timeout=self.router.cfg.read_timeout,
                    connect_timeout=self.router.cfg.connect_timeout,
                    stage="non-streaming response",
                )
            if _is_internal_fault(exc):
                self.router._race_internal_error(self.model)
            self.router._note_route_result(
                lane.name, False, error=str(exc), stage="request"
            )
            lane.error = exc
        finally:
            lane.prefix.clear()
            if lane.aggregate_result is not None:
                await lane.close_after_success()
            else:
                await lane.close_http()

    async def _await_aggregate(self, lane: Lane) -> JSONResponse:
        assert lane.task is not None
        try:
            await asyncio.shield(lane.task)
        except asyncio.CancelledError:
            if not self.cancelled:
                self.cancelled = True
                self.router._race_client_cancelled(self.model)
            self._finish("client_cancel")
            await self._cancel_lanes(reason="client_cancel")
            raise
        finally:
            await asyncio.gather(
                *(loser.cancel() for loser in self.lanes if loser is not lane),
                return_exceptions=True,
            )
        if lane.aggregate_result is not None:
            self._finish("ok")
            return lane.aggregate_result
        error = lane.error
        if isinstance(error, BaseException) and not isinstance(error, Exception):
            raise error
        self._finish("error", error=type(error).__name__ if error else None)
        if isinstance(error, OpenAIError):
            return JSONResponse(error.to_dict(), status_code=error.status_code)
        return JSONResponse(
            {"error": {"message": str(error), "type": "upstream_error", "code": "upstream_error"}},
            status_code=502,
        )

    async def _deliver_winner(self, lane: Lane):
        error_text: str | None = None
        completed = False
        client_cancelled = False
        observed = b""

        def observe(chunk: bytes, *, final: bool = False) -> None:
            nonlocal observed, error_text, completed
            events, observed = complete_sse_events(observed + chunk)
            if final and observed:
                events.append(observed)
                observed = b""
            for event in events:
                if sse_done(event):
                    completed = True
                sse_error, usage = observe_sse_event(event)
                if usage is not None:
                    self._observe_usage(usage)
                    self.router._record_usage({"usage": usage})
                if sse_error and error_text is None:
                    error_text = sse_error

        try:
            try:
                for chunk in lane.prefix:
                    observe(chunk)
                    yield chunk
                lane.prefix.clear()
                lane.stream_started = True
                if lane.exhausted or lane.byte_stream is None:
                    observe(b"", final=True)
                    completed = True
                    return
                async for chunk in lane.byte_stream:
                    observe(chunk)
                    yield chunk
                observe(b"", final=True)
                completed = True
            except (GeneratorExit, asyncio.CancelledError):
                if not completed:
                    client_cancelled = True
                    self.router._race_client_cancelled(self.model)
                raise
            except Exception as exc:
                # This exception is re-raised into _race_track_stream, which
                # classifies it exactly once. Counting here would double count.
                error_text = f"{type(exc).__name__}: {exc}"
                raise
            finally:
                close = lane.close_after_success if completed and not client_cancelled and error_text is None else lane.close_http
                await asyncio.shield(close())
                if error_text is not None:
                    self.router._note_route_result(
                        lane.name, False, error=error_text, stage="stream"
                    )
                elif completed and not client_cancelled:
                    self.router._note_route_result(lane.name, True, stage="stream")
        finally:
            if self._loser_cleanup is not None:
                await asyncio.shield(self._loser_cleanup)
            await asyncio.shield(
                self._cancel_lanes(
                    exclude=lane,
                    reason="client_cancel" if client_cancelled else "loser",
                )
            )
            if client_cancelled:
                self._finish("client_cancel")
            elif error_text is not None or not completed:
                self._finish("error", error=error_text)
            else:
                self._finish("ok")

    async def _all_finished(self) -> JSONResponse | StreamingResponse:
        await asyncio.gather(
            *(lane.close_http() for lane in self.lanes), return_exceptions=True
        )
        empty = [lane for lane in self.lanes if lane.exhausted and not lane.failed]
        if empty:
            first = min(empty, key=lambda lane: (lane.empty_at or 0, lane.index))
            self.committed = True
            for lane in self.lanes:
                if lane is not first and lane.route_counted:
                    self.router._race_rollback_attempt(lane)
            self.router._race_empty_fallback(self.model, first)
            self.router._race_commit(self.model, self.lanes, first)
            log.info(
                "playground race winner request_id=%s model=%s node=%s "
                "ttft_ms=- losers=%s reason=empty_fallback",
                self.request_id or "-", self.model, first.name,
                [lane.name for lane in self.lanes if lane is not first],
            )
            for lane in self.lanes:
                if lane is not first:
                    await lane.close_http()
                    lane.task = None
            if self.aggregate:
                return await self._aggregate_empty(first)
            return StreamingResponse(
                self._deliver_winner(first), media_type="text/event-stream"
            )
        self._finish("all_failed")
        return self._failed_response()

    async def _aggregate_empty(self, lane: Lane) -> JSONResponse:
        collector = SseCompletionAggregator(self.payload, started=self.started)
        try:
            async for _ in collector.iter_chunks(_BytesStream(lane.prefix)):
                pass
            result = collector.finish()
            self.router._record_usage(result)
            self._observe_usage(result.get("usage"))
            self.router._note_route_result(lane.name, True, stage="request")
            self._finish("ok")
            return JSONResponse(result)
        except Exception as exc:
            if _is_internal_fault(exc):
                self.router._race_internal_error(self.model)
            self._finish("error", error=type(exc).__name__)
            self.router._note_route_result(
                lane.name, False, error=str(exc), stage="request"
            )
            if isinstance(exc, OpenAIError):
                return JSONResponse(exc.to_dict(), status_code=exc.status_code)
            return JSONResponse(
                {"error": {"message": str(exc), "type": "upstream_error", "code": "upstream_error"}},
                status_code=502,
            )

    def _failed_response(self) -> JSONResponse:
        self.router._race_rollback(self.lanes)
        self.router._race_failures(self.model, self.lanes)
        for lane in self.lanes:
            if isinstance(lane.capacity_response, JSONResponse):
                return lane.capacity_response
        for lane in reversed(self.lanes):
            if isinstance(lane.error, JSONResponse):
                return lane.error
            if isinstance(lane.error, OpenAIError):
                return JSONResponse(lane.error.to_dict(), status_code=lane.error.status_code)
        latest = next((lane.error for lane in reversed(self.lanes) if lane.error), None)
        if isinstance(latest, Exception):
            return JSONResponse(
                {"error": {"message": str(latest), "type": "upstream_error", "code": "upstream_error"}},
                status_code=502,
            )
        return JSONResponse(
            {"error": {"message": "All Playground race lanes failed", "type": "upstream_error", "code": "race_all_failed"}},
            status_code=502,
        )

    async def _cancel_lanes(
        self, *, exclude: Lane | None = None, reason: str = "loser",
    ) -> None:
        lanes = [lane for lane in self.lanes if lane is not exclude]
        results = await asyncio.gather(
            *(lane.cancel(reason=reason) for lane in lanes),
            return_exceptions=True,
        )
        for lane, result in zip(lanes, results):
            if isinstance(result, Exception):
                log.error(
                    "Playground race loser cleanup failed model=%s node=%s: %s",
                    self.model, lane.name, result,
                )


async def race_playground(
    router: RaceRouter,
    body: dict[str, Any],
    lanes: list[tuple[str, dict[str, str], bool, bool]],
    *,
    started: float | None,
    request_id: str | None = None,
) -> JSONResponse | StreamingResponse:
    """Public entry point; reservations were made atomically by the router."""
    request_started = time.perf_counter() if started is None else started
    model = str(body.get("model") or "")
    objects = [
        Lane(
            name, inst, model, router, body, index,
            sticky=sticky, overflow=overflow, request_id=request_id or "",
        )
        for index, (name, inst, sticky, overflow) in enumerate(lanes)
    ]
    return await PlaygroundRace(
        router, body, objects, started=request_started, request_id=request_id,
    ).run()
