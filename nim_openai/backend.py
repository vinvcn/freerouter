from __future__ import annotations

import asyncio
import logging
import os
import random
import time
from collections.abc import AsyncIterator, Callable
from typing import Any, Protocol

from .adapter import (
    ChatRequest,
    aggregate_chunks,
    build_upstream_payload,
    make_usage_chunk,
    normalize_chunk,
    wants_usage,
)
from .attempts import AttemptLedger
from .cdp import CDPClient, CDPTransport
from .config import Config
from .errors import UpstreamHTTPError, UpstreamTimeout
from .harness_cdp import HarnessCDPClient
from .idle import IdleFreezer
from .sse import iter_sse_json
from .tokens import TokenBroker
from .upstream import UpstreamClient


log = logging.getLogger(__name__)


class StreamHandle:
    """One open upstream SSE stream plus the resource it holds."""

    def __init__(
        self,
        context_manager: Any,
        response: Any,
        *,
        include_usage: bool,
        expose_reasoning: bool,
        model: str,
        release: Callable[[], None] | None = None,
        timings: dict[str, float] | None = None,
        on_finish: Callable[[str, str | None], None] | None = None,
    ) -> None:
        self._cm = context_manager
        self._response = response
        self._include_usage = include_usage
        self._expose_reasoning = expose_reasoning
        self._model = model
        self._release = release
        self._on_finish = on_finish
        self._closed = False
        self._finished = False
        self._consumed = False
        self._saw_done = False
        self.usage: dict[str, Any] | None = None
        self.meta: dict[str, Any] = {}
        self.timings: dict[str, float] = dict(timings or {})
        self._on_close: Callable[[], Any] | None = None

    def _finish(self, outcome: str, error: BaseException | None = None) -> None:
        if self._finished:
            return
        self._finished = True
        if self._on_finish is not None:
            self._on_finish(
                outcome,
                type(error).__name__ if error is not None else None,
            )
            self._on_finish = None

    async def chunks(self) -> AsyncIterator[dict[str, Any]]:
        self._consumed = True
        completed = False

        def mark_done() -> None:
            self._saw_done = True

        try:
            async for chunk in iter_sse_json(self._response, on_done=mark_done):
                for key in ("id", "created", "model"):
                    if chunk.get(key) is not None:
                        self.meta[key] = chunk[key]
                if chunk.get("usage"):
                    self.usage = chunk["usage"]

                choices = chunk.get("choices") or []
                if not choices:
                    continue

                normalized = normalize_chunk(
                    chunk,
                    expose_reasoning=self._expose_reasoning,
                )
                normalized["model"] = self._model
                yield normalized

            if self._include_usage and self.usage:
                meta = dict(self.meta)
                meta["model"] = self._model
                yield make_usage_chunk(meta, self.usage)
            completed = True
            # Keep serving legacy streams that omit [DONE], but never count
            # their early EOF as completed goodput in the observation ledger.
            self._finish("completed" if self._saw_done else "failed")
        except (asyncio.CancelledError, GeneratorExit) as exc:
            self._finish("cancelled", exc)
            raise
        except BaseException as exc:
            self._finish("failed", exc)
            raise
        finally:
            if not completed and not self._finished:
                # Closing an unconsumed response or a client disconnect does
                # not turn accepted HTTP headers into a completed request.
                self._finish("cancelled")
            await self.close()
            if self._on_close is not None:
                await self._on_close()
                self._on_close = None

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if not self._finished:
            if not self._consumed:
                self._finish("cancelled")
            elif self._saw_done:
                # [DONE] was observed even if a racing close prevented the
                # iterator from resuming after the upstream parser returned.
                self._finish("completed")
            else:
                # The consumer may never resume after resource cleanup. Do
                # not leave an active request waiting forever for its finally.
                self._finish("cancelled")
        try:
            await self._cm.__aexit__(None, None, None)
        finally:
            if self._release is not None:
                self._release()
                self._release = None
            if self._on_close is not None:
                await self._on_close()
                self._on_close = None


class Backend(Protocol):
    async def models(self) -> list[dict[str, Any]]: ...
    async def health(self) -> dict[str, Any]: ...
    async def open_stream(
        self, req: ChatRequest, *, timings: dict[str, Any] | None = None,
    ) -> StreamHandle: ...
    async def complete(
        self, req: ChatRequest, *, timings: dict[str, Any] | None = None,
    ) -> dict[str, Any]: ...
    async def close(self) -> None: ...


class PlaygroundBackend:
    def __init__(
        self,
        cfg: Config,
        *,
        broker: TokenBroker,
        upstream: UpstreamClient,
    ) -> None:
        self.cfg = cfg
        self.broker = broker
        self.upstream = upstream
        self.attempts = AttemptLedger()
        self._limit = max(1, cfg.max_concurrency)
        self._semaphore = asyncio.Semaphore(self._limit)
        # Explicit slot accounting for /health and /metrics. Reading
        # ``Semaphore._value`` would couple the wrapper to a private field.
        self._slots_in_use = 0
        self._queued = 0
        # Track semaphore handoffs separately from streams: release() wakes
        # the next waiter before that coroutine resumes and owns a slot.
        self._slot_waiters = 0
        self._queue_waits_total = 0
        self._queue_wait_samples_total = 0
        self._queue_wait_ms_total = 0.0
        self._freezer: IdleFreezer | None = None
        if cfg.freeze_idle:
            self._freezer = IdleFreezer(
                broker.cdp,
                page_url_substr=cfg.page_url_substr,
                idle_after_s=cfg.idle_freeze_after_s,
                model=cfg.public_model,
                keeper_dir=cfg.idle_keeper_dir,
            )

    async def _acquire_slot(self) -> float:
        """Take one local in-flight slot; return the queue wait in ms.

        A request counts as queued only when every slot was already in use.
        The counter is incremented before awaiting so a poller sees the wait
        even while the semaphore has the task suspended.
        """
        started = time.perf_counter()
        # A semaphore wake-up can already reserve the next waiter before the
        # releasing stream's counter decrement, so use actual waiter state.
        waiting = self._slot_waiters > 0 or self._semaphore.locked()
        if waiting:
            self._queued += 1
            self._queue_waits_total += 1
        self._slot_waiters += 1
        try:
            await self._semaphore.acquire()
        except BaseException:
            if waiting:
                self._queued = max(0, self._queued - 1)
                self._queue_wait_ms_total += (
                    time.perf_counter() - started
                ) * 1000
                self._queue_wait_samples_total += 1
            raise
        finally:
            self._slot_waiters = max(0, self._slot_waiters - 1)
        self._slots_in_use += 1
        waited_ms = (time.perf_counter() - started) * 1000
        if waiting:
            self._queued = max(0, self._queued - 1)
            self._queue_wait_ms_total += waited_ms
            self._queue_wait_samples_total += 1
        return waited_ms

    def _release_slot(self) -> None:
        """Return one local in-flight slot to the semaphore."""
        self._slots_in_use = max(0, self._slots_in_use - 1)
        self._semaphore.release()

    def queue_snapshot(self) -> dict[str, Any]:
        """Expose local admission state without leaking semaphore internals."""
        return {
            "max_concurrency": self._limit,
            "in_use": self._slots_in_use,
            "free": max(0, self._limit - self._slots_in_use),
            "queued": self._queued,
            "queue_waits_total": self._queue_waits_total,
            "queue_wait_samples_total": self._queue_wait_samples_total,
            "queue_wait_ms_avg": (
                round(
                    self._queue_wait_ms_total / self._queue_wait_samples_total,
                    1,
                )
                if self._queue_wait_samples_total else 0.0
            ),
        }

    async def models(self) -> list[dict[str, Any]]:
        return [
            {
                "id": alias,
                "object": "model",
                "created": 0,
                "owned_by": self.cfg.public_model.split("/")[1],
            }
            for alias in self.cfg.model_aliases
        ]

    async def health(self) -> dict[str, Any]:
        result = await self.broker.health()
        result.update(
            {
                "backend": "playground",
                "model": self.cfg.model,
                "aliases": list(self.cfg.model_aliases),
                "queue": self.queue_snapshot(),
            }
        )
        return result

    async def open_stream(
        self, req: ChatRequest, *, timings: dict[str, Any] | None = None,
    ) -> StreamHandle:
        stage_timings = timings if timings is not None else {}
        stage_timings.clear()
        source = "monitor_probe" if timings is not None else "business"
        ledger_request_id = self.attempts.begin_request(source=source)
        started = time.perf_counter()
        try:
            if self._freezer is not None:
                await self._freezer.wake()
            woke = time.perf_counter()
            stage_timings["wake_ms"] = round((woke - started) * 1000, 1)
            payload = build_upstream_payload(req, self.cfg)
            include_usage = wants_usage(req)

            await self._acquire_slot()
            acquired_slot = time.perf_counter()
            stage_timings["queue_ms"] = round(
                (acquired_slot - woke) * 1000, 1
            )
            token_ready = acquired_slot
            handle: StreamHandle | None = None
            try:
                if self._freezer is not None:
                    await self._freezer.begin_request()
                last_error: Exception | None = None
                for attempt in range(4):
                    self.attempts.record_mint(ledger_request_id)
                    try:
                        lease = await self.broker.acquire()
                    except asyncio.CancelledError:
                        self.attempts.record_mint_result(
                            ledger_request_id, outcome="cancelled",
                        )
                        raise
                    except BaseException:
                        self.attempts.record_mint_result(
                            ledger_request_id, outcome="failed",
                        )
                        raise
                    self.attempts.record_mint_result(
                        ledger_request_id, outcome="succeeded",
                    )
                    token_ready = time.perf_counter()
                    stage_timings["captcha_ms"] = round(
                        (token_ready - acquired_slot) * 1000, 1
                    )
                    stage_timings["upstream_wait_started_ts"] = time.time()
                    attempt_started = time.perf_counter()
                    try:
                        cm = self.upstream.open_stream(
                            payload, token=lease.value,
                        )
                        response = await cm.__aenter__()
                    except UpstreamHTTPError as exc:
                        self.attempts.record_attempt(
                            ledger_request_id,
                            attempt_seq=attempt + 1,
                            source=source,
                            upstream_ms=(
                                time.perf_counter() - attempt_started
                            ) * 1000,
                            upstream_status=exc.upstream_status,
                            outcome="http_error",
                            failure_category=(
                                "capacity" if exc.is_capacity_error()
                                else "captcha" if exc.is_token_error()
                                else "upstream_http"
                            ),
                            error_type=type(exc).__name__,
                        )
                        last_error = exc
                        if exc.is_token_error() and attempt == 0:
                            log.warning(
                                "captcha token rejected; minting another",
                            )
                            continue
                        if not exc.is_capacity_error() or attempt == 2:
                            raise
                        delay = random.uniform(
                            0, (2.0, 6.0, 15.0)[attempt],
                        )
                        log.warning(
                            "upstream capacity error (HTTP %d); "
                            "retry %d in %.1fs",
                            exc.upstream_status,
                            attempt + 1,
                            delay,
                        )
                        self.attempts.record_backoff()
                        await asyncio.sleep(delay)
                    except asyncio.CancelledError as exc:
                        self.attempts.record_attempt(
                            ledger_request_id,
                            attempt_seq=attempt + 1,
                            source=source,
                            upstream_ms=(
                                time.perf_counter() - attempt_started
                            ) * 1000,
                            outcome="cancelled",
                            failure_category="cancelled",
                            error_type=type(exc).__name__,
                        )
                        raise
                    except BaseException as exc:
                        self.attempts.record_attempt(
                            ledger_request_id,
                            attempt_seq=attempt + 1,
                            source=source,
                            upstream_ms=(
                                time.perf_counter() - attempt_started
                            ) * 1000,
                            outcome="transport",
                            failure_category=(
                                "timeout"
                                if isinstance(exc, UpstreamTimeout)
                                else "transport"
                            ),
                            error_type=type(exc).__name__,
                        )
                        raise
                    else:
                        self.attempts.record_attempt(
                            ledger_request_id,
                            attempt_seq=attempt + 1,
                            source=source,
                            upstream_ms=(
                                time.perf_counter() - attempt_started
                            ) * 1000,
                            upstream_status=200,
                            accepted=True,
                            outcome="accepted",
                        )
                        headers_received = time.perf_counter()
                        stage_timings["upstream_headers_ms"] = round(
                            (headers_received - token_ready) * 1000, 1
                        )
                        stage_timings.pop("upstream_wait_started_ts", None)

                        def finish_stream(
                            outcome: str, error_type: str | None,
                        ) -> None:
                            self.attempts.finish_request(
                                ledger_request_id,
                                outcome=outcome,
                                error_type=error_type,
                            )

                        handle = StreamHandle(
                            cm,
                            response,
                            include_usage=include_usage,
                            expose_reasoning=self.cfg.expose_reasoning,
                            model=req.model,
                            release=self._release_slot,
                            timings={
                                key: value
                                for key, value in stage_timings.items()
                                if isinstance(value, (int, float))
                            },
                            on_finish=finish_stream,
                        )
                        if self._freezer is not None:
                            handle._on_close = self._freezer.done
                        return handle
                if last_error is not None:
                    raise last_error
                raise RuntimeError("unreachable")
            except BaseException:
                self._release_slot()
                raise
            finally:
                if self._freezer is not None and handle is None:
                    await self._freezer.done()
        except BaseException as exc:
            self.attempts.finish_request(
                ledger_request_id,
                outcome=(
                    "cancelled"
                    if isinstance(exc, asyncio.CancelledError) else "failed"
                ),
                error_type=type(exc).__name__,
            )
            raise

    async def complete(
        self, req: ChatRequest, *, timings: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        handle = await self.open_stream(req, timings=timings)
        chunks: list[dict[str, Any]] = []
        async for chunk in handle.chunks():
            chunks.append(chunk)
        return aggregate_chunks(
            chunks,
            usage=handle.usage,
            req=req,
            expose_reasoning=self.cfg.expose_reasoning,
        )

    async def close(self) -> None:
        if self._freezer is not None:
            await self._freezer.close()
        await self.broker.close()
        await self.upstream.close()


class NimBackend:
    def __init__(
        self,
        cfg: Config,
        *,
        upstream: UpstreamClient,
        api_key: str,
    ) -> None:
        self.cfg = cfg
        self.upstream = upstream
        self.api_key = api_key

    async def models(self) -> list[dict[str, Any]]:
        return [
            {
                "id": self.cfg.nim_model,
                "object": "model",
                "created": 0,
                "owned_by": "moonshotai",
            }
        ]

    async def health(self) -> dict[str, Any]:
        return {
            "ok": bool(self.api_key),
            "backend": "nim",
            "model": self.cfg.nim_model,
        }

    async def open_stream(
        self, req: ChatRequest, *, timings: dict[str, Any] | None = None,
    ) -> StreamHandle:
        payload = build_upstream_payload(
            req,
            self.cfg,
            model_override=self.cfg.nim_model,
        )
        cm = self.upstream.open_stream(
            payload,
            headers={"Authorization": f"Bearer {self.api_key}"},
        )
        response = await cm.__aenter__()
        return StreamHandle(
            cm,
            response,
            include_usage=wants_usage(req),
            expose_reasoning=self.cfg.expose_reasoning,
            model=req.model,
        )

    async def complete(
        self, req: ChatRequest, *, timings: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        handle = await self.open_stream(req, timings=timings)
        chunks: list[dict[str, Any]] = []
        async for chunk in handle.chunks():
            chunks.append(chunk)
        return aggregate_chunks(
            chunks,
            usage=handle.usage,
            req=req,
            expose_reasoning=self.cfg.expose_reasoning,
        )

    async def close(self) -> None:
        await self.upstream.close()


def build_cdp_transport(cfg: Config) -> CDPTransport:
    if cfg.cdp_transport == "harness":
        return HarnessCDPClient(
            cfg.resolved_harness_socket(),
            timeout=cfg.connect_timeout,
        )
    if cfg.cdp_transport == "ws":
        return CDPClient(cfg.resolved_cdp_ws(), timeout=cfg.connect_timeout)
    if cfg.cdp_ws:
        return CDPClient(cfg.cdp_ws, timeout=cfg.connect_timeout)

    harness_socket = cfg.resolved_harness_socket()
    if os.path.exists(harness_socket):
        log.info("using browser-harness CDP at %s", harness_socket)
        return HarnessCDPClient(harness_socket, timeout=cfg.connect_timeout)
    return CDPClient(cfg.resolved_cdp_ws(), timeout=cfg.connect_timeout)


def build_backend(cfg: Config) -> Backend:
    if cfg.backend == "playground":
        cdp = build_cdp_transport(cfg)
        broker = TokenBroker(
            cdp,
            page_url_substr=cfg.page_url_substr,
            page_url=cfg.page_url,
            mint_timeout=cfg.mint_timeout,
        )
        upstream = UpstreamClient(
            cfg.buildapi_url,
            function_id=cfg.function_id,
            connect_timeout=cfg.connect_timeout,
            read_timeout=cfg.read_timeout,
            proxy=cfg.proxy,
        )
        return PlaygroundBackend(cfg, broker=broker, upstream=upstream)

    if cfg.backend == "router":
        from .router import RouterBackend
        return RouterBackend(cfg)

    if cfg.backend == "nim":
        api_key = cfg.resolved_nim_api_key()
        if not api_key:
            raise RuntimeError(
                "NIM backend requires --nim-api-key or NVIDIA_API_KEY"
            )
        upstream = UpstreamClient(
            cfg.nim_base_url,
            function_id=None,
            connect_timeout=cfg.connect_timeout,
            read_timeout=cfg.read_timeout,
            proxy=cfg.proxy,
        )
        return NimBackend(cfg, upstream=upstream, api_key=api_key)

    raise RuntimeError(f"unknown backend: {cfg.backend!r}")
