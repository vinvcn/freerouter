from __future__ import annotations

import asyncio
import html
import json
import logging
import re
import time
import uuid
from contextlib import asynccontextmanager
from typing import Any

from pydantic import ValidationError
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import HTMLResponse, JSONResponse, StreamingResponse
from starlette.routing import Route

from .adapter import ChatRequest, sse_event, validate_request
from .backend import Backend, StreamHandle, build_backend
from .config import Config
from .drain import Barrier, evidence, tracked_task
from .errors import InvalidRequest, OpenAIError
from .metrics import Metrics
from .model_proxy import ModelProxy, ProxyStream
from .openapi import build_openapi
from .probe import probe_credential_ttl, valid_probe_header
from .sse import (
    SseTokenDetector,
    complete_sse_events,
    observe_sse_event,
    payload_has_token,
)


log = logging.getLogger(__name__)


# Router lanes pass their request id through so wrapper logs can be joined to
# one race. Only accept the id shape this service generates; anything else
# gets a fresh local id instead of becoming a log-forging vector.
_REQUEST_ID_RE = re.compile(r"^req-[0-9a-f]{6,32}$")


def _request_id(request: Request) -> str:
    # The Router terminates external traffic: a client must never choose the
    # id used for its race/log correlation. Only a wrapper may adopt the id
    # the Router put on an internal lane request.
    if getattr(request.app.state.backend, "is_router", False):
        return f"req-{uuid.uuid4().hex[:12]}"
    incoming = request.headers.get("x-request-id", "")
    if _REQUEST_ID_RE.fullmatch(incoming):
        return incoming
    return f"req-{uuid.uuid4().hex[:12]}"


def _status(exc: OpenAIError) -> int:
    return int(getattr(exc, "status_code_for_response", exc.status_code))


def _error_response(exc: OpenAIError, request_id: str) -> JSONResponse:
    headers = {"x-request-id": request_id}
    headers.update(exc.headers)
    return JSONResponse(
        exc.to_dict(),
        status_code=_status(exc),
        headers=headers,
    )


def _check_auth(request: Request) -> None:
    cfg: Config = request.app.state.cfg
    if not cfg.local_api_key:
        return
    header = request.headers.get("authorization", "")
    prefix = "Bearer "
    token = header[len(prefix) :] if header.startswith(prefix) else ""
    if token != cfg.local_api_key:
        raise OpenAIError(
            "invalid local API key",
            status_code=401,
            error_type="invalid_request_error",
            code="invalid_api_key",
        )


async def models_endpoint(request: Request) -> JSONResponse:
    request_id = f"req-{uuid.uuid4().hex[:12]}"
    try:
        _check_auth(request)
        backend: Backend = request.app.state.backend
        return JSONResponse(
            {"object": "list", "data": await backend.models() + request.app.state.model_proxy.entries()},
            headers={"x-request-id": request_id},
        )
    except OpenAIError as exc:
        return _error_response(exc, request_id)
    except Exception:
        log.exception("models endpoint failed")
        exc = OpenAIError("internal server error")
        return _error_response(exc, request_id)


async def health_endpoint(request: Request) -> JSONResponse:
    backend: Backend = request.app.state.backend
    cfg: Config = request.app.state.cfg
    try:
        health = dict(await backend.health())
    except Exception as exc:  # noqa: BLE001 - health reports failures
        health = {"ok": False, "error": str(exc)}
    freezer = getattr(backend, "_freezer", None)
    if freezer is not None:
        health["idle_freezer"] = freezer.snapshot()
    health["proxy"] = "direct" if cfg.direct else (cfg.proxy or "env")
    status = 200 if health.get("ok") else 503
    return JSONResponse(health, status_code=status)


def backend_probe(request: Request) -> bool:
    """Validate the wrapper's own signed probe; never a per-node Router key.

    Router monitor probes call wrappers directly, so the Router HTTP endpoint
    deliberately has no probe bypass: a node key must never authorise arbitrary
    cross-provider business traffic or hide it from business metrics.
    """
    cfg: Config = request.app.state.cfg
    if getattr(request.app.state.backend, "is_router", False):
        return False
    return valid_probe_header(
        request.headers.get("x-nim-monitor-probe"),
        cfg.nim_monitor_probe_key,
        max_age=probe_credential_ttl(cfg.nim_probe_timeout_s),
    )


# How often a pending open_stream is checked for a pre-header client
# disconnect. An open that completes wakes the waiter immediately; only a
# still-pending open waits out this interval, so normal requests are not
# delayed.
_OPEN_STREAM_POLL_INTERVAL = 0.05


async def _close_undelivered_stream(
    handle: StreamHandle,
    *,
    model: str,
    reason: str,
) -> None:
    """Close a handle that never reached the response body.

    Cleanup failures are logged only: the caller is already unwinding from a
    cancellation (or an upstream error) that must keep propagating.
    """
    try:
        await handle.close()
    except Exception:  # noqa: BLE001 - cleanup must not mask cancellation
        log.exception(
            "failed to close undelivered stream handle model=%s reason=%s",
            model,
            reason,
        )


async def _open_stream_until_disconnect(
    request: Request,
    backend: Backend,
    req: ChatRequest,
    *,
    timings: dict[str, Any] | None,
) -> StreamHandle:
    """Open an upstream stream while watching for a pre-header disconnect.

    The caller must have consumed the request body first: ``is_disconnected()``
    can drop a queued ``http.request`` message. The open task's result has
    exactly one owner: before a normal return this helper closes an
    undelivered ``StreamHandle``; after the return the caller owns it.
    """
    operation = tracked_task(backend.open_stream(req, timings=timings))
    handed_off = False
    disconnected = False
    try:
        while not operation.done():
            if await request.is_disconnected():
                # Disconnect wins even if the open task finishes concurrently:
                # never retry or record an upstream error in that case.
                disconnected = True
                operation.cancel()
                break
            await asyncio.wait(
                {operation}, timeout=_OPEN_STREAM_POLL_INTERVAL,
            )

        if not disconnected:
            outcome = (await asyncio.gather(operation, return_exceptions=True))[0]
            if isinstance(outcome, BaseException):
                if not isinstance(outcome, asyncio.CancelledError):
                    # The open task can fail in the window between two polls.
                    # Re-check once before treating it as an error: the client
                    # may already be gone, and a disconnect still settles as
                    # cancelled (cancellation is not an error). The finally
                    # block logs the swallowed failure.
                    try:
                        disconnected = await request.is_disconnected()
                    except Exception:  # noqa: BLE001 - must not mask outcome
                        log.exception(
                            "final disconnect check failed model=%s", req.model,
                        )
                        disconnected = False
                    if disconnected:
                        raise asyncio.CancelledError
                raise outcome
            handed_off = True
            return outcome

        raise asyncio.CancelledError
    finally:
        if not handed_off:
            if not operation.done():
                operation.cancel()
            try:
                settled = (await asyncio.gather(operation, return_exceptions=True))[0]
            except asyncio.CancelledError:
                # The request was cancelled again while waiting for the open
                # task to unwind; the original cancellation still propagates.
                log.warning(
                    "open_stream cleanup interrupted model=%s", req.model,
                )
            else:
                if isinstance(settled, StreamHandle):
                    await _close_undelivered_stream(
                        settled, model=req.model, reason="request cancelled",
                    )
                elif (
                    disconnected
                    and isinstance(settled, BaseException)
                    and not isinstance(settled, asyncio.CancelledError)
                ):
                    # A concurrent failure must not turn a disconnect into an
                    # error settlement: cancellation is not an error.
                    log.info(
                        "open_stream failed during disconnect model=%s error=%s",
                        req.model,
                        f"{type(settled).__name__}: {settled}",
                    )


async def _cancel_proxy_open(operation):
    operation.cancel()
    result, = await asyncio.gather(operation, return_exceptions=True)
    if isinstance(result, ProxyStream):
        await result.close()


async def chat_endpoint(request: Request) -> JSONResponse | StreamingResponse:
    request_id = _request_id(request)
    metrics: Metrics = request.app.state.metrics
    # Only the local wrapper hop accepts origin metadata. It never bypasses
    # admission, authentication, or the wrapper's full resource counters.
    router = getattr(request.app.state.backend, "is_router", False)
    proxied = bool(
        not router and request.client and request.client.host in ("127.0.0.1", "::1")
        and request.headers.get("x-nim-traffic-origin") == "proxied"
    )
    counters = (metrics,) if router or proxied else (metrics, request.app.state.direct_metrics)
    started = time.perf_counter()
    first_token_s: float | None = None
    is_stream = False
    monitor_probe = False
    request_counted = False
    request_model = ""

    def _usage_tokens(usage: Any) -> tuple[int, int, int]:
        if not isinstance(usage, dict):
            return 0, 0, 0
        details = usage.get("completion_tokens_details") or {}
        if not isinstance(details, dict):
            details = {}

        def count(value: Any) -> int:
            try:
                return int(value or 0)
            except (TypeError, ValueError, OverflowError):
                return 0

        return (
            count(usage.get("prompt_tokens")),
            count(usage.get("completion_tokens")),
            count(details.get("reasoning_tokens")),
        )

    def _log_release(
        status: str,
        usage: dict[str, Any] | None,
        queue_wait_ms: float | None,
    ) -> None:
        """One wrapper-local completion line per counted request.

        The router joins it by request_id; it carries no prompt or tool data.
        ``in_use`` is read after the slot has been returned.
        """
        snapshot = getattr(request.app.state.backend, "queue_snapshot", None)
        if snapshot is None:
            return
        try:
            queue = snapshot()
            completion_tokens = None
            if isinstance(usage, dict):
                completion_tokens = _usage_tokens(usage)[1]
            log.info(
                "wrapper request complete request_id=%s model=%s status=%s "
                "duration_ms=%.1f queue_wait_ms=%s in_use=%s releases_total=%s "
                "completion_tokens=%s",
                request_id,
                request_model or "-",
                status,
                (time.perf_counter() - started) * 1000,
                round(queue_wait_ms, 1) if queue_wait_ms is not None else "-",
                queue.get("in_use", "-"),
                queue.get("releases_total", "-"),
                completion_tokens if completion_tokens is not None else "-",
            )
        except Exception:  # noqa: BLE001 - logging must never fail a request
            return

    def _finish(
        status: str,
        usage: dict[str, Any] | None = None,
        error: str | None = None,
        *,
        completed: bool = True,
        queue_wait_ms: float | None = None,
    ) -> None:
        if monitor_probe or not request_counted:
            return
        final_status = (
            "cancelled"
            if status == "cancelled" or status == "ok" and not completed
            else status
        )
        _log_release(final_status, usage, queue_wait_ms)
        if final_status == "cancelled":
            for counter in counters:
                counter.record_cancel(
                    stream=is_stream,
                    duration_s=time.perf_counter() - started,
                )
            return
        ptok, ctok, rtok = _usage_tokens(usage)
        router_stream = is_stream and getattr(backend, "is_router", False)
        completion_known = (
            isinstance(usage, dict) and "completion_tokens" in usage
        )
        # A non-stream completion already includes its prompt tokens. Ordinary
        # streams recorded prompt/reasoning deltas; router streams did not.
        prompt_tokens = ptok if not is_stream or router_stream else 0
        reasoning_tokens = rtok if not is_stream or router_stream else 0
        for counter in counters:
            counter.record_end(
                stream=is_stream,
                status=status,
                duration_s=time.perf_counter() - started,
                ttft_s=first_token_s if completed else None,
                request_completion_tokens=ctok if completion_known else None,
                usage_known=completion_known,
                prompt_tokens=prompt_tokens,
                completion_tokens=ctok if not is_stream or router_stream else 0,
                reasoning_tokens=reasoning_tokens,
                error=error, proxied=proxied,
            )

    try:
        backend: Backend = request.app.state.backend
        if (
            getattr(backend, "is_router", False)
            and backend.maintenance.enabled
            and not backend_probe(request)
        ):
            raise OpenAIError(
                "Router is in maintenance mode; new business requests are paused",
                status_code=503,
                code="router_maintenance",
                headers={"Retry-After": "5"},
            )
        _check_auth(request)
        try:
            body = await request.json()
        except json.JSONDecodeError as exc:
            raise InvalidRequest(f"invalid JSON body: {exc}") from exc
        if not isinstance(body, dict):
            raise InvalidRequest("request body must be a JSON object")
        try:
            req = ChatRequest.model_validate(body)
        except ValidationError as exc:
            raise InvalidRequest(f"invalid request: {exc.errors()}") from exc
        validate_request(req, allow_structured=req.model.startswith("openai/"))
        request_model = req.model
        monitor_probe = backend_probe(request)
        is_stream = bool(req.stream)
        backend: Backend = request.app.state.backend
        if getattr(backend, "is_router", False) and not monitor_probe:
            if not backend.maintenance.admit(metrics, stream=is_stream):
                raise OpenAIError(
                    "Router is in maintenance mode; new business requests are paused",
                    status_code=503,
                    code="router_maintenance",
                    headers={"Retry-After": "5"},
                )
            request_counted = True
        elif not monitor_probe:
            for counter in counters:
                counter.record_start(stream=is_stream)
            request_counted = True

        log.info(
            "chat request %s model=%s stream=%s messages=%d tools=%d",
            request_id,
            req.model,
            req.stream,
            len(req.messages),
            len(req.tools or []),
        )

        if getattr(backend, "is_router", False):
            is_stream = bool(req.stream)
            options = dict(
                started=started,
                session=request.headers.get("x-opencode-session"),
                race_canary=None if monitor_probe
                else request.headers.get("x-nim-race-canary") == "1",
                request_id=request_id,
            )
            if req.model.startswith("proxied/"):
                proxy = request.app.state.model_proxy
                operation = tracked_task(proxy.chat(body, **options))
                disconnected = False
                try:
                    while not operation.done():
                        if await request.is_disconnected():
                            disconnected = True
                            break
                        await asyncio.wait({operation}, timeout=_OPEN_STREAM_POLL_INTERVAL)
                    if disconnected:
                        await _cancel_proxy_open(operation)
                        _finish("cancelled", completed=False)
                        # The peer is gone. Finish ASGI normally so uvicorn does
                        # not log an application failure for a client abort.
                        return JSONResponse(None, status_code=499)
                    response = await operation
                except asyncio.CancelledError:
                    await _cancel_proxy_open(operation)
                    _finish("cancelled", completed=False)
                    raise
            else:
                response = await backend.proxy_chat(body, **options)
            if is_stream:
                if isinstance(response, StreamingResponse):
                    original_stream = response.body_iterator
                    proxy_usage = getattr(response, "proxy_usage", None)
                    settled = False

                    def settle_undelivered():
                        # Sending headers can fail before tracked_stream starts.
                        if not settled:
                            _finish("cancelled", completed=False)

                    if isinstance(response, ProxyStream):
                        response.on_close = settle_undelivered

                    async def tracked_stream():
                        nonlocal first_token_s, settled
                        error_text = None
                        final_usage = None
                        completed = False
                        cancelled = False
                        detector = SseTokenDetector()
                        sse_buffer = b""

                        def _track_sse(event: bytes) -> None:
                            nonlocal error_text, final_usage
                            sse_error, usage = observe_sse_event(event)
                            if sse_error and error_text is None:
                                error_text = sse_error
                            if usage is not None:
                                final_usage = usage

                        try:
                            async for chunk in original_stream:
                                if first_token_s is None and detector.observe(chunk):
                                    first_token_s = time.perf_counter() - started
                                sse_buffer += chunk
                                events, sse_buffer = complete_sse_events(sse_buffer)
                                for event in events:
                                    _track_sse(event)
                                yield chunk
                            if sse_buffer:
                                _track_sse(sse_buffer)
                            if first_token_s is None and detector.finish():
                                first_token_s = time.perf_counter() - started
                            completed = True
                        except (asyncio.CancelledError, GeneratorExit):
                            cancelled = True
                            raise
                        except Exception as exc:
                            error_text = f"{type(exc).__name__}: {exc}"
                            raise
                        finally:
                            if req.model.startswith("proxied/") and hasattr(original_stream, "aclose"):
                                await original_stream.aclose()
                                final_usage = proxy_usage or final_usage
                            settled = True
                            _finish(
                                "error" if error_text else "ok",
                                usage=final_usage,
                                error=error_text,
                                completed=completed and not cancelled,
                            )

                    response.body_iterator = tracked_stream()
                else:
                    _finish("error", error=f"upstream HTTP {response.status_code}")
            else:
                usage = None
                error_text = None
                raw = getattr(response, "body", None)
                if isinstance(raw, (bytes, bytearray)):
                    try:
                        result = json.loads(raw) or {}
                    except ValueError:
                        result = {}
                    if isinstance(result, dict):
                        usage = result.get("usage")
                        if result.get("error") or response.status_code >= 400:
                            error_text = json.dumps(
                                result.get("error") or result,
                                ensure_ascii=False,
                            )[:500]
                if error_text is None and response.status_code >= 400:
                    error_text = f"HTTP {response.status_code}"
                _finish(
                    "error" if error_text else "ok",
                    usage=usage,
                    error=error_text,
                )
            return response

        if not req.stream:
            timings: dict[str, Any] = {}
            result = await backend.complete(req, timings=timings)
            _finish(
                "ok", usage=result.get("usage"),
                queue_wait_ms=timings.get("queue_ms"),
            )
            return JSONResponse(result, headers={"x-request-id": request_id})

        probe_timing: dict[str, Any] | None = None
        if monitor_probe:
            probe_timing = {}
            request.app.state.probe_timings[request_id] = probe_timing
        try:
            handle = await _open_stream_until_disconnect(
                request, backend, req, timings=probe_timing,
            )
        except asyncio.CancelledError:
            # The client disconnected before any response headers. The
            # response-body cleanup will never run, so settle the request
            # here; the helper already released the backend slot.
            state_timings = (
                json.dumps(probe_timing, separators=(",", ":"), sort_keys=True)
                if probe_timing else "-"
            )
            log.info(
                "pre-header disconnect request_id=%s model=%s elapsed_ms=%.1f "
                "stage_timings=%s",
                request_id,
                req.model,
                (time.perf_counter() - started) * 1000,
                state_timings,
            )
            _finish("cancelled", completed=False)
            raise
        finally:
            if probe_timing is not None:
                # Keep aborted/failed stages briefly: the router times out
                # before receiving headers and then reads /metrics.
                probe_timing["_expires_ts"] = time.time() + 10

        handle_timings = getattr(handle, "timings", None)
        stream_queue_ms: float | None = None
        if isinstance(handle_timings, dict) and handle_timings.get("queue_ms") is not None:
            try:
                stream_queue_ms = float(handle_timings["queue_ms"])
            except (TypeError, ValueError):
                stream_queue_ms = None

        async def event_stream():
            nonlocal first_token_s
            error_text: str | None = None
            completed = False
            cancelled = False
            seen_ptok = seen_ctok = seen_rtok = 0

            def _track_usage() -> None:
                nonlocal seen_ptok, seen_ctok, seen_rtok
                if monitor_probe:
                    return
                ptok, ctok, rtok = _usage_tokens(handle.usage)
                if (ptok, ctok, rtok) != (seen_ptok, seen_ctok, seen_rtok):
                    for counter in counters:
                        counter.record_tokens(
                            prompt_delta=max(0, ptok - seen_ptok),
                            completion_delta=max(0, ctok - seen_ctok),
                            reasoning_delta=max(0, rtok - seen_rtok),
                        )
                    seen_ptok, seen_ctok, seen_rtok = ptok, ctok, rtok

            try:
                async for chunk in handle.chunks():
                    if first_token_s is None and payload_has_token(chunk):
                        first_token_s = time.perf_counter() - started
                    _track_usage()
                    yield sse_event(chunk)
                yield "data: [DONE]\n\n"
                completed = True
            except (asyncio.CancelledError, GeneratorExit):
                cancelled = True
                raise
            except Exception as exc:
                # Headers are already sent; close the stream and log.
                error_text = f"{type(exc).__name__}: {exc}"
                log.exception("stream failed for %s", request_id)
            finally:
                _track_usage()
                await handle.close()
                _finish(
                    "error" if error_text else "ok",
                    usage=handle.usage,
                    error=error_text,
                    completed=completed and not cancelled,
                    queue_wait_ms=stream_queue_ms,
                )

        response_headers = {
            "x-request-id": request_id,
            "cache-control": "no-cache",
            "x-accel-buffering": "no",
            "connection": "keep-alive",
        }
        # Probe-only timing diagnostics. The values contain no prompt data
        # and are emitted before the SSE body starts.
        timings = getattr(handle, "timings", None)
        if timings:
            response_headers["x-nim-timings"] = json.dumps(
                timings, separators=(",", ":"), sort_keys=True,
            )
        return StreamingResponse(
            event_stream(),
            media_type="text/event-stream",
            headers=response_headers,
        )
    except OpenAIError as exc:
        _finish("error", error=str(exc))
        return _error_response(exc, request_id)
    except Exception:
        log.exception("chat endpoint failed for %s", request_id)
        _finish("error", error="internal server error")
        exc = OpenAIError("internal server error")
        return _error_response(exc, request_id)


def _loopback_client(request: Request) -> bool:
    """True only for a direct socket peer on loopback.

    The server runs with ProxyHeaders disabled (see __main__), so the ASGI
    client is the real peer and forwarding headers cannot spoof it.
    """
    import ipaddress

    client = request.scope.get("client")
    host = client[0] if client else ""
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _loopback_name(value: str) -> bool:
    import ipaddress

    try:
        return ipaddress.ip_address(value).is_loopback
    except ValueError:
        return value.lower() == "localhost"


def _request_host(request: Request) -> str:
    """Parse Host without confusing IPv6 brackets, ports or userinfo."""
    from urllib.parse import urlsplit

    try:
        return urlsplit("//" + request.headers.get("host", "")).hostname or ""
    except ValueError:
        return ""


def _maintenance_control_allowed(request: Request) -> str | None:
    if not _loopback_client(request) or not _loopback_name(_request_host(request)):
        return "direct loopback client and Host required"
    fetch_site = request.headers.get("sec-fetch-site", "").lower()
    if fetch_site in {"cross-site", "same-site"}:
        return "cross-origin control request refused"
    origin = request.headers.get("origin", "")
    if origin:
        from urllib.parse import urlsplit

        try:
            parsed = urlsplit(origin)
            origin_host = parsed.hostname or ""
            origin_port = parsed.port or (443 if parsed.scheme == "https" else 80)
            request_port = request.url.port or (443 if request.url.scheme == "https" else 80)
            same_origin = (
                parsed.scheme == request.url.scheme
                and _loopback_name(origin_host)
                and origin_port == request_port
                and not parsed.username and not parsed.password
                and parsed.path in {"", "/"} and not parsed.query and not parsed.fragment
            )
        except ValueError:
            same_origin = False
        if not same_origin:
            return "cross-origin control request refused"
    if request.method == "POST":
        content_type = request.headers.get("content-type", "").split(";")[0].strip().lower()
        if content_type != "application/json":
            return "application/json required"
        if request.headers.get("sec-fetch-mode", "").lower() == "no-cors":
            return "browser no-cors control request refused"
    return None


async def maintenance_control_endpoint(request: Request) -> JSONResponse:
    """Loopback + same-origin + JSON-only Router maintenance control."""
    refused = _maintenance_control_allowed(request)
    if refused is not None:
        return JSONResponse({"ok": False, "error": refused}, 403)
    backend = _router_for_settings(request)
    if isinstance(backend, JSONResponse):
        return backend
    state = backend.maintenance
    if request.method == "GET":
        return JSONResponse(state.snapshot(), headers={"cache-control": "no-store"})
    try:
        payload = await request.json()
    except (json.JSONDecodeError, UnicodeDecodeError):
        return JSONResponse({"ok": False, "error": "invalid JSON"}, 400)
    if not isinstance(payload, dict):
        return JSONResponse({"ok": False, "error": "object required"}, 400)
    if set(payload) != {"enabled"} or not isinstance(payload.get("enabled"), bool):
        return JSONResponse(
            {"ok": False, "error": "exactly one boolean enabled field required"}, 400,
        )
    try:
        snapshot = state.set_enabled(payload["enabled"])
    except OpenAIError as exc:
        return _error_response(exc, uuid.uuid4().hex)
    return JSONResponse(snapshot, headers={"cache-control": "no-store"})


async def lifecycle_control_endpoint(request: Request) -> JSONResponse:
    backend: Backend = request.app.state.backend
    if not getattr(backend, "is_router", False):
        return JSONResponse({"ok": False, "error": "router backend required"}, 400)
    try:
        payload = await request.json()
    except json.JSONDecodeError:
        return JSONResponse({"ok": False, "error": "invalid JSON"}, 400)
    if not isinstance(payload, dict):
        return JSONResponse({"ok": False, "error": "object required"}, 400)
    try:
        backend.apply_lifecycle(payload)
    except (TypeError, ValueError) as exc:
        return JSONResponse({"ok": False, "error": str(exc)}, 400)
    return JSONResponse(
        {"ok": True, "lifecycle": backend.lifecycle_snapshot()},
        headers={"cache-control": "no-store"},
    )


def _router_for_settings(request: Request) -> Backend | JSONResponse:
    backend: Backend = request.app.state.backend
    if not getattr(backend, "is_router", False):
        return JSONResponse({"ok": False, "error": "router backend required"}, 400)
    return backend



async def model_proxy_endpoint(request: Request) -> JSONResponse:
    denied = _maintenance_control_allowed(request)
    if denied:
        return JSONResponse({"error": denied}, 403)
    backend = _router_for_settings(request)
    if isinstance(backend, JSONResponse):
        return backend
    try:
        data = await request.json() if request.method == "POST" else None
        if isinstance(data, dict) and data.get("action") == "test" and backend.maintenance.enabled:
            return JSONResponse({"error": "维护期间无法测试"}, 503)
        proxy = request.app.state.model_proxy
        if request.method == "GET" and "window" in request.query_params:
            result = await proxy.dashboard(int(request.query_params["window"]))
        else:
            result = await proxy.control(data)
        return JSONResponse(result, headers={"cache-control": "no-store"})
    except (ValueError, TypeError, KeyError) as exc:
        return JSONResponse({"error": str(exc)}, 400)
    except OSError:
        return JSONResponse({"error": "无法保存代理配置"}, 500)
    except OpenAIError as exc:
        return _error_response(exc, _request_id(request))


async def nim_settings_endpoint(request: Request) -> JSONResponse:
    """Read or mutate NIM provider settings; snapshots never include keys."""
    backend = _router_for_settings(request)
    if isinstance(backend, JSONResponse):
        return backend
    if request.method == "GET":
        return JSONResponse(
            backend.nim_settings_snapshot(), headers={"cache-control": "no-store"},
        )
    try:
        payload = await request.json()
    except (json.JSONDecodeError, UnicodeDecodeError):
        return JSONResponse({"ok": False, "error": "invalid JSON"}, 400)
    if not isinstance(payload, dict):
        return JSONResponse({"ok": False, "error": "object required"}, 400)
    try:
        snapshot = await backend.update_nim_settings(payload)
    except OpenAIError as exc:
        return _error_response(exc, uuid.uuid4().hex)
    except OSError:
        log.exception("cannot persist NIM provider settings")
        return _error_response(OpenAIError(
            "cannot persist NIM provider settings; previous configuration retained",
            status_code=500, code="settings_persistence_failed",
        ), uuid.uuid4().hex)
    except TimeoutError:
        return _error_response(OpenAIError(
            "NIM model catalog sync timed out; previous configuration retained",
            status_code=504, code="catalog_sync_failed",
        ), uuid.uuid4().hex)
    return JSONResponse(snapshot, headers={"cache-control": "no-store"})


async def nim_test_endpoint(request: Request) -> JSONResponse:
    return await _nim_test_endpoint(request, key_test=False)


async def nim_test_key_endpoint(request: Request) -> JSONResponse:
    return await _nim_test_endpoint(request, key_test=True)


async def _nim_test_endpoint(request: Request, *, key_test: bool) -> JSONResponse:
    backend = _router_for_settings(request)
    if isinstance(backend, JSONResponse):
        return backend
    try:
        payload = await request.json()
    except (json.JSONDecodeError, UnicodeDecodeError):
        return JSONResponse({"ok": False, "error": "invalid JSON"}, 400)
    if not isinstance(payload, dict):
        return JSONResponse({"ok": False, "error": "object required"}, 400)
    try:
        result = await (
            backend.test_nim_key(payload) if key_test
            else backend.test_nim_model(payload)
        )
    except OpenAIError as exc:
        return _error_response(exc, uuid.uuid4().hex)
    return JSONResponse(result, headers={"cache-control": "no-store"})


async def opencode_go_settings_endpoint(request: Request) -> JSONResponse:
    """Read or mutate the dashboard-owned Go config without exposing its key."""
    backend = _router_for_settings(request)
    if isinstance(backend, JSONResponse):
        return backend
    if request.method == "GET":
        return JSONResponse(
            backend.opencode_go_settings_snapshot(),
            headers={"cache-control": "no-store"},
        )
    try:
        payload = await request.json()
    except (json.JSONDecodeError, UnicodeDecodeError):
        return JSONResponse({"ok": False, "error": "invalid JSON"}, 400)
    if not isinstance(payload, dict):
        return JSONResponse({"ok": False, "error": "object required"}, 400)
    try:
        snapshot = await backend.update_opencode_go_settings(payload)
    except OpenAIError as exc:
        return _error_response(exc, uuid.uuid4().hex)
    except OSError:
        log.exception("cannot persist OpenCode Go settings")
        exc = OpenAIError(
            "cannot persist OpenCode Go settings; previous configuration retained",
            status_code=500,
            code="settings_persistence_failed",
        )
        return _error_response(exc, uuid.uuid4().hex)
    return JSONResponse(snapshot, headers={"cache-control": "no-store"})


async def playground_race_settings_endpoint(request: Request) -> JSONResponse:
    """Read or mutate per-model manual Playground request racing."""
    backend = _router_for_settings(request)
    if isinstance(backend, JSONResponse):
        return backend
    if request.method == "GET":
        return JSONResponse(
            backend.playground_race_settings_snapshot(),
            headers={"cache-control": "no-store"},
        )
    try:
        payload = await request.json()
    except (json.JSONDecodeError, UnicodeDecodeError):
        return JSONResponse({"ok": False, "error": "invalid JSON"}, 400)
    if not isinstance(payload, dict):
        return JSONResponse({"ok": False, "error": "object required"}, 400)
    try:
        snapshot = await backend.update_playground_race_settings(payload)
    except OpenAIError as exc:
        return _error_response(exc, uuid.uuid4().hex)
    except OSError:
        log.exception("cannot persist Playground race settings")
        exc = OpenAIError(
            "cannot persist Playground race settings; previous configuration retained",
            status_code=500,
            code="settings_persistence_failed",
        )
        return _error_response(exc, uuid.uuid4().hex)
    return JSONResponse(snapshot, headers={"cache-control": "no-store"})


async def opencode_go_test_endpoint(request: Request) -> JSONResponse:
    """Run one explicit connectivity test without exposing the Go key."""
    backend = _router_for_settings(request)
    if isinstance(backend, JSONResponse):
        return backend
    try:
        payload = await request.json()
    except (json.JSONDecodeError, UnicodeDecodeError):
        return JSONResponse({"ok": False, "error": "invalid JSON"}, 400)
    if not isinstance(payload, dict):
        return JSONResponse({"ok": False, "error": "object required"}, 400)
    try:
        result = await backend.test_opencode_go_model(payload)
    except OpenAIError as exc:
        return _error_response(exc, uuid.uuid4().hex)
    return JSONResponse(result, headers={"cache-control": "no-store"})


async def _json_object_or_error(
    request: Request,
) -> dict[str, Any] | JSONResponse:
    try:
        payload = await request.json()
    except (json.JSONDecodeError, UnicodeDecodeError):
        return JSONResponse({"ok": False, "error": "invalid JSON"}, 400)
    if not isinstance(payload, dict):
        return JSONResponse({"ok": False, "error": "object required"}, 400)
    return payload


async def openai_settings_endpoint(request: Request) -> JSONResponse:
    """Read or mutate dashboard-managed OpenAI provider settings."""
    backend = _router_for_settings(request)
    if isinstance(backend, JSONResponse):
        return backend
    if request.method == "GET":
        return JSONResponse(
            backend.openai_settings_snapshot(),
            headers={"cache-control": "no-store"},
        )
    payload = await _json_object_or_error(request)
    if isinstance(payload, JSONResponse):
        return payload
    try:
        snapshot = await backend.update_openai_settings(payload)
    except OpenAIError as exc:
        return _error_response(exc, uuid.uuid4().hex)
    except OSError:
        log.exception("cannot persist OpenAI provider settings")
        exc = OpenAIError(
            "cannot persist OpenAI provider settings; previous configuration retained",
            status_code=500,
            code="settings_persistence_failed",
        )
        return _error_response(exc, uuid.uuid4().hex)
    return JSONResponse(snapshot, headers={"cache-control": "no-store"})


async def openai_test_endpoint(request: Request) -> JSONResponse:
    backend = _router_for_settings(request)
    if isinstance(backend, JSONResponse):
        return backend
    payload = await _json_object_or_error(request)
    if isinstance(payload, JSONResponse):
        return payload
    try:
        result = await backend.test_openai_model(payload)
    except OpenAIError as exc:
        return _error_response(exc, uuid.uuid4().hex)
    return JSONResponse(result, headers={"cache-control": "no-store"})


async def openai_oauth_start_endpoint(request: Request) -> JSONResponse:
    backend = _router_for_settings(request)
    if isinstance(backend, JSONResponse):
        return backend
    if request.method == "POST":
        raw = await request.body()
        if raw.strip():
            try:
                payload = json.loads(raw)
            except (json.JSONDecodeError, UnicodeDecodeError):
                return JSONResponse({"ok": False, "error": "invalid JSON"}, 400)
            if not isinstance(payload, dict):
                return JSONResponse({"ok": False, "error": "object required"}, 400)
    try:
        result = await backend.start_openai_oauth()
    except OpenAIError as exc:
        return _error_response(exc, uuid.uuid4().hex)
    return JSONResponse(result, headers={"cache-control": "no-store"})


async def openai_oauth_complete_endpoint(request: Request) -> JSONResponse:
    backend = _router_for_settings(request)
    if isinstance(backend, JSONResponse):
        return backend
    payload = await _json_object_or_error(request)
    if isinstance(payload, JSONResponse):
        return payload
    try:
        snapshot = await backend.complete_openai_oauth(payload)
    except OpenAIError as exc:
        return _error_response(exc, uuid.uuid4().hex)
    except OSError:
        log.exception("cannot persist OpenAI credentials")
        exc = OpenAIError(
            "cannot persist OpenAI credentials",
            status_code=500,
            code="oauth_persistence_failed",
        )
        return _error_response(exc, uuid.uuid4().hex)
    return JSONResponse(snapshot, headers={"cache-control": "no-store"})


async def openai_oauth_logout_endpoint(request: Request) -> JSONResponse:
    backend = _router_for_settings(request)
    if isinstance(backend, JSONResponse):
        return backend
    try:
        snapshot = await backend.logout_openai()
    except OpenAIError as exc:
        return _error_response(exc, uuid.uuid4().hex)
    return JSONResponse(snapshot, headers={"cache-control": "no-store"})


def _oauth_callback_html(ok: bool, message: str) -> HTMLResponse:
    title = "OpenAI 登录成功" if ok else "OpenAI 登录失败"
    body = (
        "<!DOCTYPE html><html lang=\"zh-CN\"><head><meta charset=\"utf-8\">"
        f"<title>{title}</title></head>"
        "<body style=\"font-family:sans-serif;padding:32px;background:#0d1117;"
        "color:#e6edf3\"><h1>" + title + "</h1><p>" + html.escape(message)
        + "</p><p>请返回看板设置页查看状态。</p></body></html>"
    )
    return HTMLResponse(body, status_code=200 if ok else 400)


async def openai_oauth_callback_endpoint(request: Request) -> HTMLResponse:
    """Browser redirect target when the callback URL goes through intercept."""
    backend = _router_for_settings(request)
    if isinstance(backend, JSONResponse):
        return _oauth_callback_html(False, "router backend required")
    try:
        await backend.complete_openai_oauth_callback(dict(request.query_params))
    except OpenAIError as exc:
        return _oauth_callback_html(False, exc.message)
    except Exception:  # noqa: BLE001 - callback page must stay readable
        log.exception("OpenAI OAuth callback failed")
        return _oauth_callback_html(False, "OpenAI login failed")
    return _oauth_callback_html(True, "OpenAI 账号已登录，可关闭此窗口。")


async def index_endpoint(request: Request) -> JSONResponse:
    cfg: Config = request.app.state.cfg
    return JSONResponse(
        {
            "name": "nim-openai",
            "backend": cfg.backend,
            "model": cfg.public_model if cfg.backend == "playground" else cfg.nim_model,
            "endpoints": [
                "/v1/models",
                "/v1/chat/completions",
                "/healthz",
                "/health",
                "/control/lifecycle",
                "/control/maintenance",
                "/control/nim/settings",
                "/control/nim/test",
                "/control/nim/test-key",
                "/control/opencode-go/settings",
                "/control/opencode-go/test",
                "/control/openai/settings",
                "/control/openai/test",
                "/control/openai/oauth/start",
                "/control/openai/oauth/complete",
                "/control/openai/oauth/logout",
                "/oauth/openai/callback",
                "/control/playground-race/settings",
                "/openapi.json",
                "/docs",
                "/redoc",
            ],
        }
    )


async def openapi_endpoint(request: Request) -> JSONResponse:
    return JSONResponse(
        request.app.state.openapi,
        headers={"cache-control": "no-cache"},
    )


SWAGGER_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>nim-openai — API docs</title>
  <link rel="stylesheet" href="https://unpkg.com/swagger-ui-dist@5/swagger-ui.css">
  <style>
    html { box-sizing: border-box; overflow-y: scroll; }
    *, *::before, *::after { box-sizing: inherit; }
    body { margin: 0; background: #fafafa; }
    .topbar { display: none; }
  </style>
</head>
<body>
  <div id="swagger-ui"></div>
  <script src="https://unpkg.com/swagger-ui-dist@5/swagger-ui-bundle.js"></script>
  <script>
    window.ui = SwaggerUIBundle({
      url: "/openapi.json",
      dom_id: "#swagger-ui",
      deepLinking: true,
      persistAuthorization: true,
      displayRequestDuration: true,
      tryItOutEnabled: true,
      filter: true,
      presets: [SwaggerUIBundle.presets.apis],
      layout: "BaseLayout"
    });
  </script>
</body>
</html>
"""

REDOC_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>nim-openai — API reference</title>
  <style>body { margin: 0; padding: 0; }</style>
</head>
<body>
  <redoc spec-url="/openapi.json"></redoc>
  <script src="https://cdn.redoc.ly/redoc/latest/breadcrumb/redoc.standalone.js"></script>
</body>
</html>
"""


async def docs_endpoint(request: Request) -> HTMLResponse:
    return HTMLResponse(SWAGGER_HTML)


async def redoc_endpoint(request: Request) -> HTMLResponse:
    return HTMLResponse(REDOC_HTML)


async def metrics_endpoint(request: Request) -> JSONResponse:
    metrics: Metrics = request.app.state.metrics
    payload = metrics.snapshot()
    backend = request.app.state.backend
    if getattr(backend, "is_router", False):
        payload["routing"] = backend.routing_metrics()
        payload["maintenance"] = backend.maintenance.snapshot()
    else:
        payload["direct"] = request.app.state.direct_metrics.snapshot()
    # Local wrapper admission state: slots in use and requests waiting for one.
    queue_snapshot = getattr(backend, "queue_snapshot", None)
    if callable(queue_snapshot):
        payload["queue"] = queue_snapshot()
    # In-flight monitor-probe stages. This lets the router report CAPTCHA
    # timing even when the upstream never returns response headers.
    stages = []
    now = time.time()
    active_timings = request.app.state.probe_timings
    for request_id, timing in list(active_timings.items()):
        expires = timing.get("_expires_ts")
        if expires is not None and float(expires) < now:
            active_timings.pop(request_id, None)
            continue
        item = {
            key: float(timing[key])
            for key in ("wake_ms", "queue_ms", "captcha_ms", "upstream_headers_ms")
            if key in timing
        }
        started = timing.get("upstream_wait_started_ts")
        if started is not None:
            item["upstream_headers_ms"] = round(
                max(0.0, now - float(started)) * 1000, 1
            )
        stages.append(item)
    proof = evidence(request.app.state.drain_role)
    if proof and "routing" in payload:
        proof["drain"]["wrappers"] = {
            name: int(entry["port"]) for name, entry in backend.instances.items()
        }
        gauges = payload["routing"]["inflight"]
        for name in backend.instances:
            gauges.setdefault(name, 0)
    payload.update(proof)
    payload["probe_timings"] = stages
    return JSONResponse(payload)


async def request_metric_events_endpoint(request: Request) -> JSONResponse:
    metrics: Metrics = request.app.state.metrics
    try:
        since = max(0, int(request.query_params.get("since", "0")))
    except ValueError:
        return JSONResponse({"ok": False, "error": "invalid since"}, status_code=400)
    return JSONResponse(metrics.request_metric_events(since))


async def usage_events_endpoint(request: Request) -> JSONResponse:
    backend = request.app.state.backend
    log = getattr(backend, "usage_events", None)
    if log is None:
        return JSONResponse({"ok": False, "error": "not a router"}, status_code=404)
    try:
        since = max(0, int(request.query_params.get("since", "0")))
    except ValueError:
        return JSONResponse({"ok": False, "error": "invalid since"}, status_code=400)
    return JSONResponse(log.snapshot(since))


def create_app(cfg: Config, backend: Backend | None = None) -> Starlette:
    if backend is None:
        backend = build_backend(cfg)
    if getattr(backend, "is_router", False) and not hasattr(backend, "maintenance"):
        # Test/custom Router implementations get the same isolated control state.
        from .maintenance import MaintenanceState

        backend.maintenance = MaintenanceState(cfg.router_maintenance_state)

    @asynccontextmanager
    async def lifespan(app: Starlette):
        log.info("backend=%s model=%s", cfg.backend, cfg.model)
        freezer = getattr(backend, "_freezer", None)
        task: asyncio.Task[None] | None = None
        if freezer is not None:
            task = asyncio.create_task(freezer.watchdog())
        startup = getattr(backend, "startup", None)
        if startup is not None:
            await startup()
        try:
            yield
        finally:
            if task is not None:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
            app.state.model_proxy.history.close()
            await backend.close()

    app = Starlette(
        routes=[
            Route("/", index_endpoint, methods=["GET"]),
            Route("/control/model-proxy", model_proxy_endpoint, methods=["GET", "POST"]),
            Route("/v1/models", models_endpoint, methods=["GET"]),
            Route("/v1/chat/completions", chat_endpoint, methods=["POST"]),
            Route("/healthz", health_endpoint, methods=["GET"]),
            Route("/health", health_endpoint, methods=["GET"]),
            Route("/metrics", metrics_endpoint, methods=["GET"]),
            Route("/request-metric-events", request_metric_events_endpoint, methods=["GET"]),
            Route("/usage-events", usage_events_endpoint, methods=["GET"]),
            Route("/control/lifecycle", lifecycle_control_endpoint, methods=["POST"]),
            Route(
                "/control/maintenance", maintenance_control_endpoint,
                methods=["GET", "POST"],
            ),
            Route("/control/nim/settings", nim_settings_endpoint, methods=["GET", "POST"]),
            Route("/control/nim/test", nim_test_endpoint, methods=["POST"]),
            Route("/control/nim/test-key", nim_test_key_endpoint, methods=["POST"]),
            Route(
                "/control/opencode-go/settings",
                opencode_go_settings_endpoint,
                methods=["GET", "POST"],
            ),
            Route(
                "/control/opencode-go/test",
                opencode_go_test_endpoint,
                methods=["POST"],
            ),
            Route(
                "/control/openai/settings",
                openai_settings_endpoint,
                methods=["GET", "POST"],
            ),
            Route("/control/openai/test", openai_test_endpoint, methods=["POST"]),
            Route(
                "/control/openai/oauth/start",
                openai_oauth_start_endpoint,
                methods=["POST"],
            ),
            Route(
                "/control/openai/oauth/complete",
                openai_oauth_complete_endpoint,
                methods=["POST"],
            ),
            Route(
                "/control/openai/oauth/logout",
                openai_oauth_logout_endpoint,
                methods=["POST"],
            ),
            Route(
                "/oauth/openai/callback",
                openai_oauth_callback_endpoint,
                methods=["GET"],
            ),
            Route(
                "/control/playground-race/settings",
                playground_race_settings_endpoint,
                methods=["GET", "POST"],
            ),
            Route("/openapi.json", openapi_endpoint, methods=["GET"]),
            Route("/docs", docs_endpoint, methods=["GET"]),
            Route("/redoc", redoc_endpoint, methods=["GET"]),
        ],
        lifespan=lifespan,
    )
    app.state.drain_role = "router" if getattr(backend, "is_router", False) else "wrapper"
    app.add_middleware(Barrier, role=app.state.drain_role)
    app.state.cfg = cfg
    app.state.backend = backend
    app.state.model_proxy = ModelProxy(backend, cfg.model_proxy_file if getattr(backend, "is_router", False) else None)
    app.state.metrics = Metrics()
    app.state.direct_metrics = Metrics()
    app.state.probe_timings = {}
    app.state.openapi = build_openapi(cfg)
    return app
