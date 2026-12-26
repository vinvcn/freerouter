"""Authenticated streaming measurements for unified-model health probes."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import secrets
import time
from contextvars import ContextVar
from typing import Any

import httpx

# Only the local admin test runs in this context. It never comes from a client header.
proxy_test = ContextVar("proxy_test", default=False)
# Internal dispatch only. Unlike a test, a proxy attempt uses ordinary routing,
# capacity, affinity, rate limiting and provider accounting.
proxy_attempt = ContextVar("proxy_attempt", default=False)


def wrapper_origin_headers() -> dict[str, str]:
    return {"x-nim-traffic-origin": "proxied"} if proxy_attempt.get() else {}


_PROBE_HEADER = "x-nim-monitor-probe"
_TIMING_HEADER = "x-nim-timings"
_TIMING_KEYS = (
    "wake_ms", "queue_ms", "captcha_ms", "upstream_headers_ms",
    "transport_headers_ms", "first_token_ms",
)


def empty_measurement() -> dict[str, Any]:
    """Return a complete failed/unknown measurement without estimating values."""
    return {
        "ok": False,
        "http_status": None,
        "ttft_ms": None,
        "completion_tokens": None,
        "usage": {},
        "elapsed_ms": None,
        "tps": None,
        "timings": {},
        "error": None,
    }


async def _pending_stage_timings(
    client: Any, url: str,
) -> dict[str, float]:
    """Read already-completed stages while a probe is still awaiting headers."""
    if not hasattr(client, "get"):
        return {}
    base = url.rsplit("/v1/", 1)[0]
    try:
        response = await client.get(base + "/metrics", timeout=2.0)
        payload = response.json()
        stages = payload.get("probe_timings") if isinstance(payload, dict) else None
        if not isinstance(stages, list) or not stages:
            return {}
        latest = stages[-1]
        if not isinstance(latest, dict):
            return {}
        return _timings_from_header(json.dumps(latest))
    except Exception:  # noqa: BLE001 - timing diagnostics are best effort
        return {}


def _timings_from_header(value: str | None) -> dict[str, float]:
    """Parse bounded numeric stage timings without leaking arbitrary headers."""
    if not value:
        return {}
    try:
        payload = json.loads(value)
    except (TypeError, ValueError):
        return {}
    if not isinstance(payload, dict):
        return {}
    timings: dict[str, float] = {}
    for key in _TIMING_KEYS:
        try:
            timings[key] = round(max(0.0, float(payload[key])), 1)
        except (KeyError, TypeError, ValueError):
            continue
    return timings


def _transport_error_text(exc: Exception, headers: dict[str, str]) -> str:
    """Keep useful diagnostics without reflecting request credentials to logs."""
    secrets = [
        value for key, value in headers.items()
        if key.lower() in {"authorization", _PROBE_HEADER} and value
    ]
    text = str(exc)
    for secret in secrets:
        text = text.replace(secret, "[redacted]")
        if secret.lower().startswith("bearer "):
            text = text.replace(secret[7:], "[redacted]")
    return f"{type(exc).__name__}: {text}"[:300]


def upstream_error_text(payload: Any, status: int) -> str:
    """Return a bounded human-readable upstream error for probes and NIM."""
    if isinstance(payload, dict):
        error = payload.get("error")
        if isinstance(error, dict) and error.get("message"):
            return str(error["message"])[:300]
        if isinstance(error, str):
            return error[:300]
    return f"HTTP {status}"


def probe_credential_ttl(timeout: float) -> float:
    """One issuance/validation policy for the whole stream lifetime."""
    return max(60.0, max(0.0, timeout) + 1.0)


def probe_headers(secret: str, nonce: str, *, timeout: float) -> dict[str, str]:
    """Authenticate one probe without changing its OpenAI request body."""
    if not secret:
        raise ValueError("instance has no NIM_MONITOR_PROBE_KEY")
    expires = str(int(time.time() + probe_credential_ttl(timeout)))
    signature = hmac.new(
        secret.encode(), f"{nonce}.{expires}".encode(), hashlib.sha256
    ).hexdigest()
    return {_PROBE_HEADER: f"{nonce}.{expires}.{signature}"}


def valid_probe_header(
    value: str | None,
    secret: str | None,
    *,
    max_age: float = 300.0,
    now: float | None = None,
) -> bool:
    """Validate a short-lived signed credential shared with one wrapper."""
    if not value or not secret:
        return False
    parts = value.split(".")
    if len(parts) != 3:
        return False
    nonce, expires, signature = parts
    try:
        not_after = int(expires)
    except ValueError:
        return False
    checked_at = time.time() if now is None else now
    if not nonce or not_after < checked_at or not_after > checked_at + max_age:
        return False
    expected = hmac.new(
        secret.encode(), f"{nonce}.{expires}".encode(), hashlib.sha256
    ).hexdigest()
    return secrets.compare_digest(signature, expected)


def _delta_has_token(delta: Any) -> bool:
    if not isinstance(delta, dict):
        return False
    for key in ("content", "reasoning_content", "reasoning"):
        value = delta.get(key)
        if isinstance(value, str) and value:
            return True
    tool_calls = delta.get("tool_calls")
    if not isinstance(tool_calls, list):
        return False
    for call in tool_calls:
        if not isinstance(call, dict):
            continue
        function = call.get("function")
        if isinstance(function, dict) and (
            function.get("name") or function.get("arguments")
        ):
            return True
    return False


def _consume_event(
    event: str,
    result: dict[str, Any],
    started: float,
) -> bool:
    """Consume one complete SSE event; return whether it contains [DONE]."""
    done = False
    for line in event.splitlines():
        if not line.startswith("data:"):
            continue
        raw = line[5:].strip()
        if not raw:
            continue
        if raw == "[DONE]":
            done = True
            continue
        try:
            payload = json.loads(raw)
        except ValueError:
            continue
        if isinstance(payload, dict) and payload.get("error"):
            result["error"] = upstream_error_text(
                payload, int(result.get("http_status") or 200),
            )
        usage = payload.get("usage") if isinstance(payload, dict) else None
        if isinstance(usage, dict):
            result["usage"] = dict(usage)
            if usage.get("completion_tokens") is not None:
                result["completion_tokens"] = int(usage["completion_tokens"])
        choices = payload.get("choices") if isinstance(payload, dict) else None
        if result["ttft_ms"] is not None or not isinstance(choices, list):
            continue
        if any(
            _delta_has_token(
                choice.get("delta") if isinstance(choice, dict) else None
            )
            for choice in choices
        ):
            result["ttft_ms"] = round((time.monotonic() - started) * 1000)
            headers_ms = result["timings"].get("transport_headers_ms")
            if headers_ms is not None:
                result["timings"]["first_token_ms"] = round(
                    max(0.0, result["ttft_ms"] - headers_ms), 1
                )
    return done


async def measure_stream(
    client: httpx.AsyncClient,
    *,
    url: str,
    payload: dict[str, Any],
    headers: dict[str, str],
    timeout: float,
    skip_error_body: bool = False,
    outer_deadline: bool = False,
) -> dict[str, Any]:
    """Run one streaming request and return its probe measurement.

    ``skip_error_body`` is local control state; it is deliberately not part of
    the upstream JSON body.
    """
    started = time.monotonic()
    result = empty_measurement()
    buffer = ""
    done = False

    async def consume_response() -> None:
        nonlocal buffer, done
        async with client.stream(
            "POST", url, json=payload, headers=headers, timeout=timeout,
        ) as response:
            result["http_status"] = response.status_code
            if skip_error_body and response.status_code in (401, 403, 429):
                return
            response_headers = getattr(response, "headers", None) or {}
            timing_header = response_headers.get(_TIMING_HEADER)
            if timing_header:
                result["timings"].update(_timings_from_header(timing_header))
                result["timings"]["transport_headers_ms"] = round(
                    max(0.0, time.monotonic() - started) * 1000, 1
                )
            if response.status_code < 200 or response.status_code >= 300:
                data = await response.aread()
                try:
                    body: Any = json.loads(data)
                except ValueError:
                    body = {"error": {"message": data.decode(errors="replace")[:400]}}
                result["error"] = upstream_error_text(body, response.status_code)
                return
            async for chunk in response.aiter_bytes():
                buffer += chunk.decode("utf-8", errors="replace")
                buffer = buffer.replace("\r\n", "\n")
                while "\n\n" in buffer:
                    event, buffer = buffer.split("\n\n", 1)
                    done = _consume_event(event, result, started) or done
            if buffer:
                done = _consume_event(buffer, result, started) or done

    try:
        # Router probes already time out selection and streaming together.
        # A second cancellation can interrupt HTTP/1.1 cleanup and strand
        # an ACTIVE pool slot. Standalone probes still need a total deadline.
        async with asyncio.timeout(None if outer_deadline else timeout) as deadline:
            await consume_response()
        result["ok"] = done and result.get("error") is None
        if not done and result["error"] is None:
            result["error"] = "incomplete upstream stream: missing [DONE]"
    except TimeoutError as exc:
        result["error"] = (
            f"probe exceeded total timeout of {timeout:g}s"
            if deadline.expired() else f"TimeoutError: {exc}"[:300]
        )
        result["timings"].update(
            await _pending_stage_timings(client, url)
        )
    except Exception as exc:  # noqa: BLE001 - probes report transport failures
        result["error"] = _transport_error_text(exc, headers)
    return _finish(result, started)


def _finish(result: dict[str, Any], started: float) -> dict[str, Any]:
    elapsed_s = max(time.monotonic() - started, 1e-6)
    result["elapsed_ms"] = round(elapsed_s * 1000)
    tokens = result["completion_tokens"]
    result["tps"] = round(tokens / elapsed_s, 3) if tokens is not None else None
    if result["ok"]:
        result["error"] = None
    else:
        result["tps"] = None
        result["ttft_ms"] = None
    return result
