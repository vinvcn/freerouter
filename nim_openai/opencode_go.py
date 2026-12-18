"""OpenAI-compatible forwarding for dashboard-configured OpenCode Go models.

Go credentials are a single subscription key, never a pool, and public model
names have no account alias. The provider exposes the same per-request
accounting shape as the NIM pool so router health and dashboard can reuse it.
"""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any

import httpx
from starlette.responses import JSONResponse, StreamingResponse

from .completion import SseCompletionAggregator
from .errors import OpenAIError, upstream_timeout_error
from .nim_pool import _Leaf
from .opencode_go_settings import OpenCodeGoSettings, public_model
from .probe import proxy_test, empty_measurement, measure_stream, upstream_error_text
from .request_metrics import (
    add_request_metrics,
    request_metric_sample,
    request_metrics_totals,
)
from .sse import SseTokenDetector, complete_sse_events, observe_sse_event, sse_done
from .usage_events import UsageEventLog

OPENCODE_GO_UPSTREAM = (
    "https://opencode.ai/inference/go/openai/v1/chat/completions"
)
OPENCODE_GO_USER_AGENT = "nim-openai-router/1.0"
OPENCODE_GO_SESSION_HEADER = "x-opencode-session"
_ACCOUNT_LABEL = "account-1"
_MAX_SESSION_ID = 200


def _not_found(model: str) -> OpenAIError:
    return OpenAIError(
        f"The model `{model}` does not exist.",
        status_code=404,
        error_type="invalid_request_error",
        code="model_not_found",
    )


def _valid_session(value: str | None) -> str | None:
    """Keep a supplied stable session id only when it is short and printable."""
    if not value:
        return None
    value = value.strip()
    if not value or len(value) > _MAX_SESSION_ID:
        return None
    if not all(32 <= ord(char) < 127 for char in value):
        return None
    return value


def session_id(value: str | None, body: dict[str, Any]) -> str:
    """Prefer the client session, else derive a stable non-prompt identifier."""
    supplied = _valid_session(value)
    if supplied is not None:
        return supplied
    # Import lazily: router imports this module during backend construction.
    from .router import session_key

    return f"ses_{session_key(body)}"


class OpenCodeGoBackend:
    """Forward dashboard-selected Go models with one server-side key."""

    def __init__(
        self, cfg: Any, settings: OpenCodeGoSettings,
        usage_events: UsageEventLog | None = None,
    ) -> None:
        self.cfg = cfg
        self.settings = settings
        self.usage_events = usage_events
        self._client: httpx.AsyncClient | None = None
        # Deleted models keep their counters until active streams finish, but
        # are not listed or selectable for new requests.
        self._leaves: dict[str, _Leaf] = {
            public_model(model): _Leaf() for model in settings.models
        }
        self._probe_inflight = 0

    # -- setup -----------------------------------------------------------

    @property
    def configured(self) -> bool:
        return self.settings.configured

    @property
    def public_models(self) -> list[str]:
        return [public_model(model) for model in self.settings.models]

    def ensure_models(self) -> None:
        for model in self.public_models:
            self._leaves.setdefault(model, _Leaf())

    def _get_client(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(
                trust_env=False,
                timeout=httpx.Timeout(
                    timeout=self.cfg.read_timeout,
                    connect=self.cfg.connect_timeout,
                    pool=self.cfg.connect_timeout,
                ),
            )
        return self._client

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    # -- routing ---------------------------------------------------------

    def resolve(self, model: str) -> str | None:
        """Return the public model for a Go name; None for another provider."""
        if not model.startswith("opencode-go/"):
            return None
        base = model.partition("@")[0]
        if base not in self.public_models or "@" in model or not self.configured:
            raise _not_found(model)
        return base

    def _headers(self, session: str) -> dict[str, str]:
        return {
            "authorization": f"Bearer {self.settings.api_key}",
            "user-agent": OPENCODE_GO_USER_AGENT,
            OPENCODE_GO_SESSION_HEADER: session,
        }

    # -- accounting ------------------------------------------------------

    def _record_usage(self, base: str, usage: Any) -> None:
        if not isinstance(usage, dict):
            return
        prompt = int(usage.get("prompt_tokens") or 0)
        completion = int(usage.get("completion_tokens") or 0)
        details = usage.get("prompt_tokens_details") or {}
        cached = int(details.get("cached_tokens") or 0)
        leaf = self._leaves[base]
        leaf.prompt += prompt
        leaf.completion += completion
        leaf.cached += cached
        leaf.record_direct(
            prompt_tokens_total=prompt, completion_tokens_total=completion,
            cached_tokens_total=cached,
        )

    def _commit_usage(
        self, base: str, usage: Any, *, started: float,
        first_token_s: float | None, stream: bool, status: str,
    ) -> None:
        if proxy_test.get() or not isinstance(usage, dict):
            return
        self._record_usage(base, usage)
        if self.usage_events is not None:
            self.usage_events.record(
                provider="opencode-go", model=base, account=_ACCOUNT_LABEL,
                started=started, first_token_s=first_token_s, stream=stream,
                status=status, usage=usage,
            )
        if status == "ok" and "completion_tokens" in usage:
            add_request_metrics(self._leaves[base].request_metrics, request_metric_sample(
                completion_tokens=int(usage.get("completion_tokens") or 0),
                duration_s=max(0.0, time.perf_counter() - started),
                ttft_s=first_token_s, stream=stream,
            ))

    def _record_end(
        self,
        base: str,
        *,
        ok: bool,
        error: str | None,
        ttft_s: float | None = None,
    ) -> None:
        if proxy_test.get():
            return
        leaf = self._leaves[base]
        if ok and ttft_s is not None:
            leaf.ttft_ms_total += max(0.0, ttft_s) * 1000
            leaf.ttft_samples += 1
            leaf.record_direct(ttft_ms_total=max(0.0, ttft_s) * 1000, ttft_samples_total=1)
        if not ok:
            leaf.errors += 1
            leaf.record_direct(errors_total=1)
            leaf.last_error = error or "upstream error"
            leaf.last_error_ts = time.time()

    # -- forwarding ------------------------------------------------------

    @staticmethod
    def _restore_model(result: Any, public_model: str) -> Any:
        if isinstance(result, dict) and "model" in result:
            result = dict(result)
            result["model"] = public_model
        return result

    @staticmethod
    def _restore_stream_model(chunk: bytes, public_model: str) -> bytes:
        from .router import _restore_stream_model

        return _restore_stream_model(chunk, public_model)

    @staticmethod
    def _error_headers(upstream: Any) -> dict[str, str]:
        headers = getattr(upstream, "headers", None)
        retry_after = headers.get("retry-after") if headers else None
        return {"retry-after": retry_after} if retry_after else {}

    async def _stream_error(
        self, cm: Any, upstream: Any, base: str,
    ) -> JSONResponse:
        try:
            try:
                data = await upstream.aread()
            except httpx.TimeoutException as exc:
                error = upstream_timeout_error(
                    exc,
                    read_timeout=self.cfg.read_timeout,
                    connect_timeout=self.cfg.connect_timeout,
                    stage="reading error response",
                )
                self._record_end(base, ok=False, error=str(error))
                return JSONResponse(error.to_dict(), status_code=504)
            status = upstream.status_code
            try:
                result: Any = json.loads(data)
            except ValueError:
                result = {"error": {"message": data.decode(errors="replace")[:400]}}
        finally:
            await cm.__aexit__(None, None, None)
            self._release(base)
        self._record_end(
            base,
            ok=False,
            error=upstream_error_text(result, status),
        )
        return JSONResponse(
            result, status_code=status, headers=self._error_headers(upstream),
        )

    def _release(self, base: str) -> None:
        self._leaves[base].inflight = max(0, self._leaves[base].inflight - 1)
        self._leaves[base].record_direct(inflight=-1)

    async def forward(
        self,
        body: dict[str, Any],
        base: str,
        *,
        started: float | None = None,
        session: str | None = None,
        timeout: float | None = None,
        redact_errors: bool = False,
    ) -> JSONResponse | StreamingResponse:
        """Forward one Go chat request without exposing the subscription key."""
        self.resolve(base)
        if started is None:
            started = time.perf_counter()
        leaf = self._leaves[base]
        leaf.inflight += 1
        leaf.record_direct(inflight=1, requests_total=1)
        if not proxy_test.get():
            leaf.requests += 1
        public_model = str(body.get("model") or base)
        payload = dict(body)
        payload["model"] = base.removeprefix("opencode-go/")
        headers = self._headers(session_id(session, body))
        client = self._get_client()

        aggregate = not payload.get("stream") and timeout is None
        if aggregate:
            payload["stream"] = True
            stream_options = dict(payload.get("stream_options") or {})
            stream_options["include_usage"] = True
            payload["stream_options"] = stream_options

        if payload.get("stream"):
            try:
                cm = client.stream(
                    "POST", OPENCODE_GO_UPSTREAM, json=payload, headers=headers,
                )
                upstream = await cm.__aenter__()
            except BaseException as exc:
                self._release(base)
                if isinstance(exc, httpx.TimeoutException):
                    error = upstream_timeout_error(
                        exc,
                        read_timeout=self.cfg.read_timeout,
                        connect_timeout=self.cfg.connect_timeout,
                        stage="waiting for response headers",
                    )
                    self._record_end(base, ok=False, error=str(error))
                    raise error from exc
                self._record_end(
                    base, ok=False, error=f"{type(exc).__name__}: {exc}"[:300],
                )
                raise
            if upstream.status_code >= 400:
                return await self._stream_error(cm, upstream, base)

            if aggregate:
                collector = SseCompletionAggregator(body, started=started)
                event_status = "cancelled"
                usage_attempted = False
                try:
                    result = await collector.collect(upstream)
                    result = self._restore_model(result, public_model)
                    response = JSONResponse(result)
                    usage_attempted = True
                    self._commit_usage(
                        base, collector.usage, started=started,
                        first_token_s=collector.first_token_s, stream=False,
                        status="ok",
                    )
                    self._record_end(base, ok=True, error=None)
                    event_status = "ok"
                    return response
                except Exception as exc:
                    event_status = "error"
                    if isinstance(exc, httpx.TimeoutException):
                        error = upstream_timeout_error(
                            exc,
                            read_timeout=self.cfg.read_timeout,
                            connect_timeout=self.cfg.connect_timeout,
                            stage="non-streaming response",
                        )
                        self._record_end(base, ok=False, error=str(error))
                        raise error from exc
                    error_text = str(exc) if isinstance(exc, OpenAIError) else (
                        f"{type(exc).__name__}: {exc}"[:300]
                    )
                    self._record_end(base, ok=False, error=error_text)
                    raise
                finally:
                    await cm.__aexit__(None, None, None)
                    self._release(base)
                    if not usage_attempted:
                        self._commit_usage(
                            base, collector.usage, started=started,
                            first_token_s=collector.first_token_s, stream=False,
                            status=event_status,
                        )

            async def stream():
                first_token_s: float | None = None
                detector = SseTokenDetector()
                sse_buffer = b""
                completed = False
                error_text: str | None = None
                final_usage: dict[str, Any] | None = None
                event_status = "cancelled"

                def consume(event: bytes) -> bytes:
                    nonlocal final_usage, first_token_s, error_text, completed
                    nonlocal event_status
                    if first_token_s is None and detector.observe(event):
                        first_token_s = time.perf_counter() - started
                    sse_error, usage = observe_sse_event(event)
                    if usage is not None:
                        final_usage = usage
                    if sse_error and error_text is None:
                        error_text = sse_error
                        event_status = "error"
                    if sse_done(event):
                        # Clients stop reading after [DONE]; mark the upstream
                        # complete before GeneratorExit can skip the loop tail.
                        completed = True
                    return self._restore_stream_model(event, public_model)

                try:
                    async for chunk in upstream.aiter_bytes():
                        sse_buffer += chunk
                        events, sse_buffer = complete_sse_events(sse_buffer)
                        for event in events:
                            yield consume(event)
                    if sse_buffer:
                        yield consume(sse_buffer)
                    if first_token_s is None and detector.finish():
                        first_token_s = time.perf_counter() - started
                    completed = True
                    if error_text is None:
                        event_status = "ok"
                except (asyncio.CancelledError, GeneratorExit):
                    event_status = (
                        "error" if error_text is not None
                        else "ok" if completed else "cancelled"
                    )
                    raise
                except Exception as exc:
                    error_text = f"{type(exc).__name__}: {exc}"[:300]
                    event_status = "error"
                    raise
                finally:
                    await cm.__aexit__(None, None, None)
                    self._release(base)
                    self._commit_usage(
                        base, final_usage, started=started,
                        first_token_s=first_token_s, stream=True,
                        status=event_status,
                    )
                    if error_text is not None:
                        self._record_end(base, ok=False, error=error_text)
                    elif completed:
                        self._record_end(
                            base, ok=True, error=None,
                            ttft_s=first_token_s,
                        )

            return StreamingResponse(stream(), media_type="text/event-stream")

        try:
            request_options = {} if timeout is None else {"timeout": timeout}
            response = await client.post(
                OPENCODE_GO_UPSTREAM, json=payload, headers=headers,
                **request_options,
            )
            try:
                result: Any = response.json()
            except ValueError:
                result = {"error": {"message": response.text[:400]}}
            ok = response.status_code < 400
            error = None if ok else upstream_error_text(
                result, response.status_code,
            )
            self._commit_usage(
                base, result.get("usage"), started=started,
                first_token_s=None, stream=False,
                status="ok" if ok else "error",
            )
            self._record_end(
                base,
                ok=ok,
                error=(
                    f"upstream returned HTTP {response.status_code}"
                    if redact_errors and not ok else error
                ),
            )
            return JSONResponse(
                self._restore_model(result, public_model),
                status_code=response.status_code,
                headers=(
                    self._error_headers(response)
                    if response.status_code >= 400 else {}
                ),
            )
        except httpx.TimeoutException as exc:
            error = upstream_timeout_error(
                exc,
                read_timeout=(
                    timeout if timeout is not None else self.cfg.read_timeout
                ),
                connect_timeout=self.cfg.connect_timeout,
                stage="non-streaming response",
            )
            self._record_end(
                base,
                ok=False,
                error="upstream transport failure" if redact_errors else str(error),
            )
            raise error from exc
        except Exception as exc:  # noqa: BLE001 - count then re-raise
            self._record_end(
                base,
                ok=False,
                error=(
                    "upstream transport failure" if redact_errors
                    else repr(exc)[:300]
                ),
            )
            raise
        finally:
            self._release(base)

    async def probe_model(
        self,
        model: str,
        body: dict[str, Any],
        *,
        session: str,
        timeout: float,
        max_tokens: int,
    ) -> tuple[str, dict[str, Any]]:
        """Measure one automatic route without touching business counters."""
        if not self.configured or model not in self.public_models:
            result = empty_measurement()
            result["error"] = "OpenCode Go provider or model is disabled"
            return "–", result
        payload = dict(body)
        payload["model"] = model.removeprefix("opencode-go/")
        payload["stream"] = True
        payload["max_tokens"] = max_tokens
        self._probe_inflight += 1
        try:
            result = await measure_stream(
                self._get_client(),
                url=OPENCODE_GO_UPSTREAM,
                payload=payload,
                headers=self._headers(session),
                timeout=timeout,
            )
            return _ACCOUNT_LABEL, result
        finally:
            self._probe_inflight = max(0, self._probe_inflight - 1)

    # -- reporting -------------------------------------------------------

    def _leaf_state(self, leaf: _Leaf) -> dict[str, Any]:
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
        }

    def snapshot(self) -> dict[str, Any]:
        """Metrics for the dashboard. Never includes the API key."""
        models_state: dict[str, Any] = {}
        routes = sticky = 0
        for model, leaf in self._leaves.items():
            if not self.configured or model not in self.public_models:
                continue
            account = self._leaf_state(leaf)
            models_state[model] = {
                "inflight": account["inflight"],
                "routes_total": account["routes_total"],
                "sticky_routes": account["sticky_routes"],
                "accounts": {_ACCOUNT_LABEL: account},
            }
            routes += account["routes_total"]
            sticky += account["sticky_routes"]
        return {
            "configured": self.configured,
            "accounts": 1 if self.configured else 0,
            "models": self.public_models if self.configured else [],
            "labels": {
                public_model(model): self.settings.catalog[model][0]
                for model in self.settings.models
                if model in self.settings.catalog
            },
            "routes_total": routes,
            "sticky_routes": sticky,
            "models_state": models_state,
        }

    def health(self) -> dict[str, Any]:
        """Configuration and last error only; the API is never probed here."""
        newest: tuple[float, str] | None = None
        active_models = set(self.public_models) if self.configured else set()
        for model, leaf in self._leaves.items():
            if model not in active_models or leaf.last_error_ts is None:
                continue
            if newest is None or leaf.last_error_ts > newest[0]:
                newest = (leaf.last_error_ts, leaf.last_error or "?")
        return {
            "configured": self.configured,
            "accounts": 1 if self.configured else 0,
            "models": self.public_models if self.configured else [],
            "last_error": newest[1] if newest else None,
            "last_error_age_s": (
                round(time.time() - newest[0], 1) if newest else None
            ),
        }

    def model_entries(self) -> list[dict[str, Any]]:
        if not self.configured:
            return []
        return [
            {
                "id": model,
                "object": "model",
                "created": 0,
                "owned_by": "opencode-go",
            }
            for model in self.public_models
        ]
