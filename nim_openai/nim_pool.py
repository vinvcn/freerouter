"""Shared API-key pool for the official NIM endpoint.

The router loads ``NIM_API_KEYS`` (one ``.env`` line, comma separated)
and treats every key as one account. All accounts serve the same models.
Auto mode picks the least-loaded account per model and keeps a session
stuck to it for ``router_affinity_ttl_s``; ``model@account-N`` pins one
account and only rewrites the ``model`` field. Upstream errors are
forwarded verbatim — there is never a failover to another account.

Keys exist only in memory and in the ``Authorization`` header. They are
never logged and never appear in any endpoint payload; account labels
are the positional ``account-1 .. account-N``.
"""

from __future__ import annotations

import asyncio
import json
import re
import time
from pathlib import Path
from typing import Any

import httpx
from starlette.responses import JSONResponse, StreamingResponse

from .errors import OpenAIError
from .probe import empty_measurement, upstream_error_text
from .sse import SseTokenDetector, complete_sse_events, observe_sse_event, sse_done
from .usage_events import UsageEventLog

NIM_UPSTREAM = "https://integrate.api.nvidia.com/v1/chat/completions"
# deepseek-ai/deepseek-v4.1-flash reached upstream end of life on
# 2026-11-16 and was dropped by decision; add replacements here.
NIM_MODELS: tuple[str, ...] = (
    "nim/z-ai/glm-5.3-flash",
    "nim/moonshotai/kimi-k3.1-pro",
    "nim/nvidia/nemotron-3.5-super-vl-120b-a12b",
    "nim/nvidia/nemotron-3.5-lightning-30b-a3b",
    "nim/nvidia/nemotron-3-ultra-550b-a55b",
    "nim/nvidia/nemotron-3-nano-omni-30b-a3b-reasoning",
    "nim/google/gemma-4-31b-it",
    "nim/minimaxai/minimax-m3.1-flash",
    "nim/mistralai/mistral-large-4-1t-a52b",
)
NIM_UPSTREAM_MODELS: dict[str, str] = {
    model: model.removeprefix("nim/") for model in NIM_MODELS
}
NIM_MODEL_LABELS: dict[str, str] = {
    "nim/z-ai/glm-5.3-flash": "GLM 5.3 Flash",
    "nim/moonshotai/kimi-k3.1-pro": "Kimi K3.1 Pro · NIM",
    "nim/nvidia/nemotron-3.5-super-vl-120b-a12b": "Nemotron 3.5 Super VL 120B A12B",
    "nim/nvidia/nemotron-3.5-lightning-30b-a3b": "Nemotron 3.5 Lightning 30B A3B",
    "nim/nvidia/nemotron-3-ultra-550b-a55b": "Nemotron 3 Ultra 550B A55B",
    "nim/nvidia/nemotron-3-nano-omni-30b-a3b-reasoning": "Nemotron 3 Nano Omni 30B A3B Reasoning",
    "nim/google/gemma-4-31b-it": "Gemma 4 31B IT",
    "nim/minimaxai/minimax-m3.1-flash": "MiniMax M3.1 Flash",
    "nim/mistralai/mistral-large-4-1t-a52b": "Mistral Large 4 1T A52B",
}
_ACCOUNT_RE = re.compile(r"account-(\d+)")


def parse_api_keys(text: str) -> list[str]:
    """Parse the comma separated ``NIM_API_KEYS`` value; dedupe in order."""
    keys: list[str] = []
    seen: set[str] = set()
    for part in text.split(","):
        part = part.strip().strip("\"'")
        if part and part not in seen:
            seen.add(part)
            keys.append(part)
    return keys


def load_api_keys(path: str | Path) -> list[str]:
    """Read ``NIM_API_KEYS`` from an env-style file; [] when absent."""
    try:
        text = Path(path).expanduser().read_text(encoding="utf-8")
    except OSError:
        return []
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        name, _, value = line.partition("=")
        if name.strip() == "NIM_API_KEYS":
            return parse_api_keys(value)
    return []


def account_labels(count: int) -> list[str]:
    return [f"account-{i}" for i in range(1, count + 1)]


class _Leaf:
    """Counters for one (model, account) pair."""

    __slots__ = (
        "inflight",
        "prompt",
        "completion",
        "cached",
        "requests",
        "errors",
        "routes",
        "sticky",
        "ttft_ms_total",
        "ttft_samples",
        "last_error",
        "last_error_ts",
    )

    def __init__(self) -> None:
        self.inflight = 0
        self.prompt = 0
        self.completion = 0
        self.cached = 0
        self.requests = 0
        self.errors = 0
        self.routes = 0
        self.sticky = 0
        self.ttft_ms_total = 0.0
        self.ttft_samples = 0
        self.last_error: str | None = None
        self.last_error_ts: float | None = None


class NimKeyPool:
    """Route NIM API models over the configured accounts; no failover."""

    def __init__(
        self, cfg: Any, keys: list[str], usage_events: UsageEventLog | None = None
    ) -> None:
        self.cfg = cfg
        self.keys = list(keys)
        self.usage_events = usage_events
        self.accounts = account_labels(len(self.keys))
        self._client: httpx.AsyncClient | None = None
        self._select_lock = asyncio.Lock()
        self._affinity: dict[str, tuple[int, float]] = {}
        self._leaves: dict[tuple[str, int], _Leaf] = {}
        self._probe_inflight: dict[tuple[str, int], int] = {}

    # -- setup -----------------------------------------------------------

    def _get_client(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(
                trust_env=False,
                # Long streamed answers must not hit an httpx default
                # timeout, same as the Playground wrappers.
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

    def resolve(self, model: str) -> tuple[str, int | None] | None:
        """Map ``model`` / ``model@account-N`` to (base, pinned index).

        Returns None when the model does not belong to this pool, so the
        caller can fall through to Playground routing.
        """
        base, sep, pin = model.partition("@")
        if base not in NIM_MODELS:
            return None
        if not self.keys:
            raise OpenAIError(
                f"The model `{model}` does not exist.",
                status_code=404,
                error_type="invalid_request_error",
                code="model_not_found",
            )
        if not sep:
            return base, None
        matched = _ACCOUNT_RE.fullmatch(pin)
        index = int(matched.group(1)) - 1 if matched else -1
        if not 0 <= index < len(self.keys):
            raise OpenAIError(
                f"The model `{model}` does not exist.",
                status_code=404,
                error_type="invalid_request_error",
                code="model_not_found",
            )
        return base, index

    def _leaf(self, model: str, index: int) -> _Leaf:
        return self._leaves.setdefault((model, index), _Leaf())

    def _load(self, model: str, index: int, *, monitor_probe: bool) -> int:
        load = self._leaf(model, index).inflight
        if monitor_probe:
            load += self._probe_inflight.get((model, index), 0)
        return load

    def _least_loaded(self, model: str, *, monitor_probe: bool = False) -> int:
        return min(
            range(len(self.keys)),
            key=lambda i: (self._load(model, i, monitor_probe=monitor_probe), i),
        )

    async def _auto_select(
        self, model: str, session: str, *, count: bool = True
    ) -> int:
        """Reuse the sticky account for this session, else least-loaded."""
        async with self._select_lock:
            if not count:
                # A unique monitor session measures the automatic selection
                # without adding affinity or incrementing route counters.
                return self._least_loaded(model, monitor_probe=True)
            now = time.monotonic()
            ttl = self.cfg.router_affinity_ttl_s
            self._affinity = {
                key: entry
                for key, entry in self._affinity.items()
                if now - entry[1] < ttl
            }
            key = f"{model}|{session}"
            sticky = self._affinity.get(key)
            if sticky is not None:
                index = sticky[0]
                self._leaf(model, index).sticky += 1
            else:
                index = self._least_loaded(model)
                self._leaf(model, index).routes += 1
                self._affinity[key] = (index, now)
            return index

    async def probe_model(
        self,
        model: str,
        body: dict[str, Any],
        *,
        session: str,
        timeout: float,
        max_tokens: int,
    ) -> tuple[str, dict[str, Any]]:
        """Measure through automatic selection without affecting routing."""
        from .probe import measure_stream

        if not self.keys:
            result = empty_measurement()
            result["error"] = "no NIM API accounts configured"
            return "–", result
        probe_key: tuple[str, int] | None = None
        try:
            index = await self._auto_select(model, session, count=False)
            probe_key = (model, index)
            self._probe_inflight[probe_key] = (
                self._probe_inflight.get(probe_key, 0) + 1
            )
            payload = dict(body)
            payload["model"] = NIM_UPSTREAM_MODELS[model]
            payload["stream"] = True
            payload["max_tokens"] = max_tokens
            result = await measure_stream(
                self._get_client(),
                url=NIM_UPSTREAM,
                payload=payload,
                headers={"authorization": f"Bearer {self.keys[index]}"},
                timeout=timeout,
            )
            return self.accounts[index], result
        finally:
            if probe_key is not None:
                self._probe_inflight[probe_key] = max(
                    0, self._probe_inflight.get(probe_key, 0) - 1
                )

    def _session(self, body: dict[str, Any]) -> str:
        # Imported lazily: router.py imports this module at load time.
        from .router import session_key

        return session_key(body)

    # -- accounting ------------------------------------------------------

    def _release(self, model: str, index: int) -> None:
        leaf = self._leaf(model, index)
        leaf.inflight = max(0, leaf.inflight - 1)

    def _record_usage(self, model: str, index: int, usage: Any) -> None:
        if not isinstance(usage, dict):
            return
        leaf = self._leaf(model, index)
        leaf.prompt += int(usage.get("prompt_tokens") or 0)
        leaf.completion += int(usage.get("completion_tokens") or 0)
        details = usage.get("prompt_tokens_details") or {}
        leaf.cached += int(details.get("cached_tokens") or 0)

    def _commit_usage(
        self, model: str, index: int, usage: Any, *, started: float,
        first_token_s: float | None, stream: bool, status: str,
    ) -> None:
        if not isinstance(usage, dict):
            return
        self._record_usage(model, index, usage)
        if self.usage_events is not None:
            self.usage_events.record(
                provider="nim", model=model, account=self.accounts[index],
                started=started, first_token_s=first_token_s, stream=stream,
                status=status, usage=usage,
            )

    def _record_end(
        self, model: str, index: int, *, ok: bool, error: str | None,
        ttft_s: float | None = None,
    ) -> None:
        leaf = self._leaf(model, index)
        if ok and ttft_s is not None:
            leaf.ttft_ms_total += max(0.0, ttft_s) * 1000
            leaf.ttft_samples += 1
        if not ok:
            leaf.errors += 1
            leaf.last_error = error or "upstream error"
            leaf.last_error_ts = time.time()

    # -- forwarding ------------------------------------------------------

    @staticmethod
    def _restore_model(result: Any, public_model: str) -> Any:
        if isinstance(result, dict) and "model" in result:
            result = dict(result)
            result["model"] = public_model
        return result

    async def forward(
        self, body: dict[str, Any], base: str, pinned: int | None,
        *, started: float | None = None,
    ) -> JSONResponse | StreamingResponse:
        """Send one chat-completions body upstream with the account key.

        The public provider prefix is stripped for the canonical upstream
        model; responses restore the caller's public model name. ``started``
        carries the router request-entry clock when the caller has one.
        """
        if started is None:
            started = time.perf_counter()
        if pinned is None:
            index = await self._auto_select(base, self._session(body))
        else:
            index = pinned
        leaf = self._leaf(base, index)
        leaf.inflight += 1
        leaf.requests += 1
        public_model = str(body.get("model") or base)
        payload = dict(body)
        payload["model"] = NIM_UPSTREAM_MODELS[base]
        headers = {"authorization": f"Bearer {self.keys[index]}"}
        client = self._get_client()
        if payload.get("stream"):
            try:
                cm = client.stream(
                    "POST", NIM_UPSTREAM, json=payload, headers=headers
                )
                upstream = await cm.__aenter__()
            except BaseException:
                self._release(base, index)
                self._record_end(
                    base, index, ok=False, error="upstream connect failed"
                )
                raise
            if upstream.status_code >= 400:
                try:
                    data = await upstream.aread()
                    status = upstream.status_code
                    try:
                        result: Any = json.loads(data)
                    except ValueError:
                        result = {
                            "error": {
                                "message": data.decode(errors="replace")[:400]
                            }
                        }
                finally:
                    await cm.__aexit__(None, None, None)
                    self._release(base, index)
                self._record_end(
                    base,
                    index,
                    ok=False,
                    error=upstream_error_text(result, status),
                )
                return JSONResponse(
                    self._restore_model(result, public_model), status_code=status
                )

            async def stream():
                first_token_s: float | None = None
                detector = SseTokenDetector()
                completed = False
                final_usage: dict[str, Any] | None = None
                stream_error: str | None = None
                event_status = "cancelled"
                sse_buffer = b""

                def consume(event: bytes) -> bytes:
                    nonlocal final_usage, stream_error, completed, event_status
                    # Imported lazily: router.py imports this module at load time.
                    from .router import _restore_stream_model

                    error, usage = observe_sse_event(event)
                    if usage is not None:
                        final_usage = usage
                    if error and stream_error is None:
                        stream_error = error
                        event_status = "error"
                    if sse_done(event):
                        completed = True
                    return _restore_stream_model(event, public_model)

                try:
                    async for chunk in upstream.aiter_bytes():
                        if first_token_s is None and detector.observe(chunk):
                            first_token_s = time.perf_counter() - started
                        sse_buffer += chunk
                        events, sse_buffer = complete_sse_events(sse_buffer)
                        for event in events:
                            yield consume(event)
                    if sse_buffer:
                        yield consume(sse_buffer)
                    if first_token_s is None and detector.finish():
                        first_token_s = time.perf_counter() - started
                    completed = True
                    event_status = "ok"
                except (asyncio.CancelledError, GeneratorExit):
                    event_status = "ok" if completed else "cancelled"
                    raise
                except Exception as exc:
                    stream_error = f"{type(exc).__name__}: {exc}"[:300]
                    event_status = "error"
                    raise
                finally:
                    await cm.__aexit__(None, None, None)
                    self._release(base, index)
                    self._commit_usage(
                        base, index, final_usage, started=started,
                        first_token_s=first_token_s, stream=True,
                        status=event_status,
                    )
                    # Preserve the pool's existing stream error accounting;
                    # event status above distinguishes cancellation/errors.
                    self._record_end(
                        base, index, ok=True, error=None,
                        ttft_s=first_token_s if completed else None,
                    )

            return StreamingResponse(stream(), media_type="text/event-stream")
        try:
            response = await client.post(
                NIM_UPSTREAM, json=payload, headers=headers
            )
            try:
                result = response.json()
            except ValueError:
                result = {"error": {"message": response.text[:400]}}
            ok = response.status_code < 400
            self._commit_usage(
                base, index, result.get("usage"), started=started,
                first_token_s=None, stream=False,
                status="ok" if ok else "error",
            )
            self._record_end(
                base,
                index,
                ok=ok,
                error=None if ok else upstream_error_text(result, response.status_code),
            )
            return JSONResponse(
                self._restore_model(result, public_model),
                status_code=response.status_code,
            )
        except Exception as exc:  # noqa: BLE001 - count then re-raise
            self._record_end(
                base, index, ok=False, error=repr(exc)[:300],
            )
            raise
        finally:
            self._release(base, index)

    # -- reporting -------------------------------------------------------

    def _leaf_state(self, model: str, index: int) -> dict[str, Any]:
        leaf = self._leaf(model, index)
        now = time.time()
        return {
            "inflight": leaf.inflight,
            "prompt_tokens_total": leaf.prompt,
            "completion_tokens_total": leaf.completion,
            "cached_tokens_total": leaf.cached,
            "requests_total": leaf.requests,
            "errors_total": leaf.errors,
            "routes_total": leaf.routes,
            "sticky_routes": leaf.sticky,
            "ttft_ms_total": round(leaf.ttft_ms_total, 3),
            "ttft_samples_total": leaf.ttft_samples,
            "ttft_ms_avg": (
                round(leaf.ttft_ms_total / leaf.ttft_samples, 3)
                if leaf.ttft_samples else None
            ),
            "last_error": leaf.last_error,
            "last_error_age_s": (
                round(now - leaf.last_error_ts, 1)
                if leaf.last_error_ts is not None
                else None
            ),
        }

    def snapshot(self) -> dict[str, Any]:
        """Metrics for the dashboard. Never includes key material."""
        models_state: dict[str, Any] = {}
        routes = sticky = 0
        for model in NIM_MODELS:
            accounts_state = {
                label: self._leaf_state(model, index)
                for index, label in enumerate(self.accounts)
            }
            models_state[model] = {
                "inflight": sum(
                    a["inflight"] for a in accounts_state.values()
                ),
                "routes_total": sum(
                    a["routes_total"] for a in accounts_state.values()
                ),
                "sticky_routes": sum(
                    a["sticky_routes"] for a in accounts_state.values()
                ),
                "accounts": accounts_state,
            }
            routes += models_state[model]["routes_total"]
            sticky += models_state[model]["sticky_routes"]
        return {
            "configured": bool(self.keys),
            "accounts": len(self.keys),
            "models": list(NIM_MODELS),
            "routes_total": routes,
            "sticky_routes": sticky,
            "models_state": models_state,
        }

    def health(self) -> dict[str, Any]:
        """Configured accounts only — the API is never probed actively."""
        newest: tuple[float, str] | None = None
        for (model, _), leaf in self._leaves.items():
            if leaf.last_error_ts is None:
                continue
            if newest is None or leaf.last_error_ts > newest[0]:
                newest = (leaf.last_error_ts, leaf.last_error or "?")
        return {
            "configured": bool(self.keys),
            "accounts": len(self.keys),
            "models": list(NIM_MODELS),
            "last_error": newest[1] if newest else None,
            "last_error_age_s": (
                round(time.time() - newest[0], 1) if newest else None
            ),
        }

    def model_entries(self) -> list[dict[str, Any]]:
        """``/v1/models`` entries: registered models plus pinned aliases."""
        if not self.keys:
            return []
        entries: list[dict[str, Any]] = []
        for model in NIM_MODELS:
            entries.append(
                {
                    "id": model,
                    "object": "model",
                    "created": 0,
                    "owned_by": "nim-api",
                }
            )
            for label in self.accounts:
                entries.append(
                    {
                        "id": f"{model}@{label}",
                        "object": "model",
                        "created": 0,
                        "owned_by": "nim-api",
                    }
                )
        return entries
