"""Virtual models. One router event loop owns configuration and breaker transitions."""

from __future__ import annotations

import asyncio
import json
import logging
import math
import time
from contextlib import aclosing
from dataclasses import asdict, dataclass, replace
from pathlib import Path

import httpx
from pydantic import BaseModel, ConfigDict, Field, model_validator
from starlette.responses import JSONResponse, StreamingResponse

from .adapter import ChatRequest, aggregate_chunks
from .errors import OpenAIError
from .probe import proxy_attempt, proxy_test
from .proxy_metrics import ProxyHistory, ProxyRequest, bucket_step, summarize
from .sse import complete_sse_events, payload_has_token

log = logging.getLogger(__name__)


class Target(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, allow_inf_nan=False)
    model: str = Field(min_length=1)
    enabled: bool = True
    max_retries: int = Field(1, ge=0)
    retry_interval_seconds: float = Field(1, ge=0)
    failure_threshold: int = Field(3, ge=1)
    cooldown_seconds: float = Field(60, gt=0)
    first_response_timeout_seconds: float = Field(60, gt=0)


class Alias(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, allow_inf_nan=False)
    id: str = Field(pattern=r"^proxied/[^@/\s]+(/[^@/\s]+)*$")
    description: str = ""
    enabled: bool = True
    wait_budget_seconds: float = Field(180, ge=0)
    targets: list[Target] = Field(min_length=1)

    @model_validator(mode="after")
    def check_targets(self):
        names = {t.model for t in self.targets}
        if len(names) != len(self.targets) or any(
            n.startswith("proxied/") for n in names
        ):
            raise ValueError("禁止重复目标或引用其他代理")
        # OpenAI models must never sit in a multi-target failover list: a
        # failed OpenAI request may not silently switch to another provider.
        if any(n == "openai" or n.startswith("openai/") for n in names):
            raise ValueError("禁止将 openai/ 模型加入模型代理回退目标")
        return self


@dataclass
class Stats:
    requests: int = 0
    successes: int = 0
    retries: int = 0
    switches: int = 0
    trips: int = 0
    tokens: int = 0
    ttft_ms: int | None = None
    tps: float | None = None
    last_success: int | None = None
    error: str = ""

    def record_success(self, usage, elapsed):
        def count(key):
            value = usage.get(key)
            return value if type(value) is int and value >= 0 else 0

        self.successes += 1
        self.last_success = int(time.time())
        self.tokens += count("total_tokens") or count("prompt_tokens") + count(
            "completion_tokens"
        )
        self.tps = (
            round(count("completion_tokens") / max(0.001, elapsed), 2)
            if "completion_tokens" in usage
            else None
        )


@dataclass
class Health:
    failures: int = 0
    until: float = 0
    probing: bool = False
    generation: int = 0
    tripped_at: float | None = None
    missing: bool = False

    def cooldown(self, seconds, *, missing=False, trip=False):
        self.generation += 1
        now = time.monotonic()
        self.until = now + seconds
        self.missing = missing
        if trip and self.tripped_at is None:
            self.tripped_at = now

    def recovered(self, generation):
        # A response admitted before a newer cooldown cannot clear it.
        if generation != self.generation:
            return None
        elapsed = (
            time.monotonic() - self.tripped_at
            if self.probing and self.tripped_at is not None
            else None
        )
        self.tripped_at = None
        self.missing = False
        self.failures = self.until = 0
        return elapsed

    def remaining(self):
        return max(0, math.ceil(self.until - time.monotonic()))

    def status(self, target, catalog, probe, stats, limited):
        if not target.enabled:
            return "已停用"
        if target.model not in catalog or (self.missing and self.remaining()):
            return "目标不存在"
        if self.remaining():
            return "冷却"
        if self.probing:
            return "试探中"
        if target.model in limited:
            return "限流中"
        if self.until:
            return "待试探"
        if probe.get("status") == "unhealthy" and (
            not stats.last_success
            or stats.last_success <= (probe.get("checked_ts") or 0)
        ):
            return "不可用"
        if probe.get("status", "unknown") == "unknown" and not stats.last_success:
            return "未知"
        return "正常"


def unavailable(headers=None):
    return OpenAIError(
        "No proxy target available",
        status_code=503,
        code="proxy_unavailable",
        headers=headers,
    )


def timeout():
    return OpenAIError(
        "Proxy wait budget exhausted", status_code=504, code="proxy_timeout"
    )


async def _target_call(operation):
    # A stream may be opened, consumed and closed in three different tasks.
    # Never keep a context token across a yield to the downstream consumer.
    token = proxy_attempt.set(True)
    try:
        return await operation
    finally:
        proxy_attempt.reset(token)


async def events(response, alias):
    """Read complete frames, including those split across transport chunks."""
    if response.status_code >= 400:
        status = response.status_code
        if 400 <= status < 500 and status not in (401, 403, 404, 408, 429):
            try:
                error = json.loads(response.body)["error"]
                raise OpenAIError(
                    error["message"],
                    status_code=status,
                    error_type=error.get("type") or "invalid_request_error",
                    code=error.get("code"),
                )
            except (AttributeError, KeyError, TypeError, ValueError):
                pass
        raise OpenAIError("Target HTTP error", status_code=status)
    if not isinstance(response, StreamingResponse):
        raise OpenAIError("Expected stream", status_code=502)
    buf = b""
    source = response.body_iterator
    try:
        iterator = aiter(source)
        while True:
            chunk = await _target_call(anext(iterator, None))
            if chunk is None:
                break
            buf += chunk if isinstance(chunk, bytes) else chunk.encode()
            frames, buf = complete_sse_events(buf)
            for frame in frames:
                raw = b"\n".join(
                    line[5:].strip()
                    for line in frame.splitlines()
                    if line.startswith(b"data:")
                )
                if not raw:
                    continue
                if raw == b"[DONE]":
                    return
                data = json.loads(raw)
                if not isinstance(data, dict):
                    raise OpenAIError("Malformed completion chunk", status_code=502)
                if data.get("error"):
                    error = data["error"]
                    status = (
                        error.get("status") or error.get("code")
                        if isinstance(error, dict)
                        else None
                    )
                    if not (
                        str(status).isdigit()
                        and len(str(status)) == 3
                        and 400 <= int(status) <= 599
                    ):
                        status = (
                            400
                            if isinstance(error, dict)
                            and error.get("type") == "invalid_request_error"
                            else 502
                        )
                    raise OpenAIError("Target stream error", status_code=int(status))
                if not isinstance(data.get("choices", []), list) or any(
                    not isinstance(c, dict)
                    or not isinstance(c.get("delta") or {}, dict)
                    for c in data.get("choices", [])
                ):
                    raise OpenAIError("Malformed completion chunk", status_code=502)
                data["model"] = alias
                yield data
        raise OpenAIError("Incomplete stream", status_code=502)
    finally:
        if hasattr(source, "aclose"):
            await _target_call(source.aclose())


def meaningful(chunk):
    return payload_has_token(chunk) or any(
        c.get("finish_reason") == "content_filter"
        or (c.get("delta") or {}).get("refusal")
        for c in chunk.get("choices", [])
    )


def encode(chunk):
    return b"data: " + json.dumps(chunk, ensure_ascii=False).encode() + b"\n\n"


class ProxyStream(StreamingResponse):
    """Own the primed route even before the downstream iterator starts."""

    def __init__(self, output, route, usage):
        super().__init__(output, media_type="text/event-stream")
        self.route = route
        self.proxy_usage = usage
        self.on_close = None

    async def close(self):
        try:
            await self.body_iterator.aclose()
        finally:
            try:
                await self.route.aclose()
            finally:
                callback, self.on_close = self.on_close, None
                if callback:
                    callback()

    async def __call__(self, scope, receive, send):
        try:
            await super().__call__(scope, receive, send)
        finally:
            await self.close()


class ModelProxy:
    def __init__(self, backend, path=None):
        self.backend = backend
        self.path = Path(path).expanduser() if path else None
        self.history = ProxyHistory(self.path)
        self.health: dict[tuple[str, str], Health] = {}
        self.stats: dict[tuple[str, str | None], Stats] = {}
        self.aliases: dict[str, Alias] = {}
        if self.path and self.path.exists():
            saved = json.loads(self.path.read_text())
            for item in saved["aliases"]:
                alias = Alias.model_validate(item)
                self.aliases[alias.id] = alias
            for name, target, values in saved["stats"]:
                self.stats[name, target] = Stats(**values)

    def persist(self):
        if not self.path:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(self.path.suffix + ".tmp")
        tmp.write_text(
            json.dumps(
                {
                    "aliases": [a.model_dump() for a in self.aliases.values()],
                    "stats": [[*k, asdict(v)] for k, v in self.stats.items()],
                },
                ensure_ascii=False,
            )
        )
        tmp.replace(self.path)

    def entries(self):
        return [
            {"id": a.id, "object": "model", "created": 0, "owned_by": "proxied"}
            for a in self.aliases.values()
            if a.enabled
        ]

    async def catalog(self):
        catalog = {m["id"] for m in await self.backend.models()}
        # Once the local catalog confirms a 404, it controls re-admission.
        for (_, model), health in self.health.items():
            if health.missing and model not in catalog:
                health.missing = False
                health.until = 0
        return catalog

    def snapshot(self, catalog):
        probes = getattr(self.backend, "_probe_snapshot", dict)()
        pool = getattr(self.backend, "nim_pool", None)
        limited = pool.rate_limited_targets() if pool is not None else set()
        items = []
        for a in self.aliases.values():
            rows = []
            enabled = []
            for t in a.targets:
                key = a.id, t.model
                h = self.health.get(key, Health())
                stats = self.stats.get(key, Stats())
                status = h.status(t, catalog, probes.get(t.model, {}), stats, limited)
                if t.enabled:
                    enabled.append(status)
                rows.append(
                    dict(
                        status=status,
                        failures=h.failures,
                        remaining=h.remaining(),
                        stats=asdict(stats),
                    )
                )
            if not a.enabled:
                status = "已停用"
            elif enabled[:1] == ["正常"]:
                status = "正常"
            elif "正常" in enabled:
                status = "降级"
            elif any(s in ("试探中", "待试探", "未知") for s in enabled):
                status = "未知"
            else:
                status = "不可用"
            items.append(
                dict(
                    config=a.model_dump(),
                    status=status,
                    rows=rows,
                    stats=asdict(self.stats.get((a.id, None), Stats())),
                )
            )
        return {"models": sorted(catalog), "items": items}

    async def dashboard(self, seconds):
        metrics = await self.history.window(seconds)
        snapshot = self.snapshot(await self.catalog())
        empty = summarize({}, 0, int(time.time()), seconds, bucket_step(seconds))
        for item in snapshot["items"]:
            config = item["config"]
            name = config["id"]
            item["metrics"] = metrics.get((name, ""), empty)
            for t, row in zip(config["targets"], item["rows"]):
                row["metrics"] = metrics.get((name, t["model"]), empty)
        return {
            "seconds": seconds,
            "metrics": metrics.get(("", ""), empty),
            "items": snapshot["items"],
        }

    async def control(self, data):
        catalog = await self.catalog()
        if data is None:
            return self.snapshot(catalog)
        if not isinstance(data, dict):
            raise ValueError("需要 JSON 对象")
        action = data.get("action")
        name = data.get("original")
        old = self.aliases.get(name)
        if name is not None and old is None:
            raise ValueError("代理已不存在")
        if action == "reset" and old:
            self.health.pop((name, data["model"]), None)
            return self.snapshot(catalog)
        aliases = self.aliases.copy()
        if action in ("save", "test"):
            a = Alias.model_validate(data["config"])
            known = {t.model for t in old.targets} if old else set()
            if any(t.model not in (catalog | known) for t in a.targets):
                raise ValueError("请选择内部模型")
            if action == "test":
                probe = ModelProxy(self.backend)
                probe.aliases[a.id] = a.model_copy(update={"enabled": True})
                # An explicit single-target check can diagnose a cooling target.
                # A whole-proxy check starts from a copy of the live route state.
                if not data.get("single_target"):
                    for target in a.targets:
                        health = self.health.get((name or a.id, target.model))
                        if health is not None:
                            probe.health[a.id, target.model] = replace(health)
                token = proxy_test.set(True)
                try:
                    response = await probe.chat(
                        {
                            "model": a.id,
                            "messages": [{"role": "user", "content": "Say OK"}],
                            "max_tokens": 64,
                        },
                        race_canary=None,
                    )
                finally:
                    proxy_test.reset(token)
                    probe.history.close()
                stats = probe.stats[a.id, None]
                hit = next(
                    t.model
                    for t in a.targets
                    if probe.stats.get((a.id, t.model), Stats()).successes
                )
                return {
                    "target": hit,
                    "stats": asdict(stats),
                    "message": json.loads(response.body)["choices"][0]["message"],
                }
            if a.id in catalog or (a.id != name and a.id in aliases):
                raise ValueError("模型名称已存在")
            aliases.pop(name, None)
            aliases[a.id] = a
        elif action == "delete" and old:
            del aliases[name]
        else:
            raise ValueError("操作无效")
        previous = self.aliases, self.health, self.stats
        keys = {(a.id, t.model) for a in aliases.values() for t in a.targets}
        self.aliases = aliases
        self.health = {k: v for k, v in self.health.items() if k in keys}
        self.stats = {
            k: v
            for k, v in self.stats.items()
            if k in keys or (k[0] in aliases and k[1] is None)
        }
        try:
            self.persist()
        except Exception:
            self.aliases, self.health, self.stats = previous
            raise
        return self.snapshot(catalog)

    async def chat(self, body, *, started=None, **kwargs):
        alias = self.aliases.get(body["model"])
        if not alias or not alias.enabled:
            raise OpenAIError(
                "Unknown proxy model", status_code=404, code="model_not_found"
            )
        options = body.get("stream_options") or {}
        include_usage = options.get("include_usage", False)
        body = {**body, "stream_options": {**options, "include_usage": True}}
        stream = self.route(alias, body, kwargs, started)
        first = await anext(stream)
        if body.get("stream"):
            stream_usage = {}

            def visible(chunk):
                if "usage" in chunk:
                    if isinstance(chunk["usage"], dict):
                        stream_usage.update(chunk["usage"])
                    if not include_usage:
                        if not chunk.get("choices"):
                            return None
                        chunk = {k: v for k, v in chunk.items() if k != "usage"}
                return encode(chunk)

            async def output():
                async with aclosing(stream):
                    if frame := visible(first):
                        yield frame
                    try:
                        async for chunk in stream:
                            if frame := visible(chunk):
                                yield frame
                    except OpenAIError as exc:
                        yield encode(exc.to_dict())
                        return
                    yield b"data: [DONE]\n\n"

            return ProxyStream(output(), stream, stream_usage)
        async with aclosing(stream):
            chunks = [first] + [chunk async for chunk in stream]
        usage = next((x["usage"] for x in reversed(chunks) if x.get("usage")), None)
        for chunk in chunks:
            for choice in chunk.get("choices", []):
                delta = choice.get("delta") or {}
                if delta.get("reasoning") and not delta.get("reasoning_content"):
                    delta["reasoning_content"] = delta["reasoning"]
        result = aggregate_chunks(
            chunks,
            usage=usage,
            req=ChatRequest.model_validate(body),
            expose_reasoning=True,
        )
        refusal = "".join(
            (c.get("delta") or {}).get("refusal") or ""
            for x in chunks
            for c in x.get("choices", [])
        )
        if refusal:
            result["choices"][0]["message"]["refusal"] = refusal
        return JSONResponse(result)

    async def route(self, alias, body, kwargs, request_start):
        total = self.stats.setdefault((alias.id, None), Stats())
        total.requests += 1
        tracking = ProxyRequest(self.history, alias)
        started = time.monotonic()
        elapsed = (
            time.perf_counter() - request_start if request_start is not None else 0
        )
        started -= max(0, elapsed)
        deadline = started + (alias.wait_budget_seconds or math.inf)
        try:
            async with asyncio.timeout(
                max(0, deadline - time.monotonic())
                if alias.wait_budget_seconds
                else None
            ):
                catalog = await self.catalog()
            if time.monotonic() >= deadline:
                raise timeout()
            candidates = [
                (
                    t,
                    self.health.setdefault((alias.id, t.model), Health()),
                    self.stats.setdefault((alias.id, t.model), Stats()),
                )
                for t in alias.targets
                if t.enabled and t.model in catalog
            ]
            attempted = False
            for target, health, stats in candidates:
                for attempt in range(target.max_retries + 1):
                    if health.remaining() or health.probing:
                        break
                    if attempt:
                        async with asyncio.timeout(max(0, deadline - time.monotonic())):
                            await asyncio.sleep(target.retry_interval_seconds)
                        if health.remaining() or health.probing:
                            break
                    now = time.monotonic()
                    if now >= deadline:
                        raise timeout()
                    probing = bool(health.until)
                    generation = health.generation
                    health.probing = probing
                    if attempt:
                        stats.retries += 1
                        total.retries += 1
                    elif attempted:
                        stats.switches += 1
                        total.switches += 1
                    attempted = True
                    stats.requests += 1
                    tracking.begin_attempt(target.model, attempt)
                    committed = False
                    cutoff = now + target.first_response_timeout_seconds
                    pending = []
                    usage = {}
                    try:
                        async with asyncio.timeout(
                            min(cutoff, deadline) - now
                        ) as timer:
                            response = await _target_call(
                                self.backend.proxy_chat(
                                    {**body, "model": target.model, "stream": True},
                                    started=time.perf_counter(),
                                    **kwargs,
                                )
                            )
                            async with aclosing(events(response, alias.id)) as source:
                                async for chunk in source:
                                    if isinstance(chunk.get("usage"), dict):
                                        usage = chunk["usage"]
                                    if not committed:
                                        pending.append(chunk)
                                        if not meaningful(chunk):
                                            continue
                                        committed = True
                                        timer.reschedule(None)
                                        first = time.monotonic()
                                        tracking.first(first - started, first - now)
                                        stats.ttft_ms = round((first - now) * 1000)
                                        total.ttft_ms = round((first - started) * 1000)
                                        for item in pending:
                                            yield item
                                        pending.clear()
                                    else:
                                        yield chunk
                        if not committed:
                            raise OpenAIError(
                                "Empty response", status_code=502, code="empty_response"
                            )
                        recovery = health.recovered(generation)
                        tracking.success(attempt, recovery)
                        for metric in (stats, total):
                            metric.record_success(usage, time.monotonic() - first)
                        return
                    except (asyncio.CancelledError, GeneratorExit):
                        tracking.attempt_outcome = "cancelled"
                        raise
                    except (OpenAIError, httpx.HTTPError, OSError, ValueError) as exc:
                        if (
                            isinstance(exc, TimeoutError)
                            and deadline <= cutoff
                            and time.monotonic() >= deadline
                        ):
                            raise timeout() from exc
                        status = getattr(
                            exc,
                            "upstream_status",
                            getattr(exc, "status_code", 502),
                        )
                        stats.error = total.error = getattr(exc, "code", None) or (
                            "首响应超时"
                            if isinstance(exc, TimeoutError)
                            else f"HTTP {status}"
                        )
                        if committed and status < 500 and status not in (408, 429):
                            raise OpenAIError(
                                "Proxy stream interrupted", status_code=502
                            ) from exc
                        if status in (401, 403, 404):
                            if generation == health.generation and (
                                probing or status == 404
                            ):
                                health.cooldown(
                                    target.cooldown_seconds, missing=status == 404
                                )
                            log.warning(
                                "Proxy target configuration error %s %s HTTP %s",
                                alias.id,
                                target.model,
                                status,
                            )
                            break
                        if status not in (408, 429) and status < 500:
                            if isinstance(exc, OpenAIError):
                                raise
                            raise OpenAIError(
                                "Invalid target request", status_code=status
                            ) from exc
                        if generation != health.generation:
                            if committed:
                                raise OpenAIError(
                                    "Proxy stream interrupted", status_code=502
                                ) from exc
                            break
                        health.failures += 1
                        if probing or health.failures >= target.failure_threshold:
                            health.cooldown(target.cooldown_seconds, trip=True)
                            tracking.trip()
                            stats.trips += 1
                            total.trips += 1
                        if committed:
                            raise OpenAIError(
                                "Proxy stream interrupted", status_code=502
                            ) from exc
                        if health.until:
                            break
                    finally:
                        if probing:
                            health.probing = False
                        tracking.end_attempt(usage)
            headers = None
            if candidates and all(health.remaining() for _, health, _ in candidates):
                headers = {
                    "Retry-After": str(
                        min(health.remaining() for _, health, _ in candidates)
                    )
                }
            if not attempted:
                total.error = "无可用目标"
            raise unavailable(headers)
        except (asyncio.CancelledError, GeneratorExit):
            tracking.outcome = "cancelled"
            raise
        except TimeoutError as exc:
            total.error = "proxy_timeout"
            raise timeout() from exc
        except OpenAIError as exc:
            if exc.code == "proxy_timeout":
                total.error = exc.code
            raise
        finally:
            tracking.end()
            try:
                self.persist()
            except OSError:
                log.exception("Could not save model proxy statistics")
