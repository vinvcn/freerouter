from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any, Literal, Protocol

from .identity import CACHEABLE_TOOLS, cache_key, content_hash, principal_id
from .results import (
    classify_result,
    replayable_result,
    result_size,
    stale_result,
)
from .store import CacheStore

UpstreamCall = Callable[[str, Mapping[str, Any]], Awaitable[Mapping[str, Any]]]
Outcome = Literal["HIT", "INITIAL", "CHANGED", "UNCHANGED", "STALE", "ERROR", "SKIPPED"]


class Upstream(Protocol):
    async def call_tool(
        self, tool_name: str, arguments: Mapping[str, Any]
    ) -> Mapping[str, Any]: ...


@dataclass(slots=True)
class ProxyResult:
    result: dict[str, Any]
    outcome: Outcome
    upstream_attempts: int
    entry: dict[str, Any] | None = None
    error: str | None = None


class CacheProxy:
    def __init__(
        self,
        *,
        store: CacheStore,
        upstream: Upstream,
        secret: bytes,
        endpoint: str = "https://mcp.context7.com/mcp",
        principal: str | None = None,
        credential: str | None = None,
        ttl_seconds: float = 86400,
        now: Callable[[], float] = time.time,
    ) -> None:
        if ttl_seconds <= 0:
            raise ValueError("cache TTL must be positive")
        self.store = store
        self.upstream = upstream
        self.secret = secret
        self.endpoint = endpoint
        self.principal = principal or principal_id(secret, credential)
        self.ttl_seconds = ttl_seconds
        self.now = now
        self._inflight: dict[str, asyncio.Task[ProxyResult]] = {}

    def key(self, tool_name: str, arguments: Mapping[str, Any]) -> str:
        return cache_key(
            self.secret,
            endpoint=self.endpoint,
            principal=self.principal,
            tool_name=tool_name,
            arguments=arguments,
        )

    def _is_fresh(self, entry: Mapping[str, Any], now: float) -> bool:
        return now - entry["last_fetched_at"] < self.ttl_seconds

    async def call_tool(
        self, tool_name: str, arguments: Mapping[str, Any]
    ) -> ProxyResult:
        if tool_name not in CACHEABLE_TOOLS:
            result = dict(await self.upstream.call_tool(tool_name, arguments))
            return ProxyResult(result, "SKIPPED", 1, error="uncacheable_tool")
        key = self.key(tool_name, arguments)
        entry = self.store.get(key)
        now = self.now()
        if entry is not None and self._is_fresh(entry, now):
            return ProxyResult(dict(entry["result"]), "HIT", 0, entry)
        return await self._refresh(key, tool_name, arguments, entry)

    async def _refresh(
        self,
        key: str,
        tool_name: str,
        arguments: Mapping[str, Any],
        entry: dict[str, Any] | None,
    ) -> ProxyResult:
        # There is no await between lookup and insertion, so one event-loop
        # thread cannot create two tasks for the same key. A done callback also
        # cleans up when every waiter was cancelled.
        task = self._inflight.get(key)
        if task is None or task.done():
            task = asyncio.create_task(self._fetch(key, tool_name, arguments, entry))
            self._inflight[key] = task

            def discard(done: asyncio.Task[ProxyResult]) -> None:
                if self._inflight.get(key) is done:
                    del self._inflight[key]

            task.add_done_callback(discard)
        # Cancelling one caller must not cancel the upstream refresh shared by
        # other callers. The actual refresh task owns upstream cancellation.
        return await asyncio.shield(task)

    async def _fetch(
        self,
        key: str,
        tool_name: str,
        arguments: Mapping[str, Any],
        entry: dict[str, Any] | None,
    ) -> ProxyResult:
        trigger: Literal["MISS", "TTL_EXPIRED"] = (
            "TTL_EXPIRED" if entry is not None else "MISS"
        )
        requested_at = self.now()
        try:
            upstream_result = await self.upstream.call_tool(tool_name, arguments)
        except asyncio.CancelledError:
            # Cancelling one waiter must not cancel the shared upstream refresh.
            # Only cancellation of the actual refresh task itself reaches here.
            self.store.record_failure(
                cache_key=key,
                principal=self.principal,
                trigger=trigger,
                requested_at=requested_at,
                completed_at=self.now(),
                error_kind="CancelledError",
            )
            raise
        except Exception as exc:
            self.store.record_failure(
                cache_key=key,
                principal=self.principal,
                trigger=trigger,
                requested_at=requested_at,
                completed_at=self.now(),
                error_kind=type(exc).__name__,
            )
            if entry is not None:
                result = stale_result(
                    entry["result"], fetched_at=entry["last_fetched_at"], reason=type(exc).__name__
                )
                return ProxyResult(result, "STALE", 1, entry, type(exc).__name__)
            result = {
                "content": [{
                    "type": "text",
                    "text": f"Context7 upstream request failed: {type(exc).__name__}",
                }],
                "isError": True,
            }
            return ProxyResult(result, "ERROR", 1, error=type(exc).__name__)
        kind = classify_result(upstream_result)
        result = replayable_result(upstream_result)
        if kind != "success":
            self.store.record_failure(
                cache_key=key,
                principal=self.principal,
                trigger=trigger,
                requested_at=requested_at,
                completed_at=self.now(),
                error_kind=f"upstream_{kind}",
            )
            if entry is not None:
                stale = stale_result(
                    entry["result"], fetched_at=entry["last_fetched_at"], reason=kind
                )
                return ProxyResult(stale, "STALE", 1, entry, kind)
            if kind == "unsupported":
                result = {
                    "content": [{
                        "type": "text",
                        "text": "Context7 upstream returned an unsupported incomplete result",
                    }],
                    "isError": True,
                }
            return ProxyResult(result, "ERROR" if kind == "error" else "SKIPPED", 1, error=kind)
        digest = content_hash(result)
        outcome = self.store.record_success(
            cache_key=key,
            endpoint=self.endpoint,
            principal=self.principal,
            tool_name=tool_name,
            arguments=arguments,
            result=result,
            content_hash=digest,
            response_bytes=result_size(result),
            trigger=trigger,
            requested_at=requested_at,
            fetched_at=self.now(),
        )
        entry = self.store.get(key)
        return ProxyResult(result, outcome, 1, entry)
