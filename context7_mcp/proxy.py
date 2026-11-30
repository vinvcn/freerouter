from __future__ import annotations

import asyncio
import math
import time
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Literal, Protocol

from .identity import CACHEABLE_TOOLS, cache_key, content_hash, principal_id
from .results import classify_result, replayable_result, result_size, stale_result
from .store import CacheStore, RefreshClaim, RefreshClaimLost

Outcome = Literal[
    "HIT", "INITIAL", "CHANGED", "UNCHANGED", "COALESCED", "STALE", "ERROR",
    "SKIPPED", "CANCELLED",
]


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
        refresh_lease_seconds: float = 180,
        poll_interval_seconds: float = 0.1,
        now: Callable[[], float] = time.time,
    ) -> None:
        if not math.isfinite(ttl_seconds) or ttl_seconds <= 0:
            raise ValueError("cache TTL must be a finite positive number")
        if (
            not math.isfinite(refresh_lease_seconds)
            or not math.isfinite(poll_interval_seconds)
            or refresh_lease_seconds <= 0
            or poll_interval_seconds <= 0
        ):
            raise ValueError("refresh lease and poll interval must be finite positive numbers")
        self.store = store
        self.upstream = upstream
        self.secret = secret
        self.endpoint = endpoint
        self.principal = principal or principal_id(secret, credential)
        self.ttl_seconds = ttl_seconds
        self.refresh_lease_seconds = refresh_lease_seconds
        self.poll_interval_seconds = poll_interval_seconds
        self.now = now
        self.owner = uuid.uuid4().hex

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

    def _record_request(
        self,
        key: str,
        tool_name: str,
        created_at: float,
        result: ProxyResult,
    ) -> None:
        self.store.record_request(
            cache_key=key,
            principal=self.principal,
            tool_name=tool_name,
            created_at=created_at,
            outcome=result.outcome,
            upstream_attempts=result.upstream_attempts,
            error_kind=result.error,
        )

    async def call_tool(
        self, tool_name: str, arguments: Mapping[str, Any]
    ) -> ProxyResult:
        created_at = self.now()
        key = self.key(tool_name, arguments)
        attempt = {"started": False}
        try:
            result = await self._dispatch(key, tool_name, arguments, attempt)
        except asyncio.CancelledError:
            self._record_request(
                key,
                tool_name,
                created_at,
                ProxyResult(
                    {},
                    "CANCELLED",
                    1 if attempt["started"] else 0,
                    error="CancelledError",
                ),
            )
            raise
        except Exception as exc:
            self._record_request(
                key,
                tool_name,
                created_at,
                ProxyResult(
                    {},
                    "ERROR",
                    1 if attempt["started"] else 0,
                    error=type(exc).__name__,
                ),
            )
            raise
        if result.entry is not None and result.outcome in {"STALE", "COALESCED"}:
            self.store.touch(key, self.now())
        self._record_request(key, tool_name, created_at, result)
        return result

    async def _dispatch(
        self,
        key: str,
        tool_name: str,
        arguments: Mapping[str, Any],
        attempt: dict[str, bool],
    ) -> ProxyResult:
        if tool_name not in CACHEABLE_TOOLS:
            attempt["started"] = True
            result = dict(await self.upstream.call_tool(tool_name, arguments))
            return ProxyResult(result, "SKIPPED", 1, error="uncacheable_tool")
        while True:
            entry = self.store.get(key)
            now = self.now()
            if entry is not None and self._is_fresh(entry, now):
                self.store.touch(key, now)
                return ProxyResult(dict(entry["result"]), "HIT", 0, entry)
            claim = self.store.try_acquire_refresh(
                key,
                owner=self.owner,
                now=now,
                lease_seconds=self.refresh_lease_seconds,
                ttl_seconds=self.ttl_seconds,
            )
            if claim is not None:
                attempt["started"] = True
                task = asyncio.create_task(
                    self._fetch(key, tool_name, arguments, entry, claim)
                )
                return await asyncio.shield(task)
            entry = self.store.get(key)
            if entry is not None and self._is_fresh(entry, self.now()):
                self.store.touch(key, self.now())
                return ProxyResult(dict(entry["result"]), "HIT", 0, entry)
            status = self.store.refresh_status(key)
            if status is not None:
                shared = await self._wait_for_refresh(key, status["generation"])
                if shared is not None:
                    return shared
            # The observed lease expired or its attempt disappeared. Loop and
            # either take over or consume the replacement generation.

    async def _wait_for_refresh(
        self, key: str, generation: int
    ) -> ProxyResult | None:
        while True:
            attempt = self.store.refresh_attempt(key, generation)
            if attempt is None:
                return None
            now = self.now()
            if attempt["status"] == "done":
                entry = self.store.get(key)
                if entry is not None and self._is_fresh(entry, now):
                    return ProxyResult(
                        dict(entry["result"]), "COALESCED", 0, entry,
                        attempt["outcome"],
                    )
                if attempt["outcome"] in {"INITIAL", "CHANGED", "UNCHANGED"} and entry:
                    return ProxyResult(
                        dict(entry["result"]), "COALESCED", 0, entry,
                        attempt["outcome"],
                    )
                reason = attempt["error_kind"] or "upstream_error"
                if entry is not None:
                    result = stale_result(
                        entry["result"], fetched_at=entry["last_fetched_at"], reason=reason
                    )
                    return ProxyResult(result, "STALE", 0, entry, reason)
                return ProxyResult(error_result(reason), "ERROR", 0, error=reason)
            if attempt["lease_until"] <= now:
                return None
            await asyncio.sleep(self.poll_interval_seconds)

    async def _fetch(
        self,
        key: str,
        tool_name: str,
        arguments: Mapping[str, Any],
        entry: dict[str, Any] | None,
        claim: RefreshClaim,
    ) -> ProxyResult:
        trigger: Literal["MISS", "TTL_EXPIRED"] = (
            "TTL_EXPIRED" if entry is not None else "MISS"
        )
        try:
            upstream_result = await self.upstream.call_tool(tool_name, arguments)
        except asyncio.CancelledError:
            self.store.record_failure(
                cache_key=key,
                principal=self.principal,
                trigger=trigger,
                requested_at=claim.requested_at,
                completed_at=self.now(),
                error_kind="CancelledError",
                claim=claim,
            )
            raise
        except Exception as exc:
            return await self._failure(key, trigger, entry, claim, type(exc).__name__)
        kind = classify_result(upstream_result)
        result = replayable_result(upstream_result)
        if kind != "success":
            return await self._failure(
                key,
                trigger,
                entry,
                claim,
                f"upstream_{kind}",
                None if kind == "unsupported" else result,
            )
        digest = content_hash(result)
        try:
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
                requested_at=claim.requested_at,
                fetched_at=self.now(),
                claim=claim,
            )
        except RefreshClaimLost:
            self.store.record_failure(
                cache_key=key,
                principal=self.principal,
                trigger=trigger,
                requested_at=claim.requested_at,
                completed_at=self.now(),
                error_kind="RefreshClaimLost",
                claim=claim,
            )
            status = self.store.refresh_status(key)
            if status is not None:
                shared = await self._wait_for_refresh(key, status["generation"])
                if shared is not None:
                    return shared
            current = self.store.get(key)
            if current is not None:
                return ProxyResult(
                    dict(current["result"]), "COALESCED", 1, current,
                    "RefreshClaimLost",
                )
            return ProxyResult(
                error_result("RefreshClaimLost"), "ERROR", 1,
                error="RefreshClaimLost",
            )
        except Exception as exc:
            return await self._failure(key, trigger, entry, claim, type(exc).__name__)
        entry = self.store.get(key)
        return ProxyResult(result, outcome, 1, entry)

    async def _failure(
        self,
        key: str,
        trigger: Literal["MISS", "TTL_EXPIRED"],
        entry: dict[str, Any] | None,
        claim: RefreshClaim,
        reason: str,
        upstream_result: Mapping[str, Any] | None = None,
    ) -> ProxyResult:
        self.store.record_failure(
            cache_key=key,
            principal=self.principal,
            trigger=trigger,
            requested_at=claim.requested_at,
            completed_at=self.now(),
            error_kind=reason,
            claim=claim,
        )
        status = self.store.refresh_status(key)
        if (
            status is not None
            and status["generation"] != claim.generation
            and status["status"] == "running"
        ):
            shared = await self._wait_for_refresh(key, status["generation"])
            if shared is not None:
                shared.upstream_attempts = 1
                return shared
        current = self.store.get(key)
        if current is not None and self._is_fresh(current, self.now()):
            return ProxyResult(
                dict(current["result"]), "COALESCED", 1, current, reason,
            )
        if current is not None:
            result = stale_result(
                current["result"], fetched_at=current["last_fetched_at"], reason=reason
            )
            return ProxyResult(result, "STALE", 1, current, reason)
        result = (
            replayable_result(upstream_result)
            if upstream_result is not None
            else error_result(reason)
        )
        return ProxyResult(result, "ERROR", 1, error=reason)


def error_result(reason: str) -> dict[str, Any]:
    return {
        "content": [{
            "type": "text",
            "text": f"Context7 upstream request failed: {reason}",
        }],
        "isError": True,
    }
