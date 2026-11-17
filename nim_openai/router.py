"""Route public model names to existing local wrappers.

Each wrapper keeps its own browser, hCaptcha broker, proxy and metrics.
The router forwards requests and never fails over to another country.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import time
from pathlib import Path
from typing import Any

import httpx
from starlette.responses import JSONResponse, StreamingResponse

from .errors import OpenAIError
from .nim_pool import NimKeyPool, load_api_keys


def discover_instances(directory: str) -> dict[str, dict[str, str]]:
    """Map each instance's public model name to its loopback wrapper URL."""
    root = Path(directory).expanduser()
    result: dict[str, dict[str, str]] = {}
    try:
        names = sorted(os.listdir(root))
    except OSError:
        return result
    for name in names:
        env_path = root / name / "env"
        if not env_path.is_file():
            continue
        env: dict[str, str] = {}
        for line in env_path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, _, value = line.partition("=")
            value = value.strip()
            if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
                value = value[1:-1]
            env[key.strip()] = value
        if "NIM_PORT" not in env:
            continue
        result[env.get("NIM_INSTANCE", name)] = {
            "port": env.get("NIM_PORT", ""),
            "proxy": env.get("NIM_PH_PROXY", ""),
            "node": env.get("NIM_NODE_LABEL", "?"),
            "url": f"http://127.0.0.1:{env.get('NIM_PORT', '')}",
        }
    return result


GENERIC_MODEL = "kimi-k3.1-pro"
log = logging.getLogger(__name__)


def session_key(body: dict[str, Any]) -> str:
    """Hash the initial context; never store prompt text in the router."""
    prefix = []
    for message in body.get("messages", []):
        prefix.append(message)
        if message.get("role") == "user":
            break
    raw = json.dumps(
        {"tools": body.get("tools"), "messages": prefix},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    )
    return hashlib.sha256(raw.encode()).hexdigest()


class RouterBackend:
    """Forward each request to the wrapper named by the model string.

    Routing is explicit: an unknown name raises the OpenAI-style
    ``model_not_found`` error and a failing wrapper never fails over to
    another country.
    """

    def __init__(self, cfg: Any) -> None:
        self.cfg = cfg
        self.is_router = True
        self.instances = discover_instances(cfg.router_instances_dir)
        self._client: httpx.AsyncClient | None = None
        self._refresh_lock = asyncio.Lock()
        self._route_lock = asyncio.Lock()
        self._last_scan = 0.0
        self._affinity: dict[str, tuple[str, float]] = {}
        self._inflight = {name: 0 for name in self.instances}
        self._next = 0
        self._routes_total = 0
        self._sticky_routes = 0
        self._overflow_routes = 0
        self._prompt_tokens_total = 0
        self._cached_tokens_total = 0
        keys_file = cfg.router_api_keys_file or os.path.join(os.getcwd(), ".env")
        self.nim_pool = NimKeyPool(cfg, load_api_keys(keys_file))
        if self.nim_pool.keys:
            # Count only: key values never reach the logs.
            log.info(
                "NIM API pool: %d accounts from %s",
                len(self.nim_pool.keys),
                keys_file,
            )

    def _get_client(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(
                trust_env=False,
                # A wrapper can take tens of seconds to mint a captcha and
                # stream a long answer; never let an httpx default cut that.
                timeout=httpx.Timeout(
                    timeout=self.cfg.read_timeout,
                    connect=self.cfg.connect_timeout,
                    pool=self.cfg.connect_timeout,
                ),
            )
        return self._client

    def _route(self, model: str) -> tuple[str, dict[str, str]]:
        name = self.cfg.router_default if model == "kimi-k3.1-pro" else model
        entry = self.instances.get(name)
        if entry is None:
            raise OpenAIError(
                f"The model `{model}` does not exist.",
                status_code=404,
                error_type="invalid_request_error",
                code="model_not_found",
            )
        return name, entry

    async def _select(self, body: dict[str, Any]) -> tuple[str, dict[str, str]]:
        """Reuse a live affinity slot; otherwise choose the least-loaded node."""
        await self.refresh()
        model = str(body.get("model") or "")
        if model != GENERIC_MODEL:
            return self._route(model)
        async with self._route_lock:
            now = time.monotonic()
            self._affinity = {
                key: (name, seen)
                for key, (name, seen) in self._affinity.items()
                if name in self.instances and now - seen < self.cfg.router_affinity_ttl_s
            }
            candidates = sorted(self.instances)
            if not candidates:
                raise OpenAIError(
                    "No local Playground instances are available.",
                    status_code=503,
                    error_type="server_error",
                    code="no_instances",
                )
            key = session_key(body)
            sticky = self._affinity.get(key, (None, 0.0))[0]
            if sticky in self.instances and self._inflight.get(sticky, 0) < 2:
                chosen = sticky
                self._sticky_routes += 1
            else:
                free = [name for name in candidates if self._inflight.get(name, 0) < 2]
                if free:
                    chosen = min(free, key=lambda n: (self._inflight.get(n, 0), n))
                else:
                    chosen = candidates[self._next % len(candidates)]
                    self._next += 1
                if sticky in self.instances and self._inflight.get(sticky, 0) >= 2:
                    self._overflow_routes += 1
            self._inflight[chosen] = self._inflight.get(chosen, 0) + 1
            self._affinity[key] = (chosen, now)
            self._routes_total += 1
            log.info(
                "route model=%s instance=%s inflight=%d",
                model,
                chosen,
                self._inflight[chosen],
            )
            return chosen, self.instances[chosen]

    def _record_usage(self, payload: Any) -> None:
        usage = payload.get("usage") if isinstance(payload, dict) else None
        if not isinstance(usage, dict):
            return
        self._prompt_tokens_total += int(usage.get("prompt_tokens") or 0)
        details = usage.get("prompt_tokens_details") or {}
        self._cached_tokens_total += int(details.get("cached_tokens") or 0)

    def _observe_sse(self, chunk: bytes) -> None:
        # Wrapper usage events are complete JSON SSE events. Ignore split chunks.
        for block in chunk.split(b"\n\n"):
            if not block.startswith(b"data:"):
                continue
            raw = block[5:].strip()
            if raw == b"[DONE]":
                continue
            try:
                self._record_usage(json.loads(raw))
            except (ValueError, AttributeError, TypeError):
                continue

    def routing_metrics(self) -> dict[str, Any]:
        return {
            "affinity_entries": len(self._affinity),
            "routes_total": self._routes_total,
            "sticky_routes": self._sticky_routes,
            "overflow_routes": self._overflow_routes,
            "prompt_tokens_total": self._prompt_tokens_total,
            "cached_tokens_total": self._cached_tokens_total,
            "cache_hit_rate": round(
                self._cached_tokens_total / self._prompt_tokens_total, 4
            ) if self._prompt_tokens_total else 0.0,
            "inflight": dict(self._inflight),
            "nim": self.nim_pool.snapshot(),
        }

    async def models(self) -> list[dict[str, Any]]:
        await self.refresh()
        models = [
            {
                "id": name,
                "object": "model",
                "created": 0,
                "owned_by": inst.get("node", "local"),
            }
            for name, inst in sorted(self.instances.items())
        ]
        if self.instances:
            models.insert(0, {
                "id": GENERIC_MODEL,
                "object": "model",
                "created": 0,
                "owned_by": "auto",
            })
        models.extend(self.nim_pool.model_entries())
        return models

    async def health(self) -> dict[str, Any]:
        await self.refresh()
        statuses: list[dict[str, Any]] = []
        for name, inst in self.instances.items():
            try:
                r = await self._get_client().get(inst["url"] + "/health", timeout=5.0)
                ok = r.status_code == 200 and r.json().get("ok") is True
                statuses.append({"name": name, "ok": ok})
            except Exception as exc:  # noqa: BLE001 - health reports failures
                statuses.append({"name": name, "ok": False, "error": str(exc)})
        return {
            "ok": bool(statuses) and all(s["ok"] for s in statuses),
            "router": self.cfg.router_default,
            "instances": statuses,
            "instance_count": len(statuses),
            # API accounts are never probed; this only reports what real
            # traffic has observed.
            "nim": self.nim_pool.health(),
        }

    async def refresh(self) -> None:
        now = time.time()
        if now - self._last_scan < 15:
            return
        async with self._refresh_lock:
            if time.time() - self._last_scan < 15:
                return
            self.instances = discover_instances(self.cfg.router_instances_dir)
            self._last_scan = time.time()

    async def proxy_chat(
        self, body: dict[str, Any]
    ) -> JSONResponse | StreamingResponse:
        """Forward one validated chat-completions body to its wrapper."""
        await self.refresh()
        model = str(body.get("model") or "")
        nim_target = self.nim_pool.resolve(model)
        if nim_target is not None:
            base, pinned = nim_target
            return await self.nim_pool.forward(body, base, pinned)
        name, inst = await self._select(body)
        url = inst["url"] + "/v1/chat/completions"
        client = self._get_client()
        automatic = model == GENERIC_MODEL
        if body.get("stream"):
            try:
                cm = client.stream("POST", url, json=body)
                upstream = await cm.__aenter__()
            except BaseException:
                if automatic:
                    self._inflight[name] = max(0, self._inflight.get(name, 0) - 1)
                raise
            if upstream.status_code >= 400:
                if automatic:
                    self._inflight[name] = max(0, self._inflight.get(name, 0) - 1)
                return await self._forward_error(cm, upstream)

            async def stream():
                try:
                    async for chunk in upstream.aiter_bytes():
                        self._observe_sse(chunk)
                        yield chunk
                finally:
                    await cm.__aexit__(None, None, None)
                    if automatic:
                        self._inflight[name] = max(0, self._inflight.get(name, 0) - 1)

            return StreamingResponse(stream(), media_type="text/event-stream")
        try:
            response = await client.post(url, json=body)
            try:
                payload: Any = response.json()
            except ValueError:
                payload = {"error": {"message": response.text[:400]}}
            self._record_usage(payload)
            return JSONResponse(payload, status_code=response.status_code)
        finally:
            if automatic:
                self._inflight[name] = max(0, self._inflight.get(name, 0) - 1)

    async def _forward_error(self, cm: Any, upstream: Any) -> JSONResponse:
        try:
            data = await upstream.aread()
            status = upstream.status_code
            try:
                payload: Any = json.loads(data)
            except ValueError:
                payload = {"error": {"message": data.decode(errors="replace")[:400]}}
        finally:
            await cm.__aexit__(None, None, None)
        return JSONResponse(payload, status_code=status)

    async def close(self) -> None:
        await self.nim_pool.close()
        if self._client is not None:
            await self._client.aclose()
            self._client = None
