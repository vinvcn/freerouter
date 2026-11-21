"""Route public model names to local Playground wrappers or NIM accounts.

Selection and affinity are scoped by model. There is never cross-model or
cross-provider failover; ``@node`` and ``@account-N`` only pin a target.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import time
import uuid
from pathlib import Path
from typing import Any

import httpx
from starlette.responses import JSONResponse, StreamingResponse

from .errors import OpenAIError
from .models import model_by_public_id, model_for_instance, node_id
from .nim_pool import NimKeyPool, load_api_keys
from .probe import measure_stream, probe_headers

log = logging.getLogger(__name__)

_PROBE_PROMPT = (
    "Count from 1 to 100, separated by commas, without any other text."
)


def _read_env(path: Path) -> dict[str, str]:
    env: dict[str, str] = {}
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return env
    for line in lines:
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        env[key.strip()] = value
    return env


def discover_instances(directory: str) -> dict[str, dict[str, str]]:
    """Map instance ids to loopback URLs and explicit model/node metadata."""
    root = Path(directory).expanduser()
    result: dict[str, dict[str, str]] = {}
    try:
        names = sorted(os.listdir(root))
    except OSError:
        return result
    for name in names:
        env = _read_env(root / name / "env")
        if "NIM_PORT" not in env:
            continue
        instance = env.get("NIM_INSTANCE", name)
        model = model_for_instance(instance)
        result[instance] = {
            "port": env.get("NIM_PORT", ""),
            "proxy": env.get("NIM_PH_PROXY", ""),
            "node": env.get("NIM_NODE_LABEL", "?"),
            "node_id": node_id(instance, model) if model else instance,
            "model": env.get("NIM_PUBLIC_MODEL") or (model.public_id if model else ""),
            "url": f"http://127.0.0.1:{env.get('NIM_PORT', '')}",
            # Never include this private credential in public model entries.
            "probe_key": env.get("NIM_MONITOR_PROBE_KEY", ""),
        }
    return result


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


def _not_found(model: str) -> OpenAIError:
    return OpenAIError(
        f"The model `{model}` does not exist.",
        status_code=404,
        error_type="invalid_request_error",
        code="model_not_found",
    )


def _restore_stream_model(chunk: bytes, model: str) -> bytes:
    """Rewrite JSON ``data:`` lines; pass incomplete/non-JSON data through."""
    lines = chunk.splitlines(keepends=True)
    for index, line in enumerate(lines):
        stripped = line.lstrip()
        if not stripped.startswith(b"data:"):
            continue
        payload = stripped[5:].strip()
        if not payload or payload == b"[DONE]":
            continue
        try:
            data = json.loads(payload)
        except ValueError:
            continue
        if not isinstance(data, dict) or "model" not in data:
            continue
        data["model"] = model
        prefix = line[: len(line) - len(stripped)] + b"data: "
        newline = b"\r\n" if line.endswith(b"\r\n") else b"\n" if line.endswith(b"\n") else b""
        lines[index] = prefix + json.dumps(
            data, ensure_ascii=False, separators=(",", ":")
        ).encode() + newline
    return b"".join(lines)


class RouterBackend:
    """Forward each request within its explicit model's instance group."""

    def __init__(self, cfg: Any) -> None:
        self.cfg = cfg
        self.is_router = True
        self.instances = discover_instances(cfg.router_instances_dir)
        self._client: httpx.AsyncClient | None = None
        self._refresh_lock = asyncio.Lock()
        self._route_lock = asyncio.Lock()
        self._last_scan = time.time() - 15
        self._health_cache: dict[str, tuple[bool, float]] = {}
        self._probe_dispatch: dict[str, float] = {}
        self._probe_attempts: dict[str, asyncio.Task[None]] = {}
        self._probes: dict[str, dict[str, Any]] = {}
        self._probe_task: asyncio.Task[None] | None = None
        self._probe_inflight: dict[str, int] = {}
        self._affinity: dict[tuple[str, str], tuple[str, float]] = {}
        self._inflight: dict[str, int] = {}
        self._next: dict[str, int] = {}
        self._routes_total = 0
        self._sticky_routes = 0
        self._overflow_routes = 0
        self._prompt_tokens_total = 0
        self._cached_tokens_total = 0
        keys_file = cfg.router_api_keys_file or os.path.join(os.getcwd(), ".env")
        self.nim_pool = NimKeyPool(cfg, load_api_keys(keys_file))
        if self.nim_pool.keys:
            log.info("NIM API pool: %d accounts from %s", len(self.nim_pool.keys), keys_file)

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

    def _pinned_route(self, model: str) -> tuple[str, dict[str, str]] | None:
        public_id, separator, pin = model.partition("@")
        if not separator:
            return None
        for name, entry in self.instances.items():
            if entry["model"] == public_id and entry["node_id"] == pin:
                return name, entry
        raise _not_found(model)

    def _route(self, model: str) -> tuple[str, dict[str, str]]:
        pinned = self._pinned_route(model)
        if pinned is not None:
            return pinned
        if "@" in model:
            raise _not_found(model)
        candidates = [
            (name, entry)
            for name, entry in self.instances.items()
            if entry["model"] == model
        ]
        if len(candidates) == 1:
            return candidates[0]
        raise _not_found(model)

    async def _healthy_instances(self, names: list[str]) -> set[str]:
        """Probe candidates in parallel; cache successes, not failures."""
        now = time.monotonic()
        due = [
            name for name in names
            if not self._health_cache.get(name, (False, 0.0))[0]
            or now - self._health_cache[name][1] >= 5
        ]
        if due:
            async def probe(name: str) -> tuple[str, bool]:
                inst = self.instances[name]
                try:
                    response = await self._get_client().get(
                        inst["url"] + "/health", timeout=2.0,
                    )
                    ok = (
                        response.status_code == 200
                        and response.json().get("ok") is True
                    )
                except Exception:
                    ok = False
                return name, ok

            checked = await asyncio.gather(*(probe(name) for name in due))
            for name, ok in checked:
                if ok:
                    self._health_cache[name] = (True, now)
                else:
                    self._health_cache.pop(name, None)
        return {name for name in names if self._health_cache.get(name, (False, 0))[0]}

    def _load(self, name: str) -> int:
        return self._inflight.get(name, 0) + self._probe_inflight.get(name, 0)

    def _least_loaded(self, names: list[str]) -> str:
        return min(names, key=lambda name: (self._load(name), name))

    async def _select(
        self, body: dict[str, Any], *, monitor_probe: bool = False
    ) -> tuple[str, dict[str, str]]:
        """Auto-route business traffic or a fresh, unrecorded probe session."""
        await self.refresh()
        model = str(body.get("model") or "")
        pinned = self._pinned_route(model)
        if pinned is not None:
            return pinned
        if "@" in model:
            raise _not_found(model)
        async with self._route_lock:
            now = time.monotonic()
            self._affinity = {
                key: (name, seen)
                for key, (name, seen) in self._affinity.items()
                if name in self.instances and now - seen < self.cfg.router_affinity_ttl_s
            }
            registered = sorted(
                name for name, entry in self.instances.items()
                if entry["model"] == model
            )
            if not registered:
                if model_by_public_id(model) is not None:
                    raise OpenAIError(
                        f"No local instances are available for `{model}`.",
                        status_code=503,
                        error_type="server_error",
                        code="no_instances",
                    )
                raise _not_found(model)
        healthy = await self._healthy_instances(registered)
        async with self._route_lock:
            now = time.monotonic()
            candidates = [name for name in registered if name in healthy]
            if not candidates:
                raise OpenAIError(
                    f"No healthy local instances are available for `{model}`.",
                    status_code=503,
                    error_type="server_error",
                    code="no_healthy_instances",
                )
            if monitor_probe:
                # A fresh session follows normal health/least-loaded policy,
                # without consuming business slots, affinity or counters.
                chosen = self._least_loaded(candidates)
                self._probe_inflight[chosen] = self._probe_inflight.get(chosen, 0) + 1
                log.info("monitor probe route model=%s instance=%s", model, chosen)
                return chosen, self.instances[chosen]
            key = (model, session_key(body))
            sticky = self._affinity.get(key, (None, 0.0))[0]
            if sticky in candidates and self._inflight.get(sticky, 0) < 2:
                chosen = sticky
                self._sticky_routes += 1
            else:
                free = [
                    name for name in candidates if self._inflight.get(name, 0) < 2
                ]
                if free:
                    chosen = min(free, key=lambda n: (self._inflight.get(n, 0), n))
                else:
                    index = self._next.get(model, 0)
                    chosen = candidates[index % len(candidates)]
                    self._next[model] = index + 1
                if sticky in candidates and self._inflight.get(sticky, 0) >= 2:
                    self._overflow_routes += 1
            self._inflight[chosen] = self._inflight.get(chosen, 0) + 1
            self._affinity[key] = (chosen, now)
            self._routes_total += 1
            log.info(
                "route model=%s instance=%s inflight=%d",
                model, chosen, self._inflight[chosen],
            )
            return chosen, self.instances[chosen]

    def _probe_targets(self) -> list[tuple[str, str]]:
        """One unified probe per enabled model, never per physical endpoint."""
        playground = sorted({
            entry["model"] for entry in self.instances.values()
            if (
                entry["model"]
                and (model := model_by_public_id(entry["model"])) is not None
                and model.enabled
            )
        })
        nim = self.nim_pool.snapshot()
        nim_models = sorted(nim.get("models") or []) if nim.get("configured") else []
        return [("playground", model) for model in playground] + [
            ("nim", model) for model in nim_models
        ]

    def _empty_probe_state(
        self, provider: str, model: str, *, status: str = "unknown"
    ) -> dict[str, Any]:
        return {
            "provider": provider,
            "model": model,
            "target": "–",
            "status": status,
            "checked_ts": None,
            "tps": None,
            "ttft_ms": None,
            "completion_tokens": None,
            "elapsed_ms": None,
            "error": None,
        }

    async def _probe_model(self, provider: str, model: str) -> None:
        """Run at most one complete, bounded attempt per model."""
        running = self._probe_attempts.get(model)
        if running is not None and not running.done():
            return
        task = asyncio.create_task(
            self._probe_model_once(provider, model),
            name=f"nim-model-probe:{model}",
        )
        self._probe_attempts[model] = task
        try:
            await task
        finally:
            if self._probe_attempts.get(model) is task:
                self._probe_attempts.pop(model, None)

    async def _probe_model_once(self, provider: str, model: str) -> None:
        nonce = uuid.uuid4().hex
        body = {
            "model": model,
            "messages": [{
                "role": "user",
                "content": _PROBE_PROMPT,
            }],
            "stream": True,
            "stream_options": {"include_usage": True},
            "max_tokens": self.cfg.nim_probe_max_tokens,
        }
        target = "–"
        selected_name: str | None = None
        self._probe_dispatch[model] = time.time()
        try:
            async with asyncio.timeout(max(0.001, self.cfg.nim_probe_timeout_s)):
                if provider == "nim":
                    account, result = await self.nim_pool.probe_model(
                        model,
                        body,
                        session=nonce,
                        timeout=self.cfg.nim_probe_timeout_s,
                        max_tokens=self.cfg.nim_probe_max_tokens,
                    )
                    target = f"@{account}"
                else:
                    selected_name, inst = await self._select(
                        body, monitor_probe=True
                    )
                    target = f"@{inst['node_id'] or selected_name}"
                    result = await measure_stream(
                        self._get_client(),
                        url=inst["url"] + "/v1/chat/completions",
                        payload=body,
                        headers=probe_headers(
                            inst["probe_key"], nonce,
                            timeout=self.cfg.nim_probe_timeout_s,
                        ),
                        timeout=self.cfg.nim_probe_timeout_s,
                    )
            ok = bool(result.get("ok"))
            state = self._empty_probe_state(
                provider, model, status="healthy" if ok else "unhealthy"
            )
            state.update({
                "target": target,
                "checked_ts": time.time(),
                "tps": result.get("tps") if ok else None,
                "ttft_ms": result.get("ttft_ms") if ok else None,
                "completion_tokens": (
                    result.get("completion_tokens") if ok else None
                ),
                "elapsed_ms": result.get("elapsed_ms") if ok else None,
                "error": None if ok else (result.get("error") or "probe failed"),
            })
            if ok:
                log.info(
                    "model probe model=%s target=%s tps=%s ttft_ms=%s",
                    model, target, state["tps"], state["ttft_ms"],
                )
            else:
                log.warning(
                    "model probe failed model=%s target=%s: %s",
                    model, target, state["error"],
                )
        except asyncio.CancelledError:
            raise
        except TimeoutError:
            state = self._empty_probe_state(provider, model, status="unhealthy")
            state.update({
                "target": target,
                "checked_ts": time.time(),
                "error": (
                    "probe exceeded total timeout of "
                    f"{self.cfg.nim_probe_timeout_s:g}s"
                ),
            })
            log.warning("model probe failed model=%s: %s", model, state["error"])
        except Exception as exc:  # noqa: BLE001 - expose probe failures
            state = self._empty_probe_state(provider, model, status="unhealthy")
            state.update({
                "target": target,
                "checked_ts": time.time(),
                "error": f"{type(exc).__name__}: {exc}"[:300],
            })
            log.warning("model probe failed model=%s: %s", model, state["error"])
        finally:
            if selected_name is not None:
                self._release_probe(selected_name)
            self._probe_dispatch.pop(model, None)
        self._probes[model] = state

    async def probe_models(self) -> None:
        """Probe each enabled unified model through its automatic route."""
        # Refresh discovery once before selecting enabled models. Selection
        # itself follows normal health checks and never records business use.
        await self.refresh()
        specs = self._probe_targets()
        known = {model for _, model in specs}
        self._probes = {
            model: state for model, state in self._probes.items() if model in known
        }
        self._probe_attempts = {
            model: attempt for model, attempt in self._probe_attempts.items()
            if model in known
        }
        self._probe_dispatch = {
            model: ts for model, ts in self._probe_dispatch.items() if model in known
        }
        for provider, model in specs:
            self._probes.setdefault(
                model, self._empty_probe_state(provider, model)
            )
        await asyncio.gather(
            *(self._probe_model(provider, model) for provider, model in specs),
            return_exceptions=False,
        )

    def _probe_snapshot(self) -> dict[str, dict[str, Any]]:
        now = time.time()
        max_age = (
            max(1.0, self.cfg.nim_probe_interval_s) * 2
            + self.cfg.nim_probe_timeout_s
        )
        snapshot: dict[str, dict[str, Any]] = {}
        for model, state in self._probes.items():
            item = dict(state)
            result_ts = item.get("checked_ts")
            dispatch_ts = self._probe_dispatch.get(model)
            # A dispatch marks the absence of a newer result; it must not
            # refresh the age of a previous healthy/failed result.
            age_ts = min(
                (value for value in (result_ts, dispatch_ts) if value is not None),
                default=None,
            )
            age = (
                round(max(0.0, now - age_ts), 1) if age_ts is not None else None
            )
            stale = age_ts is not None and now - age_ts > max_age
            item["checked_age_s"] = age
            item["stale"] = stale
            if stale:
                item["status"] = "unknown"
                item["tps"] = None
                item["ttft_ms"] = None
                item["error"] = "probe data expired"
            snapshot[model] = item
        return snapshot

    async def _probe_loop(self) -> None:
        interval = max(1.0, self.cfg.nim_probe_interval_s)
        while True:
            started = time.monotonic()
            try:
                await self.probe_models()
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 - keep probing after failures
                log.exception("model probe cycle failed")
            # An overlong cycle starts the next one immediately; never sleep
            # for an unrelated one-second minimum or delay cancellation.
            await asyncio.sleep(max(0.0, interval - (time.monotonic() - started)))

    async def startup(self) -> None:
        if self._probe_task is None or self._probe_task.done():
            self._probe_task = asyncio.create_task(
                self._probe_loop(), name="nim-model-probes"
            )

    def _record_usage(self, payload: Any) -> None:
        usage = payload.get("usage") if isinstance(payload, dict) else None
        if not isinstance(usage, dict):
            return
        self._prompt_tokens_total += int(usage.get("prompt_tokens") or 0)
        details = usage.get("prompt_tokens_details") or {}
        self._cached_tokens_total += int(details.get("cached_tokens") or 0)

    def _observe_sse(self, chunk: bytes) -> None:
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
            "probes": self._probe_snapshot(),
            "nim": self.nim_pool.snapshot(),
        }

    async def models(self) -> list[dict[str, Any]]:
        await self.refresh()
        entries: list[dict[str, Any]] = []
        groups: dict[str, list[tuple[str, dict[str, str]]]] = {}
        for name, entry in sorted(self.instances.items()):
            groups.setdefault(entry["model"], []).append((name, entry))
        for public_id, instances in sorted(groups.items()):
            if not public_id:
                continue
            entries.append({
                "id": public_id, "object": "model", "created": 0,
                "owned_by": "playground",
            })
            for _, entry in instances:
                entries.append({
                    "id": f"{public_id}@{entry['node_id']}",
                    "object": "model", "created": 0,
                    "owned_by": entry.get("node", "local"),
                })
        entries.extend(self.nim_pool.model_entries())
        return entries

    async def health(self) -> dict[str, Any]:
        await self.refresh()
        healthy = await self._healthy_instances(list(self.instances))
        statuses = [
            {"name": name, "ok": name in healthy}
            for name in self.instances
        ]
        return {
            "ok": bool(statuses) and all(s["ok"] for s in statuses),
            "router": self.cfg.router_default,
            "instances": statuses,
            "instance_count": len(statuses),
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
            self._health_cache = {
                name: value for name, value in self._health_cache.items()
                if name in self.instances
            }
            for name in self.instances:
                self._inflight.setdefault(name, 0)
                self._probe_inflight.setdefault(name, 0)
            self._last_scan = time.time()

    async def proxy_chat(
        self, body: dict[str, Any], *, started: float | None = None,
    ) -> JSONResponse | StreamingResponse:
        """Forward one validated body; pinned names become wrapper names."""
        model = str(body.get("model") or "")
        nim_target = self.nim_pool.resolve(model)
        if nim_target is not None:
            base, pinned = nim_target
            return await self.nim_pool.forward(body, base, pinned, started=started)
        name, inst = await self._select(body)
        payload = dict(body)
        if "@" in model:
            payload["model"] = inst["model"]
            self._inflight[name] = self._inflight.get(name, 0) + 1
        url = inst["url"] + "/v1/chat/completions"
        client = self._get_client()
        if payload.get("stream"):
            try:
                cm = client.stream("POST", url, json=payload)
                upstream = await cm.__aenter__()
            except BaseException:
                self._release(name)
                raise
            if upstream.status_code >= 400:
                self._release(name)
                return await self._forward_error(cm, upstream)

            async def stream():
                try:
                    async for chunk in upstream.aiter_bytes():
                        if "@" in model:
                            chunk = _restore_stream_model(chunk, model)
                        self._observe_sse(chunk)
                        yield chunk
                finally:
                    await cm.__aexit__(None, None, None)
                    self._release(name)

            return StreamingResponse(stream(), media_type="text/event-stream")
        try:
            response = await client.post(url, json=payload)
            try:
                result: Any = response.json()
            except ValueError:
                result = {"error": {"message": response.text[:400]}}
            self._record_usage(result)
            if "@" in model and isinstance(result, dict) and "model" in result:
                result = dict(result)
                result["model"] = model
            return JSONResponse(result, status_code=response.status_code)
        finally:
            self._release(name)

    def _release_probe(self, name: str) -> None:
        self._probe_inflight[name] = max(0, self._probe_inflight.get(name, 0) - 1)

    def _release(self, name: str) -> None:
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
        if self._probe_task is not None:
            self._probe_task.cancel()
            try:
                await self._probe_task
            except asyncio.CancelledError:
                pass
            self._probe_task = None
        await self.nim_pool.close()
        if self._client is not None:
            await self._client.aclose()
            self._client = None
