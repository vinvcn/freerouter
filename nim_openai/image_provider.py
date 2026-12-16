"""Isolated image provider with bounded, independently owned parallel workers."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from collections import deque
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx

from .drain import tracked_task, admission
from .errors import OpenAIError, UpstreamProtocolError
from .image_api import ImageStore, decode_artifacts, validate_job
from .image_browser import ImageBrowser, adopt_pages
from .image_models import IMAGE_MODELS, model_by_id

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class ImageConfig:
    cdp_ws: str
    output_dir: Path
    host: str = "127.0.0.1"
    port: int = 21480
    proxy: str | None = None
    local_api_key: str | None = None
    node_label: str = "Hongkong-02"
    request_timeout_s: float = 300.0
    idle_freeze_after_s: float = 120.0
    worker_urls: tuple[str, ...] = ()
    max_queue: int = 16
    inherit_legacy_metrics: bool = False
    state_dir: Path | None = None


@dataclass
class ImageWorker:
    id: str
    base_url: str
    client: Any
    lock: asyncio.Lock


class ImageMetrics:
    def __init__(self) -> None:
        self.started = time.monotonic()
        self.total = 0
        self.succeeded = 0
        self.failed = 0
        self.active = 0
        self.running = 0
        self.waiting = 0
        self.queued = 0
        self.images = 0
        self.latencies: deque[float] = deque(maxlen=200)
        self.models: dict[str, dict[str, Any]] = {}
        self.history: deque[dict[str, Any]] = deque(maxlen=100)
        self.last_error: str | None = None
        self.client_timeouts = 0

    def start(self, queued: bool) -> None:
        self.total += 1
        self.active += 1
        if queued:
            self.queued += 1

    def start_running(self) -> None:
        self.waiting = max(0, self.waiting - 1)
        self.running += 1

    def finish(self, model: str, duration: float, error: str | None) -> None:
        self.active = max(0, self.active - 1)
        self.running = max(0, self.running - 1)
        if error:
            self.failed += 1
            self.last_error = error[:500]
        else:
            self.succeeded += 1
            self.images += 1
            self.latencies.append(duration)
        state = self.models.setdefault(
            model,
            {"requests": 0, "successes": 0, "errors": 0, "images": 0, "latencies": []},
        )
        state["requests"] += 1
        state["errors" if error else "successes"] += 1
        if not error:
            state["images"] += 1
            state["latencies"] = (state["latencies"] + [round(duration, 3)])[-200:]
        self.history.append(
            {
                "ts": time.time(),
                "model": model,
                "duration_s": round(duration, 3),
                "ok": error is None,
                "error": error[:300] if error else None,
            }
        )

    def discard(self, *, running: bool) -> None:
        self.active = max(0, self.active - 1)
        if running:
            self.running = max(0, self.running - 1)
        else:
            self.waiting = max(0, self.waiting - 1)

    def fail(self, error: str, *, running: bool) -> None:
        self.discard(running=running)
        self.failed += 1
        self.last_error = error[:500]

    def snapshot(self) -> dict[str, Any]:
        def summary(values: list[float]) -> dict[str, Any]:
            if not values:
                return {"samples": 0, "mean_s": None, "p90_s": None, "max_s": None}
            ordered = sorted(values)
            return {
                "samples": len(values),
                "mean_s": round(sum(values) / len(values), 3),
                "p90_s": round(ordered[int((len(values) - 1) * 0.9)], 3),
                "max_s": round(ordered[-1], 3),
            }

        models = {}
        for model, state in self.models.items():
            models[model] = {
                **{key: value for key, value in state.items() if key != "latencies"},
                **summary(state["latencies"]),
                "history": [
                    entry for entry in reversed(self.history) if entry["model"] == model
                ][:20],
            }
        return {
            "ok": True,
            "uptime_s": round(time.monotonic() - self.started, 1),
            "requests_total": self.total,
            "successes_total": self.succeeded,
            "errors_total": self.failed,
            "active_requests": self.active,
            "running_requests": self.running,
            "waiting_requests": self.waiting,
            "queued_total": self.queued,
            "client_timeouts_total": self.client_timeouts,
            "images_total": self.images,
            "last_error": self.last_error,
            **summary(list(self.latencies)),
            "success_rate": round(self.succeeded / self.total, 4)
            if self.total
            else None,
            "models": models,
        }


class ImageProvider:
    session_ttl_s = 86400
    max_dashboard_sessions = 128

    def __init__(
        self, cfg: ImageConfig, *, browser: ImageBrowser | None = None
    ) -> None:
        self.cfg = cfg
        self.browser = browser or (
            None
            if cfg.worker_urls
            else ImageBrowser(cfg.cdp_ws, idle_after_s=cfg.idle_freeze_after_s)
        )
        if self.browser is not None:
            self.browser.node_label = cfg.node_label
        self.store = ImageStore(cfg.output_dir)
        self.metrics = ImageMetrics()
        self._queue = asyncio.Lock()
        self._task: asyncio.Task[None] | None = None
        self._state_lock = asyncio.Lock()
        self._desired = {model.public_id: model.available for model in IMAGE_MODELS}
        self._operation: asyncio.Lock = asyncio.Lock()
        self._controlling = False
        self._state_dir = cfg.state_dir or cfg.output_dir.parent
        state_dir = self._state_dir
        state_dir.mkdir(parents=True, exist_ok=True)
        if cfg.state_dir is not None:
            state_dir.chmod(0o700)
        self._state_path = state_dir / "provider-state.json"
        self._metrics_path = state_dir / (
            "provider-metrics.json"
            if not cfg.worker_urls
            else "frontend-provider-metrics.json"
        )
        if not cfg.worker_urls and cfg.node_label != "Hongkong-02":
            self._metrics_path = state_dir / f"{cfg.node_label}-metrics.json"
        self._dashboard_sessions: dict[str, float] = {}
        self.workers: list[ImageWorker] = []
        self._worker_http: Any = None
        self._worker_tasks: set[asyncio.Task[dict[str, Any]]] = set()
        self._worker_pages: dict[str, list[dict[str, Any]]] = {}
        self._worker_errors: dict[str, str] = {}
        self._configure_workers(cfg.worker_urls)
        metrics_path = self._metrics_path
        if cfg.inherit_legacy_metrics and not self._metrics_path.exists():
            legacy = self._state_dir / "provider-metrics.json"
            if legacy.is_file():
                self._metrics_path = legacy
        self._load_state()
        self._metrics_path = metrics_path

    def _configure_workers(self, urls: tuple[str, ...] | list[str]) -> None:
        if not urls:
            return
        import httpx

        self._worker_http = httpx.AsyncClient(
            timeout=httpx.Timeout(self.cfg.request_timeout_s + 30, connect=10),
            trust_env=False,
        )
        self.workers = [
            ImageWorker(f"worker-{index}", url.rstrip("/"), self._worker_http, asyncio.Lock())
            for index, url in enumerate(urls, 1)
        ]

    @property
    def parallelism(self) -> int:
        return len(self.workers) if self.workers else 1

    def configure_workers(self, workers: list[tuple[str, Any]]) -> None:
        """Inject worker transports for the same public provider API tests."""
        self.workers = [
            ImageWorker(f"worker-{index}", url, client, asyncio.Lock())
            for index, (url, client) in enumerate(workers, 1)
        ]

    def _load_state(self) -> None:
        try:
            desired = json.loads(self._state_path.read_text(encoding="utf-8"))
        except (OSError, ValueError, TypeError):
            log.warning("ignored invalid image provider state; defaults retained")
        else:
            if isinstance(desired, dict):
                for model in IMAGE_MODELS:
                    saved_enabled = desired.get(model.public_id, model.available)
                    self._desired[model.public_id] = (
                        model.available and saved_enabled is not False
                    )
                    if self.browser is not None:
                        self.browser.set_enabled(
                            model.public_id, self._desired[model.public_id]
                        )
        try:
            metrics = json.loads(self._metrics_path.read_text(encoding="utf-8"))
            if not isinstance(metrics, dict):
                raise ValueError("metrics must be an object")
            history = metrics.get("history", [])
            latencies = metrics.get("latencies", [])
            saved_models = metrics.get("models") or {}
            if (
                not isinstance(history, list)
                or not isinstance(latencies, list)
                or not isinstance(saved_models, dict)
            ):
                raise ValueError("invalid metrics collections")
            restored = ImageMetrics()
            for key in (
                "total", "succeeded", "failed", "queued", "images", "client_timeouts"
            ):
                setattr(restored, key, int(metrics.get(key, 0)))
            last_error = metrics.get("last_error")
            if last_error is not None and not isinstance(last_error, str):
                raise ValueError("invalid metrics last_error")
            restored.last_error = last_error
            history = history[-100:]
            if any(
                not isinstance(entry, dict) or not isinstance(entry.get("model"), str)
                for entry in history
            ):
                raise ValueError("invalid metrics history entry")
            restored.history.extend(history)
            for model in IMAGE_MODELS:
                saved = saved_models.get(model.public_id, {})
                if not isinstance(saved, dict):
                    raise ValueError("invalid model metrics")
                state = restored.models.setdefault(
                    model.public_id,
                    {
                        "requests": 0,
                        "successes": 0,
                        "errors": 0,
                        "images": 0,
                        "latencies": [],
                    },
                )
                for key in ("requests", "successes", "errors", "images"):
                    state[key] = int(saved.get(key, 0))
                model_latencies = saved.get("latencies", [])
                if not isinstance(model_latencies, list):
                    raise ValueError("invalid model latency history")
                state["latencies"] = [float(value) for value in model_latencies][-200:]
            restored.latencies.extend(float(value) for value in latencies)
            self.metrics = restored
        except (OSError, ValueError, TypeError):
            log.warning("ignored invalid image provider metrics; defaults retained")

    def _save_state(self) -> None:
        self._state_path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self._state_path.with_suffix(".tmp")
        temporary.write_text(
            json.dumps(self._desired, indent=2) + "\n", encoding="utf-8"
        )
        os.replace(temporary, self._state_path)

    def _save_metrics(self) -> None:
        self._metrics_path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self._metrics_path.with_suffix(".tmp")
        temporary.write_text(
            json.dumps(
                {
                    "total": self.metrics.total,
                    "succeeded": self.metrics.succeeded,
                    "failed": self.metrics.failed,
                    "queued": self.metrics.queued,
                    "client_timeouts": self.metrics.client_timeouts,
                    "images": self.metrics.images,
                    "last_error": self.metrics.last_error,
                    "history": list(self.metrics.history),
                    "latencies": list(self.metrics.latencies),
                    "models": {
                        model: {key: value for key, value in state.items()}
                        for model, state in self.metrics.models.items()
                    },
                },
                indent=2,
            )
            + "\n",
            encoding="utf-8",
        )
        os.replace(temporary, self._metrics_path)

    def models(self) -> list[dict[str, Any]]:
        return [
            {
                "id": model.public_id,
                "label": model.label,
                "object": "model",
                "created": 0,
                "owned_by": model.owned_by,
                "capabilities": model.capabilities(),
            }
            for model in IMAGE_MODELS
        ]

    async def adopt(self) -> None:
        self.browser.pages = await adopt_pages(
            self.browser.cdp,
            list(IMAGE_MODELS),
            node_label=self.cfg.node_label,
            desired=self._desired,
            registry_path=self._state_dir / f"{self.cfg.node_label}-pages.json",
        )

    async def startup(self) -> None:
        if self.workers:
            self._task = asyncio.create_task(self._worker_watchdog())
            return
        await self.adopt()
        await self.browser.recover_stale_pages()
        missing = [
            model.public_id
            for model in IMAGE_MODELS
            if model.available and model.public_id not in self.browser.pages
        ]
        if missing:
            await self.browser.close()
            raise OpenAIError(
                f"required image contexts are not ready: {', '.join(missing)}",
                status_code=503,
                code="page_not_ready",
            )
        self._task = asyncio.create_task(self._idle_watchdog())

    async def close(self) -> None:
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        if self.browser is not None:
            await self.browser.close()
        if self._worker_tasks:
            for task in self._worker_tasks:
                task.cancel()
            await asyncio.gather(*self._worker_tasks, return_exceptions=True)
        if self._worker_http is not None:
            await self._worker_http.aclose()
            self._worker_http = None

    def _worker_done(self, task: asyncio.Task[dict[str, Any]]) -> None:
        self._worker_tasks.discard(task)
        if not task.cancelled():
            task.exception()

    @staticmethod
    def _operation_done(task: asyncio.Task[Any]) -> None:
        if not task.cancelled():
            task.exception()

    async def _worker_watchdog(self) -> None:
        while True:
            with admission("frontend") as accepted:
                if accepted:
                    for worker in self.workers:
                        try:
                            response = await worker.client.get(
                                worker.base_url + "/api/state",
                                headers={"Authorization": f"Bearer {self.cfg.local_api_key}"},
                            )
                            result = response.json()
                            if response.status_code != 200:
                                raise RuntimeError("worker state is unavailable")
                            pages = result.get("pages") or []
                            for page in pages:
                                page["worker"] = worker.id
                            self._worker_pages[worker.id] = pages
                            self._worker_errors.pop(worker.id, None)
                        except Exception as exc:
                            self._worker_errors[worker.id] = type(exc).__name__
            await asyncio.sleep(5)

    async def resources(self, local: dict[str, Any]) -> dict[str, Any]:
        """Aggregate frontend and worker-owned processes without double counting."""
        if not self.workers:
            return local

        async def fetch(worker: ImageWorker) -> dict[str, Any]:
            response = await worker.client.get(
                worker.base_url + "/api/resources",
                headers={"Authorization": f"Bearer {self.cfg.local_api_key}"},
            )
            if response.status_code != 200:
                raise RuntimeError("worker resources are unavailable")
            data = response.json()
            if not isinstance(data, dict):
                raise ValueError("worker resources must be an object")
            return data

        responses = await asyncio.gather(
            *(fetch(worker) for worker in self.workers), return_exceptions=True
        )
        keys = ("cpu_percent", "rss_mb", "pss_mb", "uss_mb", "processes")
        frontend = local.get("provider")
        if not isinstance(frontend, dict):
            raise ValueError("frontend provider resources are unavailable")
        frontend_complete = local.get("complete") is not False and all(
            isinstance(frontend.get(key), (int, float))
            and not isinstance(frontend.get(key), bool)
            for key in keys
        )
        components = [frontend] if frontend_complete else []
        workers = []
        errors = {}
        if not frontend_complete:
            local_errors = local.get("errors")
            errors["frontend"] = (
                dict(local_errors)
                if isinstance(local_errors, dict) and local_errors
                else {"sampling": "pending"}
            )
        for worker, data in zip(self.workers, responses, strict=True):
            if isinstance(data, Exception):
                errors[worker.id] = type(data).__name__
                continue
            try:
                if data.get("complete") is False:
                    raise ValueError("worker resource sample is incomplete")
                provider = data["provider"]
                chrome = data["chrome"]
                if not isinstance(provider, dict) or not isinstance(chrome, dict):
                    raise ValueError("invalid worker resource components")
                for component in (provider, chrome):
                    if any(
                        not isinstance(component.get(key), (int, float))
                        or isinstance(component.get(key), bool)
                        for key in keys
                    ):
                        raise ValueError("invalid worker resource measurements")
            except (KeyError, TypeError, ValueError):
                errors[worker.id] = "invalid_resources"
                continue
            components.extend((provider, chrome))
            workers.append({
                "id": worker.id,
                "provider": provider,
                "chrome": chrome,
                "peaks": {
                    key: round(sum(
                        component[f"peak_{key}"]
                        for component in (provider, chrome)
                        if isinstance(component.get(f"peak_{key}"), (int, float))
                    ), 2)
                    if all(
                        isinstance(component.get(f"peak_{key}"), (int, float))
                        for component in (provider, chrome)
                    ) else None
                    for key in ("pss_mb", "uss_mb", "rss_mb")
                },
            })
        peak_components = [
            {
                key: frontend.get(f"peak_{key}", frontend.get(key))
                if isinstance(
                    frontend.get(f"peak_{key}", frontend.get(key)), (int, float)
                )
                else None
                for key in ("pss_mb", "uss_mb", "rss_mb")
            },
            *(worker["peaks"] for worker in workers),
        ]
        return {
            "ts": time.time(),
            **{
                key: round(sum(component[key] for component in components), 2)
                if components
                and all(component.get(key) is not None for component in components)
                else None
                for key in keys
            },
            **{
                f"peak_{key}": round(sum(
                    component[key] for component in peak_components
                    if component[key] is not None
                ), 2)
                if not errors
                and all(component[key] is not None for component in peak_components)
                else None
                for key in ("pss_mb", "uss_mb", "rss_mb")
            },
            "peak_scope": (
                "sum of per-component lifetime peaks; these maxima are not "
                "necessarily simultaneous"
            ),
            "complete": not errors,
            "errors": errors,
            "scope": (
                "PSS (shared pages apportioned), USS (private), and RSS for "
                "the frontend + each worker and its owned Chrome tree(s)"
            ),
            "frontend": frontend,
            "workers": workers,
            "history": [],
        }

    def passive_state(self) -> dict[str, Any]:
        return {
            "node": self.cfg.node_label,
            "provider": "playground-image",
            "models": self.models(),
            "pages": [
                page
                for worker in self.workers
                for page in self._worker_pages.get(worker.id, [])
            ],
            "desired": self._desired,
            "active_requests": self.metrics.active,
            "running_requests": self.metrics.running,
            "waiting_requests": self.metrics.waiting,
            "parallelism": self.parallelism,
            "workers": [
                {
                    "id": worker.id,
                    "busy": worker.lock.locked(),
                    "error": self._worker_errors.get(worker.id),
                }
                for worker in self.workers
            ],
        }

    async def _idle_watchdog(self) -> None:
        while True:
            try:
                with admission("worker") as accepted:
                    if accepted:
                        await self.browser.freeze_idle()
            except Exception as exc:
                log.debug("idle freeze: %s", exc)
            await asyncio.sleep(5)

    def auth(self, header: str | None) -> None:
        if not self.cfg.local_api_key or header != f"Bearer {self.cfg.local_api_key}":
            raise OpenAIError(
                "invalid local API key", status_code=401, code="invalid_api_key"
            )

    def login(self, key: str) -> str:
        import secrets

        if not self.cfg.local_api_key or not secrets.compare_digest(
            key, self.cfg.local_api_key
        ):
            raise OpenAIError(
                "invalid local API key", status_code=401, code="invalid_api_key"
            )
        now = time.time()
        self._dashboard_sessions = {
            token: expires
            for token, expires in self._dashboard_sessions.items()
            if expires > now
        }
        if len(self._dashboard_sessions) >= self.max_dashboard_sessions:
            oldest = min(self._dashboard_sessions, key=self._dashboard_sessions.get)
            self._dashboard_sessions.pop(oldest, None)
        token = secrets.token_urlsafe(32)
        self._dashboard_sessions[token] = now + self.session_ttl_s
        return token

    def dashboard_auth(self, header: str | None, cookie: str | None) -> None:
        expires = self._dashboard_sessions.get(cookie) if cookie else None
        if expires is not None and expires > time.time():
            return
        if cookie:
            self._dashboard_sessions.pop(cookie, None)
        self.auth(header)

    async def generate(self, body: dict[str, Any], *, editing: bool) -> dict[str, Any]:
        job = validate_job(body, editing=editing)
        if not self._desired.get(job.model.public_id, False):
            raise OpenAIError(
                "model is disabled", status_code=503, code="model_disabled"
            )
        started = time.monotonic()
        async with self._operation:
            if self._controlling:
                raise OpenAIError(
                    "model control is in progress; retry after it completes",
                    status_code=409,
                    code="model_busy",
                )
            if self.metrics.waiting >= self.cfg.max_queue:
                raise OpenAIError(
                    "image request queue is full", status_code=429, code="queue_full"
                )
            was_queued = self.metrics.active >= self.parallelism
            self.metrics.start(was_queued)
            if was_queued:
                self.metrics.waiting += 1
            else:
                self.metrics.running += 1
        deadline = "image request exceeded the provider deadline"
        state = {
            "was_queued": was_queued,
            "running": not was_queued,
            "forwarded": False,
            "settled": False,
        }
        operation = (
            self._generate_distributed(
                body, editing=editing, state=state, started=started
            )
            if self.workers
            else self._generate_local(job, state)
        )
        operation_task = tracked_task(operation)
        operation_task.add_done_callback(self._operation_done)
        try:
            done, _ = await asyncio.wait(
                {operation_task}, timeout=self.cfg.request_timeout_s
            )
            if operation_task not in done:
                raise TimeoutError
            result = operation_task.result()
            if not self.workers:
                self.metrics.finish(
                    job.model.public_id, time.monotonic() - started, None
                )
                state["settled"] = True
                self._save_metrics()
            return result
        except TimeoutError as exc:
            if self.workers:
                self.metrics.client_timeouts += 1
                if not state["forwarded"] and not state["settled"]:
                    self.metrics.fail(deadline, running=state["running"])
                    state["settled"] = True
            elif not state["settled"]:
                self.metrics.fail(deadline, running=state["running"])
                state["settled"] = True
            self._save_metrics()
            raise OpenAIError(
                deadline, status_code=504, code="upstream_timeout"
            ) from exc
        except asyncio.CancelledError:
            if not self.workers and not state["settled"]:
                self.metrics.discard(running=state["running"])
                state["settled"] = True
            elif self.workers and not state["forwarded"] and not state["settled"]:
                self.metrics.discard(running=state["running"])
                state["settled"] = True
            self._save_metrics()
            raise
        except Exception as exc:
            if not self.workers and not state["settled"]:
                self.metrics.fail(
                    str(exc) or "request did not start", running=state["running"]
                )
                state["settled"] = True
            elif self.workers and not state["forwarded"] and not state["settled"]:
                self.metrics.fail(
                    str(exc) or "request did not start", running=state["running"]
                )
                state["settled"] = True
            self._save_metrics()
            raise
        finally:
            if not operation_task.done():
                operation_task.cancel()
                if not self.workers or not state["forwarded"]:
                    await asyncio.gather(operation_task, return_exceptions=True)

    async def _generate_distributed(
        self,
        body: dict[str, Any],
        *,
        editing: bool,
        state: dict[str, Any],
        started: float,
    ) -> dict[str, Any]:
        worker = await self._acquire_worker()
        if worker is None:
            raise OpenAIError(
                "image workers are unavailable",
                status_code=503,
                code="worker_unavailable",
            )
        try:
            if state["was_queued"]:
                self.metrics.start_running()
                state["running"] = True
            path = "/v1/images/edits" if editing else "/v1/images/generations"
            task = tracked_task(
                self._worker_generate(worker, path, body, started, state)
            )
            self._worker_tasks.add(task)
            task.add_done_callback(self._worker_done)
            state["forwarded"] = True
        except BaseException:
            if not state["forwarded"]:
                worker.lock.release()
            raise
        return await asyncio.shield(task)

    async def _worker_generate(
        self, worker: ImageWorker, path: str, body: dict[str, Any], started: float,
        state: dict[str, Any],
    ) -> dict[str, Any]:
        error: str | None = None
        attempted: set[str] = set()
        current: ImageWorker | None = worker
        try:
            while True:
                assert current is not None
                attempted.add(current.id)
                try:
                    response = await current.client.post(
                        current.base_url + path,
                        json=body,
                        headers={"Authorization": f"Bearer {self.cfg.local_api_key}"},
                    )
                except httpx.ConnectError as exc:
                    self._worker_errors[current.id] = type(exc).__name__
                    current.lock.release()
                    current = None
                    replacement = await self._acquire_worker(exclude=attempted)
                    if replacement is None:
                        raise OpenAIError(
                            f"image worker is unavailable: {type(exc).__name__}",
                            status_code=503,
                            code="worker_unavailable",
                        ) from exc
                    current = replacement
                    continue
                except Exception as exc:
                    raise OpenAIError(
                        f"image worker is unavailable: {type(exc).__name__}",
                        status_code=503,
                        code="worker_unavailable",
                    ) from exc
                result = response.json()
                if not isinstance(result, dict):
                    raise UpstreamProtocolError("image worker returned a non-object response")
                if response.status_code != 200:
                    remote = result.get("error") or {}
                    if not isinstance(remote, dict):
                        raise UpstreamProtocolError("image worker returned an invalid error")
                    raise OpenAIError(
                        remote.get("message") or "image worker request failed",
                        status_code=response.status_code,
                        code=remote.get("code") or "worker_error",
                    )
                if not isinstance(result.get("images"), list) or not result["images"]:
                    raise UpstreamProtocolError("image worker returned no image")
                return result
        except (OpenAIError, UpstreamProtocolError) as exc:
            error = str(exc)
            raise
        except asyncio.CancelledError:
            error = "worker forwarding cancelled during provider shutdown"
            raise
        except ValueError as exc:
            error = "image worker returned invalid JSON"
            raise UpstreamProtocolError(error) from exc
        except Exception as exc:
            error = f"unexpected worker error: {type(exc).__name__}"
            raise
        finally:
            if current is not None:
                current.lock.release()
            self.metrics.finish(
                str(body.get("model") or "unknown"),
                time.monotonic() - started,
                error,
            )
            state["settled"] = True
            self._save_metrics()

    async def _acquire_worker(
        self, *, exclude: set[str] | None = None
    ) -> ImageWorker | None:
        excluded = exclude or set()
        while True:
            candidates = [
                worker
                for worker in self.workers
                if worker.id not in excluded and worker.id not in self._worker_errors
            ]
            if not candidates:
                return None
            for worker in candidates:
                if worker.id in self._worker_errors:
                    continue
                if not worker.lock.locked():
                    await worker.lock.acquire()
                    if worker.id in self._worker_errors:
                        worker.lock.release()
                        break
                    return worker
            await asyncio.sleep(0.02)

    async def _generate_local(self, job, state: dict[str, Any]) -> dict[str, Any]:
        if not state["was_queued"]:
            state["forwarded"] = True
        async with self._queue:
            if state["was_queued"]:
                self.metrics.start_running()
                state["running"] = True
            state["forwarded"] = True
            payload = await self.browser.run(
                job,
                proxy=self.cfg.proxy,
                timeout_s=self.cfg.request_timeout_s,
            )
            data, metadata = decode_artifacts(payload)
            image = self.store.save(job, data, metadata)
            result: dict[str, Any] = {
                "created": int(time.time()),
                "model": job.model.public_id,
                "data": [{"url": image["url"]}],
                "images": [image],
            }
            if job.response_format == "b64_json":
                import base64

                result["data"] = [
                    {"b64_json": base64.b64encode(data).decode("ascii")}
                ]
            return result

    async def health(self) -> dict[str, Any]:
        if self.workers:
            pages = []
            for worker in self.workers:
                try:
                    response = await worker.client.get(
                        worker.base_url + "/health",
                        headers={"Authorization": f"Bearer {self.cfg.local_api_key}"},
                    )
                    result = response.json()
                except Exception as exc:
                    raise OpenAIError(
                        f"image worker is unavailable: {worker.id}",
                        status_code=503,
                        code="page_not_ready",
                    ) from exc
                if response.status_code != 200:
                    remote = result.get("error") or {}
                    raise OpenAIError(
                        remote.get("message") or "image worker is not ready",
                        status_code=response.status_code,
                        code=remote.get("code") or "page_not_ready",
                    )
                pages.extend(result["models"])
            return {
                "ok": True,
                "backend": "playground-image",
                "node": self.cfg.node_label,
                "proxy": self.cfg.proxy or "env",
                "models": pages,
                "active_requests": self.metrics.active,
                "running_requests": self.metrics.running,
                "waiting_requests": self.metrics.waiting,
                "parallelism": self.parallelism,
                "idle_freeze_after_s": self.cfg.idle_freeze_after_s,
            }
        pages = await self.browser.snapshot(inspect=True)
        unhealthy = [
            page["model"]
            for page in pages
            if page["enabled"] and page["ready"] is not True
        ]
        if unhealthy:
            raise OpenAIError(
                f"image pages are not ready: {', '.join(unhealthy)}",
                status_code=503,
                code="page_not_ready",
            )
        missing = [
            model.public_id
            for model in IMAGE_MODELS
            if model.available and model.public_id not in self.browser.pages
        ]
        if missing:
            raise OpenAIError(
                f"required image contexts are unavailable: {', '.join(missing)}",
                status_code=503,
                code="page_not_ready",
            )
        return {
            "ok": True,
            "backend": "playground-image",
            "node": self.cfg.node_label,
            "proxy": self.cfg.proxy or "env",
            "models": pages,
            "active_requests": self.metrics.active,
            "running_requests": self.metrics.running,
            "waiting_requests": self.metrics.waiting,
            "parallelism": self.parallelism,
            "idle_freeze_after_s": self.cfg.idle_freeze_after_s,
        }

    async def control(self, body: dict[str, Any]) -> dict[str, Any]:
        model_id = str(body.get("model") or "")
        action = str(body.get("action") or "")
        model = model_by_id(model_id)
        if model is None:
            raise OpenAIError(
                "unknown image model", status_code=404, code="model_not_found"
            )
        if action not in {"enable", "disable", "retry"}:
            raise OpenAIError(
                "action must be enable, disable or retry", code="invalid_action"
            )
        async with self._operation:
            self._controlling = True
        try:
            return await self._control_excluding_generation(body)
        finally:
            async with self._operation:
                self._controlling = False

    async def _control_excluding_generation(self, body: dict[str, Any]) -> dict[str, Any]:
        model_id = str(body.get("model") or "")
        model = model_by_id(model_id)
        assert model is not None
        async with self._operation:
            if self.metrics.active:
                raise OpenAIError(
                    "wait for the active image request to drain",
                    status_code=409,
                    code="model_busy",
                )
            if self.workers:
                locks = [worker.lock for worker in self.workers]
                for lock in locks:
                    await lock.acquire()
                try:
                    pages = []
                    applied: list[tuple[ImageWorker, bool]] = []
                    try:
                        for worker in self.workers:
                            response = await worker.client.get(
                                worker.base_url + "/api/state",
                                headers={"Authorization": f"Bearer {self.cfg.local_api_key}"},
                            )
                            previous = response.json().get("desired", {}).get(model_id, True)
                            applied.append((worker, previous))
                            response = await worker.client.post(
                                worker.base_url + "/api/models/action",
                                json=body,
                                headers={"Authorization": f"Bearer {self.cfg.local_api_key}"},
                            )
                            result = response.json()
                            if response.status_code != 200:
                                remote = result.get("error") or {}
                                raise OpenAIError(
                                    remote.get("message") or "image worker control failed",
                                    status_code=response.status_code,
                                    code=remote.get("code") or "worker_control_failed",
                                )
                            pages.extend(result["models"])
                    except Exception as exc:
                        rollback_errors = []
                        for worker, previous in reversed(applied):
                            try:
                                response = await worker.client.post(
                                    worker.base_url + "/api/models/action",
                                    json={
                                        "model": model_id,
                                        "action": "enable" if previous else "disable",
                                    },
                                    headers={"Authorization": f"Bearer {self.cfg.local_api_key}"},
                                )
                                if response.status_code != 200:
                                    rollback_errors.append(worker.id)
                            except Exception:
                                rollback_errors.append(worker.id)
                        if rollback_errors:
                            raise OpenAIError(
                                f"{exc}; rollback failed for {', '.join(rollback_errors)}",
                                status_code=503,
                                code="worker_control_inconsistent",
                            ) from exc
                        raise
                    self._desired[str(body.get("model") or "")] = body.get("action") != "disable"
                    self._save_state()
                    return {
                        "ok": True,
                        "model": str(body.get("model") or ""),
                        "desired": body.get("action") != "disable",
                        "action": str(body.get("action") or ""),
                        "models": pages,
                    }
                finally:
                    for lock in locks:
                        lock.release()
            return await self._control_local(body)

    async def _control_local(self, body: dict[str, Any]) -> dict[str, Any]:
        model_id = str(body.get("model") or "")
        action = str(body.get("action") or "")
        model = model_by_id(model_id)
        enabled = action != "disable"
        if enabled and not model.available:
            raise OpenAIError(
                model.unavailable_reason or "model is unavailable",
                status_code=503,
                code="model_unavailable",
            )
        if action == "retry":
            await self.browser.retry_model(model, node_label=self.cfg.node_label)
            self._desired[model_id] = True
        else:
            await self.browser.set_model_state(model, enabled)
            self._desired[model_id] = enabled
        self._save_state()
        return {
            "ok": True,
            "model": model_id,
            "desired": enabled,
            "action": action,
            "models": await self.browser.snapshot(),
        }

    def state(self) -> dict[str, Any]:
        if self.workers:
            return self.passive_state()
        return {
            "node": self.cfg.node_label,
            "provider": "playground-image",
            "models": self.models(),
            "pages": (
                [page.public() for page in self.browser.pages.values()]
                if self.browser is not None else []
            ),
            "desired": self._desired,
            "active_requests": self.metrics.active,
            "running_requests": self.metrics.running,
            "waiting_requests": self.metrics.waiting,
            "parallelism": self.parallelism,
            "workers": [
                {"id": "worker-1", "busy": self.metrics.running > 0, "error": None}
            ],
        }
