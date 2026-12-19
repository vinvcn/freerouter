"""Declarative lifecycle controller for Playground models.

The controller owns desired state, one serialized worker per model and the
failure/recovery policy.  Router and wrapper processes remain data-plane
components; they never change their own lifecycle state.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import threading
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import uvicorn
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route

from .drain import Barrier, acquire, admission
from .failures import (
    PRESERVE_TAB_CATEGORIES,
    Failure,
    classify_failure,
    is_external_failure,
)
from .lifecycle_runtime import (
    BaseRuntime,
    LifecycleConfig,
    LifecycleFailure,
    ModelSpec,
    NodeSpec,
    build_runtime,
    http_json,
    load_config,
)

log = logging.getLogger(__name__)

# Request quality alone cannot establish that a local instance is broken.
REQUEST_WARNINGS = frozenset({"timeout", "capacity", "upstream_5xx"})


def _atomic_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    os.replace(tmp, path)


def _blank_node() -> dict[str, Any]:
    return {
        "phase": "idle",
        "attempts": 0,
        "capacity_retries": 0,
        "signature": None,
        "category": None,
        "error": None,
        "next_retry_ts": None,
        "observe_until": None,
        "last_validation_ts": None,
    }


def _blank_model(desired: bool) -> dict[str, Any]:
    return {
        "desired": desired,
        "phase": "preparing" if desired else "disabled",
        "nodes": {},
        "operation": None,
        "last_operation": None,
        "ever_ready": False,
        "recovering": False,
        "restart_pending": False,
        "last_restart_ts": None,
        "updated_ts": time.time(),
    }


class LifecycleStore:
    def __init__(self, config: LifecycleConfig) -> None:
        self.config = config
        self.lock = threading.RLock()
        self.desired_path = config.state_dir / "desired.json"
        self.status_path = config.state_dir / "status.json"
        if self.desired_path.exists():
            try:
                with self.desired_path.open(encoding="utf-8") as handle:
                    desired = json.load(handle)
            except (OSError, ValueError) as exc:
                raise RuntimeError(
                    f"refusing to overwrite unreadable desired state: "
                    f"{self.desired_path}: {exc}"
                ) from exc
            desired_models = (
                desired.get("models") if isinstance(desired, dict) else None
            )
            if not isinstance(desired_models, dict):
                raise RuntimeError(
                    f"invalid desired state schema: {self.desired_path}"
                )
            for public_id, value in desired_models.items():
                if not isinstance(public_id, str) or not isinstance(value, bool):
                    raise RuntimeError(
                        f"invalid desired state entry: {public_id!r}={value!r}"
                    )
        else:
            desired_models = {
                model.public_id: model.initial_enabled
                for model in config.models
            }
            _atomic_json(
                self.desired_path,
                {"version": 1, "models": desired_models},
            )
        try:
            with self.status_path.open(encoding="utf-8") as handle:
                status = json.load(handle)
            if not isinstance(status, dict):
                raise ValueError("status must be an object")
        except (OSError, ValueError) as exc:
            status = {}
            if self.status_path.exists():
                corrupt = self.status_path.with_name(
                    f"status.corrupt-{int(time.time())}.json"
                )
                try:
                    os.replace(self.status_path, corrupt)
                except OSError:
                    pass
                log.warning("ignored corrupt lifecycle status: %s", exc)
        loaded = status.get("models")
        self.models: dict[str, dict[str, Any]] = {}
        for model in config.models:
            desired_enabled = (
                desired_models[model.public_id]
                if model.public_id in desired_models
                else model.initial_enabled
            )
            state = _blank_model(desired_enabled)
            previous = loaded.get(model.public_id) if isinstance(loaded, dict) else None
            if isinstance(previous, dict):
                nodes = previous.get("nodes")
                if isinstance(nodes, dict):
                    for node in config.nodes:
                        old = nodes.get(node.id)
                        if not isinstance(old, dict):
                            continue
                        clean = _blank_node()
                        for key in clean:
                            if key in old:
                                clean[key] = old[key]
                        if not isinstance(clean["phase"], str):
                            clean["phase"] = "idle"
                        for key in ("next_retry_ts", "observe_until",
                                    "last_validation_ts"):
                            value = clean.get(key)
                            if value is not None and not isinstance(
                                value, (int, float),
                            ):
                                clean[key] = None
                        try:
                            clean["attempts"] = int(clean.get("attempts") or 0)
                        except (TypeError, ValueError):
                            clean["attempts"] = 0
                        if (
                            clean["phase"] == "observing"
                            and float(clean.get("observe_until") or 0) <= time.time()
                        ):
                            clean["phase"] = "ready"
                        state["nodes"][node.id] = clean
                state["ever_ready"] = bool(previous.get("ever_ready"))
                state["recovering"] = bool(previous.get("recovering"))
                state["restart_pending"] = bool(
                    previous.get("restart_pending")
                )
                last_restart = previous.get("last_restart_ts")
                if isinstance(last_restart, (int, float)):
                    state["last_restart_ts"] = float(last_restart)
                operation = previous.get("operation")
                if isinstance(operation, dict) and operation.get("active"):
                    state["operation"] = {
                        **operation,
                        "active": False,
                        "message": "controller restarted; resuming reconciliation",
                    }
                last_operation = previous.get("last_operation")
                if isinstance(last_operation, dict):
                    state["last_operation"] = last_operation
            for node in config.nodes:
                state["nodes"].setdefault(node.id, _blank_node())
            if desired_enabled:
                ready = sum(
                    1 for node in config.nodes
                    if state["nodes"][node.id].get("phase") == "ready"
                )
                if ready == len(config.nodes):
                    state["phase"] = "ready"
                elif ready:
                    state["phase"] = "degraded"
                elif state["ever_ready"]:
                    state["phase"] = "unavailable"
                else:
                    state["phase"] = "preparing"
            self.models[model.public_id] = state
        self.save_status()

    def save_status(self) -> None:
        with self.lock:
            _atomic_json(
                self.status_path,
                {
                    "version": 1,
                    "updated_ts": time.time(),
                    "models": self.models,
                },
            )

    def save_desired(self) -> None:
        with self.lock:
            _atomic_json(
                self.desired_path,
                {
                    "version": 1,
                    "models": {
                        public_id: bool(state["desired"])
                        for public_id, state in self.models.items()
                    },
                },
            )


class LifecycleManager:
    def __init__(
        self,
        config: LifecycleConfig,
        *,
        runtime: BaseRuntime | None = None,
    ) -> None:
        self.config = config
        self.runtime = runtime or build_runtime(config)
        self.store = LifecycleStore(config)
        self.models = {model.public_id: model for model in config.models}
        self.nodes = config.node_map
        self._locks = {
            node_id: threading.Lock() for node_id in self.nodes
        }
        self._pages_locks = {
            node_id: threading.Lock() for node_id in self.nodes
        }
        self._events = {
            public_id: threading.Event() for public_id in self.models
        }
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []
        self._router_lock = threading.Lock()
        self._router_failures: dict[str, dict[str, Any]] = {}
        self._router_failures_at = 0.0
        self._last_router_payload: dict[str, Any] | None = None
        self._lifecycle_lock = threading.Lock()
        # Wrapper health is transiently slow when the host is busy; only a
        # repeated miss demotes a ready node. Keyed by (model, node).
        self._health_misses: dict[tuple[str, str], int] = {}

    # -- lifecycle -----------------------------------------------------
    def start(self) -> None:
        root = os.environ.get("NIM_DRAIN_DIR")
        if root is not None:
            self._registration = acquire(root, f"lifecycle-{os.getpid()}", True)
        for public_id in self.models:
            thread = threading.Thread(
                target=self._worker,
                args=(public_id,),
                name=f"lifecycle-{public_id}",
                daemon=True,
            )
            thread.start()
            self._threads.append(thread)

    def stop(self) -> None:
        self._stop.set()
        for event in self._events.values():
            event.set()
        for thread in self._threads:
            thread.join(timeout=5)
        if hasattr(self, "_registration") and not any(t.is_alive() for t in self._threads):
            self._registration.close()

    # -- API -----------------------------------------------------------
    def snapshot(self) -> dict[str, Any]:
        with self.store.lock:
            models = []
            for spec in self.config.models:
                state = self.store.models[spec.public_id]
                nodes = []
                for node in self.config.nodes:
                    node_state = dict(state["nodes"].get(node.id) or {})
                    node_state.update({
                        "id": node.id,
                        "label": node.label,
                        "instance": self.config.instance_name(spec, node),
                        "port": spec.ports[node.id],
                    })
                    if node_state.get("phase") == "ready":
                        remote = self._router_failures.get(node_state["instance"]) or {}
                        if (remote.get("category") in REQUEST_WARNINGS
                                and remote.get("consecutive")
                                and float(remote.get("last_failure_age_s") or 0) <= 600):
                            node_state["request_warning"] = remote["category"]
                        elif (node_state.get("category") in REQUEST_WARNINGS
                              and float(remote.get("last_success_ts") or 0)
                              <= float(node_state.get("last_validation_ts") or 0)):
                            node_state["validation_warning"] = node_state["category"]
                    nodes.append(node_state)
                models.append({
                    "id": spec.public_id,
                    "label": spec.label,
                    "enabled": bool(state["desired"]),
                    "phase": state["phase"],
                    "nodes": nodes,
                    "operation": state.get("operation"),
                    "last_operation": state.get("last_operation"),
                    "restart_pending": bool(state.get("restart_pending")),
                    "last_restart_ts": state.get("last_restart_ts"),
                    "updated_ts": state.get("updated_ts"),
                })
        return {"ok": True, "now": time.time(), "models": models}

    def set_desired(self, public_id: str, enabled: bool) -> dict[str, Any]:
        if public_id not in self.models:
            raise KeyError(public_id)
        with self.store.lock:
            state = self.store.models[public_id]
            was_restarting = bool(state.get("restart_pending"))
            if was_restarting:
                state["restart_pending"] = False
            if bool(state["desired"]) == bool(enabled) and not (
                was_restarting and not enabled
            ):
                previous = state.get("last_operation") or {}
                return {
                    "id": previous.get("id") or f"op-{uuid.uuid4().hex[:10]}",
                    "action": "enable" if enabled else "disable",
                    "active": bool((state.get("operation") or {}).get("active")),
                    "started_ts": previous.get("started_ts") or time.time(),
                    "finished_ts": previous.get("finished_ts"),
                    "message": "already enabled" if enabled else "already disabled",
                }
            state["desired"] = bool(enabled)
            action = "enable" if enabled else "disable"
            operation = {
                "id": f"op-{uuid.uuid4().hex[:10]}",
                "action": action,
                "active": True,
                "started_ts": time.time(),
                "finished_ts": None,
                "message": (
                    "restart cancelled; finishing disable"
                    if was_restarting and not enabled else "queued"
                ),
            }
            state["operation"] = operation
            if enabled:
                state["phase"] = "preparing"
                state["ever_ready"] = False
                state["recovering"] = False
                for node_state in state["nodes"].values():
                    if node_state.get("phase") in {
                        "blocked", "failed", "waiting", "retry_wait",
                    }:
                        node_state.update({
                            "phase": "waiting",
                            "attempts": 0,
                            "signature": None,
                            "category": None,
                            "error": None,
                            "next_retry_ts": None,
                        })
            else:
                state["phase"] = "draining" if state["phase"] != "disabled" else "disabled"
                state["ever_ready"] = False
                state["recovering"] = False
            state["updated_ts"] = time.time()
            self.store.save_desired()
            self.store.save_status()
        self._sync_router()
        self._events[public_id].set()
        return operation

    def restart(self, public_id: str) -> dict[str, Any]:
        if public_id not in self.models:
            raise KeyError(public_id)
        with self.store.lock:
            state = self.store.models[public_id]
            if not state["desired"]:
                raise ValueError("enable the model before restarting it")
            if state["phase"] not in {"ready", "degraded"}:
                raise ValueError("model must be ready or degraded before restart")
            operation = state.get("operation")
            if isinstance(operation, dict) and operation.get("active"):
                raise ValueError("model already has an active operation")
            last_restart = state.get("last_restart_ts")
            if isinstance(last_restart, (int, float)):
                remaining = 30.0 - (time.time() - float(last_restart))
                if remaining > 0:
                    raise ValueError(
                        f"restart cooldown active ({remaining:.0f}s remaining)"
                    )
            now = time.time()
            state["restart_pending"] = True
            state["last_restart_ts"] = now
            state["desired"] = False
            state["phase"] = "draining"
            state["ever_ready"] = False
            state["recovering"] = False
            operation = {
                "id": f"op-{uuid.uuid4().hex[:10]}",
                "action": "restart",
                "active": True,
                "started_ts": now,
                "finished_ts": None,
                "message": "draining before restart",
            }
            state["operation"] = operation
            state["updated_ts"] = now
            self.store.save_desired()
            self.store.save_status()
        self._sync_router()
        self._events[public_id].set()
        return operation

    def retry(self, public_id: str, node_id: str | None = None) -> dict[str, Any]:
        if public_id not in self.models:
            raise KeyError(public_id)
        with self.store.lock:
            state = self.store.models[public_id]
            if not state["desired"]:
                raise ValueError("enable the model before retrying a node")
            if node_id:
                targets = [node_id]
            else:
                targets = [
                    name for name, node_state in state["nodes"].items()
                    if node_state.get("phase") == "blocked"
                ]
            if not targets:
                raise ValueError("no blocked nodes to retry")
            for target in targets:
                if target not in state["nodes"]:
                    raise KeyError(target)
                node_state = state["nodes"][target]
                node_state.update({
                    "phase": "waiting",
                    "attempts": 0,
                    "signature": None,
                    "category": None,
                    "error": None,
                    "next_retry_ts": None,
                    "observe_until": None,
                })
            operation = {
                "id": f"op-{uuid.uuid4().hex[:10]}",
                "action": "retry",
                "active": True,
                "started_ts": time.time(),
                "finished_ts": None,
                "message": "queued",
            }
            state["operation"] = operation
            state["updated_ts"] = time.time()
            self.store.save_status()
        self._sync_router()
        self._events[public_id].set()
        return operation

    def operation(self, operation_id: str) -> dict[str, Any] | None:
        with self.store.lock:
            for state in self.store.models.values():
                for key in ("operation", "last_operation"):
                    value = state.get(key)
                    if isinstance(value, dict) and value.get("id") == operation_id:
                        return value
        return None

    # -- router sync ---------------------------------------------------
    def _router_payload(self) -> dict[str, Any]:
        payload: dict[str, Any] = {"version": 1, "models": {}}
        with self.store.lock:
            for spec in self.config.models:
                state = self.store.models[spec.public_id]
                if not state["desired"]:
                    status = (
                        "draining" if state["phase"] == "draining" else "disabled"
                    )
                else:
                    status = state["phase"]
                nodes = {
                    self.config.instance_name(spec, node): (
                        "ready"
                        if state["nodes"].get(node.id, {}).get("phase") == "ready"
                        else "unavailable"
                    )
                    for node in self.config.nodes
                }
                payload["models"][spec.public_id] = {
                    "state": status,
                    "nodes": nodes,
                }
        return payload

    def _sync_router(self) -> bool:
        payload = self._router_payload()
        with self._lifecycle_lock:
            if payload != self._last_router_payload:
                _atomic_json(
                    self.config.state_dir / "router-state.json",
                    payload,
                )
                self._last_router_payload = payload
            try:
                response = http_json(
                    self.config.router_url + "/control/lifecycle",
                    method="POST",
                    payload=payload,
                    timeout=3,
                )
            except Exception as exc:  # router may be starting
                log.debug("router lifecycle sync failed: %s", exc)
                return False
            return response.get("ok") is True

    def _read_router_failures(self) -> dict[str, dict[str, Any]]:
        now = time.monotonic()
        with self._router_lock:
            if now - self._router_failures_at < 2:
                return self._router_failures
            try:
                metrics = http_json(
                    self.config.router_url + "/metrics", timeout=3,
                )
                routing = metrics.get("routing") or {}
                raw = routing.get("instance_failures") or {}
                self._router_failures = (
                    raw if isinstance(raw, dict) else {}
                )
            except Exception:
                self._router_failures = {}
            self._router_failures_at = now
            return self._router_failures

    # -- worker --------------------------------------------------------
    def _worker(self, public_id: str) -> None:
        event = self._events[public_id]
        while not self._stop.is_set():
            try:
                with admission("lifecycle") as accepted:
                    if accepted:
                        with self.store.lock:
                            desired = bool(
                                self.store.models[public_id]["desired"]
                            )
                        if desired:
                            self._reconcile_enabled(public_id)
                        else:
                            self._reconcile_disabled(public_id)
            except Exception:
                log.exception("lifecycle worker failed for %s", public_id)
            event.wait(self.config.poll_interval_s)
            event.clear()

    def _is_desired(self, public_id: str) -> bool:
        with self.store.lock:
            return bool(self.store.models[public_id]["desired"])

    def _models_for_node(self, node_id: str) -> list[ModelSpec]:
        result = []
        with self.store.lock:
            for spec in self.config.models:
                if self.store.models[spec.public_id]["desired"]:
                    result.append(spec)
        return result

    def _mark_shared_restart_peers(self, node_id: str, owner: str) -> None:
        """Wake colocated models after a shared Chrome restart.

        Starting or stopping the node Chrome through systemd also stops its
        ``PartOf`` wrappers. Those nodes must revalidate immediately instead
        of waiting for a normal failure backoff.
        """
        affected: list[str] = []
        with self.store.lock:
            for spec in self.config.models:
                if spec.public_id == owner:
                    continue
                state = self.store.models[spec.public_id]
                if not state["desired"]:
                    continue
                node_state = state["nodes"].get(node_id)
                if not isinstance(node_state, dict):
                    continue
                if node_state.get("phase") in {"blocked", "disabled"}:
                    continue
                node_state.update({
                    "phase": "waiting",
                    "attempts": 0,
                    "signature": None,
                    "category": None,
                    "error": "shared Chrome restarting",
                    "next_retry_ts": None,
                    "observe_until": None,
                    "preserve_tab": False,
                })
                affected.append(spec.public_id)
            if affected:
                self.store.save_status()
        for public_id in affected:
            self._events[public_id].set()

    def _node_state(self, public_id: str, node_id: str) -> dict[str, Any]:
        return self.store.models[public_id]["nodes"][node_id]

    def _set_node(
        self, public_id: str, node_id: str, **values: Any,
    ) -> None:
        with self.store.lock:
            self._node_state(public_id, node_id).update(values)
            self.store.models[public_id]["updated_ts"] = time.time()
            self.store.save_status()

    def _set_model_phase(
        self, public_id: str, phase: str, operation: dict[str, Any] | None = None,
    ) -> None:
        with self.store.lock:
            state = self.store.models[public_id]
            state["phase"] = phase
            state["updated_ts"] = time.time()
            if operation is not None:
                state["operation"] = operation
            self.store.save_status()

    def _finish_operation(
        self, public_id: str, *, message: str,
    ) -> None:
        with self.store.lock:
            state = self.store.models[public_id]
            operation = state.get("operation")
            if isinstance(operation, dict):
                operation = dict(operation)
                operation.update({
                    "active": False,
                    "finished_ts": time.time(),
                    "message": message,
                })
                state["last_operation"] = operation
                state["operation"] = None
            state["updated_ts"] = time.time()
            self.store.save_status()

    def _derive_phase(self, public_id: str) -> str:
        with self.store.lock:
            state = self.store.models[public_id]
            if not state["desired"]:
                return "disabled" if state["phase"] == "disabled" else "draining"
            nodes = [
                state["nodes"][node.id]
                for node in self.config.nodes
            ]
            ready = sum(1 for node in nodes if node.get("phase") == "ready")
            blocked = sum(1 for node in nodes if node.get("phase") == "blocked")
            if ready == len(nodes):
                state["ever_ready"] = True
                state["recovering"] = False
                return "ready"
            if blocked == len(nodes):
                state["recovering"] = False
                return "blocked"
            if not ready and not state.get("ever_ready"):
                return "preparing"
            state["recovering"] = ready == 0
            return "degraded" if ready else "unavailable"

    def _refresh_model_phase(self, public_id: str) -> None:
        phase = self._derive_phase(public_id)
        self._set_model_phase(public_id, phase)
        self._sync_router()
        with self.store.lock:
            state = self.store.models[public_id]
            # Degraded can be final when every remaining node needs manual retry.
            if phase in {"ready", "blocked", "degraded"} and state["desired"] and all(
                state["nodes"][node.id]["phase"] in {"ready", "blocked"}
                for node in self.config.nodes
            ):
                self._finish_operation(public_id, message=phase)

    def _schedule_retry(
        self, public_id: str, spec: ModelSpec, node: NodeSpec,
        failure: Failure, *, preserve_tab: bool,
    ) -> None:
        now = time.time()
        with self.store.lock:
            node_state = self._node_state(public_id, node.id)
            if failure.category == "capacity":
                # The upstream model is overloaded, not this node. Keep the
                # short retry cadence, but never count it as a failed repair:
                # three of these used to block the node for a manual retry.
                delays = self.config.capacity_retry_delays_s
                failures = int(node_state.get("capacity_retries") or 0) + 1
                node_state.update({
                    "signature": failure.signature,
                    "category": failure.category,
                    "error": failure.detail,
                    "last_validation_ts": now,
                    "capacity_retries": failures,
                    "phase": "retry_wait",
                    "next_retry_ts": now + delays[
                        min(failures - 1, len(delays) - 1)
                    ],
                })
                if preserve_tab:
                    node_state["preserve_tab"] = True
                self.store.models[public_id]["updated_ts"] = now
                self.store.save_status()
                log.warning(
                    "node %s/%s upstream at capacity; retrying without "
                    "counting a repair attempt: %s",
                    spec.public_id, node.id, failure.detail,
                )
                return
            if node_state.get("signature") != failure.signature:
                node_state["attempts"] = 0
            node_state["attempts"] = int(node_state.get("attempts") or 0) + 1
            attempts = int(node_state["attempts"])
            node_state.update({
                "signature": failure.signature,
                "category": failure.category,
                "error": failure.detail,
                "last_validation_ts": now,
            })
            if failure.category == "auth":
                node_state["phase"] = "blocked"
                node_state["next_retry_ts"] = None
            elif attempts >= 3:
                node_state["phase"] = "blocked"
                node_state["next_retry_ts"] = None
            else:
                delay = self.config.retry_delays_s[
                    min(attempts - 1, len(self.config.retry_delays_s) - 1)
                ]
                node_state["phase"] = "retry_wait"
                node_state["next_retry_ts"] = now + delay
            if preserve_tab:
                node_state["preserve_tab"] = True
            self.store.models[public_id]["updated_ts"] = now
            self.store.save_status()
        log.warning(
            "node %s/%s failed: %s attempts=%d",
            spec.public_id, node.id, failure.detail, attempts,
        )

    def _run_node_attempt(
        self,
        public_id: str,
        spec: ModelSpec,
        node: NodeSpec,
        *,
        preserve_tab: bool,
        fresh_tab: bool,
    ) -> None:
        """Bring up tab first, then wrapper, then run end-to-end validation."""
        if not preserve_tab:
            health = self.runtime.model_tab_health(spec, node)
            if fresh_tab or not health.get("ok"):
                self.runtime.close_model_tabs(spec, node)
            self.runtime.ensure_model_tab(spec, node)
        if self.runtime.wrapper_health(spec, node).get("ok") is not True:
            self._set_node(public_id, node.id, phase="starting_wrapper")
            self.runtime.start_wrapper(spec, node)
        self._set_node(public_id, node.id, phase="validating")
        self.runtime.validate_wrapper(spec, node)

    def _admit_with_warning(
        self, public_id: str, spec: ModelSpec, node: NodeSpec, category: str,
    ) -> bool:
        """Require fresh local evidence even when restoring a persisted block."""
        if category not in REQUEST_WARNINGS:
            return False
        try:
            if self.runtime.wrapper_health(spec, node).get("ok") is not True:
                return False
            if self.runtime.model_tab_health(spec, node).get("ok") is not True:
                return False
        except Exception:
            log.exception("local health check failed for %s/%s", public_id, node.id)
            return False
        with self.store.lock:
            state = self._node_state(public_id, node.id)
            if not self._is_desired(public_id) or state["phase"] not in {
                "validating", "blocked", "retry_wait",
            }:
                return False
            checked = (time.time() if state["phase"] == "validating"
                       else state.get("last_validation_ts"))
            self._set_node(
                public_id, node.id, phase="ready", category=category,
                last_validation_ts=checked, error=None, signature=None,
                attempts=0, capacity_retries=0, next_retry_ts=None,
                observe_until=None, preserve_tab=False,
            )
        return True

    def _repair_node(
        self, public_id: str, spec: ModelSpec, node: NodeSpec,
    ) -> None:
        node_state = self._node_state(public_id, node.id)
        preserve_tab = bool(
            node_state.get("preserve_tab")
            and node_state.get("category") in PRESERVE_TAB_CATEGORIES
        )
        self._set_node(public_id, node.id, phase="preparing", error=None)
        self._health_misses.pop((public_id, node.id), None)
        lock = self._locks[node.id]
        with lock:
            if not self._is_desired(public_id):
                return
            failure: Failure | None = None
            try:
                node_models = self._models_for_node(node.id)
                if not self.runtime.node_chrome_ready(node):
                    self._mark_shared_restart_peers(node.id, public_id)
                    self.runtime.stop_node_chrome(node)
                    self.runtime.start_node_chrome(node, node_models)
                    preserve_tab = False
                self._run_node_attempt(
                    public_id, spec, node,
                    preserve_tab=preserve_tab,
                    fresh_tab=False,
                )
            except LifecycleFailure as exc:
                failure = exc.failure
            except Exception as exc:
                failure = classify_failure(
                    None, f"{type(exc).__name__}: {exc}", stage="runtime",
                )

            if failure is not None and not preserve_tab and not is_external_failure(
                failure
            ):
                # A missing/hung tab or unknown validation failure gets one
                # fresh context attempt before the node enters retry backoff.
                try:
                    self._run_node_attempt(
                        public_id, spec, node,
                        preserve_tab=False,
                        fresh_tab=True,
                    )
                    failure = None
                except LifecycleFailure as exc:
                    failure = exc.failure
                except Exception as exc:
                    failure = classify_failure(
                        None, f"{type(exc).__name__}: {exc}", stage="runtime",
                    )

            if failure is not None:
                if self._admit_with_warning(public_id, spec, node, failure.category):
                    self._refresh_model_phase(public_id)
                    return
                self._schedule_retry(
                    public_id, spec, node, failure,
                    preserve_tab=is_external_failure(failure),
                )
                self._refresh_model_phase(public_id)
                return

            observe_until = time.time() + max(0.0, self.config.settle_s)
            self._set_node(
                public_id,
                node.id,
                phase="observing" if self.config.settle_s > 0 else "ready",
                attempts=0,
                capacity_retries=0,
                signature=None,
                category=None,
                error=None,
                next_retry_ts=None,
                observe_until=(
                    observe_until if self.config.settle_s > 0 else None
                ),
                last_validation_ts=time.time(),
                preserve_tab=False,
            )
            self._health_misses.pop((public_id, node.id), None)
            log.info(
                "node %s/%s validated; observing for %.0fs",
                spec.public_id, node.id, self.config.settle_s,
            )
        self._refresh_model_phase(public_id)

    def _check_ready_node(
        self, public_id: str, spec: ModelSpec, node: NodeSpec,
    ) -> None:
        node_state = self._node_state(public_id, node.id)
        if node_state.get("phase") != "ready":
            return
        failure: Failure | None = None
        health = self.runtime.wrapper_health(spec, node)
        miss_key = (public_id, node.id)
        if health.get("ok") is not True:
            misses = self._health_misses.get(miss_key, 0) + 1
            self._health_misses[miss_key] = misses
            detail = str(health.get("error") or "wrapper health failed")
            if misses < 2:
                # A single slow CDP health call must not take the node out of
                # rotation; the next poll either recovers or confirms it.
                log.warning(
                    "ready node %s/%s health miss %d/2: %s",
                    public_id, node.id, misses, detail,
                )
                return
            failure = classify_failure(
                None, detail, stage="health",
            )
        else:
            self._health_misses.pop(miss_key, None)
            remote = self._read_router_failures().get(
                self.config.instance_name(spec, node),
            ) or {}
            signature = remote.get("signature")
            category = remote.get("category")
            with self.store.lock:
                if (node_state.get("phase") == "ready"
                        and node_state.get("category") in REQUEST_WARNINGS
                        and float(remote.get("last_success_ts") or 0)
                        > float(node_state.get("last_validation_ts") or 0)):
                    self._set_node(public_id, node.id, category=None)
            consecutive = int(remote.get("consecutive") or 0)
            last_failure_age = float(remote.get("last_failure_age_s") or 0)
            if category in REQUEST_WARNINGS or category in {"rate_limit", "upstream_4xx"}:
                # Upstream overload says nothing about this node's health.
                # Removing nodes for it took the whole model offline during
                # one capacity storm, and every retry then failed again.
                signature = None
            if (
                signature
                and category
                and last_failure_age <= 600
                and (consecutive >= 3 or category == "auth")
            ):
                failure = Failure(
                    category=str(category),
                    signature=str(signature),
                    detail=str(remote.get("detail") or "consecutive request failures"),
                )
        if failure is None:
            return
        log.warning(
            "ready node %s/%s marked failed: %s",
            spec.public_id, node.id, failure.detail,
        )
        with self.store.lock:
            blocked = failure.category == "auth"
            node_state.update({
                "phase": "blocked" if blocked else "retry_wait",
                "attempts": 3 if blocked else 0,
                "signature": failure.signature,
                "category": failure.category,
                "error": failure.detail,
                "next_retry_ts": (
                    None if blocked
                    else time.time() + self.config.retry_delays_s[0]
                ),
                "preserve_tab": is_external_failure(failure),
            })
            self.store.save_status()
        self._refresh_model_phase(public_id)

    def _reconcile_enabled(self, public_id: str) -> None:
        spec = self.models[public_id]
        # Publish the node page allow-list before touching any browser.
        for node in self.config.nodes:
            with self._pages_locks[node.id]:
                self.runtime.write_node_pages(
                    node, self._models_for_node(node.id),
                )
        for node in self.config.nodes:
            if not self._is_desired(public_id):
                return
            self._check_ready_node(public_id, spec, node)
        for node in self.config.nodes:
            if not self._is_desired(public_id):
                return
            node_state = self._node_state(public_id, node.id)
            phase = node_state.get("phase")
            now = time.time()
            if phase == "ready":
                continue
            if phase in {"blocked", "retry_wait"} and self._admit_with_warning(
                public_id, spec, node, node_state.get("category") or "",
            ):
                self._refresh_model_phase(public_id)
                continue
            if phase == "blocked":
                continue
            if phase == "observing":
                if now < float(node_state.get("observe_until") or 0):
                    continue
                health = self.runtime.wrapper_health(spec, node)
                tab = self.runtime.model_tab_health(spec, node)
                if health.get("ok") is True and tab.get("ok") is True:
                    self._set_node(
                        public_id,
                        node.id,
                        phase="ready",
                        observe_until=None,
                        attempts=0,
                        signature=None,
                        category=None,
                        error=None,
                    )
                    self._refresh_model_phase(public_id)
                else:
                    failure = classify_failure(
                        None,
                        str(tab.get("error") or health.get("error") or "observation failed"),
                        stage="observation",
                    )
                    self._schedule_retry(
                        public_id, spec, node, failure, preserve_tab=False,
                    )
                    self._refresh_model_phase(public_id)
                continue
            next_retry = float(node_state.get("next_retry_ts") or 0)
            if next_retry and now < next_retry:
                continue
            self._repair_node(public_id, spec, node)
        self._refresh_model_phase(public_id)

    def _wait_drain(
        self,
        public_id: str,
        spec: ModelSpec,
        node: NodeSpec,
        deadline: float,
    ) -> int:
        last = 0
        while time.time() < deadline:
            active = self.runtime.active_requests(spec, node)
            if active is None:
                return last
            last = active
            if active == 0:
                return 0
            if self._is_desired(public_id):
                return 0
            time.sleep(0.5)
        return last

    def _reconcile_disabled(self, public_id: str) -> None:
        spec = self.models[public_id]
        # Stop the healer from recreating pages while the model is draining.
        for node in self.config.nodes:
            with self._pages_locks[node.id]:
                self.runtime.write_node_pages(
                    node, self._models_for_node(node.id),
                )
        with self.store.lock:
            state = self.store.models[public_id]
            state["phase"] = "draining" if any(
                self._node_state(public_id, node.id).get("phase") != "disabled"
                for node in self.config.nodes
            ) else "disabled"
            self.store.save_status()
        if not self._sync_router():
            return
        drain_deadline = time.time() + self.config.drain_timeout_s
        for node in self.config.nodes:
            if self._is_desired(public_id):
                return
            node_state = self._node_state(public_id, node.id)
            if node_state.get("phase") == "disabled":
                continue
            next_retry = float(node_state.get("next_retry_ts") or 0)
            if next_retry and time.time() < next_retry:
                continue
            active = self._wait_drain(
                public_id, spec, node, drain_deadline,
            )
            if self._is_desired(public_id):
                return
            if active:
                log.warning(
                    "drain timeout for %s/%s with %d requests",
                    spec.public_id, node.id, active,
                )
            lock = self._locks[node.id]
            with lock:
                if self._is_desired(public_id):
                    return
                error: str | None = None
                try:
                    self.runtime.stop_wrapper(spec, node)
                except Exception as exc:
                    error = f"stop wrapper failed: {exc}"
                    log.warning("%s/%s %s", spec.public_id, node.id, error)
                if error is None:
                    try:
                        self.runtime.close_model_tabs(spec, node)
                    except Exception as exc:
                        error = f"close tabs failed: {exc}"
                        log.warning("%s/%s %s", spec.public_id, node.id, error)
                if error is not None:
                    self._set_node(
                        public_id,
                        node.id,
                        phase="retry_wait",
                        error=error,
                        next_retry_ts=(
                            time.time() + self.config.retry_delays_s[0]
                        ),
                    )
                    with self.store.lock:
                        operation = self.store.models[public_id].get("operation")
                        if isinstance(operation, dict):
                            operation["message"] = error
                    continue
                self._set_node(
                    public_id,
                    node.id,
                    phase="disabled",
                    attempts=0,
                    signature=None,
                    category=None,
                    error=None,
                    next_retry_ts=None,
                    observe_until=None,
                    preserve_tab=False,
                )
        if self._is_desired(public_id):
            return
        # Shared Chrome exists only while some model still wants this node.
        shared_error: str | None = None
        for node in self.config.nodes:
            with self._locks[node.id]:
                if not self._models_for_node(node.id):
                    try:
                        self.runtime.stop_node_chrome(node)
                    except Exception as exc:
                        shared_error = f"stop node Chrome {node.id} failed: {exc}"
                        log.warning("%s", shared_error)
        if not any(
            self._models_for_node(node.id) for node in self.config.nodes
        ):
            try:
                self.runtime.stop_global_if_idle()
            except Exception as exc:
                shared_error = f"global idle cleanup failed: {exc}"
                log.warning("%s", shared_error)
        all_disabled = all(
            self._node_state(public_id, node.id).get("phase") == "disabled"
            for node in self.config.nodes
        ) and shared_error is None
        with self.store.lock:
            state = self.store.models[public_id]
            restart_now = bool(all_disabled and state.get("restart_pending"))
            state["phase"] = "disabled" if all_disabled else "draining"
            if shared_error and not all_disabled:
                operation = state.get("operation")
                if isinstance(operation, dict):
                    operation["message"] = shared_error
            if restart_now:
                state["restart_pending"] = False
                state["desired"] = True
                state["ever_ready"] = False
                state["recovering"] = False
                state["phase"] = "preparing"
                operation = state.get("operation")
                if isinstance(operation, dict):
                    operation["message"] = "re-enabling after restart"
                self.store.save_desired()
            state["updated_ts"] = time.time()
            self.store.save_status()
        self._sync_router()
        if restart_now:
            self._events[public_id].set()
        elif all_disabled:
            self._finish_operation(public_id, message="disabled")


def create_controller_app(manager: LifecycleManager) -> Starlette:
    @asynccontextmanager
    async def lifespan(app: Starlette):
        manager.start()
        try:
            yield
        finally:
            manager.stop()

    async def health(request: Request) -> JSONResponse:
        return JSONResponse({"ok": True, "controller": "lifecycle"})

    async def models(request: Request) -> JSONResponse:
        return JSONResponse(manager.snapshot())

    async def action(request: Request) -> JSONResponse:
        try:
            body = await request.json()
        except json.JSONDecodeError:
            return JSONResponse({"ok": False, "error": "invalid JSON"}, 400)
        if not isinstance(body, dict):
            return JSONResponse({"ok": False, "error": "object required"}, 400)
        model = str(body.get("model") or "")
        action_name = str(body.get("action") or "")
        try:
            if action_name in {"enable", "disable"}:
                operation = manager.set_desired(model, action_name == "enable")
            elif action_name == "restart":
                operation = manager.restart(model)
            elif action_name == "retry":
                node = body.get("node")
                operation = manager.retry(
                    model, str(node) if node else None,
                )
            else:
                return JSONResponse({"ok": False, "error": "unknown action"}, 400)
        except KeyError as exc:
            return JSONResponse({"ok": False, "error": str(exc)}, 404)
        except ValueError as exc:
            return JSONResponse({"ok": False, "error": str(exc)}, 409)
        return JSONResponse(
            {"ok": True, "operation": operation},
            status_code=202,
            headers={"cache-control": "no-store"},
        )

    async def operation(request: Request) -> JSONResponse:
        value = manager.operation(str(request.path_params["operation_id"]))
        if value is None:
            return JSONResponse({"ok": False, "error": "unknown operation"}, 404)
        return JSONResponse({"ok": True, "operation": value})

    app = Starlette(
        routes=[
            Route("/health", health, methods=["GET"]),
            Route("/api/models", models, methods=["GET"]),
            Route("/api/models/action", action, methods=["POST"]),
            Route(
                "/api/operations/{operation_id}",
                operation,
                methods=["GET"],
            ),
        ],
        lifespan=lifespan,
    )
    app.add_middleware(Barrier, role="lifecycle")
    app.state.manager = manager
    return app


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--config",
        default=os.environ.get(
            "NIM_LIFECYCLE_CONFIG",
            "~/.local/share/nim-openai/lifecycle.json",
        ),
    )
    parser.add_argument("--host")
    parser.add_argument("--port", type=int)
    parser.add_argument("--log-level", default="INFO")
    args = parser.parse_args()
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    config = load_config(args.config)
    manager = LifecycleManager(config)
    app = create_controller_app(manager)
    uvicorn.run(
        app,
        host=args.host or config.control_host,
        port=args.port or config.control_port,
        log_level=args.log_level.lower(),
    )


if __name__ == "__main__":
    main()
