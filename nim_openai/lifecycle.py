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

# Production uses wall time. Real-process acceptance can replace this narrow
# hook to age only autoscaling comparisons, never retry/drain deadlines.
scaling_time = time.time
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route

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
        "wrapper_stopped": False,
    }


def _blank_model(desired: bool, *, min_nodes: int) -> dict[str, Any]:
    return {
        "desired": desired,
        "target_nodes": min_nodes if desired else 0,
        "pool_generation": 0,
        "active_nodes": [],
        "low_load_since": None,
        "last_scale_up_ts": None,
        "last_scaling": None,
        "phase": "preparing" if desired else "disabled",
        "nodes": {},
        "operation": None,
        "last_operation": None,
        "ever_ready": False,
        "recovering": False,
        "restart_pending": False,
        "restart_target_nodes": None,
        "last_restart_ts": None,
        "updated_ts": time.time(),
    }


class LifecycleStore:
    @staticmethod
    def _ready_count(state: dict[str, Any], config: LifecycleConfig) -> int:
        return sum(
            1 for node_id in state.get("active_nodes", [])[:(
                state["target_nodes"] if state["target_nodes"] > 0
                else config.min_nodes if state["desired"] else 0
            )]
            if state["nodes"].get(node_id, {}).get("phase") == "ready"
        )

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
            state = _blank_model(desired_enabled, min_nodes=config.min_nodes)
            state["active_nodes"] = [node.id for node in config.nodes]
            nodes = None
            previous = loaded.get(model.public_id) if isinstance(loaded, dict) else None
            if isinstance(previous, dict):
                target = previous.get("target_nodes")
                if isinstance(target, (int, float)):
                    state["target_nodes"] = min(
                        config.max_nodes, max(config.min_nodes, int(target)),
                    ) if desired_enabled else 0
                for key in ("low_load_since", "last_scale_up_ts", "pool_generation"):
                    value = previous.get(key)
                    if isinstance(value, (int, float)):
                        state[key] = float(value)
                if isinstance(previous.get("last_scaling"), dict):
                    state["last_scaling"] = previous["last_scaling"]
                active_nodes = previous.get("active_nodes")
                if (
                    isinstance(active_nodes, list)
                    and len(active_nodes) == len(config.nodes)
                    and set(active_nodes) == set(config.node_map)
                ):
                    state["active_nodes"] = list(active_nodes)
                nodes = previous.get("nodes")
                if isinstance(nodes, dict):
                    ready_nodes = [
                        node.id for node in config.nodes
                        if isinstance(nodes.get(node.id), dict)
                        and nodes[node.id].get("phase") == "ready"
                    ]
                    if not isinstance(target, (int, float)) and desired_enabled:
                        # Preserve the four-node legacy deployment on upgrade.
                        state["target_nodes"] = max(
                            config.min_nodes, len(ready_nodes),
                        )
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
                restart_target = previous.get("restart_target_nodes")
                if (
                    state["restart_pending"]
                    and isinstance(restart_target, (int, float))
                    and not isinstance(restart_target, bool)
                ):
                    state["restart_target_nodes"] = min(
                        config.max_nodes, max(config.min_nodes, int(restart_target)),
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
                if (
                    isinstance(previous, dict)
                    and not isinstance(previous.get("target_nodes"), (int, float))
                    and node.id not in state["active_nodes"][:state["target_nodes"]]
                ):
                    old = nodes.get(node.id) if isinstance(nodes, dict) else None
                    if isinstance(old, dict) and old.get("phase") == "ready":
                        state["target_nodes"] = min(
                            config.max_nodes, state["target_nodes"] + 1,
                        )
            if desired_enabled:
                ready = self._ready_count(state, config)
                if ready == state["target_nodes"]:
                    state["phase"] = "ready"
                elif state["ever_ready"] and ready:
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
        self._pool_orders: dict[str, tuple[NodeSpec, ...]] = {
            public_id: config.nodes for public_id in self.models
        }
        self._chrome_repairs: set[str] = set()
        self._restore_pool_order()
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
        self._capacity_cache: dict[str, dict[str, Any] | None] = {}
        self._lifecycle_lock = threading.Lock()
        # Only the selected pair may be drained for one scale-down generation.
        # A later busy candidate must not make reconciliation select another
        # ready node and accidentally reduce the pool below its target.
        self._draining_nodes: dict[tuple[str, int], set[str]] = {}
        self._draining_results: dict[tuple[str, int], dict[str, str]] = {}
        self._draining_previous: dict[tuple[str, int], int] = {}
        self._draining_lock = threading.Lock()
        # Wrapper health is transiently slow when the host is busy; only a
        # repeated miss demotes a ready node. Keyed by (model, node).
        self._health_misses: dict[tuple[str, str], int] = {}

    def _restore_pool_order(self) -> None:
        path = self.config.state_dir / "pool.json"
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return
        pools = payload.get("models") if isinstance(payload, dict) else None
        if isinstance(pools, dict):
            for public_id, saved in pools.items():
                if public_id not in self.models or not isinstance(saved, list):
                    continue
                if set(saved) != set(self.config.node_map):
                    continue
                self._pool_orders[public_id] = tuple(
                    self.config.node_map[node_id] for node_id in saved
                )
        for public_id, state in self.store.models.items():
            self._pool_orders[public_id] = tuple(
                self.config.node_map[node_id] for node_id in state["active_nodes"]
            )

    def _save_pool_order(self) -> None:
        _atomic_json(
            self.config.state_dir / "pool.json",
            {
                "version": 1,
                "models": {
                    public_id: [node.id for node in nodes]
                    for public_id, nodes in self._pool_orders.items()
                },
            },
        )

    # -- lifecycle -----------------------------------------------------
    def start(self) -> None:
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

    # -- API -----------------------------------------------------------
    def snapshot(self) -> dict[str, Any]:
        with self.store.lock:
            models = []
            for spec in self.config.models:
                state = self.store.models[spec.public_id]
                nodes = []
                for node in self._pool_nodes(spec.public_id):
                    node_state = dict(state["nodes"].get(node.id) or {})
                    node_state.update({
                        "id": node.id,
                        "label": node.label,
                        "instance": self.config.instance_name(spec, node),
                        "port": spec.ports[node.id],
                    })
                    nodes.append(node_state)
                models.append({
                    "id": spec.public_id,
                    "label": spec.label,
                    "enabled": bool(state["desired"]),
                    "phase": state["phase"],
                    "target_nodes": state["target_nodes"],
                    "ready_nodes": self.store._ready_count(state, self.config),
                    "min_nodes": self.config.min_nodes,
                    "max_nodes": self.config.max_nodes,
                    "scale_step": self.config.scale_step,
                    "scale_down_window_s": self.config.scale_down_window_s,
                    "low_load_since": state["low_load_since"],
                    "scale_down_remaining_s": (
                        round(max(0.0, self.config.scale_down_window_s - (
                            time.time() - state["low_load_since"]
                        )), 1)
                        if state["low_load_since"] is not None else None
                    ),
                    "last_scaling": state["last_scaling"],
                    "capacity": self._capacity_cache.get(spec.public_id),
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
            # Invalidate in-flight scaling before changing the desired target.
            # An old drain may finish waiting but cannot restore or stop under
            # the new enable/disable operation.
            state["pool_generation"] += 1
            state["target_nodes"] = (
                state["restart_target_nodes"]
                if enabled and was_restarting
                and state.get("restart_target_nodes") is not None
                else self.config.min_nodes if enabled else 0
            )
            state["active_nodes"] = [node.id for node in self.config.nodes]
            self._pool_orders[public_id] = self.config.nodes
            self._save_pool_order()
            state["low_load_since"] = None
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
                    if node_state.get("phase") == "standby":
                        continue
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
            state["restart_target_nodes"] = state["target_nodes"]
            state["last_restart_ts"] = now
            state["desired"] = False
            state["pool_generation"] += 1
            state["target_nodes"] = 0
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
                active = self.nodes[target] in self._active_nodes(public_id)
                node_state.update({
                    # A replaced original is not currently routed, but manual
                    # retry must still perform its recovery and stream check.
                    "phase": "waiting" if active else "recovery_wait",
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
        with self._router_lock:
            # Manual retry supersedes the failures that authorized the block.
            # Expire the whole short cache and refresh it now, rather than
            # replaying a stale auth record after the recovery stream passes.
            self._router_failures = {}
            self._router_failures_at = 0.0
        self._read_router_failures()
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
                    for node in self._active_nodes(spec.public_id)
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
            if response.get("ok") is not True:
                return False
            applied = response.get("lifecycle")
            if not isinstance(applied, dict):
                # Backward-compatible router: apply_lifecycle is synchronous
                # and its existing response is the acknowledgement.
                self._last_router_payload = payload
                return True
            for public_id, model in payload["models"].items():
                current_nodes = model.get("nodes") or {}
                applied_nodes = (
                    (applied.get(public_id) or {}).get("nodes") or {}
                )
                # Detailed acknowledgements must agree exactly, including
                # withdrawals after a controller restart when no previous
                # payload exists. Extra applied-ready routes are never safe.
                expected = {
                    name for name, value in current_nodes.items()
                    if value == "ready"
                }
                actual = {
                    name for name, value in applied_nodes.items()
                    if value is True
                }
                if actual != expected:
                    return False
            self._last_router_payload = payload
            return True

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
                state = self.store.models[spec.public_id]
                node = next(node for node in self.config.nodes if node.id == node_id)
                if state["desired"] and node in self._active_nodes(spec.public_id):
                    result.append(spec)
        return result

    def _activate_spare(self, public_id: str, failed: NodeSpec, spare: NodeSpec) -> None:
        """Keep target capacity constant while exchanging a failed node."""
        state = self.store.models[public_id]
        target = state["target_nodes"]
        reordered = list(self._pool_nodes(public_id))
        failed_index = reordered.index(failed)
        if failed_index >= target:
            raise ValueError("cannot replace an inactive node without releasing its slot")
        reordered.pop(failed_index)
        reordered.insert(target, failed)
        self._pool_orders[public_id] = tuple(reordered)
        state["active_nodes"] = [node.id for node in reordered]
        state["nodes"][failed.id].update({
            "phase": "recovery_wait",
            "next_retry_ts": time.time() + self.config.recovery_poll_interval_s,
        })
        state["pool_generation"] += 1
        self.store.save_status()
        self._save_pool_order()
        if state["nodes"][spare.id].get("phase") != "ready":
            replacement = _blank_node()
            replacement["phase"] = "waiting"
            state["nodes"][spare.id] = replacement
        state["low_load_since"] = None

    def _pool_nodes(self, public_id: str) -> tuple[NodeSpec, ...]:
        return self._pool_orders[public_id]

    def _pool_generation(self, public_id: str) -> int:
        return int(self.store.models[public_id].get("pool_generation", 0))

    def _active_nodes(self, public_id: str) -> list[NodeSpec]:
        with self.store.lock:
            state = self.store.models[public_id]
            count = state["target_nodes"]
            if state["desired"]:
                count = max(self.config.min_nodes, count)
            return list(self._pool_nodes(public_id)[:count])

    def _uses_node(self, public_id: str, node_id: str) -> bool:
        with self.store.lock:
            state = self.store.models[public_id]["nodes"][node_id]
            return state.get("phase") not in {"idle", "standby", "disabled"}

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
                if node_id not in {node.id for node in self._active_nodes(spec.public_id)}:
                    continue
                node_state = state["nodes"].get(node_id)
                if not isinstance(node_state, dict):
                    continue
                if node_state.get("phase") in {"blocked", "standby", "disabled"}:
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
            # A stopped wrapper is meaningful only while finishing that node's
            # cleanup. Any later lifecycle phase transition requires a new
            # active==0 + successful stop proof before tab cleanup can retry.
            if "wrapper_stopped" not in values and "phase" in values:
                values["wrapper_stopped"] = False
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
                for node in self._active_nodes(public_id)
            ]
            ready = sum(1 for node in nodes if node.get("phase") == "ready")
            blocked = sum(1 for node in nodes if node.get("phase") == "blocked")
            if ready == len(nodes):
                state["ever_ready"] = True
                state["recovering"] = False
                return "ready"
            if not state.get("ever_ready"):
                if blocked == len(nodes):
                    return "blocked"
                return "preparing"
            if ready == 0:
                state["recovering"] = True
            else:
                # One recovered node is enough to serve traffic again; the
                # model only returns to "ready" once every node is healthy.
                state["recovering"] = False
            if state.get("recovering"):
                return "unavailable"
            if ready:
                return "degraded"
            if blocked == len(nodes):
                return "blocked"
            if any(node.get("attempts") for node in nodes):
                return "unavailable"
            return "preparing"

    def _refresh_model_phase(self, public_id: str) -> None:
        phase = self._derive_phase(public_id)
        self._set_model_phase(public_id, phase)
        self._sync_router()
        if phase in {"ready", "blocked"}:
            self._finish_operation(public_id, message=phase)

    def _schedule_retry(
        self, public_id: str, spec: ModelSpec, node: NodeSpec,
        failure: Failure, *, preserve_tab: bool,
    ) -> None:
        now = time.time()
        with self.store.lock:
            node_state = self._node_state(public_id, node.id)
            was_active = node in self._active_nodes(public_id)
            spare = next(
                (
                    candidate for candidate in self._pool_nodes(public_id)
                    if candidate not in self._active_nodes(public_id)
                    and self._node_state(public_id, candidate.id).get("phase")
                    in {"standby", "ready"}
                ),
                None,
            )
            if (
                spare is not None
                and was_active
                and failure.category != "capacity"
            ):
                state = self.store.models[public_id]
                self._activate_spare(public_id, node, spare)
                self._node_state(public_id, node.id)["phase"] = "recovery_wait"
                self._node_state(public_id, node.id)["next_retry_ts"] = (
                    time.time() + self.config.recovery_poll_interval_s
                )
                state["updated_ts"] = now
                self.store.save_status()
                log.warning("node %s/%s failed; activating spare %s", spec.public_id, node.id, spare.id)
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
                # A four-node deployment keeps its manual-retry behavior. A
                # replaced node retries in the background without blocking.
                replaced = node not in self._active_nodes(public_id)
                node_state["phase"] = "recovery_wait" if replaced else "blocked"
                node_state["next_retry_ts"] = (
                    now + self.config.recovery_poll_interval_s if replaced else None
                )
            else:
                recovering = (
                    not was_active
                    or node_state.get("phase") == "recovery_wait"
                )
                delay = (
                    self.config.recovery_poll_interval_s
                    if recovering
                    else self.config.retry_delays_s[
                        min(attempts - 1, len(self.config.retry_delays_s) - 1)
                    ]
                )
                node_state["phase"] = "recovery_wait" if recovering else "retry_wait"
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

    def _repair_node(
        self, public_id: str, spec: ModelSpec, node: NodeSpec,
    ) -> None:
        node_state = self._node_state(public_id, node.id)
        if (
            node_state.get("phase") == "blocked"
            and node_state.get("category") == "auth"
        ):
            return
        preserve_tab = bool(
            node_state.get("preserve_tab")
            and node_state.get("category") in PRESERVE_TAB_CATEGORIES
        )
        self._set_node(public_id, node.id, phase="preparing", error=None)
        self._health_misses.pop((public_id, node.id), None)
        if (
            not self.runtime.node_chrome_ready(node)
            and node.id in self._chrome_repairs
        ):
            # Do not wait on this model's node lock while another model owns
            # the shared Chrome startup: that would hide the ownership marker
            # and let the second model restart Chrome immediately afterward.
            self._set_node(
                public_id, node.id, phase="retry_wait",
                error="shared Chrome recovery in progress",
                next_retry_ts=time.time() + self.config.recovery_poll_interval_s,
            )
            return
        lock = self._locks[node.id]
        with lock:
            owns_chrome_repair = False
            try:
                if not self._is_desired(public_id):
                    return
                failure: Failure | None = None
                try:
                    node_models = self._models_for_node(node.id)
                    if not self.runtime.node_chrome_ready(node):
                        if node.id in self._chrome_repairs:
                            self._set_node(
                                public_id, node.id, phase="retry_wait",
                                error="shared Chrome recovery in progress",
                                next_retry_ts=time.time() + self.config.recovery_poll_interval_s,
                            )
                            return
                        self._chrome_repairs.add(node.id)
                        owns_chrome_repair = True
                        if self.runtime.node_chrome_ready(node):
                            self._chrome_repairs.discard(node.id)
                            owns_chrome_repair = False
                        else:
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
            finally:
                if owns_chrome_repair:
                    self._chrome_repairs.discard(node.id)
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
            consecutive = int(remote.get("consecutive") or 0)
            last_failure_age = float(remote.get("last_failure_age_s") or 0)
            if category in {"rate_limit", "upstream_4xx", "capacity"}:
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
            # Only an actual resident can be exchanged for a spare; an
            # inactive warm spare recovers in place.
            was_active = node in self._active_nodes(public_id)
            spare = next(
                (
                    candidate for candidate in self._pool_nodes(public_id)
                    if candidate.id != node.id
                    and candidate not in self._active_nodes(public_id)
                    and self._node_state(public_id, candidate.id).get("phase")
                    in {"standby", "ready"}
                ),
                None,
            ) if was_active else None
            if spare is not None:
                self._activate_spare(public_id, node, spare)
                log.warning("replacing failed %s/%s with spare %s", public_id, node.id, spare.id)
            node_state.update({
                "phase": (
                    "blocked" if blocked
                    else "recovery_wait" if not was_active or spare is not None
                    else "retry_wait"
                ),
                "attempts": 3 if blocked else 0,
                "signature": failure.signature,
                "category": failure.category,
                "error": failure.detail,
                "next_retry_ts": (
                    None if blocked else time.time() + (
                        self.config.recovery_poll_interval_s
                        if not was_active or spare is not None
                        else self.config.retry_delays_s[0]
                    )
                ),
                "preserve_tab": is_external_failure(failure),
            })
            self.store.save_status()
        self._refresh_model_phase(public_id)

    def _sample_capacity(self, public_id: str) -> dict[str, Any] | None:
        """Aggregate live business load only over fully validated nodes."""
        spec = self.models[public_id]
        with self.store.lock:
            nodes = [
                node for node in self._active_nodes(public_id)
                if self._node_state(public_id, node.id).get("phase") == "ready"
            ]
        samples = [(node, self.runtime.wrapper_health(spec, node)) for node in nodes]
        if not samples:
            self._capacity_cache[public_id] = None
            return None
        # Every targeted ready node must contribute a complete sample. A
        # surviving subset can look artificially busy or idle and must not
        # drive either expansion or the continuous low-load window.
        if any(sample.get("ok") is not True for _, sample in samples):
            self._capacity_cache[public_id] = None
            return None
        used = queued = capacity = 0
        for _, sample in samples:
            queue = sample.get("queue")
            if not isinstance(queue, dict):
                self._capacity_cache[public_id] = None
                return None
            try:
                limit = int(queue["max_concurrency"])
                in_use = int(queue["in_use"])
                waiting = int(queue["queued"])
            except (KeyError, TypeError, ValueError):
                self._capacity_cache[public_id] = None
                return None
            if limit <= 0 or min(in_use, waiting) < 0:
                self._capacity_cache[public_id] = None
                return None
            capacity += limit
            used += in_use
            queued += waiting
        result = {
            "load": used + queued,
            "in_use": used,
            "queued": queued,
            "capacity": capacity,
            "ready_nodes": len(nodes),
            "utilization": round((used + queued) / capacity, 4) if capacity else None,
            "sampled_ts": time.time(),
        }
        self._capacity_cache[public_id] = result
        return result

    def _scale(self, public_id: str, target: int, reason: str, nodes: list[str]) -> None:
        with self.store.lock:
            state = self.store.models[public_id]
            previous = state["target_nodes"]
            state["target_nodes"] = target
            state["pool_generation"] += 1
            state["low_load_since"] = None
            state["last_scaling"] = {
                "reason": reason,
                "nodes": nodes,
                "previous_nodes": previous,
                "target_nodes": target,
                "ts": time.time(),
            }
            state["updated_ts"] = time.time()
            if reason == "scale_down":
                generation = state["pool_generation"]
                with self._draining_lock:
                    self._draining_nodes[(public_id, generation)] = set(nodes)
                    self._draining_results[(public_id, generation)] = {}
                    self._draining_previous[(public_id, generation)] = previous
            if target > previous and not all(
                self._node_state(public_id, node_id).get("phase") == "ready"
                for node_id in [
                    node.id for node in self._pool_nodes(public_id)[previous:target]
                ]
            ):
                for node in self._pool_nodes(public_id)[previous:target]:
                    node_state = self._node_state(public_id, node.id)
                    if node_state.get("phase") != "ready" or any(
                        node_state.get(key) for key in (
                            "attempts", "capacity_retries", "signature",
                            "category", "error", "last_validation_ts",
                        )
                    ):
                        node_state.update({
                            "phase": "waiting",
                            "attempts": 0,
                            "capacity_retries": 0,
                            "signature": None,
                            "category": None,
                            "error": None,
                            "next_retry_ts": None,
                            "last_validation_ts": None,
                            "preserve_tab": False,
                        })
            if reason == "scale_up":
                state["last_scale_up_ts"] = scaling_time()
            self.store.save_status()
        self._refresh_model_phase(public_id)
        log.info("%s %s: %d -> %d nodes (%s)", public_id, reason, previous, target, nodes)

    def _reconcile_scaling(self, public_id: str) -> None:
        with self.store.lock:
            state = self.store.models[public_id]
            target = state["target_nodes"]
            nodes = list(self._active_nodes(public_id))
            ready = self.store._ready_count(state, self.config)
        capacity = self._sample_capacity(public_id)
        now = scaling_time()
        with self.store.lock:
            state = self.store.models[public_id]
            busy = bool(
                capacity is not None
                and (
                    capacity["queued"] > 0
                    or capacity["utilization"] >= self.config.scale_up_threshold
                )
            )
            if busy:
                # Busy work clears the continuous-idle epoch. Its replacement
                # starts at the last expansion in this burst (if any), rather
                # than at a partial-capacity sample from nodes still starting.
                # This keeps a later comparison-clock adjustment from reviving
                # the cancelled epoch while leaving the real cooldown intact.
                state["low_load_since"] = None
                if ready < target:
                    # Capacity intentionally samples ready nodes only. While a
                    # selected pair is still starting, the previous pair can
                    # stay saturated and otherwise authorize another expansion
                    # after every cooldown, bypassing pairwise readiness gates.
                    # Do not expand the pending operation; the normal repair
                    # loop keeps bringing the already-selected nodes ready.
                    state["low_load_since"] = scaling_time()
                    self.store.save_status()
                    return
                node_limit = min(
                    self.config.max_nodes, len(self._pool_nodes(public_id)),
                )
                if target < node_limit and (
                    not state["last_scale_up_ts"]
                    or now - float(state["last_scale_up_ts"])
                    >= self.config.scale_up_cooldown_s
                ):
                    new_target = min(node_limit, target + self.config.scale_step)
                    additions = [
                        node.id for node in self._pool_nodes(public_id)[target:new_target]
                    ]
                    self._scale(public_id, new_target, "scale_up", additions)
                state["low_load_since"] = scaling_time()
                self.store.save_status()
                return
            if (
                capacity is None
                or ready < target
                or ready < self.config.min_nodes
                or target <= self.config.min_nodes
                or capacity["utilization"] >= self.config.scale_down_threshold
            ):
                state["low_load_since"] = None
                self.store.save_status()
                return
            if state["low_load_since"] is None:
                state["low_load_since"] = now
                self.store.save_status()
                return
            if now - state["low_load_since"] < self.config.scale_down_window_s:
                return
        removable = min(self.config.scale_step, target - self.config.min_nodes)
        if removable < self.config.scale_step:
            return
        candidates = []
        for node in reversed(nodes):
            active = self.runtime.active_requests(self.models[public_id], node)
            if active is None:
                with self.store.lock:
                    state["low_load_since"] = None
                return
            if active:
                with self.store.lock:
                    state["low_load_since"] = None
                return
            # A request may arrive after the zero sample but before selection.
            # Revalidate once so the pair is only withdrawn while both are idle.
            if self.runtime.active_requests(self.models[public_id], node) != 0:
                with self.store.lock:
                    state["low_load_since"] = None
                return
            candidates.append(node)
            if len(candidates) == self.config.scale_step:
                break
        if len(candidates) != self.config.scale_step:
            return
        new_target = target - self.config.scale_step
        self._scale(public_id, new_target, "scale_down", [node.id for node in candidates])
        generation = self._pool_generation(public_id)
        # Both routes are withdrawn together; drain the selected pair in
        # parallel so one active request cannot starve the other candidate.
        drains = [
            threading.Thread(
                target=self._stop_scaled_node,
                args=(public_id, self.models[public_id], node, generation),
                daemon=True,
            )
            for node in candidates
        ]
        for drain in drains:
            drain.start()
        for drain in drains:
            drain.join()
        self._settle_scaled_nodes(public_id, generation)

    def _reconcile_enabled(self, public_id: str) -> None:
        spec = self.models[public_id]
        # Publish the node page allow-list before touching any browser.
        for node in self._pool_nodes(public_id):
            with self._pages_locks[node.id]:
                self.runtime.write_node_pages(
                    node, self._models_for_node(node.id),
                )
        for node in self._pool_nodes(public_id):
            if not self._is_desired(public_id):
                return
            self._check_ready_node(public_id, spec, node)
        for node in self._pool_nodes(public_id):
            if not self._is_desired(public_id):
                return
            node_state = self._node_state(public_id, node.id)
            phase = node_state.get("phase")
            now = time.time()
            active = node in self._active_nodes(public_id)
            with self._draining_lock:
                selected_for_drain = node.id in self._draining_nodes.get(
                    (public_id, self._pool_generation(public_id)), set(),
                )
            if (
                not active and phase in {"ready", "observing"}
                and selected_for_drain
            ):
                phase = "draining"
            if not active and phase in {"ready", "observing"}:
                # A recovered failed node is kept warm as a spare, not started
                # again or put back in front of its healthy replacement.
                continue
            if not active and phase not in {"standby", "blocked", "recovery_wait"}:
                if phase in {"drain_wait", "retry_wait"}:
                    generation = self._pool_generation(public_id)
                    self._stop_scaled_node(
                        public_id, spec, node, generation,
                    )
                    self._settle_scaled_nodes(public_id, generation)
                else:
                    node_state.update({"phase": "standby", "next_retry_ts": None})
                    node_state["recovery_pending"] = True
                    self.store.save_status()
                continue
            if not active and phase == "recovery_wait":
                next_retry = float(node_state.get("next_retry_ts") or 0)
                if next_retry and now < next_retry:
                    continue
            if active and node_state.pop("recovery_pending", False):
                self._set_node(
                    public_id, node.id, phase="waiting", attempts=0,
                    signature=None, category=None, error=None,
                    next_retry_ts=None, observe_until=None, preserve_tab=False,
                )
            if phase == "ready":
                continue
            if phase == "standby":
                continue
            if phase == "blocked" and not self._uses_node(public_id, node.id):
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
        # Node readiness is stored before _refresh_model_phase publishes it.
        # Synchronize before sampling so a newly validated pool's queued work
        # can be routed to it before deciding whether another scale-up is due.
        self._sync_router()
        self._reconcile_scaling(public_id)

    def _clear_draining(self, key: tuple[str, int]) -> None:
        with self._draining_lock:
            self._draining_nodes.pop(key, None)
            self._draining_results.pop(key, None)
            self._draining_previous.pop(key, None)

    def _settle_scaled_nodes(self, public_id: str, generation: int) -> None:
        """Commit or roll back a scale-down only after its pair has settled."""
        key = (public_id, generation)
        with self._draining_lock:
            selected = self._draining_nodes.get(key)
            outcomes = dict(self._draining_results.get(key, {}))
            previous = self._draining_previous.get(key)
        if selected is None:
            with self.store.lock:
                state = self.store.models[public_id]
                selected = {
                    candidate.id for candidate in self._pool_nodes(public_id)[
                        state["target_nodes"]:
                        state["target_nodes"] + self.config.scale_step
                    ]
                }
        # Normal reconciliation joins both drain threads before calling this.
        # A sequential direct recovery call must likewise have both outcomes;
        # peer readiness is not a substitute for the other thread finishing.
        if not selected or selected != set(outcomes):
            return
        spec = self.models[public_id]
        invalid = False
        with self.store.lock:
            state = self.store.models[public_id]
            invalid = (
                not state["desired"]
                or self._pool_generation(public_id) != generation
            )
        if invalid:
            self._clear_draining(key)
            return
        if previous is None:
            previous = min(
                self.config.max_nodes,
                state["target_nodes"] + self.config.scale_step,
            )
        previous = min(
            self.config.max_nodes, len(self._pool_nodes(public_id)), previous,
        )
        with self.store.lock:
            state = self.store.models[public_id]
            invalid = (
                not state["desired"]
                or self._pool_generation(public_id) != generation
                or state["target_nodes"] != previous - len(selected)
            )
        if invalid:
            self._clear_draining(key)
            return
        failed = [
            node_id for node_id in sorted(selected)
            if outcomes[node_id] != "stopped"
        ]
        if not failed:
            self._clear_draining(key)
            return
        # Health is external I/O and must not run under the global store lock.
        healthy = {
            node_id: outcomes[node_id] != "stopped"
            and self.runtime.wrapper_health(
                spec, self.nodes[node_id],
            ).get("ok") is True
            for node_id in selected
        }
        with self.store.lock:
            state = self.store.models[public_id]
            if (
                not state["desired"]
                or self._pool_generation(public_id) != generation
            ):
                invalid = True
            if not invalid:
                state["target_nodes"] = previous
                state["pool_generation"] += 1
                state["low_load_since"] = None
                state["updated_ts"] = time.time()
                state["last_scaling"] = {
                    "reason": "scale_down_cancelled",
                    "nodes": sorted(selected),
                    "previous_nodes": previous - len(selected),
                    "target_nodes": state["target_nodes"],
                    "ts": time.time(),
                }
                # Publish only healthy survivors. A stopped or unhealthy sibling
                # must complete normal start-and-validation before becoming ready.
                for node in self._active_nodes(public_id):
                    if node.id not in selected:
                        continue
                    node_state = self._node_state(public_id, node.id)
                    node_state.update({
                        "phase": "ready" if healthy[node.id] else "waiting",
                        "attempts": 0, "capacity_retries": 0, "signature": None,
                        "category": None, "error": None,
                        "next_retry_ts": None, "observe_until": None,
                        "preserve_tab": False,
                    })
                self.store.save_status()
        if invalid:
            self._clear_draining(key)
            return
        self._clear_draining(key)
        self._refresh_model_phase(public_id)
        # Waiting nodes are deliberately absent from the route allow-list.
        # Restart and stream-validate them before publishing restored capacity.
        self._sync_router()
        for node_id in sorted(selected):
            if not healthy[node_id]:
                self._repair_node(public_id, spec, self.nodes[node_id])
        self._refresh_model_phase(public_id)
        self._sync_router()

    def _close_tabs_after_wrapper_stop(
        self, public_id: str, spec: ModelSpec, node: NodeSpec,
    ) -> None:
        """Finish a node only after its owned wrapper was safely stopped.

        A stopped wrapper cannot serve a late request. Its browser can also
        exit before the CDP close call; only that precise, unobservable-Chrome
        case is idempotent. CDP failure with a live browser remains retryable.
        """
        # Callers already hold this node's non-reentrant lifecycle lock.
        if not self._node_state(public_id, node.id).get("wrapper_stopped"):
            raise RuntimeError("wrapper stop proof is missing")
        try:
            self.runtime.close_model_tabs(spec, node)
        except ConnectionError as exc:
            if self.runtime.node_chrome_ready(node):
                raise
            log.info(
                "%s/%s browser already absent after wrapper stop: %s",
                spec.public_id, node.id, exc,
            )

    def _stop_scaled_node(
        self, public_id: str, spec: ModelSpec, node: NodeSpec, generation: int,
    ) -> None:
        """Withdraw, drain, then revalidate before releasing resources."""
        generation_key = (public_id, generation)
        result = "busy"
        try:
            self._stop_scaled_node_once(public_id, spec, node, generation)
            if self._node_state(public_id, node.id).get("phase") == "standby":
                result = "stopped"
        finally:
            with self._draining_lock:
                results = self._draining_results.setdefault(generation_key, {})
                results[node.id] = result

    def _stop_scaled_node_once(
        self, public_id: str, spec: ModelSpec, node: NodeSpec, generation: int,
    ) -> None:
        if not self._is_desired(public_id):
            return
        if not self._sync_router():
            # Keep the target/router desired state intact, but never stop a
            # wrapper until the router has confirmed this withdrawal.
            self.store.save_status()
            return
        stopped = self._node_state(public_id, node.id).get(
            "wrapper_stopped"
        ) is True
        if not stopped:
            deadline = time.time() + self.config.drain_timeout_s
            active = self.runtime.active_requests(spec, node)
            while time.time() < deadline:
                if self._pool_generation(public_id) != generation:
                    return
                active = self.runtime.active_requests(spec, node)
                if active == 0:
                    break
                time.sleep(0.5)
            if active is None:
                # Missing metrics are not proof that a live wrapper is gone.
                # An already-stopped node skips this entire drain above.
                self._set_node(
                    public_id, node.id, phase="drain_wait",
                    error="scale-down activity metrics unavailable; wrapper retained",
                )
                return
            if active:
                self._set_node(
                    public_id, node.id, phase="drain_wait",
                    error=f"scale-down drain timeout with {active} active requests",
                )
                return
        with self._locks[node.id]:
            if (
                not self._is_desired(public_id)
                or self._pool_generation(public_id) != generation
            ):
                return
            if self._node_state(public_id, node.id).get("wrapper_stopped"):
                # The capacity/active gates decide whether it is safe to stop
                # a live wrapper. Once that stop succeeded, a later load spike
                # must not strand its already-stopped tab cleanup forever.
                self._close_tabs_after_wrapper_stop(public_id, spec, node)
                self._set_node(
                    public_id, node.id, phase="standby", attempts=0,
                    capacity_retries=0, signature=None, category=None,
                    error=None, next_retry_ts=None, observe_until=None,
                    preserve_tab=False,
                )
                if not self._models_for_node(node.id):
                    self.runtime.stop_node_chrome(node)
                return
            capacity = self._sample_capacity(public_id)
            if (
                capacity is None
                or capacity["queued"]
                or capacity["utilization"] >= self.config.scale_down_threshold
            ):
                return
            if self.runtime.active_requests(spec, node) != 0:
                self._set_node(
                    public_id, node.id, phase="drain_wait",
                    error="request arrived or activity metrics unavailable; wrapper retained",
                )
                return
            try:
                self.runtime.stop_wrapper(spec, node)
                self._set_node(
                    public_id, node.id, wrapper_stopped=True,
                    error="wrapper stopped; finishing tab cleanup",
                )
                self._close_tabs_after_wrapper_stop(public_id, spec, node)
            except Exception as exc:
                stopped = self._node_state(public_id, node.id).get(
                    "wrapper_stopped"
                ) is True
                self._set_node(
                    public_id, node.id, phase="retry_wait",
                    wrapper_stopped=stopped,
                    error=f"scale-down stop failed: {exc}",
                    next_retry_ts=time.time() + self.config.retry_delays_s[0],
                )
                return
            self._set_node(
                public_id, node.id, phase="standby", attempts=0,
                capacity_retries=0, signature=None, category=None, error=None,
                next_retry_ts=None, observe_until=None, preserve_tab=False,
            )
            if not self._models_for_node(node.id):
                self.runtime.stop_node_chrome(node)

    def _wait_drain(
        self,
        public_id: str,
        spec: ModelSpec,
        node: NodeSpec,
        deadline: float,
    ) -> int | None:
        last = 0
        while time.time() < deadline:
            active = self.runtime.active_requests(spec, node)
            if active is None:
                return None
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
            next_retry = float(node_state.get("next_retry_ts") or 0)
            if next_retry and time.time() < next_retry:
                continue
            if node_state.get("phase") in {"standby", "disabled"}:
                self._set_node(
                    public_id, node.id, phase="disabled", attempts=0,
                    signature=None, category=None, error=None,
                    next_retry_ts=None, observe_until=None, preserve_tab=False,
                )
                continue
            if (
                node_state.get("phase") == "closing_tabs"
                and node_state.get("wrapper_stopped") is True
            ):
                try:
                    self._close_tabs_after_wrapper_stop(public_id, spec, node)
                except Exception as exc:
                    error = f"close tabs failed: {exc}"
                    self._set_node(
                        public_id, node.id, phase="closing_tabs",
                        wrapper_stopped=True, error=error,
                        next_retry_ts=(
                            time.time() + self.config.retry_delays_s[0]
                        ),
                    )
                    continue
                self._set_node(
                    public_id, node.id, phase="disabled", attempts=0,
                    signature=None, category=None, error=None,
                    next_retry_ts=None, observe_until=None, preserve_tab=False,
                )
                continue
            active = self._wait_drain(
                public_id, spec, node, drain_deadline,
            )
            if self._is_desired(public_id):
                return
            if active is None or active:
                error = (
                    "disable activity metrics unavailable; wrapper retained"
                    if active is None else
                    f"disable drain timeout with {active} active requests"
                )
                log.warning("%s/%s", spec.public_id, error)
                # A disabled model must never stop a busy or unmeasurable
                # wrapper. ``waiting`` keeps it out of ready routes while the
                # disabled worker retries the drain; drain_wait/retry_wait
                # belong to enabled scale-down recovery and could restart it.
                self._set_node(
                    public_id, node.id, phase="waiting", error=error,
                    next_retry_ts=None,
                )
                with self.store.lock:
                    operation = self.store.models[public_id].get("operation")
                    if isinstance(operation, dict):
                        operation["message"] = error
                continue
            lock = self._locks[node.id]
            with lock:
                if self._is_desired(public_id):
                    return
                if self.runtime.active_requests(spec, node) != 0:
                    # A direct wrapper request can arrive after the unlocked
                    # drain observed zero. Missing metrics are also not idle.
                    error = (
                        "disable request arrived or activity metrics "
                        "unavailable; wrapper retained"
                    )
                    self._set_node(
                        public_id, node.id, phase="waiting", error=error,
                        next_retry_ts=None,
                    )
                    continue
                error: str | None = None
                stopped = False
                try:
                    self.runtime.stop_wrapper(spec, node)
                    stopped = True
                    self._set_node(
                        public_id, node.id, wrapper_stopped=True,
                        error="wrapper stopped; finishing tab cleanup",
                    )
                    self._close_tabs_after_wrapper_stop(public_id, spec, node)
                except Exception as exc:
                    error = (
                        f"close tabs failed: {exc}" if stopped
                        else f"stop wrapper failed: {exc}"
                    )
                    log.warning("%s/%s %s", spec.public_id, node.id, error)
                if error is not None:
                    self._set_node(
                        public_id, node.id,
                        phase="closing_tabs" if stopped else "retry_wait",
                        wrapper_stopped=stopped, error=error,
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
        # Shared Chrome is needed by another desired model or by this model's
        # retained busy/unmeasurable wrapper. Only a safely disabled node can
        # release it; a disabled model with draining work must also retain the
        # global browser resources until every node has actually stopped.
        shared_error: str | None = None
        retained_nodes = {
            node.id for node in self.config.nodes
            if self._node_state(public_id, node.id).get("phase") != "disabled"
        }
        for node in self.config.nodes:
            if node.id in retained_nodes:
                continue
            with self._locks[node.id]:
                if not self._models_for_node(node.id):
                    try:
                        self.runtime.stop_node_chrome(node)
                    except Exception as exc:
                        shared_error = f"stop node Chrome {node.id} failed: {exc}"
                        log.warning("%s", shared_error)
        if not retained_nodes and not any(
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
                state["target_nodes"] = min(
                    len(self.config.nodes),
                    max(self.config.min_nodes, int(state.get("restart_target_nodes") or 0)),
                )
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
