from __future__ import annotations

from dataclasses import replace
import json
import os
import threading
import time
from pathlib import Path
from typing import Any

import pytest

from nim_openai import lifecycle
from nim_openai.failures import Failure, classify_failure
from nim_openai.lifecycle import LifecycleManager, LifecycleStore
from nim_openai.lifecycle_runtime import (
    BaseRuntime,
    LifecycleConfig,
    LifecycleFailure,
    LocalRuntime,
    ModelSpec,
    NodeSpec,
    SystemdRuntime,
    load_config,
)

NODE_IDS = ("ph01", "vietnam01", "malaysia01", "thailand01")
KIMI = "playground/moonshotai/kimi-k3.1-pro"
STEP = "playground/stepfun-ai/step-5-preview"


def make_pool_config(tmp_path: Path, count: int = 8) -> LifecycleConfig:
    config = make_config(tmp_path)
    nodes = tuple(
        NodeSpec(
            id=f"node-{index + 1:02d}",
            label=f"Node {index + 1}",
            chrome_instance=f"playground-node-{index + 1:02d}",
            cdp_port=9400 + index,
            proxy="",
        )
        for index in range(count)
    )
    models = tuple(
        replace(
            model,
            ports={node.id: 18000 + model_index * 100 + index
                   for index, node in enumerate(nodes)},
        )
        for model_index, model in enumerate(config.models)
    )
    return replace(config, nodes=nodes, models=models)


def ready_pool_manager(tmp_path, monkeypatch, *, count=8):
    config = replace(
        make_pool_config(tmp_path, count),
        settle_s=0,
        scale_up_cooldown_s=0,
    )
    runtime = FakeRuntime(config)
    install_router(monkeypatch)
    manager = LifecycleManager(config, runtime=runtime)
    manager.start()
    manager.set_desired(KIMI, True)
    wait_until(lambda: manager.snapshot()["models"][0]["phase"] == "ready")
    return manager, runtime


def make_config(tmp_path: Path) -> LifecycleConfig:
    nodes = tuple(
        NodeSpec(
            id=node,
            label=node.upper(),
            chrome_instance=f"kimi-k3.1-pro-{node}",
            cdp_port=23000 + index,
            proxy=f"http://127.0.0.1:{24000 + index}",
        )
        for index, node in enumerate(NODE_IDS)
    )
    models = (
        ModelSpec(
            public_id=KIMI,
            instance_slug="kimi-k3.1-pro",
            label="Kimi",
            page_url="https://build.nvidia.com/moonshotai/kimi-k3_1-pro/playground",
            page_url_substr="build.nvidia.com/moonshotai/kimi-k3_1-pro",
            ports={node: 25000 + index for index, node in enumerate(NODE_IDS)},
            instance_style="retained",
        ),
        ModelSpec(
            public_id=STEP,
            instance_slug="step-5-preview",
            label="Step 5",
            page_url="https://build.nvidia.com/stepfun-ai/step-5-preview/playground",
            page_url_substr="build.nvidia.com/stepfun-ai/step-5-preview",
            ports={node: 25100 + index for index, node in enumerate(NODE_IDS)},
        ),
    )
    return LifecycleConfig(
        data_root=tmp_path / "data",
        runtime_root=tmp_path / "runtime",
        repo_root=tmp_path,
        runtime="local",
        nodes=nodes,
        models=models,
        router_url="http://router.test",
        poll_interval_s=0.01,
        settle_s=0,
        drain_timeout_s=1,
        validation_timeout_s=2,
        retry_delays_s=(0, 0, 0),
        capacity_retry_delays_s=(0, 0, 0),
    )


class FakeRuntime(BaseRuntime):
    def __init__(self, config: LifecycleConfig) -> None:
        super().__init__(config)
        self.chrome_ready: set[str] = set()
        self.wrappers: set[str] = set()
        self.tabs: set[str] = set()
        self.fail_validation: set[str] = set()
        self.capacity_validation: set[str] = set()
        self.fail_stop: set[str] = set()
        self.active: dict[str, int] = {}
        self.queued: dict[str, int] = {}
        self.max_concurrency = 2
        self.missing_queue: set[str] = set()
        self.validation_calls: dict[str, int] = {}
        self.calls: list[tuple[str, str, str]] = []
        self.chrome_starts = 0
        self.chrome_stops = 0

    def key(self, model: ModelSpec, node: NodeSpec) -> str:
        return self.config.instance_name(model, node)

    def node_chrome_ready(self, node: NodeSpec) -> bool:
        return node.id in self.chrome_ready

    def start_node_chrome(self, node, models) -> None:
        self.chrome_ready.add(node.id)
        self.chrome_starts += 1
        self.calls.append(("chrome-start", node.id, ""))

    def stop_node_chrome(self, node) -> None:
        self.chrome_ready.discard(node.id)
        self.chrome_stops += 1
        self.calls.append(("chrome-stop", node.id, ""))

    def start_wrapper(self, model, node) -> None:
        key = self.key(model, node)
        if key not in self.tabs:
            raise RuntimeError(f"No Chrome tab matches {model.public_id}")
        self.wrappers.add(key)
        self.calls.append(("wrapper-start", model.public_id, node.id))

    def stop_wrapper(self, model, node) -> None:
        key = self.key(model, node)
        self.calls.append(("wrapper-stop", model.public_id, node.id))
        if key in self.fail_stop:
            raise RuntimeError("stop refused")
        self.wrappers.discard(key)

    def wrapper_health(self, model, node) -> dict[str, Any]:
        key = self.key(model, node)
        ok = key in self.wrappers
        result: dict[str, Any] = {"ok": ok}
        if ok and key not in self.missing_queue:
            result["queue"] = {
                "max_concurrency": self.max_concurrency,
                "in_use": self.active.get(key, 0),
                "queued": self.queued.get(key, 0),
            }
        return result

    def active_requests(self, model, node) -> int:
        return self.active.get(self.key(model, node), 0)

    def model_tab_health(self, model, node) -> dict[str, Any]:
        return {"ok": self.key(model, node) in self.tabs}

    def ensure_model_tab(self, model, node, *, fresh=False) -> dict[str, Any]:
        self.tabs.add(self.key(model, node))
        self.calls.append(("tab-ensure", model.public_id, node.id))
        return {"ok": True}

    def close_model_tabs(self, model, node) -> int:
        existed = self.key(model, node) in self.tabs
        self.tabs.discard(self.key(model, node))
        self.calls.append(("tab-close", model.public_id, node.id))
        return int(existed)

    def validate_wrapper(self, model, node) -> dict[str, Any]:
        key = self.key(model, node)
        self.validation_calls[key] = self.validation_calls.get(key, 0) + 1
        self.calls.append(("validate", model.public_id, node.id))
        if node.id in self.capacity_validation:
            raise LifecycleFailure(
                classify_failure(
                    503,
                    '{"error":{"message":"upstream HTTP 529: Unknown status '
                    'code [529]","type":"server_error",'
                    '"code":"upstream_capacity"}}',
                    stage="validation",
                )
            )
        if node.id in self.fail_validation:
            raise LifecycleFailure(
                classify_failure(None, "captcha tab stuck", stage="validation")
            )
        if key not in self.wrappers:
            raise LifecycleFailure(
                classify_failure(None, "wrapper unavailable", stage="validation")
            )
        return {"ok": True}


def wait_until(predicate, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.01)
    raise AssertionError("condition did not become true")


def install_router(monkeypatch) -> list[dict[str, Any]]:
    payloads: list[dict[str, Any]] = []

    def fake_http_json(url, *, method="GET", payload=None, timeout=5.0):
        if url.endswith("/control/lifecycle"):
            payloads.append(payload)
            return {"ok": True}
        if url.endswith("/metrics"):
            return {"routing": {"instance_failures": {}}}
        return {}

    monkeypatch.setattr(lifecycle, "http_json", fake_http_json)
    return payloads


def test_enable_and_disable_four_nodes(tmp_path, monkeypatch) -> None:
    config = make_config(tmp_path)
    runtime = FakeRuntime(config)
    payloads = install_router(monkeypatch)
    manager = LifecycleManager(config, runtime=runtime)
    manager.start()
    try:
        manager.set_desired(KIMI, True)
        wait_until(lambda: manager.snapshot()["models"][0]["phase"] == "ready")
        model = manager.snapshot()["models"][0]
        assert all(node["phase"] == "ready" for node in model["nodes"])
        assert len(runtime.wrappers) == 4
        assert len(runtime.tabs) == 4
        assert runtime.chrome_starts == 4
        for node in NODE_IDS:
            tab_index = next(
                index for index, call in enumerate(runtime.calls)
                if call == ("tab-ensure", KIMI, node)
            )
            wrapper_index = next(
                index for index, call in enumerate(runtime.calls)
                if call == ("wrapper-start", KIMI, node)
            )
            assert tab_index < wrapper_index
        wait_until(
            lambda: payloads[-1]["models"][KIMI]["state"] == "ready"
            and all(
                value == "ready"
                for value in payloads[-1]["models"][KIMI]["nodes"].values()
            )
        )

        manager.set_desired(KIMI, False)
        wait_until(lambda: manager.snapshot()["models"][0]["phase"] == "disabled")
        assert not runtime.wrappers
        assert not runtime.tabs
        assert not runtime.chrome_ready
        assert payloads[-1]["models"][KIMI]["state"] == "disabled"
    finally:
        manager.stop()


def test_shared_chrome_survives_model_disable(tmp_path, monkeypatch) -> None:
    config = make_config(tmp_path)
    runtime = FakeRuntime(config)
    install_router(monkeypatch)
    manager = LifecycleManager(config, runtime=runtime)
    manager.start()
    try:
        manager.set_desired(KIMI, True)
        manager.set_desired(STEP, True)
        def both_models_ready():
            snapshot = manager.snapshot()["models"]
            ready = all(item["phase"] == "ready" for item in snapshot)
            if not ready and time.monotonic() > diagnostic_deadline:
                raise AssertionError({
                    "models": [
                        {
                            "id": item["id"], "phase": item["phase"],
                            "nodes": [
                                {
                                    "id": node["id"], "phase": node["phase"],
                                    "error": node.get("error"),
                                } for node in item["nodes"]
                            ],
                        } for item in snapshot
                    ],
                })
            return ready

        diagnostic_deadline = time.monotonic() + 5
        wait_until(both_models_ready)
        starts = runtime.chrome_starts
        stops = runtime.chrome_stops
        manager.set_desired(KIMI, False)
        wait_until(
            lambda: manager.snapshot()["models"][0]["phase"] == "disabled"
        )
        assert runtime.chrome_starts == starts
        assert runtime.chrome_stops == stops
        assert runtime.chrome_ready == set(NODE_IDS)
        assert manager.snapshot()["models"][1]["phase"] == "ready"
    finally:
        manager.stop()


def test_four_nodes_required_before_first_online(tmp_path) -> None:
    config = make_config(tmp_path)
    manager = LifecycleManager(config, runtime=FakeRuntime(config))
    with manager.store.lock:
        state = manager.store.models[KIMI]
        state["desired"] = True
        state["ever_ready"] = False
        state["nodes"]["ph01"]["phase"] = "ready"
        for node in config.nodes[1:]:
            state["nodes"][node.id]["phase"] = "preparing"
    assert manager._derive_phase(KIMI) == "preparing"
    with manager.store.lock:
        state = manager.store.models[KIMI]
        state["ever_ready"] = True
        state["nodes"]["vietnam01"]["phase"] = "ready"
    assert manager._derive_phase(KIMI) == "degraded"
    with manager.store.lock:
        state = manager.store.models[KIMI]
        for node in config.nodes:
            state["nodes"][node.id]["phase"] = "ready"
    assert manager._derive_phase(KIMI) == "ready"


def test_one_recovered_node_clears_total_outage(tmp_path) -> None:
    """A single ready node must serve traffic after every node was down."""
    config = make_config(tmp_path)
    manager = LifecycleManager(config, runtime=FakeRuntime(config))
    with manager.store.lock:
        state = manager.store.models[KIMI]
        state["desired"] = True
        state["ever_ready"] = True
        for node in config.nodes:
            state["nodes"][node.id]["phase"] = "ready"
    assert manager._derive_phase(KIMI) == "ready"
    with manager.store.lock:
        state = manager.store.models[KIMI]
        for node in config.nodes:
            state["nodes"][node.id]["phase"] = "retry_wait"
    assert manager._derive_phase(KIMI) == "unavailable"
    # One node recovers; the others stay down (or may never come back).
    with manager.store.lock:
        state = manager.store.models[KIMI]
        state["nodes"]["thailand01"]["phase"] = "ready"
    assert manager._derive_phase(KIMI) == "degraded"
    with manager.store.lock:
        state = manager.store.models[KIMI]
        state["nodes"]["thailand01"]["phase"] = "retry_wait"
    assert manager._derive_phase(KIMI) == "unavailable"


def test_health_miss_needs_two_consecutive_failures(tmp_path) -> None:
    config = make_config(tmp_path)
    runtime = FakeRuntime(config)
    manager = LifecycleManager(config, runtime=runtime)
    spec = manager.models[KIMI]
    node = manager.nodes["ph01"]
    with manager.store.lock:
        state = manager.store.models[KIMI]
        state["desired"] = True
        state["ever_ready"] = True
        state["nodes"]["ph01"]["phase"] = "ready"
    runtime.wrappers.discard("kimi-k3.1-pro-ph01")
    manager._check_ready_node(KIMI, spec, node)
    # A single slow health call keeps the node in rotation.
    assert manager._node_state(KIMI, "ph01")["phase"] == "ready"
    assert manager._health_misses[(KIMI, "ph01")] == 1
    # A healthy poll clears the streak.
    runtime.wrappers.add("kimi-k3.1-pro-ph01")
    manager._check_ready_node(KIMI, spec, node)
    assert manager._node_state(KIMI, "ph01")["phase"] == "ready"
    assert (KIMI, "ph01") not in manager._health_misses
    # Two consecutive misses demote it.
    runtime.wrappers.discard("kimi-k3.1-pro-ph01")
    manager._check_ready_node(KIMI, spec, node)
    manager._check_ready_node(KIMI, spec, node)
    assert manager._node_state(KIMI, "ph01")["phase"] == "retry_wait"
    # Recovery starts from a clean streak.
    runtime.wrappers.add("kimi-k3.1-pro-ph01")
    manager._repair_node(KIMI, spec, node)
    assert manager._node_state(KIMI, "ph01")["phase"] == "ready"
    assert (KIMI, "ph01") not in manager._health_misses


def test_node_failure_degrades_and_recovers(tmp_path, monkeypatch) -> None:
    config = make_config(tmp_path)
    runtime = FakeRuntime(config)
    payloads = install_router(monkeypatch)
    manager = LifecycleManager(config, runtime=runtime)
    manager.start()
    try:
        manager.set_desired(KIMI, True)
        wait_until(lambda: manager.snapshot()["models"][0]["phase"] == "ready")
        runtime.wrappers.discard("kimi-k3.1-pro-ph01")
        wait_until(
            lambda: any(
                item["models"][KIMI]["state"] == "degraded"
                for item in payloads
            )
        )
        wait_until(
            lambda: manager.snapshot()["models"][0]["phase"] == "ready",
            timeout=5,
        )
        assert runtime.validation_calls["kimi-k3.1-pro-ph01"] >= 2
        assert any(
            call[0] == "wrapper-start" and call[2] == "ph01"
            for call in runtime.calls
        )
    finally:
        manager.stop()


def test_capacity_validation_failure_never_blocks_the_node(tmp_path, monkeypatch) -> None:
    """Upstream overload during repair must not count as a failed repair.

    Before this, three 529 responses blocked the node for a manual retry and
    the model went offline even though the node itself was healthy.
    """
    config = make_config(tmp_path)
    runtime = FakeRuntime(config)
    runtime.capacity_validation.add("ph01")
    install_router(monkeypatch)
    manager = LifecycleManager(config, runtime=runtime)
    manager.start()
    try:
        manager.set_desired(KIMI, True)
        # Give the controller enough polls to fail well past three attempts.
        deadline = time.time() + 3.0
        while time.time() < deadline:
            node = manager.snapshot()["models"][0]["nodes"][0]
            assert node["phase"] != "blocked"
            assert node["attempts"] == 0
            time.sleep(0.1)
        node = manager.snapshot()["models"][0]["nodes"][0]
        assert node["phase"] == "retry_wait"
        assert node["category"] == "capacity"
        assert node["capacity_retries"] >= 3
        # Once upstream has capacity again the node recovers on its own.
        runtime.capacity_validation.clear()
        wait_until(lambda: manager.snapshot()["models"][0]["phase"] == "ready")
        node = manager.snapshot()["models"][0]["nodes"][0]
        assert node["phase"] == "ready"
        assert node["capacity_retries"] == 0
    finally:
        manager.stop()


def test_capacity_request_failures_do_not_remove_a_ready_node(
    tmp_path, monkeypatch,
) -> None:
    """Business 529s must not demote a node: every node sees the same storm."""
    config = make_config(tmp_path)
    runtime = FakeRuntime(config)
    install_router(monkeypatch)
    manager = LifecycleManager(config, runtime=runtime)
    manager.start()
    try:
        manager.set_desired(KIMI, True)
        wait_until(lambda: manager.snapshot()["models"][0]["phase"] == "ready")
        now = time.time()
        install_router_failures(monkeypatch, {
            "kimi-k3.1-pro-ph01": {
                "signature": "capacity",
                "category": "capacity",
                "detail": "upstream HTTP 529: Unknown status code [529]",
                "consecutive": 3,
                "last_failure_age_s": 1,
                "failure_age_s": 5,
                "last_failure_ts": now,
            }
        })
        # The node stays routable instead of entering the repair loop.
        deadline = time.time() + 2.0
        while time.time() < deadline:
            node = manager.snapshot()["models"][0]["nodes"][0]
            assert node["phase"] == "ready"
            assert manager.snapshot()["models"][0]["phase"] == "ready"
            time.sleep(0.1)
    finally:
        manager.stop()


def test_repeated_validation_failure_blocks_and_manual_retry(tmp_path, monkeypatch) -> None:
    config = make_config(tmp_path)
    runtime = FakeRuntime(config)
    runtime.fail_validation.add("ph01")
    install_router(monkeypatch)
    manager = LifecycleManager(config, runtime=runtime)
    manager.start()
    try:
        manager.set_desired(KIMI, True)
        wait_until(
            lambda: manager.snapshot()["models"][0]["nodes"][0]["phase"]
            == "blocked",
            timeout=5,
        )
        assert manager.snapshot()["models"][0]["nodes"][0]["attempts"] == 3
        runtime.fail_validation.clear()
        manager.retry(KIMI, "ph01")
        wait_until(lambda: manager.snapshot()["models"][0]["phase"] == "ready")
        assert manager.snapshot()["models"][0]["nodes"][0]["phase"] == "ready"
    finally:
        manager.stop()


def test_desired_state_persists_across_store_reload(tmp_path) -> None:
    config = make_config(tmp_path)
    store = LifecycleStore(config)
    store.models[KIMI]["desired"] = True
    store.save_desired()
    reloaded = LifecycleStore(config)
    assert reloaded.models[KIMI]["desired"] is True
    payload = json.loads(
        (config.state_dir / "desired.json").read_text(encoding="utf-8")
    )
    assert payload["models"][KIMI] is True


def test_load_config_validates_port_coverage(tmp_path) -> None:
    raw = {
        "runtime": "local",
        "data_root": str(tmp_path / "data"),
        "runtime_root": str(tmp_path / "runtime"),
        "nodes": [
            {
                "id": node,
                "label": node,
                "chrome_instance": f"chrome-{node}",
                "cdp_port": 30000 + index,
                "proxy": "http://127.0.0.1:1",
            }
            for index, node in enumerate(NODE_IDS)
        ],
        "models": [
            {
                "public_id": KIMI,
                "instance_slug": "kimi",
                "page_url": "https://example/playground",
                "page_url_substr": "example",
                "ports": {"ph01": 1},
            }
        ],
    }
    path = tmp_path / "config.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    with pytest.raises(ValueError, match="ports must cover"):
        load_config(path)


def test_controller_restart_preserves_ready_data_plane(tmp_path, monkeypatch) -> None:
    config = make_config(tmp_path)
    runtime = FakeRuntime(config)
    install_router(monkeypatch)
    manager = LifecycleManager(config, runtime=runtime)
    manager.start()
    try:
        manager.set_desired(KIMI, True)
        wait_until(lambda: manager.snapshot()["models"][0]["phase"] == "ready")
    finally:
        manager.stop()
    restarted = LifecycleStore(config)
    state = restarted.models[KIMI]
    assert state["desired"] is True
    assert state["phase"] == "ready"
    assert all(
        state["nodes"][node.id]["phase"] == "ready"
        for node in config.nodes
    )


def test_repeated_enable_is_idempotent(tmp_path, monkeypatch) -> None:
    config = make_config(tmp_path)
    runtime = FakeRuntime(config)
    install_router(monkeypatch)
    manager = LifecycleManager(config, runtime=runtime)
    manager.start()
    try:
        manager.set_desired(KIMI, True)
        wait_until(lambda: manager.snapshot()["models"][0]["phase"] == "ready")
        starts = runtime.chrome_starts
        validations = dict(runtime.validation_calls)
        operation = manager.set_desired(KIMI, True)
        time.sleep(0.05)
        assert operation["message"] == "already enabled"
        assert manager.snapshot()["models"][0]["phase"] == "ready"
        assert runtime.chrome_starts == starts
        assert runtime.validation_calls == validations
    finally:
        manager.stop()


def test_retry_without_node_only_retries_blocked(tmp_path, monkeypatch) -> None:
    config = make_config(tmp_path)
    runtime = FakeRuntime(config)
    runtime.fail_validation.add("ph01")
    install_router(monkeypatch)
    manager = LifecycleManager(config, runtime=runtime)
    manager.start()
    try:
        manager.set_desired(KIMI, True)
        wait_until(
            lambda: manager.snapshot()["models"][0]["nodes"][0]["phase"]
            == "blocked",
            timeout=5,
        )
        healthy_calls = {
            node: runtime.validation_calls[f"kimi-k3.1-pro-{node}"]
            for node in NODE_IDS[1:]
        }
        runtime.fail_validation.clear()
        manager.retry(KIMI)
        wait_until(lambda: manager.snapshot()["models"][0]["phase"] == "ready")
        assert manager.snapshot()["models"][0]["nodes"][0]["phase"] == "ready"
        assert {
            node: runtime.validation_calls[f"kimi-k3.1-pro-{node}"]
            for node in NODE_IDS[1:]
        } == healthy_calls
    finally:
        manager.stop()


def test_disable_stop_failure_stays_draining_and_reports_error(
    tmp_path, monkeypatch,
) -> None:
    config = make_config(tmp_path)
    runtime = FakeRuntime(config)
    install_router(monkeypatch)
    manager = LifecycleManager(config, runtime=runtime)
    manager.start()
    try:
        manager.set_desired(KIMI, True)
        wait_until(lambda: manager.snapshot()["models"][0]["phase"] == "ready")
        runtime.fail_stop.add("kimi-k3.1-pro-ph01")
        manager.set_desired(KIMI, False)
        wait_until(
            lambda: manager.snapshot()["models"][0]["nodes"][0]["phase"]
            == "retry_wait"
        )
        model = manager.snapshot()["models"][0]
        assert model["phase"] == "draining"
        assert "stop wrapper failed" in model["nodes"][0]["error"]
        assert "stop wrapper failed" in (model["operation"] or {})["message"]
        runtime.fail_stop.clear()
        wait_until(lambda: manager.snapshot()["models"][0]["phase"] == "disabled")
    finally:
        manager.stop()


def test_corrupt_desired_state_is_not_overwritten(tmp_path) -> None:
    config = make_config(tmp_path)
    config.state_dir.mkdir(parents=True)
    path = config.state_dir / "desired.json"
    path.write_text("{not json", encoding="utf-8")
    with pytest.raises(RuntimeError, match="refusing to overwrite"):
        LifecycleStore(config)
    assert path.read_text(encoding="utf-8") == "{not json"


def test_missing_tab_is_a_repairable_tab_failure() -> None:
    failure = classify_failure(
        None,
        "RuntimeError: wrapper did not become healthy: No Chrome tab matches "
        "'build.nvidia.com/stepfun-ai/step-5-preview'.",
        stage="runtime",
    )
    assert failure.category == "tab"
    assert failure.signature == "tab"


def test_disable_waits_for_active_requests_before_stopping_wrapper(
    tmp_path, monkeypatch,
) -> None:
    config = make_config(tmp_path)
    runtime = FakeRuntime(config)
    install_router(monkeypatch)
    manager = LifecycleManager(config, runtime=runtime)
    manager.start()
    try:
        manager.set_desired(KIMI, True)
        wait_until(lambda: manager.snapshot()["models"][0]["phase"] == "ready")
        key = "kimi-k3.1-pro-ph01"
        runtime.active[key] = 1
        manager.set_desired(KIMI, False)
        time.sleep(0.2)
        assert manager.snapshot()["models"][0]["nodes"][0]["phase"] == "ready"
        assert key in runtime.wrappers
        runtime.active[key] = 0
        wait_until(lambda: manager.snapshot()["models"][0]["phase"] == "disabled")
        assert not runtime.wrappers
    finally:
        manager.stop()


def test_disable_preserves_busy_wrapper_after_drain_deadline(
    tmp_path, monkeypatch,
) -> None:
    config = make_config(tmp_path)
    runtime = FakeRuntime(config)
    install_router(monkeypatch)
    manager = LifecycleManager(config, runtime=runtime)
    manager.set_desired(KIMI, True)
    manager._reconcile_enabled(KIMI)
    key = "kimi-k3.1-pro-ph01"
    runtime.active[key] = 1
    calls_before_disable = len(runtime.calls)

    manager.set_desired(KIMI, False)
    manager._reconcile_disabled(KIMI)

    node = manager.snapshot()["models"][0]["nodes"][0]
    assert key in runtime.wrappers
    assert node["phase"] == "waiting"
    assert node["error"] == "disable drain timeout with 1 active requests"
    assert manager.snapshot()["models"][0]["phase"] == "draining"
    assert "ph01" in runtime.chrome_ready
    assert ("chrome-stop", "ph01", "") not in runtime.calls[calls_before_disable:]

    runtime.active[key] = 0
    manager._reconcile_disabled(KIMI)
    assert key not in runtime.wrappers
    assert manager.snapshot()["models"][0]["phase"] == "disabled"


def test_disable_finishes_after_owned_wrapper_stops_and_chrome_exits(
    tmp_path, monkeypatch,
) -> None:
    config = make_config(tmp_path)
    runtime = FakeRuntime(config)
    install_router(monkeypatch)
    manager = LifecycleManager(config, runtime=runtime)
    manager.set_desired(KIMI, True)
    manager._reconcile_enabled(KIMI)
    node = manager.nodes["ph01"]
    original_stop = runtime.stop_wrapper
    original_close = runtime.close_model_tabs

    def stop_and_exit_chrome(spec, candidate):
        original_stop(spec, candidate)
        if candidate == node:
            runtime.chrome_ready.discard(candidate.id)

    def already_disconnected(spec, candidate):
        if candidate == node:
            raise ConnectionRefusedError("CDP already closed")
        return original_close(spec, candidate)

    monkeypatch.setattr(runtime, "stop_wrapper", stop_and_exit_chrome)
    monkeypatch.setattr(runtime, "close_model_tabs", already_disconnected)
    manager.set_desired(KIMI, False)
    manager._reconcile_disabled(KIMI)
    manager._reconcile_disabled(KIMI)

    state = manager.snapshot()["models"][0]
    assert state["phase"] == "disabled"
    assert state["nodes"][0]["phase"] == "disabled"
    assert runtime.key(manager.models[KIMI], node) not in runtime.wrappers


def test_disable_retries_cdp_failure_while_browser_is_still_ready(
    tmp_path, monkeypatch,
) -> None:
    config = make_config(tmp_path)
    runtime = FakeRuntime(config)
    install_router(monkeypatch)
    manager = LifecycleManager(config, runtime=runtime)
    manager.set_desired(KIMI, True)
    manager._reconcile_enabled(KIMI)
    node = manager.nodes["ph01"]
    original_close = runtime.close_model_tabs
    disconnected = True

    def refused_until_browser_absent(spec, candidate):
        if candidate == node and disconnected:
            raise ConnectionRefusedError("browser alive but CDP unavailable")
        return original_close(spec, candidate)

    monkeypatch.setattr(runtime, "close_model_tabs", refused_until_browser_absent)
    manager.set_desired(KIMI, False)
    manager._reconcile_disabled(KIMI)

    state = manager.snapshot()["models"][0]
    assert state["phase"] == "draining"
    assert state["nodes"][0]["phase"] == "closing_tabs"
    assert state["nodes"][0]["wrapper_stopped"] is True
    assert runtime.key(manager.models[KIMI], node) not in runtime.wrappers
    assert "ph01" in runtime.chrome_ready
    disconnected = False
    manager._reconcile_disabled(KIMI)
    assert manager.snapshot()["models"][0]["phase"] == "disabled"


def test_disable_does_not_treat_missing_activity_as_idle(
    tmp_path, monkeypatch,
) -> None:
    config = make_config(tmp_path)
    runtime = FakeRuntime(config)
    install_router(monkeypatch)
    manager = LifecycleManager(config, runtime=runtime)
    manager.set_desired(KIMI, True)
    manager._reconcile_enabled(KIMI)
    key = "kimi-k3.1-pro-ph01"
    monkeypatch.setattr(runtime, "active_requests", lambda spec, node: None)
    calls_before_disable = len(runtime.calls)

    manager.set_desired(KIMI, False)
    manager._reconcile_disabled(KIMI)

    node = manager.snapshot()["models"][0]["nodes"][0]
    assert key in runtime.wrappers
    assert node["phase"] == "waiting"
    assert node["error"] == "disable activity metrics unavailable; wrapper retained"
    assert "ph01" in runtime.chrome_ready
    assert ("chrome-stop", "ph01", "") not in runtime.calls[calls_before_disable:]


@pytest.mark.parametrize("final_activity", [1, None])
def test_disable_final_activity_check_preserves_wrapper_and_chrome(
    tmp_path, monkeypatch, final_activity,
) -> None:
    config = make_config(tmp_path)
    runtime = FakeRuntime(config)
    install_router(monkeypatch)
    manager = LifecycleManager(config, runtime=runtime)
    manager.set_desired(KIMI, True)
    manager._reconcile_enabled(KIMI)
    node = manager.nodes["ph01"]
    key = runtime.key(manager.models[KIMI], node)
    original = runtime.active_requests
    reads = 0

    def arrive_after_unlocked_drain(spec, candidate):
        nonlocal reads
        result = original(spec, candidate)
        if candidate == node:
            reads += 1
            if reads >= 2:
                return final_activity
        return result

    monkeypatch.setattr(runtime, "active_requests", arrive_after_unlocked_drain)
    calls_before_disable = len(runtime.calls)
    manager.set_desired(KIMI, False)
    manager._reconcile_disabled(KIMI)

    state = manager.snapshot()["models"][0]
    assert key in runtime.wrappers
    assert state["nodes"][0]["phase"] == "waiting"
    assert state["nodes"][0]["error"] == (
        "disable request arrived or activity metrics unavailable; wrapper retained"
    )
    assert state["phase"] == "draining"
    assert "ph01" in runtime.chrome_ready
    assert ("wrapper-stop", KIMI, "ph01") not in runtime.calls
    assert ("chrome-stop", "ph01", "") not in runtime.calls[calls_before_disable:]


def test_router_payload_is_versioned_and_authoritative(tmp_path) -> None:
    config = make_config(tmp_path)
    manager = LifecycleManager(config, runtime=FakeRuntime(config))
    payload = manager._router_payload()
    assert payload["version"] == 1
    assert set(payload["models"]) == {KIMI, STEP}


def install_router_failures(monkeypatch, failures):
    payloads: list[dict[str, Any]] = []

    def fake_http_json(url, *, method="GET", payload=None, timeout=5.0):
        if url.endswith("/control/lifecycle"):
            payloads.append(payload)
            return {"ok": True}
        if url.endswith("/metrics"):
            return {"routing": {"instance_failures": failures}}
        return {}

    monkeypatch.setattr(lifecycle, "http_json", fake_http_json)
    return payloads


def test_three_request_failures_trigger_node_recovery(tmp_path, monkeypatch) -> None:
    config = make_config(tmp_path)
    runtime = FakeRuntime(config)
    install_router(monkeypatch)
    manager = LifecycleManager(config, runtime=runtime)
    manager.start()
    try:
        manager.set_desired(KIMI, True)
        wait_until(lambda: manager.snapshot()["models"][0]["phase"] == "ready")
        runtime.fail_validation.add("ph01")
        now = time.time()
        payloads = install_router_failures(monkeypatch, {
            "kimi-k3.1-pro-ph01": {
                "signature": "captcha",
                "category": "captcha",
                "detail": "mint stuck",
                "consecutive": 3,
                "last_failure_age_s": 1,
                "failure_age_s": 5,
                "last_failure_ts": now,
            }
        })
        wait_until(
            lambda: any(
                payload["models"][KIMI]["state"] == "degraded"
                for payload in payloads
            )
        )
        wait_until(
            lambda: manager.snapshot()["models"][0]["nodes"][0]["phase"]
            in {"retry_wait", "blocked"}
        )
    finally:
        manager.stop()


def test_single_auth_failure_blocks_immediately(tmp_path, monkeypatch) -> None:
    config = make_config(tmp_path)
    runtime = FakeRuntime(config)
    install_router(monkeypatch)
    manager = LifecycleManager(config, runtime=runtime)
    manager.start()
    try:
        manager.set_desired(KIMI, True)
        wait_until(lambda: manager.snapshot()["models"][0]["phase"] == "ready")
        now = time.time()
        install_router_failures(monkeypatch, {
            "kimi-k3.1-pro-ph01": {
                "signature": "auth",
                "category": "auth",
                "detail": "login expired",
                "consecutive": 1,
                "last_failure_age_s": 1,
                "failure_age_s": 1,
                "last_failure_ts": now,
            }
        })
        wait_until(
            lambda: manager.snapshot()["models"][0]["nodes"][0]["phase"]
            == "blocked"
        )
        node = manager.snapshot()["models"][0]["nodes"][0]
        assert node["attempts"] == 3
    finally:
        manager.stop()


def test_restart_recycles_model_and_finishes(tmp_path, monkeypatch) -> None:
    config = make_config(tmp_path)
    runtime = FakeRuntime(config)
    install_router(monkeypatch)
    manager = LifecycleManager(config, runtime=runtime)
    manager.start()
    try:
        manager.set_desired(KIMI, True)
        wait_until(lambda: manager.snapshot()["models"][0]["phase"] == "ready")
        starts = runtime.chrome_starts
        stops = runtime.chrome_stops
        operation = manager.restart(KIMI)
        assert operation["action"] == "restart"
        wait_until(lambda: manager.snapshot()["models"][0]["phase"] == "ready")
        assert runtime.chrome_starts == starts + 4
        assert runtime.chrome_stops >= stops + 4
        model = manager.snapshot()["models"][0]
        assert model["operation"] is None
        assert (model.get("last_operation") or {}).get("action") == "restart"
        with pytest.raises(ValueError, match="cooldown"):
            manager.restart(KIMI)
    finally:
        manager.stop()


def test_restart_requires_ready_model(tmp_path) -> None:
    config = make_config(tmp_path)
    manager = LifecycleManager(config, runtime=FakeRuntime(config))
    with pytest.raises(ValueError, match="enable"):
        manager.restart(KIMI)


def test_managed_env_has_signed_probe_key_and_unverified_opt_in(tmp_path) -> None:
    config = make_config(tmp_path)
    runtime = LocalRuntime(config)
    node = config.nodes[0]
    path = runtime.write_env(config.models[1], node)
    values = dict(
        line.split("=", 1)
        for line in path.read_text(encoding="utf-8").splitlines()
        if "=" in line
    )
    assert values["NIM_ALLOW_UNVERIFIED_MODEL"] == "1"
    assert values["NIM_LIFECYCLE_MANAGED"] == "1"
    key = values["NIM_MONITOR_PROBE_KEY"]
    assert len(key) == 64
    assert path.stat().st_mode & 0o777 == 0o600
    assert runtime.probe_key(config.models[1], node) == key


def test_pool_health_defaults_to_router_network_path(tmp_path) -> None:
    config = make_pool_config(tmp_path)
    env = config.env_for(config.models[0], config.nodes[0])
    assert "NIM_PH_PROXY" not in env
    assert env["HTTP_PROXY"] == env["HTTPS_PROXY"] == env["ALL_PROXY"] == ""
    assert config.nodes[0].resolved_proxy() is None


def test_load_config_accepts_twenty_proxy_less_nodes(tmp_path) -> None:
    config = make_pool_config(tmp_path, 20)
    raw = {
        "runtime": "local",
        "data_root": str(tmp_path / "data"),
        "runtime_root": str(tmp_path / "runtime"),
        "min_nodes": 4,
        "max_nodes": 20,
        "scale_step": 2,
        "scale_up_threshold": 0.8,
        "scale_down_threshold": 0.8,
        "scale_down_window_s": 900,
        "nodes": [
            {
                "id": node.id,
                "label": node.label,
                "chrome_instance": node.chrome_instance,
                "cdp_port": node.cdp_port,
            }
            for node in config.nodes
        ],
        "models": [
            {
                "public_id": model.public_id,
                "instance_slug": model.instance_slug,
                "page_url": model.page_url,
                "page_url_substr": model.page_url_substr,
                "ports": model.ports,
            }
            for model in config.models
        ],
    }
    path = tmp_path / "pool.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    loaded = load_config(path)
    assert len(loaded.nodes) == 20
    assert loaded.min_nodes == 4
    assert loaded.max_nodes == 20
    raw["settle_s"] = 0
    raw["drain_timeout_s"] = 0
    path.write_text(json.dumps(raw), encoding="utf-8")
    loaded = load_config(path)
    assert loaded.settle_s == loaded.drain_timeout_s == 0
    assert all(node.resolved_proxy() is None for node in loaded.nodes)


def test_scale_up_does_not_trigger_below_eighty_percent(tmp_path, monkeypatch) -> None:
    manager, runtime = ready_pool_manager(tmp_path, monkeypatch)
    try:
        model = manager.models[KIMI]
        runtime.active[runtime.key(model, manager.nodes["node-01"])] = 2
        runtime.active[runtime.key(model, manager.nodes["node-02"])] = 2
        runtime.active[runtime.key(model, manager.nodes["node-03"])] = 1
        manager._reconcile_scaling(KIMI)
        assert manager.snapshot()["models"][0]["capacity"]["utilization"] == 0.625
        assert manager.store.models[KIMI]["target_nodes"] == 4
    finally:
        manager.stop()


def test_scale_up_immediately_at_eighty_percent(tmp_path, monkeypatch) -> None:
    manager, runtime = ready_pool_manager(tmp_path, monkeypatch)
    try:
        model = manager.models[KIMI]
        for node in manager._active_nodes(KIMI)[:3]:
            runtime.active[runtime.key(model, node)] = 2
        runtime.active[runtime.key(model, manager.nodes["node-04"])] = 1
        wait_until(lambda: manager.snapshot()["models"][0]["target_nodes"] == 6)
        assert manager.snapshot()["models"][0]["capacity"]["utilization"] >= 0.8
    finally:
        manager.stop()


def test_scale_up_ignores_monitor_free_idle_and_honors_queue(tmp_path, monkeypatch) -> None:
    manager, runtime = ready_pool_manager(tmp_path, monkeypatch)
    try:
        runtime.queued["kimi-k3.1-pro-node-01"] = 1
        wait_until(lambda: manager.snapshot()["models"][0]["target_nodes"] == 6)
    finally:
        manager.stop()


def test_ready_nodes_are_published_before_the_next_scaling_decision(
    tmp_path, monkeypatch,
) -> None:
    manager, runtime = ready_pool_manager(tmp_path, monkeypatch)
    try:
        runtime.queued["kimi-k3.1-pro-node-01"] = 1
        wait_until(lambda: manager.snapshot()["models"][0]["target_nodes"] == 6)
        observed = []
        original_sync = manager._sync_router

        def capture_router_sync():
            result = original_sync()
            active = [node.id for node in manager._active_nodes(KIMI)]
            ready = [
                node.id for node in manager._active_nodes(KIMI)
                if manager._node_state(KIMI, node.id)["phase"] == "ready"
            ]
            observed.append((list(active), ready, manager._pool_generation(KIMI)))
            return result

        monkeypatch.setattr(manager, "_sync_router", capture_router_sync)
        wait_until(lambda: manager.snapshot()["models"][0]["ready_nodes"] == 6)
        assert (
            ["node-01", "node-02", "node-03", "node-04", "node-05", "node-06"],
            ["node-01", "node-02", "node-03", "node-04", "node-05", "node-06"],
            2,
        ) in observed, observed
    finally:
        manager.stop()


def test_scale_up_caps_at_twenty_nodes(tmp_path, monkeypatch) -> None:
    manager, runtime = ready_pool_manager(tmp_path, monkeypatch, count=20)
    try:
        model = manager.models[KIMI]
        for node in manager.config.nodes:
            runtime.active[runtime.key(model, node)] = 2
        wait_until(lambda: manager.snapshot()["models"][0]["target_nodes"] == 20, timeout=8)
        assert len(manager._active_nodes(KIMI)) == 20
        assert all(node.resolved_proxy() is None for node in manager._active_nodes(KIMI))
    finally:
        manager.stop()


def test_scale_up_guard_applies_after_pending_nodes_become_ready(
    tmp_path, monkeypatch,
) -> None:
    config = replace(make_pool_config(tmp_path), scale_up_cooldown_s=30)
    runtime = FakeRuntime(config)
    install_router(monkeypatch)
    manager = LifecycleManager(config, runtime=runtime)
    manager.set_desired(KIMI, True)
    for node in manager._active_nodes(KIMI):
        manager._repair_node(KIMI, manager.models[KIMI], node)
    model = manager.models[KIMI]
    for node in manager._active_nodes(KIMI):
        runtime.active[runtime.key(model, node)] = 2
    manager._reconcile_scaling(KIMI)
    assert manager.store.models[KIMI]["target_nodes"] == 6
    for node in manager._active_nodes(KIMI):
        manager._repair_node(KIMI, model, node)
        runtime.active[runtime.key(model, node)] = 2
    manager._reconcile_scaling(KIMI)
    assert manager.store.models[KIMI]["target_nodes"] == 6
    with manager.store.lock:
        manager.store.models[KIMI]["last_scale_up_ts"] = lifecycle.scaling_time() - 30
    manager._reconcile_scaling(KIMI)
    assert manager.store.models[KIMI]["target_nodes"] == 8


def test_scale_up_waits_for_pending_pair_after_cooldown(tmp_path, monkeypatch) -> None:
    config = replace(make_pool_config(tmp_path), scale_up_cooldown_s=30)
    runtime = FakeRuntime(config)
    install_router(monkeypatch)
    manager = LifecycleManager(config, runtime=runtime)
    manager.set_desired(KIMI, True)
    model = manager.models[KIMI]
    for node in manager._active_nodes(KIMI):
        manager._repair_node(KIMI, model, node)
        runtime.active[runtime.key(model, node)] = 2
    manager._reconcile_scaling(KIMI)
    assert manager.store.models[KIMI]["target_nodes"] == 6

    # Reproduce the real anonymous-upstream sequence: old ready nodes remain
    # 7/8 busy, cooldown expires, but the newly selected pair is still waiting.
    with manager.store.lock:
        manager.store.models[KIMI]["last_scale_up_ts"] = lifecycle.scaling_time() - 31
    manager._reconcile_scaling(KIMI)
    assert manager.store.models[KIMI]["target_nodes"] == 6
    assert manager.snapshot()["models"][0]["ready_nodes"] == 4

    # Once both additions are genuinely ready, the next real busy sample may
    # select exactly the next pair; it must not skip a readiness generation.
    for node in manager._active_nodes(KIMI):
        manager._repair_node(KIMI, model, node)
        runtime.active[runtime.key(model, node)] = 2
    manager._reconcile_scaling(KIMI)
    assert manager.store.models[KIMI]["target_nodes"] == 8


def test_scale_down_requires_continuous_low_load(tmp_path, monkeypatch) -> None:
    manager, runtime = ready_pool_manager(tmp_path, monkeypatch)
    try:
        model = manager.models[KIMI]
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 2
        wait_until(lambda: manager.snapshot()["models"][0]["target_nodes"] == 6)
        wait_until(lambda: manager.snapshot()["models"][0]["ready_nodes"] == 6)
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 0
        manager._reconcile_scaling(KIMI)
        assert manager.snapshot()["models"][0]["target_nodes"] == 6
        with manager.store.lock:
            manager.store.models[KIMI]["low_load_since"] = time.time() - 899
        manager._reconcile_scaling(KIMI)
        assert manager.snapshot()["models"][0]["target_nodes"] == 6
        with manager.store.lock:
            manager.store.models[KIMI]["low_load_since"] = time.time() - 900
        manager._reconcile_scaling(KIMI)
        assert manager.snapshot()["models"][0]["target_nodes"] == 4
        assert all(
            manager._node_state(KIMI, node_id)["phase"] == "standby"
            for node_id in ("node-05", "node-06")
        )
    finally:
        manager.stop()


def test_load_spike_resets_scale_down_timer(tmp_path, monkeypatch) -> None:
    manager, runtime = ready_pool_manager(tmp_path, monkeypatch)
    try:
        model = manager.models[KIMI]
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 2
        wait_until(lambda: manager.snapshot()["models"][0]["target_nodes"] == 6)
        wait_until(lambda: manager.snapshot()["models"][0]["ready_nodes"] == 6)
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 0
        manager._reconcile_scaling(KIMI)
        with manager.store.lock:
            manager.store.models[KIMI]["low_load_since"] = time.time() - 899
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 2
        manager._reconcile_scaling(KIMI)
        wait_until(lambda: manager.snapshot()["models"][0]["ready_nodes"] == 8)
        reset_since = manager.store.models[KIMI]["low_load_since"]
        assert reset_since is not None
        assert manager.store.models[KIMI]["target_nodes"] == 8
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 0
        manager._reconcile_scaling(KIMI)
        assert manager.store.models[KIMI]["low_load_since"] == reset_since
    finally:
        manager.stop()


def test_missing_capacity_metrics_never_scales_down(tmp_path, monkeypatch) -> None:
    manager, runtime = ready_pool_manager(tmp_path, monkeypatch)
    try:
        model = manager.models[KIMI]
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 2
        wait_until(lambda: manager.snapshot()["models"][0]["target_nodes"] == 6)
        wait_until(lambda: manager.snapshot()["models"][0]["ready_nodes"] == 6)
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 0
        manager._reconcile_scaling(KIMI)
        with manager.store.lock:
            manager.store.models[KIMI]["low_load_since"] = time.time() - 1000
        runtime.missing_queue.add("kimi-k3.1-pro-node-01")
        manager._reconcile_scaling(KIMI)
        assert manager.store.models[KIMI]["low_load_since"] is None
        assert manager.store.models[KIMI]["target_nodes"] == 6
    finally:
        manager.stop()


def test_one_unhealthy_ready_node_blocks_aggregate_scaling(
    tmp_path, monkeypatch,
) -> None:
    manager, runtime = ready_pool_manager(tmp_path, monkeypatch)
    try:
        model = manager.models[KIMI]
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 2
        wait_until(lambda: manager.snapshot()["models"][0]["ready_nodes"] == 6)
        manager.stop()
        runtime.wrappers.discard("kimi-k3.1-pro-node-01")
        assert manager._sample_capacity(KIMI) is None
        manager._reconcile_scaling(KIMI)
        assert manager.store.models[KIMI]["target_nodes"] == 6
        assert manager.store.models[KIMI]["low_load_since"] is None
    finally:
        manager.stop()


def test_failed_resident_uses_spare_without_waiting_for_load(tmp_path, monkeypatch) -> None:
    manager, runtime = ready_pool_manager(tmp_path, monkeypatch)
    try:
        runtime.wrappers.discard("kimi-k3.1-pro-node-01")
        wait_until(lambda: any(
            node["id"] == "node-05" and node["phase"] == "ready"
            for node in manager.snapshot()["models"][0]["nodes"]
        ))
        model = manager.snapshot()["models"][0]
        assert model["ready_nodes"] == 4
        assert model["target_nodes"] == 4
        assert any(
            node["id"] == "node-05" and node["phase"] == "ready"
            for node in model["nodes"]
        )
        assert "kimi-k3.1-pro-node-01" not in manager._router_payload()["models"][KIMI]["nodes"]
        runtime.wrappers.add("kimi-k3.1-pro-node-01")
        manager._repair_node(KIMI, manager.models[KIMI], manager.nodes["node-01"])
        wait_until(lambda: manager._node_state(KIMI, "node-01")["phase"] == "ready")
        assert manager.store.models[KIMI]["target_nodes"] == 4
        assert "node-01" not in {node.id for node in manager._active_nodes(KIMI)}
    finally:
        manager.stop()


def test_shared_chrome_survives_one_model_scale_down(tmp_path, monkeypatch) -> None:
    manager, runtime = ready_pool_manager(tmp_path, monkeypatch)
    try:
        manager.set_desired(STEP, True)
        wait_until(lambda: manager.snapshot()["models"][1]["phase"] == "ready")
        model = manager.models[KIMI]
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 2
        wait_until(lambda: manager.snapshot()["models"][0]["target_nodes"] == 6)
        wait_until(lambda: manager.snapshot()["models"][0]["ready_nodes"] == 6)
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 0
        manager._reconcile_scaling(KIMI)
        with manager.store.lock:
            manager.store.models[KIMI]["low_load_since"] = time.time() - 900
        manager._reconcile_scaling(KIMI)
        assert manager.store.models[KIMI]["target_nodes"] == 4
        assert manager.store.models[STEP]["target_nodes"] == 4
        assert "node-05" not in runtime.chrome_ready
        assert "node-06" not in runtime.chrome_ready
    finally:
        manager.stop()


def test_scaling_state_survives_controller_reload(tmp_path, monkeypatch) -> None:
    config = replace(make_pool_config(tmp_path), scale_up_cooldown_s=0)
    manager = LifecycleManager(config, runtime=FakeRuntime(config))
    install_router(monkeypatch)
    with manager.store.lock:
        state = manager.store.models[KIMI]
        state["desired"] = True
        state["target_nodes"] = 6
        state["low_load_since"] = time.time() - 300
        manager.store.save_desired()
        manager.store.save_status()
    reloaded = LifecycleStore(config)
    assert reloaded.models[KIMI]["target_nodes"] == 6
    assert reloaded.models[KIMI]["low_load_since"] is not None


def test_example_pool_config_loads_without_control_port_conflicts() -> None:
    config = load_config(Path(__file__).parents[1] / "config/lifecycle.example.json")
    assert len(config.nodes) == 20
    assert config.min_nodes == 4 and config.max_nodes == 20
    assert config.scale_step == 2
    assert all(node.resolved_proxy() is None for node in config.nodes)
    assert len({node.cdp_port for node in config.nodes}) == 20


def test_replacement_order_survives_controller_reload(tmp_path, monkeypatch) -> None:
    manager, _ = ready_pool_manager(tmp_path, monkeypatch)
    try:
        step_before = [node.id for node in manager._active_nodes(STEP)]
        manager._activate_spare(KIMI, manager.config.nodes[0], manager.config.nodes[4])
        expected = [node.id for node in manager._active_nodes(KIMI)]
        assert [node.id for node in manager._active_nodes(STEP)] == step_before
        restarted = LifecycleManager(manager.config, runtime=FakeRuntime(manager.config))
        assert [node.id for node in restarted._active_nodes(KIMI)] == expected
        assert "node-05" in expected
    finally:
        manager.stop()


def test_second_model_keeps_shared_chrome_during_scale_down(tmp_path, monkeypatch) -> None:
    manager, runtime = ready_pool_manager(tmp_path, monkeypatch)
    try:
        model = manager.models[KIMI]
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 2
        wait_until(lambda: manager.store.models[KIMI]["target_nodes"] == 6)
        manager.set_desired(STEP, True)
        wait_until(lambda: manager.store.models[STEP]["target_nodes"] == 4)
        manager._scale(STEP, 6, "test_shared_elastic_nodes", ["node-05", "node-06"])
        manager._reconcile_enabled(STEP)
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 0
        manager._reconcile_scaling(KIMI)
        with manager.store.lock:
            manager.store.models[KIMI]["low_load_since"] = time.time() - 900
        manager._reconcile_scaling(KIMI)
        assert "node-05" in runtime.chrome_ready
        assert "node-06" in runtime.chrome_ready
    finally:
        manager.stop()


def test_load_spike_during_drain_cancels_wrapper_stop(tmp_path, monkeypatch) -> None:
    manager, runtime = ready_pool_manager(tmp_path, monkeypatch)
    try:
        model = manager.models[KIMI]
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 2
        wait_until(lambda: manager.store.models[KIMI]["target_nodes"] == 6)
        wait_until(lambda: manager.snapshot()["models"][0]["ready_nodes"] == 6)
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 0
        manager._scale(KIMI, 4, "scale_down", ["node-05", "node-06"])
        runtime.active["kimi-k3.1-pro-node-01"] = 2
        runtime.active["kimi-k3.1-pro-node-02"] = 2
        runtime.active["kimi-k3.1-pro-node-03"] = 2
        runtime.active["kimi-k3.1-pro-node-04"] = 1
        manager._stop_scaled_node(
            KIMI, manager.models[KIMI], manager.nodes["node-05"], manager._pool_generation(KIMI),
        )
        assert "kimi-k3.1-pro-node-05" in runtime.wrappers
        assert "node-05" in runtime.chrome_ready
    finally:
        manager.stop()


def test_load_spike_restores_withdrawn_pair_and_fresh_idle_window(
    tmp_path, monkeypatch,
) -> None:
    manager, runtime = ready_pool_manager(tmp_path, monkeypatch)
    try:
        model = manager.models[KIMI]
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 2
        wait_until(lambda: manager.snapshot()["models"][0]["ready_nodes"] == 6)
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 0
        manager.stop()
        manager._scale(KIMI, 4, "scale_down", ["node-05", "node-06"])
        generation = manager._pool_generation(KIMI)
        for retained in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, retained)] = 2
        manager._stop_scaled_node(
            KIMI, model, manager.nodes["node-05"], generation,
        )
        manager._settle_scaled_nodes(KIMI, generation)
        manager._stop_scaled_node(
            KIMI, model, manager.nodes["node-06"], generation,
        )
        manager._settle_scaled_nodes(KIMI, generation)
        state = manager.store.models[KIMI]
        assert state["target_nodes"] == 6
        assert state["low_load_since"] is None
        cancelled_ts = state["last_scaling"]["ts"]
        assert state["last_scaling"]["reason"] == "scale_down_cancelled"
        assert len(manager._router_payload()["models"][KIMI]["nodes"]) == 6
        assert not manager._draining_nodes
        assert state["target_nodes"] == 6
        assert state["low_load_since"] is None
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 0
        manager._reconcile_scaling(KIMI)
        assert state["low_load_since"] >= cancelled_ts
        assert state["last_scaling"]["reason"] == "scale_down_cancelled"
        assert state["target_nodes"] == 6
    finally:
        manager.stop()


def test_final_missing_activity_metric_cancels_wrapper_stop(
    tmp_path, monkeypatch,
) -> None:
    manager, runtime = ready_pool_manager(tmp_path, monkeypatch)
    try:
        model = manager.models[KIMI]
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 2
        wait_until(lambda: manager.snapshot()["models"][0]["ready_nodes"] == 6)
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 0
        manager.stop()
        node = manager.nodes["node-05"]
        manager._scale(KIMI, 4, "scale_down", ["node-05", "node-06"])
        original = runtime.active_requests
        reads = 0

        def missing_only_at_final_check(spec, candidate):
            nonlocal reads
            result = original(spec, candidate)
            if candidate == node:
                reads += 1
                if reads >= 3:
                    return None
            return result

        monkeypatch.setattr(runtime, "active_requests", missing_only_at_final_check)
        generation = manager._pool_generation(KIMI)
        manager._stop_scaled_node(
            KIMI, model, node, generation,
        )
        manager._settle_scaled_nodes(KIMI, generation)
        peer = manager.nodes["node-06"]
        manager._stop_scaled_node(KIMI, model, peer, generation)
        manager._settle_scaled_nodes(KIMI, generation)
        assert runtime.key(model, node) in runtime.wrappers
        assert manager.store.models[KIMI]["target_nodes"] == 6
        assert manager.store.models[KIMI]["last_scaling"]["reason"] == "scale_down_cancelled"
    finally:
        manager.stop()


def test_scale_down_accepts_browser_exit_after_safe_wrapper_stop(
    tmp_path, monkeypatch,
) -> None:
    manager, runtime = ready_pool_manager(tmp_path, monkeypatch)
    try:
        model = manager.models[KIMI]
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 2
        wait_until(lambda: manager.snapshot()["models"][0]["ready_nodes"] == 6)
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 0
        manager.stop()
        node = manager.nodes["node-05"]
        original_stop = runtime.stop_wrapper
        original_close = runtime.close_model_tabs

        def stop_and_exit_chrome(spec, candidate):
            original_stop(spec, candidate)
            if candidate == node and not disconnected:
                runtime.chrome_ready.discard(candidate.id)

        disconnected = True
        original_active = runtime.active_requests

        def stopped_wrapper_has_no_metrics(spec, candidate):
            if candidate == node and not disconnected:
                return None
            return original_active(spec, candidate)

        monkeypatch.setattr(runtime, "active_requests", stopped_wrapper_has_no_metrics)

        def already_disconnected(spec, candidate):
            if candidate == node and disconnected:
                raise ConnectionRefusedError("browser exited after wrapper stop")
            return original_close(spec, candidate)

        monkeypatch.setattr(runtime, "stop_wrapper", stop_and_exit_chrome)
        monkeypatch.setattr(runtime, "close_model_tabs", already_disconnected)
        manager._scale(KIMI, 4, "scale_down", ["node-05", "node-06"])
        generation = manager._pool_generation(KIMI)
        # A live browser plus refused CDP remains retryable, with the stop
        # proof intact; once the browser is absent the same path is idempotent.
        manager._stop_scaled_node(KIMI, model, node, generation)
        assert manager.store.models[KIMI]["nodes"][node.id]["wrapper_stopped"] is True
        assert manager.store.models[KIMI]["nodes"][node.id]["wrapper_stopped"] is True
        disconnected = False
        # Capacity can rebound after the wrapper is already stopped. That
        # cannot strand a node before its idempotent tab cleanup.
        monkeypatch.setattr(manager, "_sample_capacity", lambda public_id: None)
        manager._stop_scaled_node(KIMI, model, node, generation)
        manager._settle_scaled_nodes(KIMI, generation)
        manager._reconcile_enabled(KIMI)
        assert manager.store.models[KIMI]["nodes"][node.id]["phase"] == "standby"

        assert runtime.key(model, node) not in runtime.wrappers
        assert manager.store.models[KIMI]["target_nodes"] == 4
    finally:
        manager.stop()


def test_active_streams_cannot_substitute_for_activity_metrics(tmp_path) -> None:
    runtime = LocalRuntime(make_config(tmp_path))
    model = runtime.config.models[0]
    node = runtime.config.nodes[0]
    runtime.wrapper_metrics = lambda spec, candidate: {
        "ok": True, "active_streams": 0,
    }
    assert runtime.active_requests(model, node) is None
    for invalid in (None, "", False, float("nan"), -1, 0.5):
        runtime.wrapper_metrics = lambda spec, candidate, value=invalid: {
            "ok": True, "active_requests": value, "active_streams": 0,
        }
        assert runtime.active_requests(model, node) is None
    runtime.wrapper_metrics = lambda spec, candidate: {
        "ok": True, "active_requests": 0, "active_streams": 3,
    }
    assert runtime.active_requests(model, node) == 0


def test_parallel_successful_drains_commit_without_premature_restore(
    tmp_path, monkeypatch,
) -> None:
    manager, runtime = ready_pool_manager(tmp_path, monkeypatch)
    try:
        model = manager.models[KIMI]
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 2
        wait_until(lambda: manager.snapshot()["models"][0]["ready_nodes"] == 6)
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 0
        manager.stop()
        manager._scale(KIMI, 4, "scale_down", ["node-05", "node-06"])
        generation = manager._pool_generation(KIMI)
        original_stop = runtime.stop_wrapper
        both_stopping = threading.Barrier(2)

        def synchronized_stop(spec, node):
            if node.id in {"node-05", "node-06"}:
                both_stopping.wait(timeout=5)
            return original_stop(spec, node)

        monkeypatch.setattr(runtime, "stop_wrapper", synchronized_stop)
        threads = [
            threading.Thread(
                target=manager._stop_scaled_node,
                args=(KIMI, model, manager.nodes[node_id], generation),
            ) for node_id in ("node-05", "node-06")
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)
        assert all(not thread.is_alive() for thread in threads)
        manager._settle_scaled_nodes(KIMI, generation)
        assert manager.store.models[KIMI]["target_nodes"] == 4
        assert manager.store.models[KIMI]["last_scaling"]["reason"] == "scale_down"
        assert all(
            manager._node_state(KIMI, node_id)["phase"] == "standby"
            for node_id in ("node-05", "node-06")
        )
        assert not manager._draining_nodes
    finally:
        manager.stop()


def test_partial_pair_cancellation_restarts_stopped_sibling(
    tmp_path, monkeypatch,
) -> None:
    manager, runtime = ready_pool_manager(tmp_path, monkeypatch)
    try:
        model = manager.models[KIMI]
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 2
        wait_until(lambda: manager.snapshot()["models"][0]["ready_nodes"] == 6)
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 0
        manager.stop()
        manager._scale(KIMI, 4, "scale_down", ["node-05", "node-06"])
        generation = manager._pool_generation(KIMI)
        runtime.active["kimi-k3.1-pro-node-06"] = 1
        manager._stop_scaled_node(KIMI, model, manager.nodes["node-05"], generation)
        manager._settle_scaled_nodes(KIMI, generation)
        manager._stop_scaled_node(KIMI, model, manager.nodes["node-06"], generation)
        manager._settle_scaled_nodes(KIMI, generation)
        state = manager.store.models[KIMI]
        assert state["target_nodes"] == 6
        assert state["last_scaling"]["reason"] == "scale_down_cancelled"
        for node_id in ("node-05", "node-06"):
            assert manager._node_state(KIMI, node_id)["phase"] == "ready"
            assert f"kimi-k3.1-pro-{node_id}" in runtime.wrappers
        assert len(manager._router_payload()["models"][KIMI]["nodes"]) == 6
        assert runtime.validation_calls["kimi-k3.1-pro-node-05"] >= 2
    finally:
        manager.stop()


def test_disable_invalidates_pending_drain_cancellation(tmp_path, monkeypatch) -> None:
    manager, runtime = ready_pool_manager(tmp_path, monkeypatch)
    try:
        model = manager.models[KIMI]
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 2
        wait_until(lambda: manager.snapshot()["models"][0]["ready_nodes"] == 6)
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 0
        manager.stop()
        manager._scale(KIMI, 4, "scale_down", ["node-05", "node-06"])
        generation = manager._pool_generation(KIMI)
        manager.set_desired(KIMI, False)
        manager._settle_scaled_nodes(KIMI, generation)
        assert manager.store.models[KIMI]["target_nodes"] == 0
        assert not manager._router_payload()["models"][KIMI]["nodes"]
    finally:
        manager.stop()


def test_request_after_idle_sample_cancels_scale_down_pair(
    tmp_path, monkeypatch,
) -> None:
    manager, runtime = ready_pool_manager(tmp_path, monkeypatch)
    try:
        model = manager.models[KIMI]
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 2
        wait_until(lambda: manager.snapshot()["models"][0]["ready_nodes"] == 6)
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 0
        manager.stop()
        manager._reconcile_scaling(KIMI)
        with manager.store.lock:
            manager.store.models[KIMI]["low_load_since"] = time.time() - 900
        reads = {}
        original = runtime.active_requests

        def request_arrives_after_idle_sample(spec, node):
            result = original(spec, node)
            if node.id == "node-06" and node.id not in reads:
                runtime.active[runtime.key(spec, node)] = 1
            if node.id in {"node-05", "node-06"}:
                reads[node.id] = reads.get(node.id, 0) + 1
            return result

        monkeypatch.setattr(runtime, "active_requests", request_arrives_after_idle_sample)
        manager._reconcile_scaling(KIMI)
        assert reads == {"node-06": 2}
        assert manager.store.models[KIMI]["target_nodes"] == 6
        assert manager.store.models[KIMI]["low_load_since"] is None
        for node_id in ("node-05", "node-06"):
            assert manager._node_state(KIMI, node_id)["phase"] == "ready"
            assert f"kimi-k3.1-pro-{node_id}" in runtime.wrappers
    finally:
        manager.stop()


def test_inactive_ready_spare_failure_enters_recovery_without_replacing_itself(
    tmp_path, monkeypatch,
) -> None:
    manager, runtime = ready_pool_manager(tmp_path, monkeypatch)
    try:
        model = manager.models[KIMI]
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 2
        wait_until(lambda: manager.snapshot()["models"][0]["ready_nodes"] == 6)
        manager.stop()
        model_state = manager.store.models[KIMI]
        model_state["target_nodes"] = 4
        model_state["active_nodes"] = [f"node-{index:02d}" for index in range(1, 5)]
        failed = manager.nodes["node-05"]
        manager._node_state(KIMI, failed.id)["phase"] = "ready"
        runtime.wrappers.discard(runtime.key(model, failed))
        manager._check_ready_node(KIMI, model, failed)
        manager._check_ready_node(KIMI, model, failed)
        assert manager._node_state(KIMI, failed.id)["phase"] == "recovery_wait"
        assert manager.store.models[KIMI]["target_nodes"] == 4
        assert failed not in manager._active_nodes(KIMI)
        manager._node_state(KIMI, failed.id)["next_retry_ts"] = 0
        manager._reconcile_enabled(KIMI)
        assert manager._node_state(KIMI, failed.id)["phase"] == "ready"
    finally:
        manager.stop()


def test_ready_auth_failure_with_spare_remains_blocked(
    tmp_path, monkeypatch,
) -> None:
    manager, runtime = ready_pool_manager(tmp_path, monkeypatch)
    try:
        model = manager.models[KIMI]
        failed = manager.nodes["node-01"]
        monkeypatch.setattr(manager, "_read_router_failures", lambda: {
            runtime.key(model, failed): {
                "category": "auth", "signature": "expired",
                "detail": "login expired", "consecutive": 1,
                "last_failure_age_s": 1,
            },
        })
        manager._check_ready_node(KIMI, model, failed)
        state = manager._node_state(KIMI, failed.id)
        assert state["phase"] == "blocked"
        assert state["next_retry_ts"] is None
        assert failed not in manager._active_nodes(KIMI)
        assert manager.nodes["node-05"] in manager._active_nodes(KIMI)
        assert manager.store.models[KIMI]["target_nodes"] == 4
    finally:
        manager.stop()


def test_stale_router_acknowledgement_blocks_wrapper_stop(tmp_path, monkeypatch) -> None:
    config = replace(make_pool_config(tmp_path), settle_s=0)
    manager = LifecycleManager(config, runtime=FakeRuntime(config))
    payloads = install_router(monkeypatch)
    manager.set_desired(KIMI, True)
    manager._reconcile_enabled(KIMI)
    manager._scale(KIMI, 6, "scale_up", ["node-05", "node-06"])
    for candidate in manager._active_nodes(KIMI)[4:]:
        manager._repair_node(KIMI, manager.models[KIMI], candidate)
    node = manager.nodes["node-05"]
    previous = payloads[-1]["models"]
    stale = json.loads(json.dumps(previous))
    assert len(stale[KIMI]["nodes"]) == 6

    def stale_ack(url, *, method="GET", payload=None, timeout=5.0):
        if url.endswith("/control/lifecycle"):
            return {"ok": True, "lifecycle": stale}
        return {"routing": {"instance_failures": {}}}

    monkeypatch.setattr(lifecycle, "http_json", stale_ack)
    manager._scale(KIMI, 4, "scale_down", ["node-05", "node-06"])
    assert not manager._sync_router()
    manager._stop_scaled_node(
        KIMI, manager.models[KIMI], node, manager._pool_generation(KIMI),
    )
    assert "kimi-k3.1-pro-node-05" in manager.runtime.wrappers
    manager.stop()


def test_restart_with_stale_ready_ack_blocks_wrapper_stop(tmp_path, monkeypatch) -> None:
    config = replace(make_pool_config(tmp_path), settle_s=0)
    manager = LifecycleManager(config, runtime=FakeRuntime(config))
    install_router(monkeypatch)
    manager.set_desired(KIMI, True)
    manager._reconcile_enabled(KIMI)
    manager._scale(KIMI, 6, "scale_up", ["node-05", "node-06"])
    for candidate in manager._active_nodes(KIMI)[4:]:
        manager._repair_node(KIMI, manager.models[KIMI], candidate)
    stale = manager._router_payload()["models"]
    manager._scale(KIMI, 4, "scale_down", ["node-05", "node-06"])
    manager._last_router_payload = None

    def stale_ack(url, *, method="GET", payload=None, timeout=5.0):
        if url.endswith("/control/lifecycle"):
            return {"ok": True, "lifecycle": stale}
        return {"routing": {"instance_failures": {}}}

    monkeypatch.setattr(lifecycle, "http_json", stale_ack)
    manager._stop_scaled_node(
        KIMI, manager.models[KIMI], manager.nodes["node-05"],
        manager._pool_generation(KIMI),
    )
    assert "kimi-k3.1-pro-node-05" in manager.runtime.wrappers
    assert manager._last_router_payload is None
    manager.stop()


def test_drain_does_not_expand_beyond_selected_pair(tmp_path, monkeypatch) -> None:
    manager, runtime = ready_pool_manager(tmp_path, monkeypatch)
    try:
        model = manager.models[KIMI]
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 2
        wait_until(lambda: manager.snapshot()["models"][0]["ready_nodes"] == 6)
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 0
        manager.stop()
        manager._reconcile_scaling(KIMI)
        with manager.store.lock:
            manager.store.models[KIMI]["low_load_since"] = time.time() - 900
        sync = manager._sync_router
        arrivals = []

        def inject_after_first_withdrawal():
            result = sync()
            if manager.store.models[KIMI]["target_nodes"] == 4 and not arrivals:
                runtime.active["kimi-k3.1-pro-node-06"] = 1
                runtime.active["kimi-k3.1-pro-node-05"] = 1
                arrivals.append(True)
            return result

        monkeypatch.setattr(manager, "_sync_router", inject_after_first_withdrawal)
        manager._reconcile_scaling(KIMI)
        assert manager.store.models[KIMI]["last_scaling"]["nodes"] == [
            "node-05", "node-06",
        ]
        assert manager._node_state(KIMI, "node-04")["phase"] == "ready"
        assert "kimi-k3.1-pro-node-04" in runtime.wrappers
        assert manager.store.models[KIMI]["target_nodes"] == 6
        assert manager.store.models[KIMI]["last_scaling"]["reason"] == "scale_down_cancelled"
        for node_id in ("node-05", "node-06"):
            assert manager._node_state(KIMI, node_id)["phase"] == "ready"
            assert f"kimi-k3.1-pro-{node_id}" in runtime.wrappers
    finally:
        manager.stop()


def test_request_before_stop_after_drain_cancels_wrapper_stop(tmp_path, monkeypatch) -> None:
    manager, runtime = ready_pool_manager(tmp_path, monkeypatch)
    try:
        model = manager.models[KIMI]
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 2
        wait_until(lambda: manager.snapshot()["models"][0]["ready_nodes"] == 6)
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 0
        manager.stop()
        node = manager.nodes["node-05"]
        manager._scale(KIMI, 4, "scale_down", ["node-05", "node-06"])
        original = runtime.active_requests

        def request_arrives_before_stop(spec, candidate):
            result = original(spec, candidate)
            if candidate.id == "node-05":
                runtime.active[runtime.key(spec, candidate)] = 1
            return result

        monkeypatch.setattr(runtime, "active_requests", request_arrives_before_stop)
        generation = manager._pool_generation(KIMI)
        for candidate in (node, manager.nodes["node-06"]):
            manager._stop_scaled_node(KIMI, model, candidate, generation)
            manager._settle_scaled_nodes(KIMI, generation)
        assert runtime.key(model, node) in runtime.wrappers
        assert manager.store.models[KIMI]["target_nodes"] == 6
        assert manager.store.models[KIMI]["last_scaling"]["reason"] == "scale_down_cancelled"
        assert len(manager._router_payload()["models"][KIMI]["nodes"]) == 6
    finally:
        manager.stop()


def test_failed_router_withdrawal_never_drains_or_stops_wrapper(tmp_path, monkeypatch) -> None:
    manager, runtime = ready_pool_manager(tmp_path, monkeypatch)
    try:
        model = manager.models[KIMI]
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 2
        wait_until(lambda: manager.snapshot()["models"][0]["ready_nodes"] == 6)
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 0
        manager.stop()
        node = manager.nodes["node-05"]
        manager._scale(KIMI, 4, "scale_down", ["node-05", "node-06"])
        monkeypatch.setattr(manager, "_sync_router", lambda: False)
        manager._stop_scaled_node(
            KIMI, model, node, manager._pool_generation(KIMI),
        )
        assert runtime.key(model, node) in runtime.wrappers
        assert manager._node_state(KIMI, node.id)["phase"] == "ready"
    finally:
        manager.stop()


def test_missing_activity_metrics_never_stops_scaled_wrapper(tmp_path, monkeypatch) -> None:
    manager, runtime = ready_pool_manager(tmp_path, monkeypatch)
    try:
        model = manager.models[KIMI]
        for active in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, active)] = 2
        wait_until(lambda: manager.snapshot()["models"][0]["ready_nodes"] == 6)
        manager.stop()
        node = manager.nodes["node-05"]
        manager._scale(KIMI, 4, "scale_down", ["node-05", "node-06"])
        monkeypatch.setattr(runtime, "active_requests", lambda spec, candidate: None)
        generation = manager._pool_generation(KIMI)
        for candidate in (node, manager.nodes["node-06"]):
            manager._stop_scaled_node(KIMI, model, candidate, generation)
            manager._settle_scaled_nodes(KIMI, generation)
        assert runtime.key(model, node) in runtime.wrappers
        assert manager.store.models[KIMI]["target_nodes"] == 6
        assert manager.store.models[KIMI]["last_scaling"]["reason"] == "scale_down_cancelled"
    finally:
        manager.stop()


def test_scale_down_timeout_never_kills_active_request(tmp_path, monkeypatch) -> None:
    manager, runtime = ready_pool_manager(tmp_path, monkeypatch)
    try:
        model = manager.models[KIMI]
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 2
        wait_until(lambda: manager.store.models[KIMI]["target_nodes"] == 6)
        wait_until(lambda: manager.snapshot()["models"][0]["ready_nodes"] == 6)
        for node in manager._active_nodes(KIMI):
            runtime.active[runtime.key(model, node)] = 0
        node = manager.nodes["node-05"]
        runtime.active[runtime.key(model, node)] = 1
        manager._scale(KIMI, 4, "scale_down", ["node-05", "node-06"])
        manager.config = replace(manager.config, drain_timeout_s=0)
        generation = manager._pool_generation(KIMI)
        for candidate in (node, manager.nodes["node-06"]):
            manager._stop_scaled_node(KIMI, model, candidate, generation)
            manager._settle_scaled_nodes(KIMI, generation)
        assert runtime.key(model, node) in runtime.wrappers
        assert manager.store.models[KIMI]["target_nodes"] == 6
        assert manager.store.models[KIMI]["last_scaling"]["reason"] == "scale_down_cancelled"
    finally:
        manager.stop()


def test_auth_failure_with_spare_stays_blocked_until_manual_retry(
    tmp_path, monkeypatch,
) -> None:
    config = make_pool_config(tmp_path)
    runtime = FakeRuntime(config)
    install_router(monkeypatch)
    manager = LifecycleManager(config, runtime=runtime)
    node = manager.nodes["node-01"]
    spare = manager.nodes["node-05"]
    manager.set_desired(KIMI, True)
    manager.stop()
    with manager.store.lock:
        state = manager.store.models[KIMI]
        for active in manager._active_nodes(KIMI):
            state["nodes"][active.id]["phase"] = "ready"
            runtime.wrappers.add(runtime.key(manager.models[KIMI], active))
        state["nodes"][spare.id]["phase"] = "standby"
    manager._schedule_retry(
        KIMI,
        manager.models[KIMI],
        node,
        Failure(category="auth", signature="auth", detail="login expired"),
        preserve_tab=False,
    )
    assert node not in manager._active_nodes(KIMI)
    assert manager._node_state(KIMI, node.id)["phase"] == "blocked"
    assert manager._node_state(KIMI, node.id)["next_retry_ts"] is None
    for active_node in manager._active_nodes(KIMI):
        if active_node != node:
            manager._node_state(KIMI, active_node.id)["phase"] = "ready"
            runtime.wrappers.add(runtime.key(manager.models[KIMI], active_node))
    runtime.wrappers.discard(runtime.key(manager.models[KIMI], node))
    manager._reconcile_enabled(KIMI)
    assert manager._node_state(KIMI, node.id)["phase"] == "blocked"
    validations_before = runtime.validation_calls.get(
        runtime.key(manager.models[KIMI], node), 0,
    )
    manager._reconcile_enabled(KIMI)
    assert runtime.validation_calls.get(
        runtime.key(manager.models[KIMI], node), 0,
    ) == validations_before

    manager.retry(KIMI, node.id)
    assert manager._node_state(KIMI, node.id)["phase"] == "recovery_wait"
    order_before_retry = manager._pool_nodes(KIMI)
    target_before_retry = manager.store.models[KIMI]["target_nodes"]
    manager._reconcile_enabled(KIMI)
    assert manager._node_state(KIMI, node.id)["phase"] == "ready"
    assert node not in manager._active_nodes(KIMI)
    assert manager._pool_nodes(KIMI) == order_before_retry
    assert manager.store.models[KIMI]["target_nodes"] == target_before_retry
    assert runtime.validation_calls[runtime.key(manager.models[KIMI], node)] > 0
    stale_failure = {
        "category": "auth", "signature": "expired",
        "detail": "stale login failure", "consecutive": 1,
        "last_failure_age_s": 1,
    }
    manager._router_failures = {
        runtime.key(manager.models[KIMI], node): stale_failure,
    }
    manager._router_failures_at = time.monotonic()
    refreshed = []
    monkeypatch.setattr(manager, "_read_router_failures", lambda: (
        refreshed.append(True) or {}
    ))
    manager.retry(KIMI, node.id)
    assert refreshed == [True]
    assert manager._router_failures == {}
    manager._reconcile_enabled(KIMI)
    assert manager._node_state(KIMI, node.id)["phase"] == "ready"


def test_failed_chrome_start_releases_repair_for_next_reconcile(
    tmp_path, monkeypatch,
) -> None:
    config = replace(make_pool_config(tmp_path), retry_delays_s=(0, 0, 0))
    runtime = FakeRuntime(config)
    install_router(monkeypatch)
    manager = LifecycleManager(config, runtime=runtime)
    manager.store.models[KIMI]["desired"] = True
    spec = manager.models[KIMI]
    node = manager.nodes["node-01"]
    original_start = runtime.start_node_chrome

    def fail_first_start(candidate, models):
        if runtime.chrome_starts == 0:
            runtime.chrome_starts += 1
            raise RuntimeError("Chrome startup failed")
        original_start(candidate, models)

    monkeypatch.setattr(runtime, "start_node_chrome", fail_first_start)
    monkeypatch.setattr(
        lifecycle,
        "is_external_failure",
        lambda failure: failure.detail == "RuntimeError: Chrome startup failed",
    )
    manager._repair_node(KIMI, spec, node)
    assert manager._node_state(KIMI, node.id)["phase"] == "retry_wait"
    assert node.id not in manager._chrome_repairs

    # This is the next due reconcile, not a direct second repair bypass.
    starts_before_reconcile = runtime.chrome_starts
    manager._reconcile_enabled(KIMI)
    assert runtime.chrome_starts == starts_before_reconcile + 4
    assert manager._node_state(KIMI, node.id)["phase"] == "ready"
    assert node.id not in manager._chrome_repairs


def test_concurrent_model_repair_waits_for_shared_chrome_start(
    tmp_path, monkeypatch,
) -> None:
    config = make_pool_config(tmp_path)
    runtime = FakeRuntime(config)
    install_router(monkeypatch)
    manager = LifecycleManager(config, runtime=runtime)
    node = manager.nodes["node-01"]
    started = threading.Event()
    release = threading.Event()
    finished = threading.Event()
    second_waiting = threading.Event()
    original_start = runtime.start_node_chrome

    def blocked_start(candidate, models):
        started.set()
        if not release.wait(timeout=5):
            raise RuntimeError("test did not release Chrome startup")
        original_start(candidate, models)

    def first_model_repair():
        manager._repair_node(KIMI, manager.models[KIMI], node)
        finished.set()

    manager.store.models[KIMI]["desired"] = True
    manager.store.models[STEP]["desired"] = True
    monkeypatch.setattr(runtime, "start_node_chrome", blocked_start)
    worker = threading.Thread(target=first_model_repair)
    worker.start()
    assert started.wait(timeout=2)
    original_set_node = manager._set_node

    def record_second_wait(public_id, node_id, **values):
        original_set_node(public_id, node_id, **values)
        if public_id == STEP and values.get("phase") == "retry_wait":
            second_waiting.set()

    monkeypatch.setattr(manager, "_set_node", record_second_wait)

    def second_model_repair():
        manager._repair_node(STEP, manager.models[STEP], node)

    second = threading.Thread(target=second_model_repair)
    second.start()
    try:
        assert second_waiting.wait(timeout=2)
        assert manager._node_state(STEP, node.id)["phase"] == "retry_wait"
        assert not release.is_set()
        assert runtime.chrome_starts == 0
        assert runtime.chrome_stops == 1
    finally:
        release.set()
    second.join(timeout=5)
    worker.join(timeout=5)
    assert not second.is_alive()
    assert not worker.is_alive()
    assert manager._node_state(STEP, node.id)["phase"] == "retry_wait"
    assert manager._node_state(KIMI, node.id)["phase"] == "ready"
    assert finished.is_set()
    assert runtime.chrome_starts == 1
    assert runtime.chrome_stops == 1
    assert node.id not in manager._chrome_repairs


def test_shared_chrome_repair_does_not_restart_other_model(tmp_path, monkeypatch) -> None:
    config = make_pool_config(tmp_path)
    runtime = FakeRuntime(config)
    manager = LifecycleManager(config, runtime=runtime)
    manager.store.models[KIMI]["desired"] = True
    manager._chrome_repairs.add("node-01")
    manager._repair_node(KIMI, manager.models[KIMI], manager.nodes["node-01"])
    assert runtime.chrome_starts == 0
    assert runtime.chrome_stops == 0
    assert manager._node_state(KIMI, "node-01")["phase"] == "retry_wait"


def test_systemd_chrome_start_provisions_node_env(tmp_path, monkeypatch) -> None:
    pool_config = make_pool_config(tmp_path)
    node = replace(pool_config.nodes[0], headless=True)
    config = replace(
        pool_config,
        runtime="systemd",
        nodes=(node,),
    )
    runtime = SystemdRuntime(config)
    commands = []

    def fake_run(args, *, timeout=120.0):
        commands.append(args)
        return type("Result", (), {"returncode": 0, "stdout": "", "stderr": ""})()

    monkeypatch.setattr(runtime, "_run", fake_run)
    monkeypatch.setattr(runtime, "node_chrome_ready", lambda node: True)
    monkeypatch.setattr(time, "sleep", lambda seconds: None)
    env_path = config.node_dir(config.nodes[0]) / "env"
    env_path.parent.mkdir(parents=True)
    env_path.write_text(
        "NIM_PH_PROXY=http://stale-proxy\n"
        "HTTP_PROXY=http://stale-proxy\n"
        "NIM_DISPLAY=:91\n"
        "NIM_XAUTHORITY=/tmp/test-Xauthority\n",
        encoding="utf-8",
    )
    runtime.start_node_chrome(config.nodes[0], list(config.models))

    env_path = config.node_dir(config.nodes[0]) / "env"
    values = dict(
        line.split("=", 1)
        for line in env_path.read_text(encoding="utf-8").splitlines()
        if "=" in line
    )
    assert values["NIM_INSTANCE"] == config.nodes[0].chrome_instance
    assert values["NIM_INSTANCE_DIR"] == str(config.node_dir(config.nodes[0]))
    assert values["NIM_PH_CHROME_PROFILE"] == str(
        config.chrome_profile(config.nodes[0])
    )
    assert values["NIM_PH_CHROME_PORT"] == str(config.nodes[0].cdp_port)
    assert values["NIM_CHROME_HEADLESS"] == "1"
    assert values["NIM_DISPLAY"] == ":91"
    assert values["NIM_XAUTHORITY"] == "/tmp/test-Xauthority"
    assert values["NIM_PLAYGROUND_PAGES_FILE"] == str(
        config.pages_file(config.nodes[0])
    )
    assert values["NIM_NEBULA_PAUSE"] == "1"
    assert values["NIM_LIFECYCLE_MANAGED"] == "1"
    assert "NIM_PH_PROXY" not in values
    for key in (
        "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY",
        "http_proxy", "https_proxy", "all_proxy",
    ):
        assert values[key] == ""
    assert commands == [
        ["systemctl", "--user", "is-active", "nim-ph-chrome@playground-node-01.service"],
        ["systemctl", "--user", "start", "nim-ph-chrome@playground-node-01.service"],
    ]
    assert env_path.stat().st_mode & 0o777 == 0o600


def test_chrome_env_uses_production_display_defaults(tmp_path) -> None:
    config = make_pool_config(tmp_path)
    node = config.nodes[0]
    values = dict(
        line.split("=", 1)
        for line in SystemdRuntime(config).write_chrome_env(node)
        .read_text(encoding="utf-8").splitlines()
        if "=" in line
    )
    assert values["NIM_DISPLAY"] == ":0"
    assert values["NIM_XAUTHORITY"] == (
        f"/run/user/{os.getuid()}/gdm/Xauthority"
    )


def test_proxy_less_chrome_uses_default_router(monkeypatch) -> None:
    import scripts.ph_chrome as chrome

    monkeypatch.setattr(chrome, "PROXY_URL", "")
    monkeypatch.setattr(chrome, "PROXY_PORT", None)
    monkeypatch.setattr(chrome, "CHROME_BIN", "/chrome-test")
    monkeypatch.setattr(chrome.subprocess, "Popen", lambda cmd, **kwargs: type(
        "Process", (), {"pid": 12345},
    )())
    commands = []

    class Process:
        pid = 12345

    def spawn(cmd, **kwargs):
        commands.append(cmd)
        return Process()

    monkeypatch.setattr(chrome.subprocess, "Popen", spawn)
    chrome.launch_chrome()
    chrome.check_proxy_listener()
    assert commands and not any(arg.startswith("--proxy-server=") for arg in commands[0])


def test_inactive_spare_repair_failure_does_not_activate_another_spare(
    tmp_path, monkeypatch,
) -> None:
    config = make_pool_config(tmp_path)
    runtime = FakeRuntime(config)
    install_router(monkeypatch)
    manager = LifecycleManager(config, runtime=runtime)
    spec = manager.models[KIMI]
    failed = manager.nodes["node-01"]
    replacement = manager.nodes["node-05"]
    unused = manager.nodes["node-06"]
    manager.set_desired(KIMI, True)
    manager.stop()
    for active in manager._active_nodes(KIMI):
        manager._repair_node(KIMI, spec, active)
    manager._node_state(KIMI, replacement.id)["phase"] = "standby"
    manager._schedule_retry(
        KIMI,
        spec,
        failed,
        Failure(category="tab", signature="tab", detail="inactive tab"),
        preserve_tab=False,
    )
    assert replacement in manager._active_nodes(KIMI)
    assert failed not in manager._active_nodes(KIMI)
    manager._node_state(KIMI, replacement.id)["phase"] = "standby"
    manager._node_state(KIMI, unused.id)["phase"] = "standby"
    active_before = [node.id for node in manager._active_nodes(KIMI)]
    order_before = [node.id for node in manager._pool_nodes(KIMI)]
    target_before = manager.store.models[KIMI]["target_nodes"]
    generation_before = manager.store.models[KIMI]["pool_generation"]

    runtime.fail_validation.add(failed.id)
    manager._node_state(KIMI, failed.id)["phase"] = "recovery_wait"
    manager._node_state(KIMI, failed.id)["next_retry_ts"] = None
    manager._repair_node(KIMI, spec, failed)

    assert manager._node_state(KIMI, failed.id)["phase"] == "recovery_wait"
    assert manager._node_state(KIMI, failed.id)["next_retry_ts"] is not None
    assert [node.id for node in manager._active_nodes(KIMI)] == active_before
    assert [node.id for node in manager._pool_nodes(KIMI)] == order_before
    assert manager.store.models[KIMI]["target_nodes"] == target_before
    assert manager.store.models[KIMI]["pool_generation"] == generation_before
    assert manager._node_state(KIMI, unused.id)["phase"] in {"idle", "standby"}
    assert unused.id not in runtime.chrome_ready
    assert runtime.key(spec, unused) not in runtime.wrappers

    runtime.fail_validation.discard(failed.id)
    manager._node_state(KIMI, failed.id)["next_retry_ts"] = None
    manager._repair_node(KIMI, spec, failed)

    assert manager._node_state(KIMI, failed.id)["phase"] == "ready"
    assert failed not in manager._active_nodes(KIMI)
    assert [node.id for node in manager._pool_nodes(KIMI)] == order_before
    assert manager.store.models[KIMI]["target_nodes"] == target_before
    assert runtime.key(spec, failed) in runtime.wrappers


def test_restart_target_nodes_survive_reload_and_manual_reenable(
    tmp_path, monkeypatch,
) -> None:
    config = make_pool_config(tmp_path)
    runtime = FakeRuntime(config)
    install_router(monkeypatch)
    manager = LifecycleManager(config, runtime=runtime)
    state = manager.store.models[KIMI]
    state["desired"] = True
    state["target_nodes"] = 6
    state["phase"] = "ready"
    for node in manager._active_nodes(KIMI):
        state["nodes"][node.id]["phase"] = "ready"
    manager.restart(KIMI)
    assert state["restart_pending"] is True
    assert state["restart_target_nodes"] == 6

    reloaded = LifecycleStore(config)
    restored_state = reloaded.models[KIMI]
    assert restored_state["restart_pending"] is True
    assert restored_state["restart_target_nodes"] == 6
    assert restored_state["desired"] is False
    assert restored_state["target_nodes"] == 0

    restored = LifecycleManager(config, runtime=FakeRuntime(config))
    restored.set_desired(KIMI, True)
    assert restored.store.models[KIMI]["target_nodes"] == 6
    assert restored.store.models[KIMI]["restart_pending"] is False
