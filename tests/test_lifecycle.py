from __future__ import annotations

from dataclasses import replace
import json
import time
from pathlib import Path
from typing import Any

import pytest

from nim_openai import lifecycle
from nim_openai.failures import classify_failure
from nim_openai.lifecycle import LifecycleManager, LifecycleStore
from nim_openai.lifecycle_runtime import (
    BaseRuntime,
    LifecycleConfig,
    LifecycleFailure,
    LocalRuntime,
    ModelSpec,
    NodeSpec,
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


def wait_until(predicate, timeout: float = 3.0) -> None:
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
        assert payloads[-1]["models"][KIMI]["state"] == "ready"
        assert all(
            value == "ready"
            for value in payloads[-1]["models"][KIMI]["nodes"].values()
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
        wait_until(
            lambda: all(
                item["phase"] == "ready"
                for item in manager.snapshot()["models"]
            )
        )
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
        assert manager.store.models[KIMI]["low_load_since"] is None
        assert manager.store.models[KIMI]["target_nodes"] >= 6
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
        manager._stop_scaled_node(
            KIMI, model, node, manager._pool_generation(KIMI),
        )
        assert runtime.key(model, node) in runtime.wrappers
        assert manager._node_state(KIMI, node.id)["phase"] == "drain_wait"
    finally:
        manager.stop()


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
