from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

import pytest

from nim_openai import lifecycle, lifecycle_runtime
from nim_openai.errors import TokenUnavailable
from nim_openai.failures import classify_failure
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
        ok = self.key(model, node) in self.wrappers
        return {"ok": ok}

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
        # The last per-node sync can precede the final all-ready sync.
        wait_until(
            lambda: manager.snapshot()["models"][0]["operation"] is None
        )
        assert payloads[-1]["models"][KIMI]["state"] == "ready"
        assert all(
            value == "ready"
            for value in payloads[-1]["models"][KIMI]["nodes"].values()
        )

        manager.set_desired(KIMI, False)
        wait_until(
            lambda: manager.snapshot()["models"][0]["phase"] == "disabled"
            and manager.snapshot()["models"][0]["operation"] is None
        )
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


def test_first_ready_node_allows_degraded_service(tmp_path) -> None:
    config = make_config(tmp_path)
    manager = LifecycleManager(config, runtime=FakeRuntime(config))
    with manager.store.lock:
        state = manager.store.models[KIMI]
        state["desired"] = True
        state["ever_ready"] = False
        state["nodes"]["ph01"]["phase"] = "ready"
        for node in config.nodes[1:]:
            state["nodes"][node.id]["phase"] = "preparing"
    assert manager._derive_phase(KIMI) == "degraded"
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
        # Initial startup now publishes degraded before the last node is ready.
        payloads.clear()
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


@pytest.mark.parametrize("category", ["capacity", "timeout", "upstream_5xx"])
def test_validation_warning_keeps_local_service(tmp_path, monkeypatch, category):
    config = make_config(tmp_path)
    runtime = FakeRuntime(config)
    if category == "capacity":
        runtime.capacity_validation.update(NODE_IDS)
    else:
        def fail(model, node):
            raise LifecycleFailure(classify_failure(
                503, "ReadTimeout" if category == "timeout" else "backend busy",
                stage="validation",
            ))
        monkeypatch.setattr(runtime, "validate_wrapper", fail)
    payloads = install_router(monkeypatch)
    manager = LifecycleManager(config, runtime=runtime)
    manager.set_desired(KIMI, True)
    manager._reconcile_enabled(KIMI)
    model = manager.snapshot()["models"][0]
    assert model["phase"] == "ready"
    assert model["operation"] is None
    assert all(n["validation_warning"] == category for n in model["nodes"])
    assert all(n["attempts"] == 0 for n in model["nodes"])
    assert set(payloads[-1]["models"][KIMI]["nodes"].values()) == {"ready"}
    manager._router_failures = {
        n["instance"]: {"last_success_ts": time.time()} for n in model["nodes"]
    }
    monkeypatch.setattr(manager, "_read_router_failures", lambda: manager._router_failures)
    manager._reconcile_enabled(KIMI)
    manager._router_failures = {}
    manager = LifecycleManager(config, runtime=runtime)
    assert all("validation_warning" not in n
               for n in manager.snapshot()["models"][0]["nodes"])


def test_persisted_blocks_require_fresh_local_health(tmp_path, monkeypatch):
    config = make_config(tmp_path)
    runtime = FakeRuntime(config)
    install_router(monkeypatch)
    manager = LifecycleManager(config, runtime=runtime)
    manager.set_desired(KIMI, True)
    for node, category in zip(config.nodes, ["timeout", "timeout", "timeout", "auth"]):
        manager._set_node(KIMI, node.id, phase="blocked", category=category, attempts=3)
        name = runtime.key(manager.models[KIMI], node)
        if node.id != "vietnam01":
            runtime.wrappers.add(name)
        if node.id != "malaysia01":
            runtime.tabs.add(name)
    restored = LifecycleManager(config, runtime=runtime)
    restored._reconcile_enabled(KIMI)
    model = restored.snapshot()["models"][0]
    assert model["phase"] == "degraded"
    assert [n["phase"] for n in model["nodes"]] == [
        "ready", "blocked", "blocked", "blocked",
    ]
    assert not runtime.validation_calls
    restored.set_desired(KIMI, False)
    assert restored._router_payload()["models"][KIMI]["state"] == "draining"


@pytest.mark.parametrize("category", ["capacity", "timeout", "upstream_5xx"])
def test_request_warnings_do_not_remove_a_ready_node(
    tmp_path, monkeypatch, category,
) -> None:
    config = make_config(tmp_path)
    runtime = FakeRuntime(config)
    install_router_failures(monkeypatch, {
        "kimi-k3.1-pro-ph01": {
            "signature": category, "category": category,
            "consecutive": 3, "last_failure_age_s": 1,
        }
    })
    manager = LifecycleManager(config, runtime=runtime)
    manager.set_desired(KIMI, True)
    manager._reconcile_enabled(KIMI)
    manager._reconcile_enabled(KIMI)
    model = manager.snapshot()["models"][0]
    assert model["phase"] == "ready"
    assert model["nodes"][0]["request_warning"] == category
    assert runtime.validation_calls["kimi-k3.1-pro-ph01"] == 1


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
                "proxy": f"http://127.0.0.1:{31000 + index}",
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


@pytest.mark.parametrize(
    ("field", "message"),
    [
        ("chrome_instance", "chrome_instance"),
        ("cdp_port", "cdp_port"),
        ("proxy", "proxy"),
        ("ports", "node ports"),
    ],
)
def test_load_config_rejects_duplicate_node_resources(
    tmp_path, field, message,
) -> None:
    node_ids = ("ph01", "hk01")
    raw = {
        "runtime": "local",
        "data_root": str(tmp_path / "data"),
        "nodes": [
            {
                "id": node,
                "label": node,
                "chrome_instance": f"kimi-{node}",
                "cdp_port": 9333 + index,
                "proxy": f"http://127.0.0.1:{17897 + index}",
            }
            for index, node in enumerate(node_ids)
        ],
        "models": [{
            "public_id": KIMI, "instance_slug": "kimi",
            "page_url": "https://example/playground", "page_url_substr": "example",
            "ports": {"ph01": 8000, "hk01": 8001},
        }],
    }
    if field == "ports":
        raw["models"][0]["ports"]["hk01"] = 8000
    else:
        raw["nodes"][1][field] = raw["nodes"][0][field]
    path = tmp_path / "config.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    with pytest.raises(ValueError, match=message):
        load_config(path)


def test_load_config_allows_shared_direct_egress(tmp_path) -> None:
    node_ids = ("ph01", "hk01")
    raw = {
        "runtime": "local",
        "data_root": str(tmp_path / "data"),
        "nodes": [
            {
                "id": node,
                "label": node,
                "chrome_instance": f"kimi-{node}",
                "cdp_port": 9333 + index,
                "proxy": "direct",
            }
            for index, node in enumerate(node_ids)
        ],
        "models": [{
            "public_id": KIMI, "instance_slug": "kimi",
            "page_url": "https://example/playground", "page_url_substr": "example",
            "ports": {"ph01": 8000, "hk01": 8001},
        }],
    }
    path = tmp_path / "config.json"
    path.write_text(json.dumps(raw), encoding="utf-8")

    config = load_config(path)

    assert [node.proxy for node in config.nodes] == ["direct", "direct"]
    assert config.env_for(config.models[0], config.nodes[0])["NIM_PH_PROXY"] == "direct"


def test_load_config_treats_missing_proxy_as_direct(tmp_path) -> None:
    node_ids = ("ph01", "hk01")
    raw = {
        "runtime": "local",
        "data_root": str(tmp_path / "data"),
        "nodes": [
            {
                "id": node,
                "label": node,
                "chrome_instance": f"kimi-{node}",
                "cdp_port": 9333 + index,
            }
            for index, node in enumerate(node_ids)
        ],
        "models": [{
            "public_id": KIMI, "instance_slug": "kimi",
            "page_url": "https://example/playground", "page_url_substr": "example",
            "ports": {"ph01": 8000, "hk01": 8001},
        }],
    }
    path = tmp_path / "config.json"
    path.write_text(json.dumps(raw), encoding="utf-8")

    config = load_config(path)

    assert [node.proxy for node in config.nodes] == ["direct", "direct"]


def test_load_config_rejects_wrapper_port_shared_between_models(tmp_path) -> None:
    raw = {
        "runtime": "local", "data_root": str(tmp_path / "data"),
        "nodes": [{
            "id": "ph01", "label": "ph01", "chrome_instance": "kimi-ph01",
            "cdp_port": 9333, "proxy": "http://127.0.0.1:17897",
        }],
        "models": [
            {"public_id": KIMI, "instance_slug": "kimi", "page_url": "https://example",
             "page_url_substr": "example", "ports": {"ph01": 8000}},
            {"public_id": STEP, "instance_slug": "step", "page_url": "https://example",
             "page_url_substr": "example", "ports": {"ph01": 8000}},
        ],
    }
    path = tmp_path / "config.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    with pytest.raises(ValueError, match="model ports overlap"):
        load_config(path)


def test_load_config_rejects_cross_resource_port_collision(tmp_path) -> None:
    raw = {
        "runtime": "local", "data_root": str(tmp_path / "data"),
        "nodes": [{
            "id": "ph01", "label": "ph01", "chrome_instance": "kimi-ph01",
            "cdp_port": 9333, "proxy": "http://127.0.0.1:17897",
        }],
        "models": [{
            "public_id": KIMI, "instance_slug": "kimi",
            "page_url": "https://example", "page_url_substr": "example",
            "ports": {"ph01": 9333},
        }],
    }
    path = tmp_path / "config.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    with pytest.raises(ValueError, match="shared by multiple resources"):
        load_config(path)

    raw["models"][0]["ports"]["ph01"] = 17897
    path.write_text(json.dumps(raw), encoding="utf-8")
    with pytest.raises(ValueError, match="shared by multiple resources"):
        load_config(path)


@pytest.mark.parametrize(
    "proxy",
    [
        "http://127.0.0.1:17901/",
        "http://127.0.0.1:17901/path",
        "http://example.com:17901",
        "http://user@127.0.0.1:17901",
        "http://:secret@127.0.0.1:17901",
    ],
)
def test_load_config_rejects_invalid_proxy_endpoint(tmp_path, proxy) -> None:
    raw = {
        "runtime": "local", "data_root": str(tmp_path / "data"),
        "nodes": [{
            "id": "ph01", "label": "ph01", "chrome_instance": "kimi-ph01",
            "cdp_port": 9333, "proxy": proxy,
        }],
        "models": [{
            "public_id": KIMI, "instance_slug": "kimi", "page_url": "https://example",
            "page_url_substr": "example", "ports": {"ph01": 8000},
        }],
    }
    path = tmp_path / "config.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    with pytest.raises(ValueError, match="loopback URL"):
        load_config(path)


@pytest.mark.parametrize(("port", "service"), [(8011, "router"), (8012, "control")])
def test_load_config_rejects_service_port_collision(tmp_path, port, service) -> None:
    raw = {
        "runtime": "local", "data_root": str(tmp_path / "data"),
        "nodes": [{
            "id": "ph01", "label": "ph01", "chrome_instance": "kimi-ph01",
            "cdp_port": 9333, "proxy": "http://127.0.0.1:17897",
        }],
        "models": [{
            "public_id": KIMI, "instance_slug": "kimi", "page_url": "https://example",
            "page_url_substr": "example", "ports": {"ph01": port},
        }],
    }
    path = tmp_path / "config.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    with pytest.raises(ValueError, match=service):
        load_config(path)


def test_load_config_accepts_ten_nodes_and_preserves_existing_state(
    tmp_path,
) -> None:
    node_ids = [*NODE_IDS, *(f"hk{index:02d}" for index in range(1, 6)), "jp01"]
    raw = {
        "runtime": "local",
        "data_root": str(tmp_path / "data"),
        "runtime_root": str(tmp_path / "runtime"),
        "nodes": [
            {
                "id": node,
                "label": node.upper(),
                "chrome_instance": f"kimi-k3.1-pro-{node}",
                "cdp_port": 9333 + index,
                "proxy": f"http://127.0.0.1:{17897 + index}",
            }
            for index, node in enumerate(node_ids)
        ],
        "models": [
            {
                "public_id": KIMI,
                "instance_slug": "kimi-k3.1-pro",
                "page_url": "https://example/playground",
                "page_url_substr": "example",
                "instance_style": "retained",
                "initial_enabled": True,
                "ports": {node: 8000 + index for index, node in enumerate(node_ids)},
            }
        ],
    }
    path = tmp_path / "config.json"
    path.write_text(json.dumps(raw), encoding="utf-8")

    expanded = load_config(path)
    assert len(expanded.nodes) == 10
    assert set(expanded.models[0].ports) == set(node_ids)

    store = LifecycleStore(expanded)
    for node in expanded.nodes:
        store.models[KIMI]["nodes"][node.id]["phase"] = "ready"
    store.models[KIMI]["phase"] = "ready"
    store.models[KIMI]["ever_ready"] = True
    store.save_status()

    raw["nodes"] = raw["nodes"][:4]
    raw["models"][0]["ports"] = {
        node: port for node, port in raw["models"][0]["ports"].items()
        if node in NODE_IDS
    }
    path.write_text(json.dumps(raw), encoding="utf-8")
    contracted = load_config(path)
    restored = LifecycleStore(contracted)
    assert len(restored.models[KIMI]["nodes"]) == 4
    assert restored.models[KIMI]["phase"] == "ready"
    assert restored.models[KIMI]["ever_ready"] is True


def test_expansion_initializes_only_new_nodes_and_keeps_baseline_routable(
    tmp_path, monkeypatch,
) -> None:
    config = make_config(tmp_path)
    baseline_runtime = FakeRuntime(config)
    baseline_manager = LifecycleManager(config, runtime=baseline_runtime)
    for model in config.models:
        baseline_manager.store.models[model.public_id]["desired"] = (
            model.public_id == KIMI
        )
    baseline_manager.store.save_desired()
    baseline_manager._reconcile_enabled(KIMI)
    baseline_manager._reconcile_disabled(STEP)
    baseline_manager.stop()
    assert baseline_manager.store.models[KIMI]["phase"] == "ready"

    new_nodes = tuple(
        NodeSpec(
            id=f"hk{index:02d}", label=f"HK-{index:02d}",
            chrome_instance=f"kimi-k3.1-pro-hk{index:02d}",
            cdp_port=24000 + index, proxy=f"http://127.0.0.1:{25000 + index}",
        )
        for index in range(1, 7)
    )
    models = tuple(
        ModelSpec(
            public_id=model.public_id, instance_slug=model.instance_slug,
            label=model.label, page_url=model.page_url,
            page_url_substr=model.page_url_substr,
            ports={
                **model.ports,
                **{node.id: 26000 + offset + index
                   for index, node in enumerate(new_nodes)},
            },
            instance_style=model.instance_style,
        )
        for offset, model in enumerate(config.models, 1)
    )
    expanded = LifecycleConfig(
        data_root=config.data_root, runtime_root=config.runtime_root,
        repo_root=config.repo_root, runtime="local",
        nodes=(*config.nodes, *new_nodes), models=models,
        router_url=config.router_url, poll_interval_s=config.poll_interval_s,
        settle_s=0, retry_delays_s=config.retry_delays_s,
        capacity_retry_delays_s=config.capacity_retry_delays_s,
    )
    runtime = FakeRuntime(expanded)
    for node in config.nodes:
        runtime.chrome_ready.add(node.id)
        runtime.tabs.add(config.instance_name(models[0], node))
        runtime.wrappers.add(config.instance_name(models[0], node))
    router_payloads = []
    monkeypatch.setattr(
        lifecycle, "http_json",
        lambda *args, **kwargs: router_payloads.append(kwargs["payload"])
        or {"ok": True},
    )
    manager = LifecycleManager(expanded, runtime=runtime)
    assert manager.store.models[KIMI]["phase"] == "degraded"

    manager._reconcile_enabled(KIMI)
    started = {call[1] for call in runtime.calls if call[0] == "chrome-start"}
    assert started == {node.id for node in new_nodes}
    assert runtime.chrome_starts == 6
    assert manager.store.models[KIMI]["phase"] == "ready"
    for node in config.nodes:
        assert not any(
            call[:2] == ("chrome-stop", node.id) for call in runtime.calls
        )
        assert not any(
            call[:3] == ("wrapper-start", KIMI, node.id) for call in runtime.calls
        )
    kimi_payload = router_payloads[-1]["models"][KIMI]
    assert kimi_payload["state"] == "ready"
    assert all(kimi_payload["nodes"].values())
    manager.stop()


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
        wait_until(
            lambda: manager.snapshot()["models"][0]["phase"] == "ready"
            and manager.snapshot()["models"][0]["operation"] is None
        )
        starts = runtime.chrome_starts
        validations = dict(runtime.validation_calls)
        operation = manager.set_desired(KIMI, True)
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
        wait_until(
            lambda: "stop wrapper failed"
            in (manager.snapshot()["models"][0]["operation"] or {}).get(
                "message", ""
            )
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
        wait_until(
            lambda: manager.snapshot()["models"][0]["phase"] == "ready"
            and manager.snapshot()["models"][0]["operation"] is None
        )
        starts = runtime.chrome_starts
        stops = runtime.chrome_stops
        operation = manager.restart(KIMI)
        assert operation["action"] == "restart"
        wait_until(
            lambda: manager.snapshot()["models"][0]["phase"] == "ready"
            and manager.snapshot()["models"][0]["operation"] is None
        )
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


def test_systemd_initializes_new_node_chrome_env(tmp_path) -> None:
    config = make_config(tmp_path)
    runtime = SystemdRuntime(config)
    node = config.nodes[0]

    path = runtime.write_node_env(node)
    values = dict(
        line.split("=", 1)
        for line in path.read_text(encoding="utf-8").splitlines()
        if "=" in line
    )
    assert path == config.node_dir(node) / "env"
    assert values["NIM_INSTANCE"] == node.chrome_instance
    assert values["NIM_PH_CHROME_PORT"] == str(node.cdp_port)
    assert values["NIM_PH_PROXY"] == node.proxy
    assert values["NIM_DISPLAY"] == ":99"
    assert values["NIM_XAUTHORITY"] == str(config.data_root / "xvfb" / "Xauthority")
    assert values["NIM_PH_CHROME_PROFILE"] == str(config.chrome_profile(node))
    assert path.stat().st_mode & 0o777 == 0o600

    path.write_text(path.read_text() + "NIM_MONITOR_PROBE_KEY=private-test-key\n")
    runtime.write_node_env(node)
    assert "NIM_MONITOR_PROBE_KEY=private-test-key\n" in path.read_text()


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
    assert values["NIM_PH_CHROME_PORT"] == str(node.cdp_port)
    key = values["NIM_MONITOR_PROBE_KEY"]
    assert len(key) == 64
    assert path.stat().st_mode & 0o777 == 0o600
    assert runtime.probe_key(config.models[1], node) == key


def test_local_start_wrapper_uses_five_slot_concurrency(tmp_path, monkeypatch) -> None:
    config = make_config(tmp_path)
    runtime = LocalRuntime(config)
    commands = []

    class FakeProcess:
        pid = 12345

    monkeypatch.setattr(runtime, "wrapper_health", lambda model, node: {"ok": False})
    monkeypatch.setattr(runtime, "read_ws", lambda node: "ws://test.local/devtools")
    monkeypatch.setattr(runtime, "_wait_health", lambda model, node, timeout: None)
    monkeypatch.setattr(runtime, "_proc_group", lambda pid: ("S", 100))
    monkeypatch.setattr(lifecycle_runtime.os, "getpgid", lambda pid: 12345)
    monkeypatch.setattr(
        lifecycle_runtime.subprocess, "Popen",
        lambda cmd, **kwargs: commands.append(cmd) or FakeProcess(),
    )

    runtime.start_wrapper(config.models[0], config.nodes[0])

    cmd = commands[0]
    assert cmd[cmd.index("--max-concurrency") + 1] == "5"


async def test_window_blocks_lifecycle_direct_writes(tmp_path, monkeypatch):
    from unittest.mock import Mock
    import httpx
    from nim_openai.drain import acquire

    monkeypatch.setenv("NIM_DRAIN_DIR", str(tmp_path))
    manager = Mock()
    manager.set_desired.return_value = {}
    app = lifecycle.create_controller_app(manager)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        path = "/api/models/action"
        with acquire(tmp_path, "lifecycle", True):
            for action in ("disable", "enable", "restart", "retry"):
                assert (await client.post(path, json={"action": action, "model": "m"})).status_code == 503
            assert not manager.mock_calls
        response = await client.post(path, json={"action":"disable","model":"m"})
        assert response.status_code == 202
        manager.set_desired.assert_called_once_with("m", False)


@pytest.mark.parametrize("partial", [False, True])
def test_retry_finishes_when_remaining_nodes_block(tmp_path, monkeypatch, partial):
    config = make_config(tmp_path)
    manager = LifecycleManager(config, runtime=FakeRuntime(config))
    monkeypatch.setattr(manager, "_sync_router", lambda: True)
    state = manager.store.models[KIMI]
    state.update(desired=True, ever_ready=True)
    nodes = [state["nodes"][node.id] for node in config.nodes]
    for node in nodes:
        node["phase"] = "blocked"
    operation = manager.retry(KIMI)
    if partial:
        nodes[0]["phase"] = "ready"
    manager._refresh_model_phase(KIMI)
    assert state["phase"] == ("degraded" if partial else "unavailable")
    assert state["operation"]["active"]

    for node in nodes:
        if node["phase"] != "ready":
            node["phase"] = "blocked"
    manager._refresh_model_phase(KIMI)
    assert state["phase"] == ("degraded" if partial else "blocked")
    assert not state["recovering"]
    assert state["operation"] is None
    assert state["last_operation"]["id"] == operation["id"]
    assert state["last_operation"]["message"] == state["phase"]
    assert not state["last_operation"]["active"]



def test_empty_captcha_token_blocks_even_with_healthy_page(tmp_path, monkeypatch):
    config = make_config(tmp_path)
    runtime = FakeRuntime(config)
    error = TokenUnavailable("hCaptcha returned an empty token")

    def fail(model, node):
        raise LifecycleFailure(classify_failure(
            error.status_code, json.dumps(error.to_dict()), stage="validation",
        ))

    monkeypatch.setattr(runtime, "validate_wrapper", fail)
    install_router(monkeypatch)
    manager = LifecycleManager(config, runtime=runtime)
    manager.set_desired(KIMI, True)
    for _ in range(3):
        manager._reconcile_enabled(KIMI)
    model = manager.snapshot()["models"][0]
    assert model["phase"] == "blocked"
    assert all(n["category"] == "captcha" for n in model["nodes"])
    assert set(manager._router_payload()["models"][KIMI]["nodes"].values()) == {
        "unavailable",
    }
