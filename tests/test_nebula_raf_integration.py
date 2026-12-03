from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pytest

from nim_openai.lifecycle_runtime import BaseRuntime, ModelSpec, NodeSpec, load_config
from nim_openai.models import KIMI
from nim_openai.nebula_raf import install_nebula_control, navigate_with_nebula_control
from nim_openai.tabs import ensure_model_tab


class FakeCDP:
    def __init__(self, pages=None):
        self.pages = list(pages or [])
        self.calls = []

    async def send(self, method, params=None, *, session_id=None, timeout=None):
        self.calls.append((method, params or {}, session_id))
        if method == "Page.addScriptToEvaluateOnNewDocument":
            return {"identifier": "early-script"}
        if method == "Target.getTargets":
            return {"targetInfos": self.pages}
        if method == "Target.createBrowserContext":
            return {"browserContextId": "context"}
        if method == "Target.createTarget":
            self.pages = [{
                "targetId": "target", "type": "page", "url": params["url"],
                "browserContextId": "context",
            }]
            return {"targetId": "target"}
        return {}

    async def attach(self, target_id):
        return "session"

    async def evaluate(self, session_id, expression, **kwargs):
        self.calls.append(("evaluate", {"expression": expression}, session_id))
        if "hcaptcha" in expression:
            return {"hcaptcha": "object", "widget": True}
        if "document.title" in expression:
            return "model | test"
        return {"installed": True, "paused": "pause()" in expression}

    async def connect(self):
        pass

    async def close(self):
        pass


@pytest.mark.asyncio
async def test_opt_in_navigation_registers_paused_controller_before_page():
    cdp = FakeCDP()
    await navigate_with_nebula_control(cdp, "target", KIMI.page_url, paused=True)
    add = next(call for call in cdp.calls if call[0] == "Page.addScriptToEvaluateOnNewDocument")
    navigate = next(call for call in cdp.calls if call[0] == "Page.navigate")
    assert cdp.calls.index(add) < cdp.calls.index(navigate)
    enable = next(call for call in cdp.calls if call[0] == "Page.enable")
    assert cdp.calls.index(enable) < cdp.calls.index(add)
    assert ".pause()" in add[1]["source"]
    assert navigate[1] == {"url": KIMI.page_url}


@pytest.mark.asyncio
async def test_explicit_pause_does_not_add_an_early_navigation_hook():
    cdp = FakeCDP()
    await install_nebula_control(cdp, "session", paused=False)
    assert not any(
        call[0] == "Page.addScriptToEvaluateOnNewDocument" for call in cdp.calls
    )


@pytest.mark.asyncio
async def test_shared_explicit_opt_out_keeps_original_navigation(monkeypatch):
    cdp = FakeCDP()
    monkeypatch.setattr("nim_openai.tabs.CDPClient", lambda *args, **kwargs: cdp)
    monkeypatch.setattr("nim_openai.tabs._wait_page", fake_wait_page)
    monkeypatch.setattr("nim_openai.tabs._wait_widget", fake_wait_widget)
    await ensure_model_tab("ws://isolated", KIMI, "test", nebula_paused=False)
    created = next(call for call in cdp.calls if call[0] == "Target.createTarget")
    assert created[1]["url"] == KIMI.page_url
    assert not any(call[0] == "Page.navigate" for call in cdp.calls)


@pytest.mark.asyncio
async def test_shared_opt_in_tab_creation_installs_before_navigation(monkeypatch):
    cdp = FakeCDP()
    monkeypatch.setattr("nim_openai.tabs.CDPClient", lambda *args, **kwargs: cdp)
    monkeypatch.setattr("nim_openai.tabs._wait_page", fake_wait_page)
    monkeypatch.setattr("nim_openai.tabs._wait_widget", fake_wait_widget)

    async def wait_page(cdp, target_id, model, timeout_s):
        cdp.pages[0]["url"] = model.page_url
        return cdp.pages[0]

    monkeypatch.setattr("nim_openai.tabs._wait_page", wait_page)
    await ensure_model_tab("ws://isolated", KIMI, "test", nebula_paused=True)
    methods = [call[0] for call in cdp.calls]
    assert methods.index("Page.addScriptToEvaluateOnNewDocument") < methods.index("Page.navigate")
    created = next(call for call in cdp.calls if call[0] == "Target.createTarget")
    assert created[1]["url"] == "about:blank"


@pytest.mark.asyncio
async def test_new_tab_readiness_failure_cleans_its_context(monkeypatch):
    cdp = FakeCDP()
    monkeypatch.setattr("nim_openai.tabs.CDPClient", lambda *args, **kwargs: cdp)
    monkeypatch.setattr("nim_openai.tabs._wait_page", fake_wait_page)

    async def not_ready(cdp, session_id, timeout_s):
        return {"hcaptcha": "undefined", "widget": False}

    monkeypatch.setattr("nim_openai.tabs._wait_widget", not_ready)
    with pytest.raises(RuntimeError, match="not ready"):
        await ensure_model_tab("ws://isolated", KIMI, "test", nebula_paused=True)
    methods = [call[0] for call in cdp.calls]
    assert "Target.closeTarget" in methods
    assert "Target.disposeBrowserContext" in methods


async def fake_wait_page(cdp, target_id, model, timeout_s):
    return cdp.pages[0]


async def fake_wait_widget(cdp, session_id, timeout_s):
    return {"hcaptcha": "object", "widget": True}


@pytest.mark.asyncio
async def test_existing_tab_is_adopted_without_early_injection(monkeypatch):
    cdp = FakeCDP([{
        "targetId": "existing", "type": "page", "url": KIMI.page_url,
        "browserContextId": "existing-context",
    }])
    monkeypatch.setattr("nim_openai.tabs.CDPClient", lambda *args, **kwargs: cdp)
    monkeypatch.setattr("nim_openai.tabs._wait_widget", fake_wait_widget)
    await ensure_model_tab("ws://isolated", KIMI, "test", nebula_paused=True)
    assert not any(call[0] == "Page.addScriptToEvaluateOnNewDocument" for call in cdp.calls)
    assert not any(call[0] == "Page.reload" for call in cdp.calls)


def test_node_selection_defaults_on_for_all_playgrounds_with_legacy_override():
    kwargs = dict(id="node", label="Node", chrome_instance="node", cdp_port=1, proxy="http://127.0.0.1:17901")
    assert NodeSpec(**kwargs).pauses_nebula(KIMI.public_id)
    assert NodeSpec(**kwargs).pauses_nebula("playground/other/model")
    assert NodeSpec(**kwargs, nebula_pause=False).pauses_nebula(KIMI.public_id) is False
    selected = NodeSpec(**kwargs, nebula_pause_models=(KIMI.public_id,))
    assert selected.pauses_nebula(KIMI.public_id)
    assert not selected.pauses_nebula("playground/other/model")


def test_lifecycle_passes_only_the_selected_node_model(monkeypatch, tmp_path):
    nodes = tuple(NodeSpec(
        id=node, label=node, chrome_instance=node, cdp_port=23000 + index,
        proxy=f"http://127.0.0.1:{24000 + index}",
        nebula_pause_models=(KIMI.public_id,) if index == 0 else (),
    ) for index, node in enumerate(("ph01", "vietnam01", "malaysia01", "thailand01")))
    raw = {
        "runtime": "local", "data_root": str(tmp_path / "data"),
        "nodes": [
            {"id": node.id, "label": node.label, "chrome_instance": node.id,
             "cdp_port": node.cdp_port, "proxy": node.proxy,
             "nebula_pause_models": list(node.nebula_pause_models)}
            for node in nodes
        ],
        "models": [
            {"public_id": KIMI.public_id, "instance_slug": "kimi",
             "page_url": KIMI.page_url, "page_url_substr": KIMI.page_url_substr,
             "ports": {node.id: 25000 + index for index, node in enumerate(nodes)}}
        ],
    }
    path = tmp_path / "config.json"
    path.write_text(json.dumps(raw))
    config = load_config(path)
    runtime = BaseRuntime(config)
    captured = []
    monkeypatch.setattr(runtime, "read_ws", lambda node: "ws://isolated")
    monkeypatch.setattr(
        "nim_openai.lifecycle_runtime.ensure_model_tab_sync",
        lambda *args, **kwargs: captured.append(kwargs) or {"target_id": "isolated"},
    )
    runtime.ensure_model_tab(config.models[0], config.nodes[0])
    runtime.ensure_model_tab(config.models[0], config.nodes[1])
    assert captured == [
        {"fresh": False, "nebula_paused": True},
        {"fresh": False, "nebula_paused": False},
    ]


def test_lifecycle_defaults_on_for_new_and_future_playground_models(monkeypatch, tmp_path):
    raw = {
        "runtime": "local", "data_root": str(tmp_path / "data"),
        "nodes": [
            {"id": node, "label": node, "chrome_instance": node,
             "cdp_port": 23000 + index, "proxy": f"http://127.0.0.1:{24000 + index}"}
            for index, node in enumerate(("ph01", "vietnam01", "malaysia01", "thailand01"))
        ],
        "models": [
            {"public_id": KIMI.public_id, "instance_slug": "kimi",
             "page_url": KIMI.page_url, "page_url_substr": KIMI.page_url_substr,
             "ports": {node: 25000 + index for index, node in enumerate(("ph01", "vietnam01", "malaysia01", "thailand01"))}}
        ],
    }
    path = tmp_path / "config.json"
    path.write_text(json.dumps(raw))
    config = load_config(path)
    runtime = BaseRuntime(config)
    captured = []
    monkeypatch.setattr(runtime, "read_ws", lambda node: "ws://isolated")
    monkeypatch.setattr(
        "nim_openai.lifecycle_runtime.ensure_model_tab_sync",
        lambda *args, **kwargs: captured.append(kwargs) or {"target_id": "isolated"},
    )
    for node in config.nodes:
        runtime.ensure_model_tab(config.models[0], node)
    assert captured == [{"fresh": False, "nebula_paused": True}] * 4


def test_launcher_selection_defaults_on_for_all_playgrounds_with_legacy_override(monkeypatch):
    script = Path(__file__).resolve().parents[1] / "scripts" / "ph_chrome.py"
    spec = importlib.util.spec_from_file_location("ph_chrome_nebula_test", script)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    monkeypatch.delenv("NIM_NEBULA_PAUSE_PAGES", raising=False)
    monkeypatch.delenv("NIM_NEBULA_PAUSE", raising=False)
    assert module.nebula_paused(KIMI)
    assert module.nebula_paused(ModelSpec(
        public_id="playground/other/model", instance_slug="other", label="Other",
        page_url="https://example", page_url_substr="example", ports={},
    ).as_model())
    monkeypatch.setenv("NIM_NEBULA_PAUSE", "0")
    assert not module.nebula_paused(KIMI)
    monkeypatch.setenv("NIM_NEBULA_PAUSE", "1")
    monkeypatch.setenv("NIM_NEBULA_PAUSE_PAGES", KIMI.public_id)
    assert module.nebula_paused(KIMI)
    assert not module.nebula_paused(ModelSpec(
        public_id="playground/other/model", instance_slug="other", label="Other",
        page_url="https://example", page_url_substr="example", ports={},
    ).as_model())
