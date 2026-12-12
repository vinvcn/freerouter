from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

from nim_openai.__main__ import build_parser
from nim_openai.backend import PlaygroundBackend
from nim_openai.config import Config
from nim_openai.models import PLAYGROUND_MODELS, model_by_public_id


SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "ph_chrome.py"


def load_chrome(monkeypatch):
    spec = importlib.util.spec_from_file_location("ph_chrome_test", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


def test_cli_parser_has_no_kimi_only_route_default():
    args = build_parser().parse_args([])
    assert args.router_default == "playground/moonshotai/kimi-k3.1-pro"
    assert args.public_model is None
    assert args.model is None
    assert args.freeze_idle is True
    assert args.idle_freeze_after_s == 300
    assert args.max_concurrency == 5
    assert build_parser().parse_args(["--max-concurrency", "2"]).max_concurrency == 2
    assert build_parser().parse_args(["--no-freeze-idle"]).freeze_idle is False


def test_launcher_only_enables_verified_models(monkeypatch):
    chrome = load_chrome(monkeypatch)
    monkeypatch.setenv("NIM_PLAYGROUND_PAGES", ",".join(m.public_id for m in PLAYGROUND_MODELS))
    assert [m.public_id for m in chrome.enabled_models()] == [
        "playground/moonshotai/kimi-k3.1-pro",
    ]


@pytest.mark.asyncio
async def test_launcher_preserves_model_tabs_and_closes_only_blank(monkeypatch):
    chrome = load_chrome(monkeypatch)
    model = PLAYGROUND_MODELS[2]
    monkeypatch.setattr(chrome, "enabled_models", lambda: [model])
    monkeypatch.setattr(chrome.time, "monotonic", lambda: 0)

    class FakeCDP:
        def __init__(self, ws, timeout):
            self.closed = []
            self.evaluated = []

        async def connect(self):
            pass

        async def send(self, method, params=None):
            if method == "Target.getTargets":
                return {"targetInfos": [
                    {"targetId": "kimi", "type": "page", "url": model.page_url},
                    {"targetId": "glm", "type": "page", "url": "https://build.nvidia.com/z-ai/glm-5-3-flash/playground"},
                    {"targetId": "blank", "type": "page", "url": "about:blank"},
                ]}
            if method == "Target.closeTarget":
                self.closed.append(params["targetId"])
            return {}

        async def attach(self, target_id):
            return target_id

        async def evaluate(self, session_id, expression, **kwargs):
            self.evaluated.append(expression)
            return {"hcaptcha": "object", "widget": True}

        async def close(self):
            pass

    cdp = FakeCDP("ws://test", 1)
    monkeypatch.setattr(chrome, "CDPClient", lambda *args, **kwargs: cdp)
    result = await chrome.ensure_tabs("ws://test")
    assert len(result) == 1 and result[0]["target_id"] == "kimi"
    assert result[0]["title"].endswith("unknown")
    assert cdp.closed == ["blank"]


@pytest.mark.asyncio
async def test_launcher_creates_missing_model_in_dedicated_context(monkeypatch):
    chrome = load_chrome(monkeypatch)
    model = PLAYGROUND_MODELS[2]

    class FakeCDP:
        def __init__(self):
            self.page = None
            self.created = None

        async def send(self, method, params=None):
            if method == "Target.getTargets":
                return {"targetInfos": [self.page] if self.page else []}
            if method == "Target.createBrowserContext":
                return {"browserContextId": "step-context"}
            if method == "Target.createTarget":
                self.created = params
                self.page = {
                    "targetId": "step", "type": "page", "url": model.page_url,
                }
                return {"targetId": "step"}
            raise AssertionError(method)

        async def attach(self, target_id):
            return target_id

        async def evaluate(self, session_id, expression, **kwargs):
            return {"hcaptcha": "object", "widget": True}

    cdp = FakeCDP()
    result = await chrome._ensure_model_tab(cdp, model, pause_nebula=False)
    assert result["target_id"] == "step"
    assert cdp.created == {
        "url": model.page_url,
        "browserContextId": "step-context",
        "background": False,
    }


@pytest.mark.asyncio
async def test_launcher_pause_creates_blank_then_installs_before_navigation(monkeypatch):
    chrome = load_chrome(monkeypatch)
    model = PLAYGROUND_MODELS[0]
    calls = []

    class FakeCDP:
        async def send(self, method, params=None, *, session_id=None):
            calls.append((method, params or {}))
            if method == "Target.getTargets":
                return {"targetInfos": []}
            if method == "Target.createBrowserContext":
                return {"browserContextId": "context"}
            if method == "Target.createTarget":
                return {"targetId": "target"}
            if method == "Page.addScriptToEvaluateOnNewDocument":
                return {"identifier": "early"}
            return {}

        async def attach(self, target_id):
            return "session"

        async def evaluate(self, session_id, expression, **kwargs):
            return {"installed": True, "paused": True}

    cdp = FakeCDP()
    monkeypatch.setattr(chrome, "time", __import__("types").SimpleNamespace(
        monotonic=iter(range(40)).__next__,
    ))

    async def no_sleep(delay):
        pass

    monkeypatch.setattr(chrome.asyncio, "sleep", no_sleep)
    try:
        await chrome._ensure_model_tab(cdp, model, pause_nebula=True)
    except RuntimeError as exc:
        # The fake target does not perform real navigation; assert the calls
        # preceding the expected bounded readiness failure.
        assert "was not created" in str(exc)
    methods = [call[0] for call in calls]
    created = next(params for method, params in calls if method == "Target.createTarget")
    assert created["url"] == "about:blank"
    assert methods.index("Page.enable") < methods.index("Page.addScriptToEvaluateOnNewDocument")
    assert methods.index("Page.addScriptToEvaluateOnNewDocument") < methods.index("Page.navigate")


@pytest.mark.asyncio
async def test_launcher_new_tab_navigation_failure_cleans_context(monkeypatch):
    chrome = load_chrome(monkeypatch)
    model = PLAYGROUND_MODELS[0]
    calls = []

    class FakeCDP:
        async def send(self, method, params=None, *, session_id=None):
            calls.append((method, params or {}))
            if method == "Target.getTargets":
                return {"targetInfos": []}
            if method == "Target.createBrowserContext":
                return {"browserContextId": "context"}
            if method == "Target.createTarget":
                return {"targetId": "target"}
            if method == "Page.addScriptToEvaluateOnNewDocument":
                return {"identifier": "early"}
            return {}

        async def attach(self, target_id):
            return "session"

        async def evaluate(self, session_id, expression, **kwargs):
            return {"installed": True, "paused": True}

    cdp = FakeCDP()
    monkeypatch.setattr(chrome, "time", __import__("types").SimpleNamespace(
        monotonic=iter(range(40)).__next__,
    ))

    async def no_sleep(delay):
        pass

    monkeypatch.setattr(chrome.asyncio, "sleep", no_sleep)
    with pytest.raises(RuntimeError, match="was not created"):
        await chrome._ensure_model_tab(cdp, model, pause_nebula=True)
    methods = [call[0] for call in calls]
    assert "Target.closeTarget" in methods
    assert "Target.disposeBrowserContext" in methods


def test_nebula_cli_requires_explicit_websocket_and_model(monkeypatch, capsys):
    chrome = load_chrome(monkeypatch)
    monkeypatch.setattr("sys.argv", ["ph_chrome.py", "nebula", "pause"])
    with pytest.raises(SystemExit):
        chrome.main()
    assert "--ws" in capsys.readouterr().err


def test_launcher_display_override_reaches_chrome(monkeypatch, tmp_path):
    chrome = load_chrome(monkeypatch)
    monkeypatch.setenv("NIM_INSTANCE", "display-test")
    monkeypatch.setenv("NIM_INSTANCE_DIR", str(tmp_path))
    monkeypatch.setenv("NIM_PH_CHROME_PROFILE", str(tmp_path / "chrome-profile"))
    monkeypatch.setenv("NIM_DISPLAY", ":99")
    monkeypatch.setenv("NIM_XAUTHORITY", str(tmp_path / "Xauthority"))
    monkeypatch.setenv("DISPLAY", ":0")
    monkeypatch.setattr(chrome, "DATA_DIR", tmp_path)
    monkeypatch.setattr(chrome, "PROFILE_DIR", tmp_path / "chrome-profile")
    monkeypatch.setattr(chrome, "PID_FILE", tmp_path / "ph-chrome.pid")
    monkeypatch.setattr(chrome, "LOG_FILE", tmp_path / "chrome.log")

    launched = {}

    class FakeProcess:
        pid = 4321

    def fake_popen(cmd, **kwargs):
        launched["cmd"] = cmd
        launched["env"] = kwargs["env"]
        return FakeProcess()

    monkeypatch.setattr(chrome.subprocess, "Popen", fake_popen)
    chrome.launch_chrome()
    assert launched["env"]["DISPLAY"] == ":99"
    assert launched["env"]["XAUTHORITY"] == str(tmp_path / "Xauthority")


def test_launcher_direct_mode_uses_no_proxy_server(monkeypatch, tmp_path):
    monkeypatch.setenv("NIM_PH_PROXY", "direct")
    monkeypatch.setenv("NIM_INSTANCE", "direct-test")
    monkeypatch.setenv("NIM_INSTANCE_DIR", str(tmp_path))
    monkeypatch.setenv("NIM_PH_CHROME_PROFILE", str(tmp_path / "chrome-profile"))
    monkeypatch.setenv("HTTP_PROXY", "http://stale.proxy:7897")
    monkeypatch.setenv("HTTPS_PROXY", "http://stale.proxy:7897")
    chrome = load_chrome(monkeypatch)
    monkeypatch.setattr(chrome, "DATA_DIR", tmp_path)
    monkeypatch.setattr(chrome, "PROFILE_DIR", tmp_path / "chrome-profile")
    monkeypatch.setattr(chrome, "PID_FILE", tmp_path / "ph-chrome.pid")
    monkeypatch.setattr(chrome, "LOG_FILE", tmp_path / "chrome.log")

    launched = {}

    class FakeProcess:
        pid = 4321

    def fake_popen(cmd, **kwargs):
        launched["cmd"] = cmd
        launched["env"] = kwargs["env"]
        return FakeProcess()

    monkeypatch.setattr(chrome.subprocess, "Popen", fake_popen)
    chrome.launch_chrome()
    assert chrome.DIRECT is True
    assert "--no-proxy-server" in launched["cmd"]
    assert not any(arg.startswith("--proxy-server=") for arg in launched["cmd"])
    assert "HTTP_PROXY" not in launched["env"]
    assert "HTTPS_PROXY" not in launched["env"]


@pytest.mark.asyncio
async def test_model_owner_is_not_hardcoded_to_kimi():
    backend = PlaygroundBackend(
        Config(public_model=PLAYGROUND_MODELS[2].public_id),
        broker=None,
        upstream=None,
    )
    assert (await backend.models())[0]["owned_by"] == "stepfun-ai"


def test_cmd_start_clears_stale_ws_file_before_waiting(monkeypatch, tmp_path):
    """A previous boot's ph-chrome.ws must never satisfy the wrapper's wait."""
    chrome = load_chrome(monkeypatch)
    ws_file = tmp_path / "ph-chrome.ws"
    ws_file.write_text("ws://127.0.0.1:9999/devtools/browser/stale-uuid\n")
    state_file = tmp_path / "ph-chrome.json"
    state_file.write_text("{}\n")
    monkeypatch.setattr(chrome, "WS_FILE", ws_file)
    monkeypatch.setattr(chrome, "STATE_FILE", state_file)
    monkeypatch.setattr(chrome, "PID_FILE", tmp_path / "ph-chrome.pid")
    monkeypatch.setattr(chrome, "check_proxy_listener", lambda: None)
    monkeypatch.setattr(chrome, "chrome_pids", lambda: [])
    monkeypatch.setattr(chrome, "launch_chrome", lambda: None)
    monkeypatch.setattr(chrome, "wait_for_ws", lambda timeout=30.0: "ws://fresh-uuid")

    async def fake_ensure_tabs(ws_url):
        assert ws_url == "ws://fresh-uuid"
        return []

    monkeypatch.setattr(chrome, "ensure_tabs", fake_ensure_tabs)

    chrome.cmd_start()

    assert ws_file.read_text().strip() == "ws://fresh-uuid"
    assert state_file.exists()


def test_recreate_tabs_closes_stuck_and_recreates_in_fresh_context(
    monkeypatch, tmp_path,
):
    chrome = load_chrome(monkeypatch)
    model = PLAYGROUND_MODELS[2]
    monkeypatch.setattr(chrome, "enabled_models", lambda: [model])
    monkeypatch.setattr(
        chrome, "ws_url_from_marker", lambda: "ws://127.0.0.1:9999/devtools/browser/x",
    )

    class FakeCDP:
        def __init__(self):
            self.closed: list[str] = []
            self.created = None

        async def connect(self):
            pass

        async def send(self, method, params=None, *, session_id=None):
            if method == "Page.enable":
                return {}
            if method == "Page.addScriptToEvaluateOnNewDocument":
                return {"identifier": "early"}
            if method == "Page.navigate":
                return {}
            if method == "Target.getTargets":
                if self.created:
                    return {"targetInfos": [
                        {"targetId": "fresh", "type": "page", "url": model.page_url},
                    ]}
                if self.closed:
                    return {"targetInfos": []}
                return {"targetInfos": [
                    {"targetId": "stuck", "type": "page", "url": model.page_url},
                ]}
            if method == "Target.closeTarget":
                self.closed.append(params["targetId"])
                return {}
            if method == "Target.createBrowserContext":
                return {"browserContextId": "fresh-context"}
            if method == "Target.createTarget":
                self.created = params
                return {"targetId": "fresh"}
            raise AssertionError(method)

        async def attach(self, target_id):
            return target_id

        async def evaluate(self, session_id, expression, **kwargs):
            return {"hcaptcha": "object", "widget": True}

        async def close(self):
            pass

    cdp = FakeCDP()
    monkeypatch.setattr(chrome, "CDPClient", lambda *args, **kwargs: cdp)

    chrome.cmd_recreate_tabs()

    assert cdp.closed == ["stuck"]
    assert cdp.created == {
        "url": "about:blank",
        "browserContextId": "fresh-context",
        "background": False,
    }


@pytest.mark.asyncio
async def test_heal_tabs_keeps_ready_tab_and_rebuilds_stuck_one(monkeypatch):
    chrome = load_chrome(monkeypatch)
    ready_model, stuck_model = PLAYGROUND_MODELS[0], PLAYGROUND_MODELS[2]
    monkeypatch.setattr(chrome, "enabled_models", lambda: [ready_model, stuck_model])

    class FakeCDP:
        def __init__(self):
            self.targets = [
                {"targetId": "ready-kimi", "type": "page", "url": ready_model.page_url},
                {"targetId": "stuck-step", "type": "page", "url": stuck_model.page_url},
            ]
            self.closed = []
            self.created = None

        async def connect(self):
            pass

        async def send(self, method, params=None, *, session_id=None):
            if method == "Page.enable":
                return {}
            if method == "Page.addScriptToEvaluateOnNewDocument":
                return {"identifier": "early"}
            if method == "Page.navigate":
                return {}
            if method == "Target.getTargets":
                return {"targetInfos": list(self.targets)}
            if method == "Target.closeTarget":
                self.closed.append(params["targetId"])
                self.targets = [
                    t for t in self.targets if t["targetId"] != params["targetId"]
                ]
                return {}
            if method == "Target.createBrowserContext":
                return {"browserContextId": "heal-context"}
            if method == "Target.createTarget":
                self.created = params
                self.targets.append({
                    "targetId": "fresh-step", "type": "page",
                    "url": stuck_model.page_url,
                })
                return {"targetId": "fresh-step"}
            raise AssertionError(method)

        async def attach(self, target_id):
            return target_id

        async def evaluate(self, session_id, expression, **kwargs):
            if session_id == "stuck-step":
                return {"hcaptcha": "undefined", "widget": False}
            return {"hcaptcha": "object", "widget": True}

        async def close(self):
            pass

    cdp = FakeCDP()
    monkeypatch.setattr(chrome, "CDPClient", lambda *args, **kwargs: cdp)

    results = await chrome._heal_tabs("ws://test")

    assert cdp.closed == ["stuck-step"]
    assert cdp.created == {
        "url": "about:blank",
        "browserContextId": "heal-context",
        "background": False,
    }
    assert [(r["model"], r["healed"]) for r in results] == [
        (ready_model.public_id, False),
        (stuck_model.public_id, True),
    ]


def test_controller_managed_empty_page_list_is_authoritative(
    tmp_path, monkeypatch,
) -> None:
    node = tmp_path / "node"
    node.mkdir()
    (node / "playground-models.json").write_text(
        '{"version": 1, "managed": true, "models": []}',
        encoding="utf-8",
    )
    monkeypatch.setenv("NIM_INSTANCE_DIR", str(node))
    monkeypatch.setenv("NIM_PLAYGROUND_PAGES", ",".join(
        m.public_id for m in PLAYGROUND_MODELS
    ))
    chrome = load_chrome(monkeypatch)
    assert chrome.managed_page_list() is True
    assert chrome.enabled_models() == []


def test_inkling_playground_registration_is_disabled_until_rollout() -> None:
    model = model_by_public_id("playground/thinkingmachines/inkling-2-small")
    assert model is not None
    assert model.instance_slug == "inkling-2-small"
    assert model.page_url == (
        "https://build.nvidia.com/thinkingmachines/inkling-2-small/playground"
    )
    assert model.page_url_substr == (
        "build.nvidia.com/thinkingmachines/inkling-2-small"
    )
    assert model.buildapi_url == (
        "https://buildapi.ngc.nvidia.com/v2/predict/models/"
        "qc69jvmznzxy/inkling-2-small"
    )
    assert model.function_id == "97c53807-9719-4603-83df-0c02300c98c5"
    assert model.upstream_model == "thinkingmachines/inkling-2-small"
    assert model.enabled is False
