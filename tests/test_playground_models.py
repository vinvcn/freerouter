from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

from nim_openai.__main__ import build_parser
from nim_openai.backend import PlaygroundBackend
from nim_openai.config import Config
from nim_openai.models import PLAYGROUND_MODELS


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


def test_launcher_only_enables_verified_models(monkeypatch):
    chrome = load_chrome(monkeypatch)
    monkeypatch.setenv("NIM_PLAYGROUND_PAGES", ",".join(m.public_id for m in PLAYGROUND_MODELS))
    assert [m.public_id for m in chrome.enabled_models()] == [
        "playground/moonshotai/kimi-k3.1-pro",
        "playground/stepfun-ai/step-5-preview",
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
    result = await chrome._ensure_model_tab(cdp, model)
    assert result["target_id"] == "step"
    assert cdp.created == {
        "url": model.page_url,
        "browserContextId": "step-context",
        "background": False,
    }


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


@pytest.mark.asyncio
async def test_model_owner_is_not_hardcoded_to_kimi():
    backend = PlaygroundBackend(
        Config(public_model=PLAYGROUND_MODELS[2].public_id),
        broker=None,
        upstream=None,
    )
    assert (await backend.models())[0]["owned_by"] == "stepfun-ai"
