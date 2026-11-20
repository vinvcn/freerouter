from __future__ import annotations

import asyncio
import json

import pytest

import nim_openai.cdp as cdp_module
from nim_openai.cdp import CDPClient


class FakeSocket:
    def __init__(self, messages):
        self.messages = messages

    def __aiter__(self):
        return self

    async def __anext__(self):
        if not self.messages:
            raise StopAsyncIteration
        return self.messages.pop(0)


@pytest.mark.asyncio
async def test_events_reach_listener_without_touching_response_dispatch():
    client = CDPClient("ws://test")
    events = []
    response = asyncio.get_running_loop().create_future()
    response.set_result({"targetInfos": []})
    client._pending[1] = response
    client.add_event_listener(events.append)
    client._ws = FakeSocket([
        json.dumps({"method": "Runtime.exceptionThrown", "params": {"text": "boom"}}),
        json.dumps({"id": 1, "result": {"targetInfos": []}}),
    ])
    await client._recv_loop()
    assert [event["method"] for event in events] == ["Runtime.exceptionThrown"]
    assert response.result() == {"targetInfos": []}


@pytest.mark.asyncio
async def test_listener_failure_does_not_break_dispatch():
    client = CDPClient("ws://test")
    events = []

    async def failing(event):
        raise RuntimeError("observer")

    client.add_event_listener(failing)
    client.add_event_listener(events.append)
    client._ws = FakeSocket([
        json.dumps({"method": "Network.loadingFailed", "params": {"errorText": "ERR"}}),
    ])
    await client._recv_loop()
    assert len(events) == 1


@pytest.mark.asyncio
async def test_created_page_uses_persistent_dedicated_browser_context():
    client = CDPClient("ws://test")
    calls = []

    async def send(method, params=None, **kwargs):
        calls.append((method, params))
        if method == "Target.createBrowserContext":
            return {"browserContextId": "model-context"}
        if method == "Target.createTarget":
            return {"targetId": "model-page"}
        raise AssertionError(method)

    client.send = send
    assert await client.create_target("https://example.test") == "model-page"
    assert calls == [
        ("Target.createBrowserContext", {"disposeOnDetach": False}),
        ("Target.createTarget", {
            "url": "https://example.test",
            "browserContextId": "model-context",
            "background": True,
        }),
    ]


class _EndsImmediately:
    """Async iterator that yields nothing, like a closed WebSocket."""

    def __aiter__(self):
        return self

    async def __anext__(self):
        raise StopAsyncIteration


@pytest.mark.asyncio
async def test_connect_re_resolves_stale_browser_ws(monkeypatch):
    stale = "ws://127.0.0.1:9335/devtools/browser/old-uuid"
    fresh = "ws://127.0.0.1:9335/devtools/browser/new-uuid"
    opened: list[str] = []

    async def fake_connect(url, **kwargs):
        opened.append(url)
        if url == stale:
            raise RuntimeError("server rejected WebSocket connection: HTTP 404")
        return _EndsImmediately()

    monkeypatch.setattr(cdp_module.websockets, "connect", fake_connect)
    monkeypatch.setattr(cdp_module, "browser_ws_from_http", lambda url: fresh)

    client = CDPClient(stale)
    await client.connect()
    assert opened == [stale, fresh]
    assert client.ws_url == fresh


@pytest.mark.asyncio
async def test_connect_raises_when_resolution_yields_no_fresh_url(monkeypatch):
    stale = "ws://127.0.0.1:9335/devtools/browser/old-uuid"

    async def fake_connect(url, **kwargs):
        raise RuntimeError("server rejected WebSocket connection: HTTP 404")

    monkeypatch.setattr(cdp_module.websockets, "connect", fake_connect)
    monkeypatch.setattr(cdp_module, "browser_ws_from_http", lambda url: None)

    client = CDPClient(stale)
    with pytest.raises(RuntimeError, match="HTTP 404"):
        await client.connect()
    assert client._ws is None


@pytest.mark.asyncio
async def test_connect_keeps_url_when_resolution_returns_the_same(monkeypatch):
    stale = "ws://127.0.0.1:9335/devtools/browser/same-uuid"
    calls: list[str] = []

    async def fake_connect(url, **kwargs):
        calls.append(url)
        raise RuntimeError("server rejected WebSocket connection: HTTP 404")

    monkeypatch.setattr(cdp_module.websockets, "connect", fake_connect)
    monkeypatch.setattr(cdp_module, "browser_ws_from_http", lambda url: stale)

    client = CDPClient(stale)
    with pytest.raises(RuntimeError, match="HTTP 404"):
        await client.connect()
    # No pointless retry when /json/version reports the same (broken) URL.
    assert calls == [stale]
    assert client.ws_url == stale
