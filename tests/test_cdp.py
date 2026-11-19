from __future__ import annotations

import asyncio
import json

import pytest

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
