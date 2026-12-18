import asyncio
import json
import time

import httpx
import pytest
from starlette.responses import StreamingResponse

from nim_openai.config import Config
from nim_openai.errors import OpenAIError
from nim_openai.model_proxy import ModelProxy, encode
from nim_openai.server import create_app

NAME = "proxied/team/a"
A, B = "nim/a", "playground/b@node"
BODY = {"model": NAME, "messages": [{"role": "user", "content": "hi"}]}


class Router:
    is_router = True

    def __init__(self, *results):
        self.results = list(results)
        self.calls = []
        self.bodies = []
        self.available = [A, B]
        self.gate = asyncio.Event()
        self.entered = asyncio.Event()
        self.closed = 0

    async def models(self):
        return [{"id": n} for n in self.available]

    async def proxy_chat(self, body, **kwargs):
        self.calls.append(body["model"])
        self.bodies.append(body)
        result = self.results.pop(0) if self.results else "ok"
        if isinstance(result, int):
            raise OpenAIError("failed", status_code=result)

        async def stream():
            try:
                yield b": heartbeat\r\n\r\n"
                yield encode({"choices": [{"delta": {"role": "assistant"}}]})
                if result == "wait":
                    self.entered.set()
                    await self.gate.wait()
                delta = result if isinstance(result, dict) else {"content": result}
                chunk = encode({"model": body["model"], "choices": [{"delta": delta}]})
                yield chunk[:12]
                yield chunk[12:]
                if result == "broken":
                    return
                if result == "slow":
                    await asyncio.sleep(0.03)
                yield (
                    encode(
                        {
                            "choices": [],
                            "usage": {"total_tokens": 5, "completion_tokens": 1},
                        }
                    )
                    + b"data: [DONE]\n\n"
                )
            finally:
                self.closed += 1

        return StreamingResponse(stream())


def config(**opts):
    return {
        "id": NAME,
        "targets": [{"model": A, "retry_interval_seconds": 0, **opts}, {"model": B}],
    }


async def setup(router, path=None, **opts):
    p = ModelProxy(router, path)
    await p.control({"action": "save", "config": config(**opts)})
    return p


@pytest.mark.asyncio
async def test_config_and_restart(tmp_path):
    r = Router(503, 503)
    path = tmp_path / "proxy.json"
    p = await setup(r, path)
    for change in (
        {},
        {"id": "proxied/x@y"},
        {"targets": [{"model": A}] * 2},
        {"targets": [{"model": NAME}]},
        {"targets": [{"model": "external"}]},
    ):
        with pytest.raises(ValueError):
            await p.control({"action": "save", "config": {**config(), **change}})
    await p.chat(BODY)
    assert p.health[NAME, A].failures == 2
    assert p.stats[NAME, None].tokens == 5
    await p.control(
        {
            "action": "save",
            "original": NAME,
            "config": {**config(), "targets": config()["targets"][::-1]},
        }
    )
    assert p.health[NAME, A].failures == 2
    p = ModelProxy(r, path)
    assert not p.health and p.stats[NAME, None].requests == 1
    r.available = [A]
    assert (await p.control(None))["items"][0]["status"] == "降级"
    await p.chat(BODY)
    assert r.calls[-1] == A
    await p.control({"action": "delete", "original": NAME})
    assert not ModelProxy(r, path).entries()


@pytest.mark.asyncio
async def test_retries_and_half_open():
    r = Router(429, 503, "ok", 502, "ok", "wait")
    p = await setup(r)
    await p.chat(BODY)
    await p.chat(BODY)
    assert r.calls == [A, A, B, A, B]
    h = p.health[NAME, A]
    assert h.failures == 3 and h.remaining()
    h.until = time.monotonic() - 1
    trial = asyncio.create_task(p.chat(BODY))
    await asyncio.wait_for(r.entered.wait(), 1)
    await p.chat(BODY)
    assert r.calls[-2:] == [A, B]
    r.gate.set()
    await trial
    assert not h.failures and not h.probing
    assert p.stats[NAME, None].retries == 1
    for state in p.health.values():
        state.until = time.monotonic() + 10
    with pytest.raises(OpenAIError) as err:
        await p.chat(BODY)
    assert err.value.status_code == 503 and err.value.headers["Retry-After"]


@pytest.mark.asyncio
@pytest.mark.parametrize("code", [401, 403, 404, 400, 422])
async def test_no_retry(code):
    r = Router(code)
    p = await setup(r)
    if code in (400, 422):
        with pytest.raises(OpenAIError) as err:
            await p.chat(BODY)
        assert err.value.status_code == code and r.calls == [A]
    else:
        await p.chat(BODY)
        assert r.calls == [A, B]
    assert p.health[NAME, A].failures == 0


@pytest.mark.asyncio
async def test_stream_interrupt_empty_and_refusal():
    r = Router("", {"refusal": "declined"}, "broken")
    p = await setup(r)
    assert (
        json.loads((await p.chat(BODY)).body)["choices"][0]["message"]["refusal"]
        == "declined"
    )
    response = await p.chat({**BODY, "stream": True})
    output = b"".join([x async for x in response.body_iterator])
    assert b"broken" in output and b"error" in output and A.encode() not in output
    assert r.calls == [A, A, A] and r.closed == 3


@pytest.mark.asyncio
async def test_budget_and_cancel():
    r = Router("wait", "slow", "wait")
    p = await setup(r)
    p.aliases[NAME].wait_budget_seconds = 0.01
    with pytest.raises(OpenAIError) as err:
        await p.chat(BODY)
    assert err.value.status_code == 504 and not p.health[NAME, A].failures
    await p.chat(BODY)
    r.entered.clear()
    task = asyncio.create_task(p.chat(BODY))
    await r.entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert r.closed == 3 and r.calls == [A] * 3


@pytest.mark.asyncio
async def test_api():
    r = Router()
    app = create_app(Config(), backend=r)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://localhost"
    ) as c:
        path = "/control/model-proxy"
        data = {"action": "save", "config": config()}
        assert (
            await c.post(path, json=data, headers={"origin": "https://example.org"})
        ).status_code == 403
        assert (await c.post(path, json=data)).status_code == 200
        assert (await c.get("/v1/models")).json()["data"][-1]["id"] == NAME
        for stream in [False, True]:
            result = await c.post(
                "/v1/chat/completions", json={**BODY, "stream": stream}
            )
            assert (
                result.status_code == 200
                and NAME in result.text
                and A not in result.text
            )
        test = await c.post(path, json={"action": "test", "config": config()})
        assert test.json()["target"] == A
        assert (await c.get(path)).json()["items"][0]["stats"]["requests"] == 2


@pytest.mark.asyncio
async def test_isolated_breakers_and_inflight_edit():
    r = Router(503, "ok", "wait")
    p = await setup(r, max_retries=0, failure_threshold=1)
    other = "proxied/second"
    await p.control({"action": "save", "config": {**config(), "id": other}})
    await p.chat(BODY)
    task = asyncio.create_task(p.chat({**BODY, "model": other}))
    await asyncio.wait_for(r.entered.wait(), 1)
    await p.control(
        {
            "action": "save",
            "original": other,
            "config": {**config(), "id": other, "enabled": False},
        }
    )
    r.gate.set()
    assert json.loads((await task).body)["model"] == other
    assert r.calls == [A, B, A] and p.health[NAME, A].remaining() > 0
    assert [item["id"] for item in p.entries()] == [NAME]
    with pytest.raises(OpenAIError) as err:
        await p.chat({**BODY, "model": other})
    assert err.value.status_code == 404
    await p.control({"action": "reset", "original": NAME, "model": A})
    await p.chat(BODY)
    assert r.calls[-1] == A


@pytest.mark.asyncio
async def test_target_timeout_no_budget():
    r = Router("wait", "ok")
    p = await setup(r, max_retries=0, first_response_timeout_seconds=0.01)
    p.aliases[NAME].wait_budget_seconds = 0
    await p.chat(BODY)
    assert r.calls == [A, B] and p.health[NAME, A].failures == 1
    assert r.closed == 2


@pytest.mark.asyncio
async def test_reasoning_tools_and_parameter_passthrough():
    tool = {
        "index": 0,
        "id": "call-1",
        "type": "function",
        "function": {"name": "lookup", "arguments": "{}"},
    }
    r = Router({"reasoning": "thinking"}, {"tool_calls": [tool]})
    p = await setup(r)
    first = await p.chat({**BODY, "temperature": 0.25})
    assert (
        json.loads(first.body)["choices"][0]["message"]["reasoning_content"]
        == "thinking"
    )
    second = await p.chat(BODY)
    assert (
        json.loads(second.body)["choices"][0]["message"]["tool_calls"][0]["id"]
        == "call-1"
    )
    assert r.calls == [A, A] and r.bodies[0]["temperature"] == 0.25


@pytest.mark.asyncio
async def test_failed_recovery_and_disabled_target():
    r = Router(503, "ok", 503, "ok")
    p = await setup(r, failure_threshold=1)
    await p.chat(BODY)
    h = p.health[NAME, A]
    h.until = time.monotonic() - 1
    await p.chat(BODY)
    assert h.remaining() and r.calls == [A, B, A, B]
    c = config()
    for t in c["targets"]:
        t["enabled"] = False
    snapshot = await p.control({"action": "save", "original": NAME, "config": c})
    assert snapshot["items"][0]["status"] == "不可用" and p.entries()
    with pytest.raises(OpenAIError) as err:
        await p.chat(BODY)
    assert err.value.status_code == 503 and len(r.calls) == 4


@pytest.mark.asyncio
async def test_dashboard_tracks_pool_limits_and_recovery_before_breaker_trips():
    from nim_openai.nim_pool import NimKeyPool

    router = Router()
    pool = router.nim_pool = NimKeyPool(Config(), ["one", "two"], models=[A])
    pinned = f"{A}@{pool.accounts[0]}"
    router.available.append(pinned)
    proxy = await setup(router)
    await proxy.control(
        {
            "action": "save",
            "config": {"id": "proxied/pinned", "targets": [{"model": pinned}]},
        }
    )
    pool._record_rate_limit(A, 0)
    auto, fixed = (await proxy.control(None))["items"]
    assert auto["status"] == "正常"
    assert fixed["status"] == "不可用"
    assert fixed["rows"][0]["status"] == "限流中"

    pool._record_rate_limit(A, 1)
    auto, fixed = (await proxy.control(None))["items"]
    assert auto["status"] == "降级"
    assert auto["rows"][0]["failures"] == 0
    assert auto["rows"][0]["status"] == "限流中"

    pool._record_success(A, 0)
    assert all(
        item["status"] == "正常" for item in (await proxy.control(None))["items"]
    )


@pytest.mark.asyncio
async def test_http_disconnect_settles_without_asgi_exception(monkeypatch):
    from starlette.requests import Request

    router = Router("wait")
    app = create_app(Config(), backend=router)
    proxy = app.state.model_proxy
    await proxy.control({"action": "save", "config": config()})

    async def disconnected(request):
        await asyncio.wait_for(router.entered.wait(), 1)
        return True

    monkeypatch.setattr(Request, "is_disconnected", disconnected)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://localhost"
    ) as client:
        result = await client.post("/v1/chat/completions", json={**BODY, "stream": True})
    assert result.status_code == 499
    assert router.calls == [A] and router.closed == 1
    assert proxy.health[NAME, A].failures == 0
    assert proxy.stats[NAME, None].retries == 0
