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
    assert (await p.control(None))["items"][0]["status"] == "未知"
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
        window = (await c.get(path + "?window=172800")).json()
        assert window["metrics"]["requests_window"] == 2
        assert window["items"][0]["metrics"]["attempts"] == 2
        assert (await c.get(path + "?window=9")).status_code == 400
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
    router._probe_snapshot = lambda: {
        m: {"status": "healthy"} for m in router.available
    }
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
        result = await client.post(
            "/v1/chat/completions", json={**BODY, "stream": True}
        )
    assert result.status_code == 499
    assert router.calls == [A] and router.closed == 1
    assert proxy.health[NAME, A].failures == 0
    assert proxy.stats[NAME, None].retries == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("late", ["ok", 503])
async def test_old_attempt_cannot_reset_or_extend_new_breaker(late):
    r = Router("wait", 503, "backup", "backup")
    p = await setup(r, failure_threshold=1)
    original = r.proxy_chat

    async def delayed(body, **kw):
        if r.results and r.results[0] == "wait":
            r.results.pop(0)
            r.entered.set()
            await r.gate.wait()
            r.results.insert(0, late)
        return await original(body, **kw)

    r.proxy_chat = delayed
    old = asyncio.create_task(p.chat(BODY))
    await asyncio.wait_for(r.entered.wait(), 1)
    await p.chat(BODY)
    until = p.health[NAME, A].until
    r.gate.set()
    await old
    assert p.stats[NAME, A].trips == 1
    assert p.health[NAME, A].until == until and until > time.monotonic()
    await p.chat(BODY)
    assert r.calls[-1] == B


@pytest.mark.asyncio
async def test_committed_half_open_error_reopens_without_switch():
    r = Router(503, "backup")
    p = await setup(r, failure_threshold=1)
    await p.chat(BODY)
    h = p.health[NAME, A]
    h.until = time.monotonic() - 1

    async def failed_stream(body, **kw):
        r.calls.append(body["model"])

        async def chunks():
            yield encode({"choices": [{"delta": {"content": "partial"}}]})
            yield encode({"error": {"status": 429}})

        return StreamingResponse(chunks())

    r.proxy_chat = failed_stream
    result = await p.chat({**BODY, "stream": True})
    output = b"".join([x async for x in result.body_iterator])
    assert b"partial" in output and b"error" in output
    assert h.remaining() > 0 and r.calls == [A, B, A]


@pytest.mark.asyncio
@pytest.mark.parametrize("include", [True, False])
async def test_proxy_internal_usage_with_optional_stream_visibility(include):
    r = Router()
    p = await setup(r)
    result = await p.chat(
        {**BODY, "stream": True, "stream_options": {"include_usage": include}}
    )
    output = b"".join([x async for x in result.body_iterator])
    assert r.bodies[0]["stream_options"]["include_usage"]
    assert (b'"usage"' in output) == include
    assert p.stats[NAME, None].tokens == result.proxy_usage["total_tokens"] == 5


@pytest.mark.asyncio
async def test_manual_probe_does_not_change_nim_account_affinity(tmp_path):
    from nim_openai.nim_pool import NimKeyPool
    from nim_openai.router import RouterBackend

    cfg = Config(
        router_instances_dir=str(tmp_path),
        router_api_keys_file=str(tmp_path / "unused"),
    )
    backend = RouterBackend(cfg)
    pool = backend.nim_pool = NimKeyPool(cfg, ["fake"], models=[A])

    async def upstream(request):
        return httpx.Response(
            200,
            content=encode({"choices": [{"delta": {"content": "ok"}}]})
            + b"data: [DONE]\n\n",
        )

    pool._client = httpx.AsyncClient(transport=httpx.MockTransport(upstream))
    try:
        proxy = ModelProxy(backend)
        for _ in range(2):
            await proxy.control(
                {"action": "test", "config": {"id": NAME, "targets": [{"model": A}]}}
            )
        assert not pool._affinity and pool.snapshot()["routes_total"] == 0
    finally:
        await backend.close()


@pytest.mark.asyncio
async def test_disconnect_after_proxy_primed_closes_undelivered_route(monkeypatch):
    from starlette.requests import Request

    router = Router()
    app = create_app(Config(), backend=router)
    proxy = app.state.model_proxy
    await proxy.control({"action": "save", "config": config()})

    async def disconnect_after_first_token(request):
        await asyncio.sleep(0)
        assert router.calls == [A]
        return True

    monkeypatch.setattr(Request, "is_disconnected", disconnect_after_first_token)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://localhost"
    ) as client:
        response = await client.post(
            "/v1/chat/completions", json={**BODY, "stream": True}
        )
    assert response.status_code == 499
    assert router.closed == 1
    assert proxy.health[NAME, A].failures == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("abort_on", ["http.response.start", "http.response.body"])
async def test_proxy_send_disconnect_releases_metrics_and_upstream(abort_on):
    from starlette.requests import ClientDisconnect

    router = Router()
    app = create_app(Config(), backend=router)
    await app.state.model_proxy.control({"action": "save", "config": config()})
    scope = {
        "type": "http",
        "asgi": {"spec_version": "2.4"},
        "method": "POST",
        "path": "/v1/chat/completions",
        "query_string": b"",
        "headers": [],
    }
    incoming = asyncio.Queue()
    incoming.put_nowait(
        {
            "type": "http.request",
            "body": json.dumps({**BODY, "stream": True}).encode(),
        }
    )

    async def send(event):
        if event["type"] == abort_on:
            raise OSError("client disconnected")

    with pytest.raises(ClientDisconnect):
        await app(scope, incoming.get, send)
    stats = app.state.metrics.snapshot()
    assert stats["active_requests"] == stats["active_streams"] == 0
    assert router.closed == 1


@pytest.mark.asyncio
async def test_proxy_window_attempts_and_recovery(tmp_path):
    path = tmp_path / "state.json"
    r = Router(503, 503, "ok", "ok")
    p = await setup(r, path, max_retries=1, failure_threshold=2)
    await p.chat(BODY)
    data = await p.dashboard(300)
    item = data["items"][0]
    m = item["metrics"]
    assert data["metrics"] == m
    assert m["requests_window"] == m["successes"] == m["backup_rate"] == 1
    assert m["attempts"] == m["amplification"] == 3
    assert m["trips"] == m["retries"] == m["switches"] == m["switch_rate"] == 1
    assert m["retry_rate"] == m["errors_window"] == 0
    a, b = [row["metrics"] for row in item["rows"]]
    assert a["errors_window"] == a["requests_window"] == 2
    assert a["retry_rate"] == 0 and a["ttft_ms"] is None
    assert b["switch_rate"] == b["requests_window"] == 1
    assert m["ttft_ms"] >= b["ttft_ms"]
    assert m["cache_rate"] is None and m["recovery_s"] is None
    p.health[NAME, A].until = time.monotonic() - 1
    await p.chat(BODY)
    p.history.close()
    restored = ModelProxy(r, path)
    m = (await restored.dashboard(172800))["metrics"]
    assert m["requests_window"] == 2 and m["primary_rate"] == 0.5
    assert m["recovery_s"] > 0 and m["inflight"] == 0
    restored.history.close()


@pytest.mark.asyncio
async def test_proxy_inflight_and_cancellation():
    r = Router("wait")
    p = await setup(r)
    task = asyncio.create_task(p.chat(BODY))
    await asyncio.wait_for(r.entered.wait(), 1)
    data = await p.dashboard(60)
    assert data["metrics"]["inflight"] == 1
    assert data["items"][0]["rows"][0]["metrics"]["inflight"] == 1
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    m = (await p.dashboard(60))["metrics"]
    assert m["inflight"] == m["errors_window"] == 0
    assert m["cancelled"] == 1 and m["success_rate"] is None


@pytest.mark.asyncio
async def test_proxy_rolling_usage_and_expiry(monkeypatch):
    from types import SimpleNamespace

    from nim_openai import proxy_metrics

    now = 600000
    monkeypatch.setattr(proxy_metrics, "time", SimpleNamespace(time=lambda: now))
    history = proxy_metrics.ProxyHistory(None)
    sample = history.begin(NAME)
    sample.token(1)
    sample.usage(
        {
            "prompt_tokens": 10,
            "completion_tokens": 20,
            "prompt_tokens_details": {"cached_tokens": 4},
        }
    )
    now += 3
    assert (await history.window(1))[NAME, ""]["inflight"] == 1
    history.finish(sample, "ok")
    extra = history.begin(NAME)
    extra.usage({"prompt_tokens": 100})
    history.finish(extra, "ok")
    m = (await history.window(10))["", ""]
    assert m["cache_rate"] == 0.4
    assert m["tokens_window"] == {"input": 110, "output": 20}
    assert m["ttft_ms"] == 1000 and m["tps_window"] == 2
    assert [v for _, v in m["series"]["tps"]] == [10, 10, 0]
    now += 60
    assert not await history.window(60)
    assert (await history.window(172800))["", ""]["requests_window"] == 2
    now += 172800
    assert not await history.window(172800)
    history.close()


@pytest.mark.asyncio
async def test_runtime_missing_target_skipped_until_catalog_returns():
    router = Router(404, "ok", "ok", "ok", "ok")
    proxy = await setup(router)
    await proxy.chat(BODY)
    await proxy.chat(BODY)
    assert router.calls == [A, B, B]
    item = (await proxy.control(None))["items"][0]
    assert item["rows"][0]["status"] == "目标不存在"
    assert item["stats"]["trips"] == item["rows"][0]["failures"] == 0
    router.available = [B]
    await proxy.chat(BODY)
    router.available = [A, B]
    await proxy.chat(BODY)
    assert router.calls == [A, B, B, B, A]


@pytest.mark.asyncio
async def test_runtime_404_rechecks_stale_catalog_after_cooldown():
    router = Router(404, "ok", "ok")
    proxy = await setup(router)
    await proxy.chat(BODY)
    health = proxy.health[NAME, A]
    health.until = time.monotonic() - 1
    await proxy.chat(BODY)
    assert router.calls == [A, B, A]
    assert not health.missing and not health.until


@pytest.mark.asyncio
async def test_proxy_test_honours_cooldown_but_single_target_is_independent():
    router = Router(503, "ok", "ok", "ok")
    proxy = await setup(router, failure_threshold=1)
    await proxy.chat(BODY)
    health = proxy.health[NAME, A]
    before = (health.failures, health.until, health.generation)
    test = {"action": "test", "original": NAME, "config": config()}
    assert (await proxy.control(test))["target"] == B
    test["single_target"] = True
    test["config"]["targets"] = [{"model": A}]
    assert (await proxy.control(test))["target"] == A
    assert router.calls == [A, B, B, A]
    assert before == (health.failures, health.until, health.generation)
    assert (await proxy.dashboard(300))["metrics"]["requests_window"] == 1
