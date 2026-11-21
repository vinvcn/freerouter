from __future__ import annotations

from typing import Any

import httpx
import pytest

from nim_openai.config import Config
from nim_openai.errors import OpenAIError
from nim_openai.server import create_app


class FakeHandle:
    def __init__(self) -> None:
        self.closed = False
        self.usage = {
            "prompt_tokens": 3,
            "completion_tokens": 2,
            "total_tokens": 5,
        }

    async def chunks(self):
        yield {
            "id": "chatcmpl-test",
            "object": "chat.completion.chunk",
            "created": 1,
            "model": "playground/moonshotai/kimi-k3.1-pro",
            "choices": [
                {
                    "index": 0,
                    "delta": {"role": "assistant", "content": "Hel"},
                    "finish_reason": None,
                }
            ],
        }
        yield {
            "id": "chatcmpl-test",
            "object": "chat.completion.chunk",
            "created": 1,
            "model": "playground/moonshotai/kimi-k3.1-pro",
            "choices": [
                {
                    "index": 0,
                    "delta": {"content": "lo"},
                    "finish_reason": "stop",
                }
            ],
        }

    async def close(self) -> None:
        self.closed = True


class FakeBackend:
    def __init__(self, error: Exception | None = None) -> None:
        self.error = error
        self.handle: FakeHandle | None = None

    async def models(self) -> list[dict[str, Any]]:
        return [
            {
                "id": "playground/moonshotai/kimi-k3.1-pro",
                "object": "model",
                "created": 0,
                "owned_by": "moonshotai",
            }
        ]

    async def health(self) -> dict[str, Any]:
        return {"ok": True, "backend": "fake"}

    async def open_stream(self, req):
        if self.error:
            raise self.error
        self.handle = FakeHandle()
        return self.handle

    async def complete(self, req):
        return {
            "id": "chatcmpl-test",
            "object": "chat.completion",
            "created": 1,
            "model": req.model,
            "choices": [
                {
                    "index": 0,
                    "message": {"role": "assistant", "content": "Hello"},
                    "finish_reason": "stop",
                    "logprobs": None,
                }
            ],
            "usage": {
                "prompt_tokens": 3,
                "completion_tokens": 2,
                "total_tokens": 5,
            },
        }

    async def close(self) -> None:
        pass


def make_client(cfg: Config | None = None, backend: FakeBackend | None = None):
    cfg = cfg or Config()
    backend = backend or FakeBackend()
    app = create_app(cfg, backend=backend)
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
    ), backend


@pytest.mark.asyncio
async def test_models() -> None:
    client, _ = make_client()
    async with client:
        response = await client.get("/v1/models")
    assert response.status_code == 200
    assert response.json()["data"][0]["id"] == "playground/moonshotai/kimi-k3.1-pro"


@pytest.mark.asyncio
async def test_non_stream_completion() -> None:
    client, _ = make_client()
    async with client:
        response = await client.post(
            "/v1/chat/completions",
            json={
                "model": "playground/moonshotai/kimi-k3.1-pro",
                "messages": [{"role": "user", "content": "hi"}],
            },
        )
    assert response.status_code == 200
    body = response.json()
    assert body["object"] == "chat.completion"
    assert body["choices"][0]["message"]["content"] == "Hello"
    assert response.headers["x-request-id"].startswith("req-")


@pytest.mark.asyncio
async def test_stream_completion() -> None:
    client, backend = make_client()
    async with client:
        async with client.stream(
            "POST",
            "/v1/chat/completions",
            json={
                "model": "playground/moonshotai/kimi-k3.1-pro",
                "messages": [{"role": "user", "content": "hi"}],
                "stream": True,
            },
        ) as response:
            text = (await response.aread()).decode()
    assert response.status_code == 200
    assert "data: " in text
    assert text.endswith("data: [DONE]\n\n")
    assert backend.handle is not None and backend.handle.closed


@pytest.mark.asyncio
async def test_local_api_key() -> None:
    client, _ = make_client(Config(local_api_key="secret"))
    async with client:
        missing = await client.get("/v1/models")
        ok = await client.get(
            "/v1/models", headers={"Authorization": "Bearer secret"}
        )
    assert missing.status_code == 401
    assert ok.status_code == 200


@pytest.mark.asyncio
async def test_invalid_request() -> None:
    client, _ = make_client()
    async with client:
        response = await client.post(
            "/v1/chat/completions",
            json={"model": "playground/moonshotai/kimi-k3.1-pro", "messages": []},
        )
    assert response.status_code == 400
    assert response.json()["error"]["type"] == "invalid_request_error"


@pytest.mark.asyncio
async def test_unsupported_feature() -> None:
    client, _ = make_client()
    async with client:
        response = await client.post(
            "/v1/chat/completions",
            json={
                "model": "playground/moonshotai/kimi-k3.1-pro",
                "messages": [{"role": "user", "content": "hi"}],
                "response_format": {"type": "json_object"},
            },
        )
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "unsupported_feature"


@pytest.mark.asyncio
async def test_health() -> None:
    client, _ = make_client()
    async with client:
        response = await client.get("/healthz")
    assert response.status_code == 200
    assert response.json()["ok"] is True
    assert response.json()["proxy"] == "env"


@pytest.mark.asyncio
async def test_health_reports_explicit_proxy() -> None:
    client, _ = make_client(
        Config(proxy="http://127.0.0.1:17897")
    )
    async with client:
        response = await client.get("/healthz")
    assert response.status_code == 200
    assert response.json()["proxy"] == "http://127.0.0.1:17897"


@pytest.mark.asyncio
async def test_metrics_records_non_stream() -> None:
    client, _ = make_client()
    async with client:
        await client.post(
            "/v1/chat/completions",
            json={
                "model": "playground/moonshotai/kimi-k3.1-pro",
                "messages": [{"role": "user", "content": "hi"}],
            },
        )
        response = await client.get("/metrics")
    assert response.status_code == 200
    body = response.json()
    assert body["ok"] is True
    assert body["requests_total"] == 1
    assert body["active_streams"] == 0
    assert body["windows"]["req_60s"] == 1
    # FakeBackend.complete() reports 2 completion tokens.
    assert body["windows"]["tps_60s"] == pytest.approx(2 / 60, rel=1e-2)


@pytest.mark.asyncio
async def test_metrics_records_stream_incrementally() -> None:
    client, backend = make_client()
    async with client:
        async with client.stream(
            "POST",
            "/v1/chat/completions",
            json={
                "model": "playground/moonshotai/kimi-k3.1-pro",
                "messages": [{"role": "user", "content": "hi"}],
                "stream": True,
            },
        ) as resp:
            await resp.aread()
        response = await client.get("/metrics")
    assert backend.handle.closed is True
    body = response.json()
    assert body["requests_total"] == 1
    assert body["active_streams"] == 0
    # FakeHandle.usage (2 completion tokens) is picked up mid-stream.
    assert body["windows"]["tps_60s"] == pytest.approx(2 / 60, rel=1e-2)


@pytest.mark.asyncio
async def test_metrics_records_request_error() -> None:
    client, _ = make_client(backend=FakeBackend(error=OpenAIError("upstream down")))
    async with client:
        response = await client.post(
            "/v1/chat/completions",
            json={
                "model": "playground/moonshotai/kimi-k3.1-pro",
                "messages": [{"role": "user", "content": "hi"}],
                "stream": True,
            },
        )
        assert response.status_code >= 500
        metrics = await client.get("/metrics")
    body = metrics.json()
    assert body["requests_total"] == 1
    assert body["errors_total"] == 1
    assert body["windows"]["err_60s"] == 1
    assert body["last_error"] == "upstream down"


@pytest.mark.asyncio
async def test_control_probe_is_excluded_from_business_metrics() -> None:
    cfg = Config()
    backend = FakeBackend()
    app = create_app(cfg, backend=backend)
    client = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test",
    )
    payload = {
        "model": "playground/moonshotai/kimi-k3.1-pro",
        "messages": [{"role": "user", "content": "hi"}],
    }
    async with client:
        probe = await client.post(
            "/v1/chat/completions",
            json=payload,
            headers={"x-nim-control-probe": "1"},
        )
        normal = await client.post("/v1/chat/completions", json=payload)
    assert probe.status_code == 200
    assert normal.status_code == 200
    snapshot = app.state.metrics.snapshot()
    assert snapshot["requests_total"] == 1
    assert snapshot["errors_total"] == 0
    assert snapshot["active_requests"] == 0


@pytest.mark.asyncio
async def test_open_stream_failure_does_not_steal_active_stream_slot() -> None:
    cfg = Config()
    backend = FakeBackend(error=RuntimeError("open failed"))
    app = create_app(cfg, backend=backend)
    app.state.metrics.record_stream_start(counted=True)
    client = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test",
    )
    async with client:
        response = await client.post(
            "/v1/chat/completions",
            json={
                "model": "playground/moonshotai/kimi-k3.1-pro",
                "messages": [{"role": "user", "content": "hi"}],
                "stream": True,
            },
        )
    assert response.status_code == 500
    snapshot = app.state.metrics.snapshot()
    assert snapshot["active_streams"] == 1
    assert snapshot["active_requests"] == 0


class FakeRouterBackend(FakeBackend):
    is_router = True

    async def proxy_chat(self, body):
        from starlette.responses import JSONResponse

        return JSONResponse(
            {"error": {"message": "disabled", "code": "model_disabled"}},
            status_code=503,
        )


@pytest.mark.asyncio
async def test_router_non_stream_error_counts_as_error() -> None:
    app = create_app(Config(backend="router"), backend=FakeRouterBackend())
    client = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test",
    )
    async with client:
        response = await client.post(
            "/v1/chat/completions",
            json={
                "model": "playground/moonshotai/kimi-k3.1-pro",
                "messages": [{"role": "user", "content": "hi"}],
            },
        )
    assert response.status_code == 503
    snapshot = app.state.metrics.snapshot()
    assert snapshot["requests_total"] == 1
    assert snapshot["errors_total"] == 1
    assert "model_disabled" in (snapshot["last_error"] or "")
