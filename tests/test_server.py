from __future__ import annotations

import asyncio
import json
import re
import time
from typing import Any

import httpx
import pytest
from starlette.responses import JSONResponse, StreamingResponse

from nim_openai.config import Config
from nim_openai.errors import OpenAIError
from nim_openai.probe import probe_headers
from nim_openai.server import create_app


class FakeHandle:
    def __init__(self) -> None:
        self.closed = False
        self.timings = {
            "wake_ms": 12.0,
            "queue_ms": 0.5,
            "captcha_ms": 950.0,
            "upstream_headers_ms": 142514.0,
        }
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

    async def open_stream(self, req, **kwargs):
        if self.error:
            raise self.error
        self.handle = FakeHandle()
        return self.handle

    async def complete(self, req, *, timings=None):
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
    backend.app = app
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
async def test_health_reports_direct_egress() -> None:
    client, _ = make_client(Config(direct=True))
    async with client:
        response = await client.get("/healthz")
    assert response.status_code == 200
    assert response.json()["proxy"] == "direct"


@pytest.mark.asyncio
async def test_metrics_exposes_inflight_probe_stage_timings() -> None:
    app = create_app(Config(), backend=FakeBackend())
    app.state.probe_timings["req-probe"] = {
        "wake_ms": 12.0,
        "queue_ms": 0.5,
        "captcha_ms": 950.0,
        "upstream_wait_started_ts": time.time() - 2,
    }
    app.state.probe_timings["expired"] = {
        "wake_ms": 1.0,
        "_expires_ts": time.time() - 1,
    }
    client = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test",
    )
    async with client:
        response = await client.get("/metrics")
    stages = response.json()["probe_timings"]
    assert len(stages) == 1
    assert stages[0]["wake_ms"] == 12.0
    assert stages[0]["queue_ms"] == 0.5
    assert stages[0]["captcha_ms"] == 950.0
    assert stages[0]["upstream_headers_ms"] >= 1900
    assert "upstream_wait_started_ts" not in stages[0]


class QueueBackend(FakeBackend):
    def queue_snapshot(self) -> dict[str, Any]:
        return {
            "max_concurrency": 2,
            "in_use": 1,
            "free": 1,
            "queued": 3,
            "queue_waits_total": 4,
            "queue_wait_ms_avg": 120.0,
        }


@pytest.mark.asyncio
async def test_metrics_exposes_wrapper_queue_snapshot() -> None:
    client, _ = make_client(backend=QueueBackend())
    async with client:
        body = (await client.get("/metrics")).json()
    assert body["queue"]["queued"] == 3
    assert body["queue"]["max_concurrency"] == 2


@pytest.mark.asyncio
async def test_metrics_omits_queue_for_backends_without_it() -> None:
    client, _ = make_client()
    async with client:
        body = (await client.get("/metrics")).json()
    assert "queue" not in body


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
    assert body["ttft_samples_total"] == 0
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
            timings = json.loads(resp.headers["x-nim-timings"])
        response = await client.get("/metrics")
    assert backend.handle.closed is True
    assert timings == backend.handle.timings
    body = response.json()
    assert body["requests_total"] == 1
    assert body["active_streams"] == 0
    assert body["prompt_tokens_total"] == 3
    assert body["completion_tokens_total"] == 2
    assert body["windows"]["ptok_60s"] == 3
    # Final handle.usage closes the per-request sample without adding the
    # incrementally recorded completion tokens to the throughput window again.
    assert body["request_completion_tokens_total"] == 2
    assert body["request_duration_samples"] == 1
    assert body["request_gtps_samples"] == 1
    assert body["windows"]["tps_60s"] == pytest.approx(2 / 60, rel=1e-2)
    assert body["ttft_samples_total"] == 1
    assert body["ttft_ms_total"] >= 0
    assert body["windows"]["ttft_ms_avg_60s"] >= 0


@pytest.mark.asyncio
async def test_metrics_records_non_stream_reasoning_usage() -> None:
    class ReasoningBackend(FakeBackend):
        async def complete(self, req, *, timings=None):
            result = await super().complete(req)
            result["usage"] = {
                "prompt_tokens": 11,
                "completion_tokens": 8,
                "completion_tokens_details": {"reasoning_tokens": 3},
            }
            return result

    client, _ = make_client(backend=ReasoningBackend())
    async with client:
        await client.post(
            "/v1/chat/completions",
            json={
                "model": "playground/moonshotai/kimi-k3.1-pro",
                "messages": [{"role": "user", "content": "hi"}],
            },
        )
        body = (await client.get("/metrics")).json()
    assert body["prompt_tokens_total"] == 11
    assert body["completion_tokens_total"] == 8
    assert body["request_completion_tokens_total"] == 8
    assert body["request_duration_samples"] == 1
    assert body["windows"]["tps_60s_rtok"] == pytest.approx(3 / 60, rel=1e-2)


@pytest.mark.asyncio
async def test_non_stream_without_usage_is_not_a_zero_token_sample() -> None:
    class NoUsageBackend(FakeBackend):
        async def complete(self, req, *, timings=None):
            result = await super().complete(req)
            result.pop("usage")
            return result

    client, backend = make_client(backend=NoUsageBackend())
    async with client:
        await client.post(
            "/v1/chat/completions",
            json={
                "model": "playground/moonshotai/kimi-k3.1-pro",
                "messages": [{"role": "user", "content": "hi"}],
            },
        )
        snapshot = backend_metrics(backend)
    assert snapshot["request_duration_samples"] == 0
    assert snapshot["request_completion_tokens_total"] == 0
    assert snapshot["ttft_samples_total"] == 0


@pytest.mark.asyncio
async def test_stream_usage_updates_are_cumulative_and_counted_once() -> None:
    class ProgressiveHandle(FakeHandle):
        def __init__(self) -> None:
            super().__init__()
            self.usage = {"prompt_tokens": 7, "completion_tokens": 1}

        async def chunks(self):
            yield {
                "choices": [{"delta": {"reasoning_content": "think"}}],
            }
            self.usage = {
                "prompt_tokens": 7,
                "completion_tokens": 4,
                "completion_tokens_details": {"reasoning_tokens": 2},
            }
            yield {
                "choices": [{"delta": {"tool_calls": [{"index": 0}]}}],
            }
            self.usage = {
                "prompt_tokens": 7,
                "completion_tokens": 6,
                "completion_tokens_details": {"reasoning_tokens": 3},
            }
            yield {"choices": [{"delta": {"content": "done"}}]}

    class ProgressiveBackend(FakeBackend):
        async def open_stream(self, req, **kwargs):
            self.handle = ProgressiveHandle()
            return self.handle

    client, _ = make_client(backend=ProgressiveBackend())
    async with client:
        async with client.stream(
            "POST", "/v1/chat/completions",
            json={
                "model": "playground/moonshotai/kimi-k3.1-pro",
                "messages": [{"role": "user", "content": "hi"}],
                "stream": True,
            },
        ) as response:
            await response.aread()
        body = (await client.get("/metrics")).json()
    assert body["prompt_tokens_total"] == 7
    assert body["completion_tokens_total"] == 6
    assert body["request_completion_tokens_total"] == 6
    assert body["request_duration_samples"] == 1
    assert body["windows"]["ptok_60s"] == 7
    assert body["windows"]["tps_60s"] == pytest.approx(6 / 60, rel=1e-2)
    assert body["windows"]["tps_60s_rtok"] == pytest.approx(3 / 60, rel=1e-2)


class SuccessfulStreamingRouter(FakeBackend):
    is_router = True

    def __init__(self, chunks: list[bytes]) -> None:
        super().__init__()
        self.chunks = chunks

    async def proxy_chat(self, body, *, started=None, session=None, race_canary=False, request_id=None):
        async def original_stream():
            for chunk in self.chunks:
                yield chunk

        return StreamingResponse(original_stream(), media_type="text/event-stream")


def chat_payload() -> dict[str, Any]:
    return {
        "model": "playground/moonshotai/kimi-k3.1-pro",
        "messages": [{"role": "user", "content": "hi"}],
        "stream": True,
    }


async def read_stream(client: httpx.AsyncClient, **kwargs) -> str:
    async with client.stream("POST", "/v1/chat/completions", **kwargs) as response:
        assert response.status_code == 200
        return (await response.aread()).decode()


def backend_metrics(backend: FakeBackend) -> dict[str, Any]:
    return backend.app.state.metrics.snapshot()


@pytest.mark.asyncio
async def test_router_stream_usage_survives_split_crlf_events() -> None:
    chunks = [
        b'data: {"choices":[{"delta":{"reasoning_content":"think"}}]}\r',
        b'\n\r\n',
        b'data: {"choices":[{"delta":{"content":"answer"}}]}\r\n',
        b'\r\ndata: {"choices":[{"delta":{"tool_calls":[{"index":0}]}}]}\n\n',
        b'data: {"choices":[],"usage":{"prompt_tokens":13,"completion_tokens":9,',
        b'"completion_tokens_details":{"reasoning_tokens":4}}}\n\n',
        b"data: [DONE]\n\n",
    ]
    backend = SuccessfulStreamingRouter(chunks)
    client, _ = make_client(backend=backend)
    async with client:
        text = await read_stream(client, json=chat_payload())
        snapshot = backend_metrics(backend)

    assert text.endswith("data: [DONE]\n\n")
    assert snapshot["prompt_tokens_total"] == 13
    assert snapshot["completion_tokens_total"] == 9
    assert snapshot["request_completion_tokens_total"] == 9
    assert snapshot["request_duration_samples"] == 1
    assert snapshot["request_gtps_samples"] == 1
    assert snapshot["windows"]["ptok_60s"] == 13
    assert snapshot["windows"]["tps_60s"] == pytest.approx(9 / 60, rel=1e-2)
    assert snapshot["windows"]["tps_60s_rtok"] == pytest.approx(4 / 60, rel=1e-2)
    assert snapshot["ttft_samples_total"] == 1


@pytest.mark.asyncio
async def test_router_stream_usage_without_final_delimiter_is_recorded() -> None:
    backend = SuccessfulStreamingRouter([
        b'data: {"choices":[{"delta":{"content":"answer"}}]}\n\n',
        b'data: {"choices":[],"usage":{"prompt_tokens":5,"completion_tokens":3}}',
    ])
    client, _ = make_client(backend=backend)
    async with client:
        await read_stream(client, json=chat_payload())
        snapshot = backend_metrics(backend)
    assert snapshot["prompt_tokens_total"] == 5
    assert snapshot["completion_tokens_total"] == 3
    assert snapshot["request_completion_tokens_total"] == 3


@pytest.mark.asyncio
@pytest.mark.parametrize("usage", [
    None,
    {"prompt_tokens": 6},
])
async def test_stream_without_completion_usage_is_not_a_zero_token_sample(
    usage: dict[str, Any] | None,
) -> None:
    backend = SuccessfulStreamingRouter([
        b'data: {"choices":[{"delta":{"content":"answer"}}]}\n\n',
        b"data: [DONE]\n\n",
    ] if usage is None else [
        b'data: {"choices":[{"delta":{"content":"answer"}}]}\n\n',
        b'data: {"choices":[],"usage":{"prompt_tokens":6}}\n\n',
        b"data: [DONE]\n\n",
    ])
    client, _ = make_client(backend=backend)
    async with client:
        await read_stream(client, json=chat_payload())
        snapshot = backend_metrics(backend)
    assert snapshot["prompt_tokens_total"] == (6 if usage else 0)
    assert snapshot["completion_tokens_total"] == 0
    assert snapshot["request_duration_samples"] == 0
    assert snapshot["request_tps_samples"] == 0
    assert snapshot["request_gtps_samples"] == 0
    assert snapshot["request_completion_tokens_total"] == 0
    assert snapshot["active_requests"] == 0
    assert snapshot["active_streams"] == 0
    assert snapshot["errors_total"] == 0
    assert snapshot["ttft_samples_total"] == 1
    assert snapshot["windows"]["ttft_ms_avg_60s"] is not None


@pytest.mark.asyncio
async def test_router_stream_error_usage_is_not_a_success_sample() -> None:
    backend = SuccessfulStreamingRouter([
        b'data: {"choices":[{"delta":{"content":"partial"}}]}\n\n',
        b'data: {"error":{"message":"upstream broke"},'
        b'"usage":{"prompt_tokens":4,"completion_tokens":2}}\n\n',
    ])
    client, _ = make_client(backend=backend)
    async with client:
        await read_stream(client, json=chat_payload())
        snapshot = backend_metrics(backend)
    assert snapshot["errors_total"] == 1
    assert snapshot["request_duration_samples"] == 0
    assert snapshot["request_completion_tokens_total"] == 0
    assert snapshot["ttft_samples_total"] == 0
    assert "upstream broke" in (snapshot["last_error"] or "")


@pytest.mark.asyncio
async def test_ttft_excludes_failed_stream_after_first_token() -> None:
    class FailedHandle(FakeHandle):
        async def chunks(self):
            yield {
                "choices": [{"index": 0, "delta": {"content": "partial"}}],
            }
            raise RuntimeError("upstream broke")

    class FailedBackend(FakeBackend):
        async def open_stream(self, req, **kwargs):
            self.handle = FailedHandle()
            return self.handle

    app = create_app(Config(), backend=FailedBackend())
    client = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test",
    )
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
            await response.aread()
    metrics = app.state.metrics.snapshot()
    assert metrics["ttft_samples_total"] == 0
    assert metrics["windows"]["ttft_ms_avg_60s"] is None
    assert metrics["errors_total"] == 1


@pytest.mark.asyncio
async def test_metrics_counts_stream_when_received_not_when_headers_arrive() -> None:
    class SlowBackend(FakeBackend):
        is_router = True

        def routing_metrics(self) -> dict:
            return {}

        def __init__(self) -> None:
            super().__init__()
            self.slow_started = asyncio.Event()
            self.slow_release = asyncio.Event()

        async def proxy_chat(self, body, *, started=None, session=None, race_canary=False, request_id=None):
            async def stream():
                self.slow_started.set()
                await self.slow_release.wait()
                yield b"data: [DONE]\n\n"

            return StreamingResponse(stream(), media_type="text/event-stream")

    backend = SlowBackend()
    app = create_app(Config(), backend=backend)
    payload = json.dumps({
        "model": "playground/moonshotai/kimi-k3.1-pro",
        "messages": [{"role": "user", "content": "hi"}],
        "stream": True,
    }).encode()
    delivered = False

    async def receive():
        nonlocal delivered
        if delivered:
            return {"type": "http.disconnect"}
        delivered = True
        return {"type": "http.request", "body": payload}

    messages = []

    async def send(message):
        messages.append(message)

    scope = {
        "type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1",
        "method": "POST", "scheme": "http", "path": "/v1/chat/completions",
        "raw_path": b"/v1/chat/completions", "query_string": b"",
        "root_path": "", "headers": [(b"content-type", b"application/json")],
        "client": ("test", 123), "server": ("test", 80),
    }
    task = asyncio.create_task(app(scope, receive, send))
    await asyncio.wait_for(backend.slow_started.wait(), timeout=2)
    metrics = app.state.metrics.snapshot()
    assert metrics["requests_total"] == 1
    assert metrics["errors_total"] == 0
    assert metrics["active_streams"] == 1
    backend.slow_release.set()
    await asyncio.wait_for(task, timeout=2)
    metrics = app.state.metrics.snapshot()
    assert metrics["requests_total"] == 1
    assert metrics["errors_total"] == 0
    assert metrics["active_streams"] == 0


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
    assert body["ttft_samples_total"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize("timeout", [30, 250])
async def test_monitor_probe_is_excluded_from_business_metrics(
    stream: bool, timeout: int,
) -> None:
    client, _ = make_client(Config(
        nim_monitor_probe_key="probe-secret", nim_probe_timeout_s=timeout,
    ))
    body = {
        "model": "playground/moonshotai/kimi-k3.1-pro",
        "messages": [{"role": "user", "content": "probe"}],
        "stream": stream,
    }
    headers = probe_headers(
        "probe-secret", "internal-test-nonce", timeout=timeout,
    )
    async with client:
        if stream:
            async with client.stream(
                "POST", "/v1/chat/completions", json=body, headers=headers,
            ) as response:
                await response.aread()
        else:
            response = await client.post(
                "/v1/chat/completions", json=body, headers=headers,
            )
        assert response.status_code == 200
        metrics = (await client.get("/metrics")).json()
    assert metrics["requests_total"] == 0
    assert metrics["errors_total"] == 0
    assert metrics["prompt_tokens_total"] == 0
    assert metrics["completion_tokens_total"] == 0
    assert metrics["ttft_samples_total"] == 0
    assert metrics["windows"]["ttft_ms_avg_60s"] is None


@pytest.mark.asyncio
async def test_client_cannot_spoof_monitor_probe_metrics_bypass() -> None:
    client, _ = make_client()
    body = {
        "model": "playground/moonshotai/kimi-k3.1-pro",
        "messages": [{"role": "user", "content": "spoof"}],
    }
    async with client:
        response = await client.post(
            "/v1/chat/completions", json=body,
            headers={"x-nim-monitor-probe": "1"},
        )
        assert response.status_code == 200
        metrics = (await client.get("/metrics")).json()
    assert metrics["requests_total"] == 1
    assert metrics["completion_tokens_total"] == 2


class FakeRouterBackend(FakeBackend):
    is_router = True

    async def proxy_chat(self, body, *, started=None, session=None, race_canary=False, request_id=None):
        from starlette.responses import JSONResponse

        return JSONResponse(
            {"error": {"message": "disabled", "code": "model_disabled"}},
            status_code=503,
        )


def assert_cancelled_stream_not_completed(app) -> None:
    snapshot = app.state.metrics.snapshot()
    assert snapshot["requests_total"] == 1
    assert snapshot["active_requests"] == 0
    assert snapshot["active_streams"] == 0
    assert snapshot["errors_total"] == 0
    assert snapshot["last_error"] is None
    assert snapshot["windows"]["err_60s"] == 0
    assert snapshot["request_duration_samples"] == 0
    assert snapshot["request_gtps_samples"] == 0
    assert snapshot["ttft_samples_total"] == 0
    assert app.state.metrics.request_metric_events()["events"] == []


def cancellation_scope(payload: bytes) -> dict:
    return {
        "type": "http", "asgi": {"version": "3.0", "spec_version": "2.4"},
        "http_version": "1.1", "method": "POST", "scheme": "http",
        "path": "/v1/chat/completions", "raw_path": b"/v1/chat/completions",
        "query_string": b"", "root_path": "",
        "headers": [(b"content-type", b"application/json")],
        "client": ("test", 123), "server": ("test", 80),
    }


@pytest.mark.asyncio
async def test_cancelled_direct_stream_is_not_a_completed_request() -> None:
    app = create_app(Config(), backend=FakeBackend())
    payload = json.dumps({
        "model": "playground/moonshotai/kimi-k3.1-pro",
        "messages": [{"role": "user", "content": "hi"}], "stream": True,
    }).encode()
    sent_request = False
    bodies = 0

    async def receive():
        nonlocal sent_request
        if not sent_request:
            sent_request = True
            return {"type": "http.request", "body": payload}
        await asyncio.Event().wait()

    async def send(message):
        nonlocal bodies
        if message["type"] == "http.response.body":
            bodies += 1
            raise OSError("client disconnected")

    with pytest.raises(Exception):
        await app(cancellation_scope(payload), receive, send)
    for _ in range(3):
        await asyncio.sleep(0)
    assert bodies == 1
    assert app.state.backend.handle.closed
    assert_cancelled_stream_not_completed(app)


@pytest.mark.asyncio
async def test_cancelled_direct_stream_task_is_not_a_completed_request() -> None:
    app = create_app(Config(), backend=FakeBackend())
    payload = json.dumps({
        "model": "playground/moonshotai/kimi-k3.1-pro",
        "messages": [{"role": "user", "content": "hi"}], "stream": True,
    }).encode()
    sent_request = False
    bodies = 0
    first_body = asyncio.Event()

    async def receive():
        nonlocal sent_request
        if not sent_request:
            sent_request = True
            return {"type": "http.request", "body": payload}
        await asyncio.Event().wait()

    async def send(message):
        nonlocal bodies
        if message["type"] == "http.response.body":
            bodies += 1
            first_body.set()
            await asyncio.Event().wait()

    task = asyncio.create_task(app(cancellation_scope(payload), receive, send))
    await asyncio.wait_for(first_body.wait(), timeout=2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await app.state.backend.handle.chunks().aclose()
    for _ in range(3):
        await asyncio.sleep(0)
    assert bodies == 1
    assert app.state.backend.handle.closed
    assert_cancelled_stream_not_completed(app)


@pytest.mark.asyncio
async def test_cancelled_tracked_stream_is_not_a_completed_request() -> None:
    class StreamingRouter(FakeBackend):
        is_router = True

        async def proxy_chat(self, body, *, started=None, session=None, race_canary=False, request_id=None):
            async def original_stream():
                yield b'data: {"choices":[{"delta":{"content":"partial"}}]}\n\n'
                yield b"data: [DONE]\n\n"

            return StreamingResponse(original_stream(), media_type="text/event-stream")

    app = create_app(Config(), backend=StreamingRouter())
    payload = json.dumps({
        "model": "playground/moonshotai/kimi-k3.1-pro",
        "messages": [{"role": "user", "content": "hi"}], "stream": True,
    }).encode()
    sent_request = False
    bodies = 0

    async def receive():
        nonlocal sent_request
        if not sent_request:
            sent_request = True
            return {"type": "http.request", "body": payload}
        await asyncio.Event().wait()

    async def send(message):
        nonlocal bodies
        if message["type"] == "http.response.body":
            bodies += 1
            raise OSError("client disconnected")

    with pytest.raises(Exception):
        await app(cancellation_scope(payload), receive, send)
    for _ in range(3):
        await asyncio.sleep(0)
    assert bodies == 1
    assert_cancelled_stream_not_completed(app)


@pytest.mark.asyncio
async def test_open_stream_failure_does_not_steal_active_stream_slot() -> None:
    cfg = Config()
    backend = FakeBackend(error=RuntimeError("open failed"))
    app = create_app(cfg, backend=backend)
    app.state.metrics.record_start(stream=True)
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
    assert snapshot["active_requests"] == 1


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


@pytest.mark.asyncio
async def test_chat_uses_router_supplied_request_id_when_valid() -> None:
    client, _ = make_client()
    async with client:
        response = await client.post(
            "/v1/chat/completions",
            headers={"x-request-id": "req-abcdef123456"},
            json={
                "model": "playground/moonshotai/kimi-k3.1-pro",
                "messages": [{"role": "user", "content": "hi"}],
            },
        )
    assert response.status_code == 200
    assert response.headers["x-request-id"] == "req-abcdef123456"


@pytest.mark.asyncio
async def test_chat_rejects_untrusted_request_id_shape() -> None:
    client, _ = make_client()
    async with client:
        response = await client.post(
            "/v1/chat/completions",
            headers={"x-request-id": "req-../../forged log line"},
            json={
                "model": "playground/moonshotai/kimi-k3.1-pro",
                "messages": [{"role": "user", "content": "hi"}],
            },
        )
    assert response.status_code == 200
    request_id = response.headers["x-request-id"]
    assert request_id != "req-../../forged log line"
    assert request_id.startswith("req-") and len(request_id) == 16


@pytest.mark.asyncio
async def test_router_ignores_client_supplied_request_id() -> None:
    class CapturingRouter(FakeBackend):
        is_router = True
        request_id: str | None = None

        async def proxy_chat(
            self, body, *, started=None, session=None, race_canary=False,
            request_id=None,
        ):
            self.request_id = request_id
            return JSONResponse({"id": "chatcmpl-test", "choices": []})

    backend = CapturingRouter()
    client, _ = make_client(backend=backend)
    async with client:
        response = await client.post(
            "/v1/chat/completions",
            headers={"x-request-id": "req-abcdef123456"},
            json={
                "model": "playground/moonshotai/kimi-k3.1-pro",
                "messages": [{"role": "user", "content": "hi"}],
            },
        )
    assert response.status_code == 200
    assert backend.request_id is not None
    assert backend.request_id != "req-abcdef123456"
    assert re.fullmatch(r"req-[0-9a-f]{12}", backend.request_id)
