from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from nim_openai import probe


class FakeResponse:
    def __init__(
        self, status_code: int = 200, chunks: tuple[bytes, ...] = (),
        payload: Any = None, headers: dict[str, str] | None = None,
    ) -> None:
        self.status_code = status_code
        self._chunks = chunks
        self._payload = payload
        self.headers = headers or {}

    async def __aenter__(self) -> FakeResponse:
        return self

    async def __aexit__(self, *exc: Any) -> bool:
        return False

    async def aiter_bytes(self):
        for chunk in self._chunks:
            yield chunk

    async def aread(self) -> bytes:
        return json.dumps(self._payload).encode()


class FakeClient:
    def __init__(self, response: FakeResponse) -> None:
        self.response = response
        self.calls: list[dict[str, Any]] = []

    def stream(self, method: str, url: str, **kwargs: Any) -> FakeResponse:
        self.calls.append({"method": method, "url": url, **kwargs})
        return self.response


def fake_clock(monkeypatch, values: list[float]) -> None:
    """Control measurement reads without advancing asyncio's scheduler clock."""
    remaining = iter(values)
    last = values[-1]

    def clock() -> float:
        nonlocal last
        try:
            last = next(remaining)
        except StopIteration:
            pass
        return last

    @asynccontextmanager
    async def no_deadline(_timeout):
        yield SimpleNamespace(expired=lambda: False)

    # The total-deadline behavior has its own real-clock regression test.
    monkeypatch.setattr(probe.asyncio, "timeout", no_deadline)
    monkeypatch.setattr(probe.time, "monotonic", clock)


@pytest.mark.asyncio
async def test_stream_probe_measures_ttft_and_usage_tps(monkeypatch) -> None:
    fake_clock(monkeypatch, [10.0, 10.25, 12.0])
    client = FakeClient(FakeResponse(chunks=(
        b'data: {"choices":[{"delta":{"role":"assistant"}}]}\n\n',
        b'data: {"choices":[{"delta":{"reasoning_content":"think"}}]}\n\n',
        b'data: {"choices":[{"delta":{"content":"answer"}}]}\n\n',
        b'data: {"usage":{"completion_tokens":50}}\n\n',
        b"data: [DONE]\n\n",
    )))
    result = await probe.measure_stream(
        client,
        url="http://test/v1/chat/completions",
        payload={"stream": True},
        headers={"x-nim-monitor-probe": "1"},
        timeout=250,
    )
    assert result["ok"] is True
    assert result["ttft_ms"] == 250
    assert result["completion_tokens"] == 50
    assert result["elapsed_ms"] == 2000
    assert result["tps"] == 25.0
    assert result["error"] is None
    assert client.calls[0]["timeout"] == 250


@pytest.mark.asyncio
async def test_stream_probe_exposes_wrapper_stage_timings(monkeypatch) -> None:
    fake_clock(monkeypatch, [3.0, 3.3, 4.0, 5.0])
    stage_timings = {
        "wake_ms": 12.0,
        "queue_ms": 0.5,
        "captcha_ms": 950.0,
        "upstream_headers_ms": 40000.0,
    }
    client = FakeClient(FakeResponse(
        chunks=(
            b'data: {"choices":[{"delta":{"content":"answer"}}]}\n\n',
            b"data: [DONE]\n\n",
        ),
        headers={"x-nim-timings": json.dumps(stage_timings)},
    ))
    result = await probe.measure_stream(
        client, url="http://test", payload={}, headers={}, timeout=250,
    )
    assert result["ok"] is True
    assert result["ttft_ms"] == 1000
    assert result["timings"] == {
        **stage_timings,
        "transport_headers_ms": 300.0,
        "first_token_ms": 700.0,
    }
    assert result["elapsed_ms"] == 2000


@pytest.mark.asyncio
async def test_stream_probe_does_not_estimate_missing_usage(monkeypatch) -> None:
    fake_clock(monkeypatch, [1.0, 1.1, 2.0])
    client = FakeClient(FakeResponse(chunks=(
        b'data: {"choices":[{"delta":{"content":"answer"}}]}\n\n',
        b"data: [DONE]\n\n",
    )))
    result = await probe.measure_stream(
        client,
        url="http://test/v1/chat/completions",
        payload={"stream": True},
        headers={},
        timeout=250,
    )
    assert result["ok"] is True
    assert result["ttft_ms"] == 100
    assert result["completion_tokens"] is None
    assert result["tps"] is None


@pytest.mark.asyncio
async def test_stream_probe_reports_upstream_http_error(monkeypatch) -> None:
    fake_clock(monkeypatch, [1.0, 1.2])
    client = FakeClient(FakeResponse(
        429, payload={"error": {"message": "rate limited"}},
    ))
    result = await probe.measure_stream(
        client,
        url="http://test/v1/chat/completions",
        payload={"stream": True},
        headers={},
        timeout=250,
    )
    assert result["ok"] is False
    assert result["http_status"] == 429
    assert result["error"] == "rate limited"
    assert result["ttft_ms"] is None
    assert result["tps"] is None


@pytest.mark.asyncio
async def test_stream_probe_reports_transport_error(monkeypatch) -> None:
    fake_clock(monkeypatch, [1.0, 1.1])

    class BrokenClient:
        def stream(self, *args: Any, **kwargs: Any):
            raise TimeoutError("probe timed out")

    result = await probe.measure_stream(
        BrokenClient(),  # type: ignore[arg-type]
        url="http://test/v1/chat/completions",
        payload={"stream": True},
        headers={},
        timeout=250,
    )
    assert result["ok"] is False
    assert "probe timed out" in result["error"]
    assert result["tps"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("header", "credential", "secret"),
    [
        ("Authorization", "Bearer synthetic-api-secret", "synthetic-api-secret"),
        ("x-nim-monitor-probe", "synthetic-probe-credential", "synthetic-probe-credential"),
    ],
)
async def test_stream_probe_redacts_credentials_from_transport_errors(
    monkeypatch, header, credential, secret,
) -> None:
    fake_clock(monkeypatch, [1.0, 1.1])
    url = f"https://{secret}@upstream.invalid/v1/chat/completions"

    class BrokenClient:
        def stream(self, *args: Any, **kwargs: Any):
            raise httpx.ConnectError(f"connection failed for {url} using {credential}")

    result = await probe.measure_stream(
        BrokenClient(),  # type: ignore[arg-type]
        url=url, payload={}, headers={header: credential}, timeout=250,
    )
    assert result["ok"] is False
    assert secret not in result["error"]
    assert result["error"].startswith("ConnectError: connection failed for https://")
    assert "[redacted]" in result["error"]
    assert "@upstream.invalid/v1/chat/completions" in result["error"]
    assert "using [redacted]" in result["error"]
    assert result["error"].count("[redacted]") == 2
    assert result["tps"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [401, 403, 429])
async def test_credential_probe_skips_error_body_only_when_requested(
    monkeypatch, status,
) -> None:
    fake_clock(monkeypatch, [1.0, 1.1])

    class BodyGuardResponse(FakeResponse):
        body_read = False

        async def aread(self) -> bytes:
            type(self).body_read = True
            raise AssertionError("credential test must not read the error body")

        async def aiter_bytes(self):
            type(self).body_read = True
            raise AssertionError("credential test must not stream the error body")

    response = BodyGuardResponse(
        status, payload={"error": {"message": "synthetic-body-secret"}},
    )
    client = FakeClient(response)
    result = await probe.measure_stream(
        client, url="http://test", payload={}, headers={}, timeout=250,
        skip_error_body=True,
    )
    assert result["http_status"] == status
    assert response.body_read is False
    assert result["error"] == "incomplete upstream stream: missing [DONE]"
    assert "synthetic-body-secret" not in result["error"]

    default = await probe.measure_stream(
        FakeClient(FakeResponse(
            status, payload={"error": {"message": "synthetic-body-secret"}},
        )),
        url="http://test", payload={}, headers={}, timeout=250,
    )
    assert default["error"] == "synthetic-body-secret"


@pytest.mark.asyncio
async def test_stream_probe_rejects_sse_error_before_done(monkeypatch) -> None:
    fake_clock(monkeypatch, [1.0, 1.2, 1.5])
    client = FakeClient(FakeResponse(chunks=(
        b'data: {"error":{"message":"still limited"}}\n\n',
        b"data: [DONE]\n\n",
    )))
    result = await probe.measure_stream(
        client,
        url="http://test",
        payload={"stream": True},
        headers={},
        timeout=250,
    )
    assert result["ok"] is False
    assert result["error"] == "still limited"
    assert result["ttft_ms"] is None and result["tps"] is None


@pytest.mark.asyncio
async def test_stream_probe_rejects_truncated_response(monkeypatch) -> None:
    fake_clock(monkeypatch, [1.0, 1.2, 1.5])
    client = FakeClient(FakeResponse(chunks=(
        b'data: {"choices":[{"delta":{"content":"answer"}}]}\n\n',
        b'data: {"usage":{"completion_tokens":50}}\n\n',
    )))
    result = await probe.measure_stream(
        client,
        url="http://test/v1/chat/completions",
        payload={"stream": True},
        headers={},
        timeout=250,
    )
    assert result["ok"] is False
    assert "missing [DONE]" in result["error"]
    assert result["ttft_ms"] is None and result["tps"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("chunk", [
    b'data: {"choices":[{"delta":{"role":"assistant","content":""}}]}\n\n',
    b": heartbeat\n\n",
])
async def test_stream_probe_ignores_roles_empty_deltas_and_heartbeats(
    monkeypatch, chunk,
) -> None:
    fake_clock(monkeypatch, [1.0, 1.4, 2.0])
    client = FakeClient(FakeResponse(chunks=(
        chunk,
        b'data: {"choices":[{"delta":{"content":"answer"}}]}\n\n',
        b"data: [DONE]\n\n",
    )))
    result = await probe.measure_stream(
        client, url="http://test", payload={}, headers={}, timeout=250,
    )
    assert result["ok"] is True
    assert result["ttft_ms"] == 400


@pytest.mark.asyncio
async def test_stream_probe_accepts_tool_call_ttft_and_split_done(monkeypatch) -> None:
    fake_clock(monkeypatch, [1.0, 1.3, 2.0])
    client = FakeClient(FakeResponse(chunks=(
        b'data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"name":"lookup"}}]}}]}\n\n',
        b'data: {"usage":{"completion_tokens":100}}\n\nda',
        b"ta: [DO",
        b"NE]\n\n",
    )))
    result = await probe.measure_stream(
        client, url="http://test", payload={}, headers={}, timeout=250,
    )
    assert result["ok"] is True
    assert result["ttft_ms"] == 300
    assert result["elapsed_ms"] == 1000
    assert result["tps"] == 100.0


@pytest.mark.asyncio
async def test_pending_stage_timings_come_from_wrapper_metrics() -> None:
    class MetricsClient:
        def __init__(self) -> None:
            self.url = None

        async def get(self, url: str, **kwargs: Any):
            self.url = url
            return SimpleNamespace(json=lambda: {
                "probe_timings": [{
                    "wake_ms": 12.0,
                    "queue_ms": 0.5,
                    "captcha_ms": 950.0,
                    "upstream_headers_ms": 240000.0,
                }],
            })

    client = MetricsClient()
    timings = await probe._pending_stage_timings(
        client, "http://127.0.0.1:7914/v1/chat/completions",
    )
    assert client.url == "http://127.0.0.1:7914/metrics"
    assert timings == {
        "wake_ms": 12.0,
        "queue_ms": 0.5,
        "captcha_ms": 950.0,
        "upstream_headers_ms": 240000.0,
    }


def test_signed_probe_header_binds_key_nonce_and_expiry(monkeypatch) -> None:
    now = 1_000.0
    monkeypatch.setattr(probe.time, "time", lambda: now)
    headers = probe.probe_headers("secret", "nonce", timeout=250)
    credential = headers["x-nim-monitor-probe"]
    expires = int(credential.split(".")[1])
    assert 60 <= expires - now <= 251
    assert probe.valid_probe_header(
        credential, "secret", max_age=251, now=now
    )
    assert not probe.valid_probe_header(
        credential, "wrong", max_age=251, now=now
    )
    assert not probe.valid_probe_header(
        credential, "secret", max_age=251, now=expires + 1
    )
    assert not probe.valid_probe_header("1", "secret")
    assert not probe.valid_probe_header(credential, None)


@pytest.mark.asyncio
async def test_stream_probe_total_timeout_covers_continuous_heartbeats() -> None:
    class HeartbeatResponse(FakeResponse):
        async def aiter_bytes(self):
            for _ in range(5):
                await asyncio.sleep(0.02)
                yield b": heartbeat\n\n"

    client = FakeClient(HeartbeatResponse(chunks=()))
    result = await probe.measure_stream(
        client, url="http://test", payload={}, headers={}, timeout=0.03,
    )
    assert result["ok"] is False
    assert "total timeout" in result["error"]
    assert result["tps"] is None and result["ttft_ms"] is None


@pytest.mark.asyncio
async def test_stream_probe_ignores_metadata_only_tool_call(monkeypatch) -> None:
    fake_clock(monkeypatch, [1.0, 1.8, 2.0])
    client = FakeClient(FakeResponse(chunks=(
        b'data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_1"}]}}]}\n\n',
        b'data: {"choices":[{"delta":{"tool_calls":[{"function":{"arguments":"{"}}]}}]}\n\n',
        b"data: [DONE]\n\n",
    )))
    result = await probe.measure_stream(
        client, url="http://test", payload={}, headers={}, timeout=250,
    )
    assert result["ok"] is True
    assert result["ttft_ms"] == 800
