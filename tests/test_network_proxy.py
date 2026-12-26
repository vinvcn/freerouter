import asyncio
import logging
import os
import stat

import httpx
import pytest

from nim_openai.config import Config
from nim_openai.errors import OpenAIError
from nim_openai.network_proxy import NetworkProxy
from nim_openai.router import RouterBackend
from nim_openai.server import create_app

NIM = "nim/model-a"
GO = "opencode-go/model-b"
PROVIDERS = {"nim": [NIM], "opencode-go": [GO]}
URL = "http://test-user:test-password@localhost:7890"


async def configure(settings, url=URL):
    await settings.update({"action": "save", "url": url}, PROVIDERS)
    await settings.update({
        "action": "model", "provider": "nim", "model": NIM, "enabled": True,
    }, PROVIDERS)


@pytest.mark.asyncio
async def test_network_proxy_persists_without_exposing_credentials(tmp_path):
    path = str(tmp_path / "nim.json")
    settings = NetworkProxy(path, Config())
    with pytest.raises(ValueError, match="请先保存代理地址"):
        await settings.update({
            "action": "provider", "provider": "nim", "enabled": True,
        }, PROVIDERS)
    await configure(settings)
    assert stat.S_IMODE(settings.path.stat().st_mode) == 0o600
    restarted = NetworkProxy(path, Config())
    assert restarted.snapshot() == {
        "configured": True, "endpoint": "http://localhost:7890", "models": [NIM],
    }
    assert restarted.for_model(GO) is None
    assert restarted.for_model(NIM) is not None
    await restarted.update({"action": "clear"}, PROVIDERS)
    assert restarted.snapshot() == {"configured": False, "endpoint": None, "models": []}
    assert restarted.for_model(NIM) is None


@pytest.mark.asyncio
async def test_network_proxy_rotation_keeps_inflight_lease(tmp_path):
    settings = NetworkProxy(str(tmp_path / "nim.json"), Config())
    await configure(settings)
    old = settings.for_model(NIM)
    async with old.lease() as client:
        await settings.update({
            "action": "save", "url": "socks5://localhost:1080",
        }, PROVIDERS)
        assert not client.is_closed
        new = settings.for_model(NIM)
        assert new is not old
    assert client.is_closed
    await settings.close()
    assert new.client.is_closed


@pytest.mark.asyncio
async def test_network_proxy_connects_without_falling_back_or_leaking(tmp_path):
    requests = []

    async def reject(reader, writer):
        try:
            requests.append(await reader.readuntil(b"\r\n\r\n"))
            writer.write(b"HTTP/1.1 407 Authentication Required\r\nContent-Length: 0\r\n\r\n")
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(reject, "127.0.0.1", 0)
    async with server:
        port = server.sockets[0].getsockname()[1]
        settings = NetworkProxy(str(tmp_path / "nim.json"), Config())
        await configure(settings, f"http://user:secret@127.0.0.1:{port}")
        try:
            with pytest.raises(OpenAIError) as exc:
                async with settings.for_model(NIM).stream("POST", "https://upstream.invalid/v1"):
                    pytest.fail("proxy refusal must fail the request")
            assert exc.value.code == "egress_proxy_failed"
            assert "secret" not in str(exc.value)
            assert len(requests) == 1
            assert requests[0].startswith(b"CONNECT upstream.invalid:443 HTTP/1.1\r\n")
            assert b"proxy-authorization:" in requests[0].lower()
        finally:
            await settings.close()


@pytest.mark.asyncio
async def test_network_proxy_control_and_model_clients(tmp_path):
    cfg = Config(
        backend="router",
        router_instances_dir=str(tmp_path / "instances"),
        nim_provider_settings_file=str(tmp_path / "nim.json"),
    )
    backend = RouterBackend(cfg)
    app = create_app(cfg, backend=backend)
    transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 1234))
    nim_model = backend.nim_pool.models[0]
    async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1") as client:
        path = "/control/network-proxy"
        response = await client.post(path, json={"action": "save", "url": URL})
        assert response.status_code == 200, response.text
        assert "test-password" not in response.text
        response = await client.post(path, json={
            "action": "model", "provider": "nim", "model": nim_model, "enabled": True,
        })
        assert response.json()["models"] == [nim_model]
        assert backend.nim_pool._model_client(nim_model)[1] == "proxy"
        assert backend.opencode_go._model_client(GO)[1] == "direct"
        response = await client.post(path, json={"action": "clear"}, headers={
            "origin": "http://external.invalid",
        })
        assert response.status_code == 403
        assert (await client.get(path)).json()["models"] == [nim_model]
    await backend.close()


@pytest.mark.asyncio
async def test_router_proxy_files_are_isolated_and_batch_off_clears_removed_model(tmp_path):
    first_path = str(tmp_path / "first-nim.json")
    second_path = str(tmp_path / "second-nim.json")
    first, second = (NetworkProxy(path, Config()) for path in (first_path, second_path))
    await configure(first)
    await second.update({"action": "save", "url": "http://localhost:8000"}, PROVIDERS)
    assert NetworkProxy(first_path, Config()).snapshot()["models"] == [NIM]
    assert NetworkProxy(second_path, Config()).snapshot()["endpoint"] == "http://localhost:8000"
    await first.update({
        "action": "provider", "provider": "nim", "enabled": False,
    }, {**PROVIDERS, "nim": []})
    assert first.for_model(NIM) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("port", [-1, 0, 65536])
async def test_bad_proxy_port_retains_previous_settings(tmp_path, port):
    settings = NetworkProxy(str(tmp_path / "nim.json"), Config())
    await configure(settings)
    before = settings.snapshot()
    with pytest.raises(ValueError):
        await settings.update({"action": "save", "url": f"http://localhost:{port}"}, PROVIDERS)
    assert settings.snapshot() == before


@pytest.mark.asyncio
async def test_missing_socks_support_preserves_current_proxy(tmp_path, monkeypatch):
    settings = NetworkProxy(str(tmp_path / "nim.json"), Config())
    await configure(settings)
    monkeypatch.setattr("nim_openai.network_proxy.find_spec", lambda _: None)
    before = settings.snapshot()
    for action in ("save", "test"):
        with pytest.raises(OpenAIError) as exc:
            await settings.update({"action": action, "url": "socks5://localhost:1080"}, PROVIDERS)
        assert exc.value.code == "egress_socks_unavailable"
        assert settings.snapshot() == before


@pytest.mark.asyncio
async def test_proxy_connect_timeout_retains_timeout_type(tmp_path):
    settings = NetworkProxy(str(tmp_path / "nim.json"), Config())
    await configure(settings)
    try:
        with pytest.raises(httpx.ConnectTimeout, match="proxy route connection timed out"):
            async with settings.for_model(NIM).lease():
                raise httpx.ConnectTimeout("sensitive proxy failure")
    finally:
        await settings.close()


@pytest.mark.asyncio
async def test_proxy_connectivity_tests_selected_provider(tmp_path, monkeypatch):
    settings = NetworkProxy(str(tmp_path / "nim.json"), Config())
    await configure(settings)
    calls = []

    async def fake_test(url, target):
        calls.append((url.host, target))

    monkeypatch.setattr(settings, "test", fake_test)
    await settings.update({"action": "test", "provider": "nim"}, PROVIDERS)
    await settings.update({
        "action": "test", "provider": "opencode-go", "url": "http://draft:7890",
    }, PROVIDERS)
    assert calls == [
        ("localhost", "https://integrate.api.nvidia.com/v1/models"),
        ("draft", "https://opencode.ai/inference/go/v1/models"),
    ]
    assert settings.snapshot()["endpoint"] == "http://localhost:7890"
    with pytest.raises(ValueError, match="请选择要测试的 Provider"):
        await settings.update({"action": "test", "provider": "https://arbitrary.invalid"}, PROVIDERS)


def test_authenticated_socks_debug_trace_is_filtered(caplog):
    logger = logging.getLogger("httpcore.socks")
    with caplog.at_level(logging.DEBUG, logger=logger.name):
        logger.debug("setup_socks5_connection.started auth=(b'test-user', b'test-password')")
        logger.debug("setup_socks5_connection.complete")
    assert "test-password" not in caplog.text
    assert "setup_socks5_connection.complete" in caplog.text


@pytest.mark.asyncio
async def test_proxy_file_and_parent_are_synced(tmp_path, monkeypatch):
    settings = NetworkProxy(str(tmp_path / "nim.json"), Config())
    synced = []
    monkeypatch.setattr("nim_openai.network_proxy.os.fsync", lambda fd: synced.append(os.fstat(fd)))
    await configure(settings)
    assert len(synced) == 4
    assert [stat.S_ISDIR(entry.st_mode) for entry in synced] == [False, True, False, True]
