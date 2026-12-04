from __future__ import annotations

import pytest

from nim_openai import upstream
from nim_openai.config import Config
from nim_openai.upstream import UpstreamClient


class FakeAsyncClient:
    def __init__(self, **kwargs: object) -> None:
        self.kwargs = kwargs

    async def aclose(self) -> None:
        pass


@pytest.mark.asyncio
async def test_explicit_proxy_overrides_environment(monkeypatch) -> None:
    captured: dict[str, object] = {}

    def factory(**kwargs: object) -> FakeAsyncClient:
        captured.update(kwargs)
        return FakeAsyncClient(**kwargs)

    monkeypatch.setattr(upstream.httpx, "AsyncClient", factory)
    client = UpstreamClient(
        "https://example.test",
        function_id=None,
        proxy="http://127.0.0.1:17897",
    )
    await client.start()
    assert captured["proxy"] == "http://127.0.0.1:17897"
    assert captured["trust_env"] is False
    await client.close()


@pytest.mark.asyncio
async def test_no_proxy_keeps_environment_behaviour(monkeypatch) -> None:
    captured: dict[str, object] = {}

    def factory(**kwargs: object) -> FakeAsyncClient:
        captured.update(kwargs)
        return FakeAsyncClient(**kwargs)

    monkeypatch.setattr(upstream.httpx, "AsyncClient", factory)
    client = UpstreamClient("https://example.test", function_id=None)
    await client.start()
    assert "proxy" not in captured
    assert "trust_env" not in captured
    await client.close()


def test_config_library_default_keeps_environment_proxy() -> None:
    assert Config().proxy is None


def test_cli_proxy_defaults_to_deployment_for_playground() -> None:
    from nim_openai.__main__ import build_parser

    args = build_parser().parse_args(["--backend", "playground"])
    assert args.proxy is None  # resolved per-backend in main()


def test_cli_proxy_argument() -> None:
    from nim_openai.__main__ import build_parser

    args = build_parser().parse_args(
        ["--proxy", "http://127.0.0.1:17897"]
    )
    assert args.proxy == "http://127.0.0.1:17897"
