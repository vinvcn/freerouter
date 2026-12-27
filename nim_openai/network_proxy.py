"""Dashboard-managed egress for external text models."""

from __future__ import annotations

import asyncio
import json
import os
import ssl
import tempfile
import time
from contextlib import asynccontextmanager
from pathlib import Path

import anyio
import httpx

from .errors import OpenAIError
from .nim_provider_settings import NIM_MODELS_URL
from .opencode_go_settings import OPENCODE_GO_CATALOG_URL

TEST_URLS = {"nim": NIM_MODELS_URL, "opencode-go": OPENCODE_GO_CATALOG_URL}
SOCKS_SCHEMES = {"socks5", "socks5h"}

try:
    from httpx_socks import AsyncProxyTransport
    from python_socks import ProxyConnectionError, ProxyError, ProxyTimeoutError, ProxyType
except ImportError:
    AsyncProxyTransport = None
    SOCKS_CONNECT_ERRORS = ()
    SOCKS_TIMEOUT_ERRORS = ()
else:
    SOCKS_CONNECT_ERRORS = (ProxyConnectionError, ProxyError)
    SOCKS_TIMEOUT_ERRORS = (ProxyTimeoutError,)

PROXY_CONNECTION_ERRORS = (
    httpx.ProxyError, httpx.ConnectError, ssl.SSLError,
    anyio.BrokenResourceError, anyio.ClosedResourceError, anyio.EndOfStream,
) + SOCKS_CONNECT_ERRORS
PROXY_TIMEOUT_ERRORS = (httpx.ConnectTimeout,) + SOCKS_TIMEOUT_ERRORS


def validate_url(value):
    if not isinstance(value, str) or not value or any(c.isspace() for c in value):
        raise ValueError("请输入有效的代理地址")
    try:
        url = httpx.URL(value)
        if (
            url.scheme not in {"http", "https", "socks5", "socks5h"}
            or not url.host or url.path != "/" or url.query or url.fragment
            or (url.port is not None and not 1 <= url.port <= 65535)
        ):
            raise ValueError()
        httpx.Proxy(url)
    except (ValueError, httpx.InvalidURL):
        raise ValueError("代理地址须为 HTTP、HTTPS 或 SOCKS5 URL") from None
    if url.scheme in SOCKS_SCHEMES:
        username, password = url.username, url.password
        if bool(username) != bool(password):
            raise ValueError("SOCKS5 认证须同时提供用户名和密码")
        if max(len(username.encode("utf-8")), len(password.encode("utf-8"))) > 255:
            raise ValueError("SOCKS5 用户名和密码各自最多 255 字节")
        if not username.isascii() or not password.isascii():
            raise ValueError("SOCKS5 用户名和密码须使用 ASCII 字符")
    return url


def ensure_proxy_support(url):
    if url.scheme in SOCKS_SCHEMES and AsyncProxyTransport is None:
        raise OpenAIError(
            "Router 缺少 SOCKS 支持，请安装 requirements.txt 中的依赖",
            status_code=503, error_type="server_error", code="egress_socks_unavailable",
        )


class ProxyClient:
    def __init__(self, url, timeout):
        ensure_proxy_support(url)
        if url.scheme in SOCKS_SCHEMES:
            # python-socks bounds negotiation and reads complete protocol replies.
            username, password = httpx.Proxy(url).auth or (None, None)
            transport = AsyncProxyTransport(
                proxy_type=ProxyType.SOCKS5, proxy_host=url.host, proxy_port=url.port or 1080,
                username=username, password=password, rdns=True, trust_env=False,
            )
            self.client = httpx.AsyncClient(transport=transport, trust_env=False, timeout=timeout)
        else:
            self.client = httpx.AsyncClient(proxy=url, trust_env=False, timeout=timeout)
        self.active = 0
        self.retired = False

    async def retire(self):
        self.retired = True
        if not self.active:
            await self.client.aclose()

    @asynccontextmanager
    async def lease(self):
        self.active += 1
        try:
            yield self.client
        except PROXY_TIMEOUT_ERRORS:
            raise httpx.ConnectTimeout("proxy route connection timed out") from None
        except PROXY_CONNECTION_ERRORS:
            raise OpenAIError(
                "代理出口连接失败，请检查代理地址、凭据及上游可达性",
                status_code=502, error_type="upstream_error", code="egress_proxy_failed",
            ) from None
        finally:
            self.active -= 1
            if self.retired and not self.active:
                await self.client.aclose()

    @asynccontextmanager
    async def stream(self, *args, **kwargs):
        async with self.lease() as client, client.stream(*args, **kwargs) as response:
            yield response

    async def post(self, *args, **kwargs):
        async with self.lease() as client:
            return await client.post(*args, **kwargs)


class NetworkProxy:
    def __init__(self, settings_file, cfg):
        self.path = (
            Path(f"{settings_file}.network-proxy.json").expanduser()
            if settings_file else None
        )
        self.timeout = httpx.Timeout(
            cfg.read_timeout, connect=cfg.connect_timeout, pool=cfg.connect_timeout,
        )
        self.url = None
        self.models = set()
        self.pool = None
        if self.path:
            try:
                data = json.loads(self.path.read_text())
                models = data["models"]
                if not isinstance(models, list) or not all(isinstance(model, str) for model in models):
                    raise ValueError("invalid saved proxy models")
                if data["url"] is not None:
                    self.url = validate_url(data["url"])
                    self.models = set(models)
                elif models:
                    raise ValueError("enabled proxy models require a saved URL")
            except FileNotFoundError:
                return
            except (OSError, TypeError, KeyError, ValueError):
                raise RuntimeError(
                    f"cannot load proxy settings from {self.path}; repair the file before restarting"
                ) from None

    def snapshot(self):
        endpoint = None
        if self.url is not None:
            endpoint = str(self.url.copy_with(username=None, password=None)).rstrip("/")
        return {"configured": self.url is not None, "endpoint": endpoint, "models": sorted(self.models)}

    def for_model(self, model):
        if model not in self.models:
            return None
        if self.pool is None:
            self.pool = ProxyClient(self.url, self.timeout)
        return self.pool

    async def close(self):
        if self.pool is not None:
            pool, self.pool = self.pool, None
            await pool.retire()

    def save(self, url, models):
        if self.path is None:
            raise OSError("network proxy persistence is disabled")
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, name = tempfile.mkstemp(dir=self.path.parent, prefix=".network-proxy-")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as out:
                json.dump({"url": str(url) if url else None, "models": sorted(models)}, out)
                out.flush()
                os.fsync(out.fileno())
            os.replace(name, self.path)
        finally:
            Path(name).unlink(missing_ok=True)

    async def update(self, payload, providers):
        action = payload.get("action")
        url, models = self.url, self.models.copy()
        if action in ("save", "test"):
            raw_url = payload.get("url")
            if raw_url is not None:
                url = validate_url(raw_url)
            elif action == "save" or url is None:
                raise ValueError("请先填写代理地址")
            ensure_proxy_support(url)
            if action == "test":
                provider = payload.get("provider")
                if not isinstance(provider, str) or provider not in TEST_URLS:
                    raise ValueError("请选择要测试的 Provider")
                return await self.test(url, TEST_URLS[provider])
        elif action == "clear":
            url, models = None, set()
        elif action in ("model", "provider"):
            provider, enabled = payload.get("provider"), payload.get("enabled")
            if not isinstance(provider, str) or provider not in providers or type(enabled) is not bool:
                raise ValueError("无效的 Provider 或代理开关")
            selected = set(providers[provider])
            if action == "model":
                model = payload.get("model")
                if not isinstance(model, str) or model not in selected:
                    raise ValueError("模型不存在")
                selected = {model}
            if enabled:
                if url is None:
                    raise ValueError("请先保存代理地址")
                ensure_proxy_support(url)
                models.update(selected)
            else:
                if action == "provider":
                    selected = {model for model in models if model.startswith(f"{provider}/")}
                models.difference_update(selected)
        else:
            raise ValueError("无效的代理操作")
        self.save(url, models)
        old_pool = None
        if url != self.url:
            old_pool, self.pool = self.pool, None
        self.url, self.models = url, models
        try:
            directory_fd = os.open(self.path.parent, os.O_DIRECTORY | os.O_RDONLY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
        except OSError:
            raise OpenAIError(
                "代理设置已生效，但无法确认持久化到磁盘",
                status_code=500, error_type="server_error", code="egress_proxy_sync_failed",
            ) from None
        finally:
            if old_pool is not None:
                await old_pool.retire()
        return self.snapshot()

    @staticmethod
    async def test(url, target):
        started = time.perf_counter()
        proxy = ProxyClient(url, httpx.Timeout(8))
        try:
            async with asyncio.timeout(8), proxy.stream("GET", target) as response:
                status = response.status_code
        except (httpx.HTTPError, TimeoutError, OpenAIError):
            raise OpenAIError(
                "代理连通性测试失败，请检查代理地址和凭据",
                status_code=502, code="egress_proxy_test_failed",
            ) from None
        finally:
            await proxy.retire()
        if status not in {200, 401, 403}:
            raise OpenAIError(
                f"代理测试目标返回 HTTP {status}",
                status_code=502, code="egress_proxy_test_failed",
            )
        return {"latency_ms": round((time.perf_counter() - started) * 1000), "status": status}
