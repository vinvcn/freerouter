from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import httpx

from .errors import UpstreamHTTPError, UpstreamProtocolError, UpstreamTimeout


class UpstreamClient:
    """HTTP client for the Build API (or the official NIM API)."""

    def __init__(
        self,
        url: str,
        *,
        function_id: str | None,
        connect_timeout: float = 15.0,
        read_timeout: float = 300.0,
        proxy: str | None = None,
        trust_env: bool = True,
    ) -> None:
        self.url = url
        self.function_id = function_id
        self.connect_timeout = connect_timeout
        self.read_timeout = read_timeout
        self.proxy = proxy
        self.trust_env = trust_env
        self._client: httpx.AsyncClient | None = None

    async def start(self) -> None:
        if self._client is None:
            options: dict[str, Any] = {}
            if self.proxy:
                options["proxy"] = self.proxy
                # An explicit proxy must win over HTTPS_PROXY/ALL_PROXY.
                options["trust_env"] = False
            elif not self.trust_env:
                # Direct egress must not silently fall back to an inherited
                # HTTP_PROXY/HTTPS_PROXY/ALL_PROXY.
                options["trust_env"] = False
            self._client = httpx.AsyncClient(
                timeout=httpx.Timeout(
                    connect=self.connect_timeout,
                    read=self.read_timeout,
                    write=30.0,
                    pool=30.0,
                ),
                follow_redirects=False,
                **options,
            )

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def _ensure_client(self) -> httpx.AsyncClient:
        if self._client is None:
            await self.start()
        assert self._client is not None
        return self._client

    def _headers(self, token: str | None, extra: dict[str, str] | None) -> dict[str, str]:
        headers = {
            "accept": "text/event-stream",
            "content-type": "application/json",
        }
        if self.function_id:
            headers["nv-function-id"] = self.function_id
        if token:
            headers["nv-captcha-token"] = token
        if extra:
            headers.update(extra)
        return headers

    @asynccontextmanager
    async def open_stream(
        self,
        payload: dict[str, Any],
        *,
        token: str | None = None,
        headers: dict[str, str] | None = None,
    ) -> AsyncIterator[httpx.Response]:
        client = await self._ensure_client()
        try:
            async with client.stream(
                "POST",
                self.url,
                headers=self._headers(token, headers),
                json=payload,
            ) as response:
                if response.status_code != 200:
                    body = (await response.aread()).decode("utf-8", "replace")
                    raise UpstreamHTTPError(response.status_code, body)
                yield response
        except httpx.TimeoutException as exc:
            raise UpstreamTimeout(f"upstream request timed out: {exc}") from exc
        except httpx.HTTPError as exc:
            raise UpstreamProtocolError(f"upstream transport error: {exc}") from exc
