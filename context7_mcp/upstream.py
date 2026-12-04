from __future__ import annotations

import logging
from collections.abc import Mapping
from contextlib import AsyncExitStack
from typing import Any

import httpx2
from mcp import Client
from mcp.client.streamable_http import streamable_http_client

logger = logging.getLogger(__name__)

DEFAULT_ENDPOINT = "https://mcp.context7.com/mcp"


class RemoteContext7:
    """Thin SDK adapter. Cache and freshness decisions belong to CacheProxy."""

    def __init__(
        self,
        endpoint: str = DEFAULT_ENDPOINT,
        *,
        api_key: str | None = None,
        connect_timeout: float = 30.0,
        read_timeout: float = 90.0,
    ) -> None:
        if not endpoint.startswith(("https://", "http://")):
            raise ValueError("Context7 endpoint must be an HTTP(S) URL")
        self.endpoint = endpoint
        self.api_key = api_key
        self.timeout = httpx2.Timeout(connect_timeout, read=read_timeout)
        self._stack = None
        self._client = None

    async def _open(self) -> tuple[AsyncExitStack, Client]:
        stack = AsyncExitStack()
        try:
            headers = {"Authorization": f"Bearer {self.api_key}"} if self.api_key else {}
            http_client = await stack.enter_async_context(
                httpx2.AsyncClient(
                    headers=headers, timeout=self.timeout, trust_env=False,
                )
            )
            transport = streamable_http_client(self.endpoint, http_client=http_client)
            return stack, await stack.enter_async_context(Client(transport))
        except BaseException:
            await stack.aclose()
            raise

    async def __aenter__(self) -> RemoteContext7:
        if self._stack is not None:
            raise RuntimeError("RemoteContext7 is already entered")
        self._stack, self._client = await self._open()
        return self

    async def __aexit__(self, *exc: object) -> None:
        if self._stack is not None:
            await self._stack.aclose()
        self._stack = None
        self._client = None

    async def _call(
        self, client: Client, tool_name: str, arguments: Mapping[str, Any]
    ) -> Mapping[str, Any]:
        result = await client.call_tool(tool_name, dict(arguments))
        return result.model_dump(mode="json", by_alias=True, exclude_none=True)

    async def call_tool(
        self, tool_name: str, arguments: Mapping[str, Any]
    ) -> Mapping[str, Any]:
        if self._client is not None:
            return await self._call(self._client, tool_name, arguments)
        # Lazy per-refresh connection: startup and fresh cache hits never open
        # an upstream session, and a dead session cannot poison later calls.
        stack, client = await self._open()
        try:
            return await self._call(client, tool_name, arguments)
        finally:
            await stack.aclose()
