from __future__ import annotations

import logging
from typing import Any

from mcp import Client
from mcp.server import MCPServer
from mcp.types import CallToolResult, ToolAnnotations

from .proxy import CacheProxy

logger = logging.getLogger(__name__)

INSTRUCTIONS = """Use this server to fetch current documentation for libraries and APIs.
Repeated identical resolve-library-id and query-docs calls reuse successful local
results for 24 hours. Expired entries refresh only when the same request arrives;
if refresh fails, the previous successful result may be returned with a stale warning.
Do not include secrets or proprietary code in queries.
"""
ANNOTATIONS = ToolAnnotations(
    read_only_hint=True,
    destructive_hint=False,
    open_world_hint=True,
    idempotent_hint=True,
)


def create_server(proxy: CacheProxy) -> MCPServer:
    server = MCPServer("Context7 Cache Proxy", instructions=INSTRUCTIONS, log_level="WARNING")

    @server.tool(
        name="resolve-library-id",
        title="Resolve Context7 Library ID",
        description="Resolve a library name to a Context7-compatible library ID using libraryName and query.",
        annotations=ANNOTATIONS,
    )
    async def resolve_library_id(query: str, libraryName: str) -> CallToolResult:
        result = await proxy.call_tool(
            "resolve-library-id", {"query": query, "libraryName": libraryName}
        )
        logger.info(
            "tool=resolve-library-id outcome=%s upstream_attempts=%s",
            result.outcome, result.upstream_attempts,
        )
        return CallToolResult.model_validate(result.result)

    @server.tool(
        name="query-docs",
        title="Query Documentation",
        description="Retrieve current documentation for a Context7 libraryId and query, with optional language and version.",
        annotations=ANNOTATIONS,
    )
    async def query_docs(
        libraryId: str, query: str, language: str | None = None, version: str | None = None
    ) -> CallToolResult:
        arguments: dict[str, Any] = {"libraryId": libraryId, "query": query}
        if language is not None:
            arguments["language"] = language
        if version is not None:
            arguments["version"] = version
        result = await proxy.call_tool("query-docs", arguments)
        logger.info(
            "tool=query-docs outcome=%s upstream_attempts=%s",
            result.outcome, result.upstream_attempts,
        )
        return CallToolResult.model_validate(result.result)

    return server


async def exercise_in_memory(proxy: CacheProxy) -> tuple[Any, Any]:
    """SDK-level smoke path used by tests; it does not invoke the upstream itself."""
    server = create_server(proxy)
    async with Client(server) as client:
        tools = await client.list_tools()
        first = await client.call_tool(
            "query-docs", {"libraryId": "/org/docs", "query": "cache"}
        )
        second = await client.call_tool(
            "query-docs", {"libraryId": "/org/docs", "query": "cache"}
        )
        return tools, (first, second)
