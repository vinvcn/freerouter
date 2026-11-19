from __future__ import annotations

import asyncio
import json
import os
import socket
from typing import Any

from .cdp import CDPError


class HarnessCDPClient:
    """CDP over the browser-use / browser-harness daemon's Unix socket.

    Chrome 147+ may accept only one browser-level CDP connection. When the
    harness daemon already owns it, reuse that connection instead of opening a
    second one. Each request is a one-shot newline-delimited JSON message.
    """

    def __init__(self, socket_path: str, *, timeout: float = 15.0) -> None:
        self.socket_path = socket_path
        self.timeout = timeout

    @property
    def connected(self) -> bool:
        return os.path.exists(self.socket_path)

    async def close(self) -> None:
        # No persistent connection to close.
        return None

    async def send(
        self,
        method: str,
        params: dict[str, Any] | None = None,
        *,
        session_id: str | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        request: dict[str, Any] = {
            "method": method,
            "params": params or {},
        }
        if session_id:
            request["session_id"] = session_id
        response = await asyncio.to_thread(
            self._request,
            request,
            timeout or self.timeout,
        )
        if "error" in response:
            raise CDPError(str(response["error"]))
        result = response.get("result", {})
        if not isinstance(result, dict):
            return {"value": result}
        return result

    def _request(self, request: dict[str, Any], timeout: float) -> dict[str, Any]:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(timeout)
        try:
            sock.connect(self.socket_path)
            sock.sendall((json.dumps(request) + "\n").encode("utf-8"))
            data = b""
            while not data.endswith(b"\n"):
                chunk = sock.recv(1 << 16)
                if not chunk:
                    break
                data += chunk
            if not data:
                raise CDPError("empty response from browser-harness daemon")
            return json.loads(data)
        except (OSError, json.JSONDecodeError) as exc:
            raise CDPError(f"browser-harness IPC failed: {exc}") from exc
        finally:
            sock.close()

    async def evaluate(
        self,
        session_id: str,
        expression: str,
        *,
        await_promise: bool = True,
        timeout: float | None = None,
        return_by_value: bool = True,
    ) -> Any:
        result = await self.send(
            "Runtime.evaluate",
            {
                "expression": expression,
                "awaitPromise": await_promise,
                "returnByValue": return_by_value,
                "userGesture": False,
            },
            session_id=session_id,
            timeout=timeout,
        )
        details = result.get("exceptionDetails")
        if details:
            desc = (
                (details.get("exception") or {}).get("description")
                or details.get("text")
                or "JavaScript evaluation failed"
            )
            raise CDPError(desc)
        return (result.get("result") or {}).get("value")

    async def find_pages(self, url_substr: str) -> list[dict[str, Any]]:
        result = await self.send("Target.getTargets")
        return [
            target
            for target in result.get("targetInfos", [])
            if target.get("type") == "page"
            and url_substr in (target.get("url") or "")
        ]

    async def find_page(self, url_substr: str) -> dict[str, Any] | None:
        pages = await self.find_pages(url_substr)
        return pages[0] if pages else None

    async def attach(self, target_id: str) -> str:
        result = await self.send(
            "Target.attachToTarget",
            {"targetId": target_id, "flatten": True},
        )
        session_id = result.get("sessionId")
        if not session_id:
            raise CDPError("Target.attachToTarget returned no sessionId")
        return session_id

    async def create_target(self, url: str) -> str:
        context = await self.send(
            "Target.createBrowserContext", {"disposeOnDetach": False},
        )
        result = await self.send(
            "Target.createTarget",
            {
                "url": url,
                "browserContextId": context["browserContextId"],
                "background": True,
            },
        )
        target_id = result.get("targetId")
        if not target_id:
            raise CDPError("Target.createTarget returned no targetId")
        return target_id
