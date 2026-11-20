from __future__ import annotations

import asyncio
import contextlib
import itertools
import json
import logging
import urllib.parse
import urllib.request
from collections.abc import Awaitable, Callable
from typing import Any, Protocol

import websockets


log = logging.getLogger(__name__)


def browser_ws_from_http(ws_url: str) -> str | None:
    """Fetch the current browser WebSocket URL via /json/version.

    Chrome rotates the browser UUID in the WebSocket path whenever the
    browser target is recreated, so a URL captured at wrapper startup can
    go stale (every call then 404s). The dedicated Chrome profiles serve
    /json/version; the default desktop profile may 404, in which case this
    returns None and the caller re-raises the original error.
    """
    parsed = urllib.parse.urlsplit(ws_url)
    if parsed.scheme != "ws" or not parsed.hostname:
        return None
    try:
        port = parsed.port or 80
    except ValueError:
        return None
    try:
        with urllib.request.urlopen(
            f"http://{parsed.hostname}:{port}/json/version", timeout=2,
        ) as response:
            data = json.load(response)
    except Exception:  # noqa: BLE001 - resolution is best effort
        return None
    url = data.get("webSocketDebuggerUrl")
    return url if isinstance(url, str) and url else None


class CDPError(RuntimeError):
    pass


class CDPTransport(Protocol):
    async def send(
        self,
        method: str,
        params: dict[str, Any] | None = None,
        *,
        session_id: str | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]: ...

    async def evaluate(
        self,
        session_id: str,
        expression: str,
        *,
        await_promise: bool = True,
        timeout: float | None = None,
        return_by_value: bool = True,
    ) -> Any: ...

    async def find_page(self, url_substr: str) -> dict[str, Any] | None: ...

    async def find_pages(self, url_substr: str) -> list[dict[str, Any]]: ...

    async def attach(self, target_id: str) -> str: ...

    async def create_target(self, url: str) -> str: ...

    async def close(self) -> None: ...


class CDPClient:
    """Minimal Chrome DevTools Protocol client over the browser WebSocket.

    Uses the browser-level endpoint (not /json/version), which works with
    Chrome 147+ where /json/version returns 404 for the default profile.
    """

    def __init__(self, ws_url: str, *, timeout: float = 15.0) -> None:
        self.ws_url = ws_url
        self.timeout = timeout
        self._ws: Any | None = None
        self._ids = itertools.count(1)
        self._pending: dict[int, asyncio.Future[Any]] = {}
        self._recv_task: asyncio.Task[None] | None = None
        self._connect_lock = asyncio.Lock()
        self._event_listeners: list[
            Callable[[dict[str, Any]], Awaitable[None]]
        ] = []

    @property
    def connected(self) -> bool:
        return self._ws is not None

    def add_event_listener(
        self, listener: Callable[[dict[str, Any]], Awaitable[None]]
    ) -> None:
        """Observe CDP events without changing request/response dispatch."""
        self._event_listeners.append(listener)

    async def _dispatch_event(self, msg: dict[str, Any]) -> None:
        for listener in tuple(self._event_listeners):
            try:
                await listener(msg)
            except Exception as exc:  # noqa: BLE001 - observers are optional
                log.debug("CDP event listener failed: %s", exc)

    async def _open(self, url: str) -> Any:
        ws = await websockets.connect(
            url,
            max_size=16 * 1024 * 1024,
            open_timeout=self.timeout,
            close_timeout=5,
        )
        self._recv_task = asyncio.create_task(self._recv_loop())
        return ws

    async def connect(self) -> None:
        if self._ws is not None:
            return
        async with self._connect_lock:
            if self._ws is not None:
                return
            try:
                self._ws = await self._open(self.ws_url)
            except Exception as exc:
                # The browser UUID changes whenever Chrome recreates its
                # browser target (restart, crash recovery). Re-resolve once
                # from /json/version before giving up.
                fresh = await asyncio.to_thread(browser_ws_from_http, self.ws_url)
                if not fresh or fresh == self.ws_url:
                    raise
                log.warning(
                    "CDP endpoint rejected (%s); retrying with %s", exc, fresh,
                )
                self.ws_url = fresh
                self._ws = await self._open(fresh)
            log.debug("CDP connected to %s", self.ws_url)

    async def close(self) -> None:
        ws = self._ws
        self._ws = None
        if self._recv_task is not None:
            self._recv_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._recv_task
            self._recv_task = None
        if ws is not None:
            with contextlib.suppress(Exception):
                await ws.close()
        self._fail_pending(CDPError("CDP connection closed"))

    def _fail_pending(self, exc: Exception) -> None:
        pending = list(self._pending.values())
        self._pending.clear()
        for fut in pending:
            if not fut.done():
                fut.set_exception(exc)

    async def _recv_loop(self) -> None:
        ws = self._ws
        if ws is None:
            return
        try:
            async for raw in ws:
                try:
                    msg = json.loads(raw)
                except json.JSONDecodeError:
                    continue
                msg_id = msg.get("id")
                if msg_id is None:
                    await self._dispatch_event(msg)
                    continue
                fut = self._pending.pop(msg_id, None)
                if fut is None or fut.done():
                    continue
                if "error" in msg:
                    err = msg["error"]
                    fut.set_exception(
                        CDPError(
                            f"{err.get('code', '?')}: {err.get('message', 'CDP error')}"
                        )
                    )
                else:
                    fut.set_result(msg.get("result", {}))
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - transport failure
            log.warning("CDP receive loop ended: %s", exc)
            self._ws = None
            self._fail_pending(CDPError(f"CDP connection lost: {exc}"))

    async def send(
        self,
        method: str,
        params: dict[str, Any] | None = None,
        *,
        session_id: str | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        await self.connect()
        ws = self._ws
        if ws is None:
            raise CDPError("not connected")

        msg: dict[str, Any] = {
            "id": next(self._ids),
            "method": method,
            "params": params or {},
        }
        if session_id:
            msg["sessionId"] = session_id

        fut: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
        self._pending[msg["id"]] = fut
        try:
            await ws.send(json.dumps(msg))
        except Exception:
            self._pending.pop(msg["id"], None)
            raise
        try:
            return await asyncio.wait_for(fut, timeout=timeout or self.timeout)
        except asyncio.TimeoutError as exc:
            self._pending.pop(msg["id"], None)
            raise CDPError(f"CDP timeout waiting for {method}") from exc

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
