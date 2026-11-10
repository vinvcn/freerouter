"""Idle page freeze/activate for the NVIDIA Playground wrapper.

The Playground page runs hCaptcha + React JS continuously (~45-55% CPU per
tab even when idle). ``Page.setWebLifecycleState {frozen}`` drops that to
~0%. The wrapper activates the page just before minting a token and freezes
it again after a configurable idle delay.

Feature flag: ``NIM_FREEZE_IDLE=1`` (off by default). Grace period
``NIM_IDLE_FREEZE_AFTER_S`` (default 120s). Freeze is best-effort: any CDP
failure is logged and ignored so requests are never blocked.
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Any

log = logging.getLogger(__name__)


class IdleFreezer:
    """Freeze one wrapper's Playground page when no request is in flight.

    The backend calls :meth:`wake` before each request and :meth:`done`
    afterwards. The watchdog loop freezes the page once it has been idle
    for ``idle_after_s`` seconds. Freezing is best-effort and never fails
    a request.
    """

    def __init__(
        self,
        cdp: Any,
        page_url_substr: str,
        *,
        idle_after_s: float = 120.0,
    ) -> None:
        self.cdp = cdp
        self.page_url_substr = page_url_substr
        self.idle_after_s = idle_after_s
        self.last_activity = time.monotonic()
        self._frozen = False
        self._lock = asyncio.Lock()

    @property
    def frozen(self) -> bool:
        return self._frozen

    async def wake(self) -> None:
        """Activate the page for an incoming request."""
        self.last_activity = time.monotonic()
        async with self._lock:
            if self._frozen:
                await self._set_state("active")
                log.info("playground page activated")

    async def done(self) -> None:
        """Record the end of a request."""
        self.last_activity = time.monotonic()

    async def freeze_if_idle(self) -> None:
        """Single freeze check (testable). Called by watchdog loop."""
        if self._frozen:
            return
        if time.monotonic() - self.last_activity < self.idle_after_s:
            return
        await self._set_state("frozen")
        log.info("page frozen after %.0fs idle", self.idle_after_s)

    async def watchdog(self, interval_s: float = 5.0) -> None:
        """Background loop; create_task(freezer.watchdog())."""
        while True:
            await asyncio.sleep(interval_s)
            await self.freeze_if_idle()

    async def _set_state(self, state: str) -> None:
        cdp = self.cdp
        try:
            await cdp.connect()
            pages = await cdp.find_pages(self.page_url_substr)
            if not pages:
                return
            sid = await cdp.attach(pages[0]["targetId"])
            await cdp.send(
                "Page.setWebLifecycleState",
                {"state": state},
                session_id=sid,
            )
            self._frozen = state == "frozen"
        except Exception as exc:  # noqa: BLE001 - best-effort
            log.debug("freeze state=%s failed: %s", state, exc)
