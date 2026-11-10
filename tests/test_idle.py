from __future__ import annotations

from typing import Any

import pytest

from nim_openai.idle import IdleFreezer


class FakeCDP:
    """Minimal fake CDP with the shape IdleFreezer uses."""

    def __init__(self, fail: bool = False) -> None:
        self.fail = fail
        self.states: list[str] = []

    async def connect(self) -> None:
        pass

    async def find_pages(self, substr: str) -> list[dict[str, Any]]:
        if substr == "missing":
            return []
        return [{"targetId": "T1", "url": "https://build.nvidia.com/x"}]

    async def attach(self, tid: str) -> str:
        return "sid-1"

    async def send(
        self,
        method: str,
        params: dict[str, Any],
        *,
        session_id: str | None = None,
    ) -> dict[str, Any]:
        if method == "Page.setWebLifecycleState":
            self.states.append(params["state"])
        return {}


@pytest.mark.asyncio
async def test_wake_is_noop_when_active():
    cdp = FakeCDP()
    f = IdleFreezer(cdp, "substr", idle_after_s=60)
    await f.wake()
    assert f.frozen is False
    assert cdp.states == []


@pytest.mark.asyncio
async def test_freezes_after_idle_threshold():
    class FakeCDP:
        def __init__(self) -> None:
            self.states: list[str] = []

        async def connect(self) -> None:
            pass

        async def find_pages(self, substr):
            return [{"targetId": "T1"}]

        async def attach(self, tid):
            return "sid-1"

        async def send(self, method, params, *, session_id=None):
            self.states.append(params.get("state"))

    f = IdleFreezer(FakeCDP(), "substr", idle_after_s=0.05)
    assert f.frozen is False
    f.last_activity = 0  # force idle
    await f.freeze_if_idle()
    assert f.frozen is True
    await f.wake()
    assert f.frozen is False


@pytest.mark.asyncio
async def test_watchdog_does_not_freeze_recent_activity():
    class FakeCDP:
        async def connect(self): pass
        async def find_pages(self, substr): return []
        async def attach(self, tid): return "sid-1"
        async def send(self, method, params, *, session_id=None): pass
    f = IdleFreezer(FakeCDP(), "substr", idle_after_s=0.5)
    await f.done()
    await f.freeze_if_idle()
    assert f.frozen is False


@pytest.mark.asyncio
async def test_done_updates_activity():
    f = IdleFreezer(FakeCDP(), "substr", idle_after_s=0.1)
    await f.done()
    assert f.frozen is False
