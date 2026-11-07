from __future__ import annotations

from typing import Any

import pytest

from nim_openai.tokens import MINT_JS, STATE_JS, WIDGET_JS, TokenBroker


class FakeCDP:
    def __init__(self, pages: list[dict[str, Any]], ready: set[str]) -> None:
        self.pages = pages
        self.ready = ready
        self.attached: dict[str, str] = {}

    async def find_pages(self, url_substr: str) -> list[dict[str, Any]]:
        return [p for p in self.pages if url_substr in p["url"]]

    async def find_page(self, url_substr: str) -> dict[str, Any] | None:
        pages = await self.find_pages(url_substr)
        return pages[0] if pages else None

    async def attach(self, target_id: str) -> str:
        session = f"sess-{target_id}"
        self.attached[target_id] = session
        return session

    async def evaluate(self, session_id: str, expression: str, **kwargs: Any) -> Any:
        target_id = session_id.removeprefix("sess-")
        if expression == STATE_JS:
            return {
                "url": "x",
                "hcaptcha": "object" if target_id in self.ready else "undefined",
                "widget": target_id in self.ready,
            }
        if expression == WIDGET_JS:
            return f"widget-{target_id}" if target_id in self.ready else None
        if expression == MINT_JS:
            return "P1_test_token"
        raise AssertionError(f"unexpected expression: {expression[:40]}")

    async def create_target(self, url: str) -> str:
        raise AssertionError("create_target should not be called")

    async def close(self) -> None:
        pass


URL_SUBSTR = "build.nvidia.com/moonshotai/kimi-k3_1-pro"


@pytest.mark.asyncio
async def test_selects_the_tab_that_has_the_widget() -> None:
    cdp = FakeCDP(
        pages=[
            {"targetId": "broken", "url": f"https://{URL_SUBSTR}/playground"},
            {"targetId": "good", "url": f"https://{URL_SUBSTR}/playground"},
        ],
        ready={"good"},
    )
    broker = TokenBroker(cdp, page_url_substr=URL_SUBSTR, widget_timeout=0)

    health = await broker.health()
    assert health["ok"] is True
    assert health["target_id"] == "good"

    lease = await broker.acquire()
    assert lease.value == "P1_test_token"


@pytest.mark.asyncio
async def test_no_ready_tab_raises() -> None:
    cdp = FakeCDP(
        pages=[{"targetId": "broken", "url": f"https://{URL_SUBSTR}/playground"}],
        ready=set(),
    )
    broker = TokenBroker(cdp, page_url_substr=URL_SUBSTR, widget_timeout=0)
    health = await broker.health()
    assert health["ok"] is False
    with pytest.raises(Exception):
        await broker.acquire()
