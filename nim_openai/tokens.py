from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass

from .cdp import CDPError, CDPTransport
from .errors import BrowserUnavailable, CaptchaChallengeRequired, TokenUnavailable


log = logging.getLogger(__name__)


@dataclass
class PageRef:
    target_id: str
    session_id: str
    widget_id: str | None = None


@dataclass
class TokenLease:
    value: str
    minted_at: float
    used: bool = False


WIDGET_JS = """(() => {
  const f = document.querySelector('iframe[data-hcaptcha-widget-id]');
  return f ? f.dataset.hcaptchaWidgetId : null;
})()"""

STATE_JS = """(() => ({
  url: location.href,
  hcaptcha: typeof window.hcaptcha,
  widget: !!document.querySelector('iframe[data-hcaptcha-widget-id]')
}))()"""

MINT_JS = """(async () => {
  const f = document.querySelector('iframe[data-hcaptcha-widget-id]');
  if (!f) throw new Error('hCaptcha widget not found');
  if (typeof hcaptcha === 'undefined') throw new Error('hCaptcha not loaded');
  const r = await hcaptcha.execute(f.dataset.hcaptchaWidgetId, {async: true});
  if (!r || !r.response) throw new Error('hCaptcha returned no token');
  return r.response;
})()"""


class TokenBroker:
    """Mint one fresh, unused hCaptcha token per LLM request.

    The Playground tab is used only as a token source. Minting is serialized
    because the invisible widget owns one execution queue.
    """

    def __init__(
        self,
        cdp: CDPTransport,
        *,
        page_url_substr: str,
        page_url: str | None = None,
        mint_timeout: float = 30.0,
        page_ready_timeout: float = 30.0,
        widget_timeout: float = 20.0,
    ) -> None:
        self.cdp = cdp
        self.page_url_substr = page_url_substr
        self.page_url = page_url
        self.mint_timeout = mint_timeout
        self.page_ready_timeout = page_ready_timeout
        self.widget_timeout = widget_timeout
        self._lock = asyncio.Lock()
        self._page: PageRef | None = None

    async def close(self) -> None:
        await self.cdp.close()
        self._page = None

    async def health(self) -> dict[str, object]:
        try:
            page = await self._ensure_page(create=False)
            state = await self.cdp.evaluate(
                page.session_id,
                STATE_JS,
                await_promise=False,
                timeout=10,
            )
            ok = bool(page.widget_id) and state.get("hcaptcha") == "object"
            return {
                "ok": ok,
                "target_id": page.target_id,
                "widget_id": page.widget_id,
                "page": state,
            }
        except Exception as exc:  # noqa: BLE001 - health reports failures
            return {"ok": False, "error": str(exc)}

    async def acquire(self) -> TokenLease:
        async with self._lock:
            page = await self._ensure_page(create=True)
            token = await self._mint(page)
            if not token:
                raise TokenUnavailable("hCaptcha returned an empty token")
            log.info("minted captcha token (%d chars)", len(token))
            return TokenLease(value=token, minted_at=time.time())

    async def _mint(self, page: PageRef) -> str:
        try:
            return await self.cdp.evaluate(
                page.session_id,
                MINT_JS,
                await_promise=True,
                timeout=self.mint_timeout,
            )
        except CDPError as exc:
            text = str(exc)
            low = text.lower()
            if "challenge" in low or "verify" in low or "captcha" in low:
                # The widget may need a human. Surface it before retrying.
                raise CaptchaChallengeRequired(
                    "hCaptcha requires an interactive challenge. "
                    "Open the Playground tab and complete it, then retry."
                ) from exc
            log.warning("token mint failed, refreshing widget: %s", text)

        # Widget id or page state may have changed (reload, navigation).
        self._page = None
        page = await self._ensure_page(create=False)
        try:
            token = await self.cdp.evaluate(
                page.session_id,
                MINT_JS,
                await_promise=True,
                timeout=self.mint_timeout,
            )
        except CDPError as exc:
            low = str(exc).lower()
            if "challenge" in low or "verify" in low or "captcha" in low:
                raise CaptchaChallengeRequired(
                    "hCaptcha requires an interactive challenge. "
                    "Open the Playground tab and complete it, then retry."
                ) from exc
            raise TokenUnavailable(f"could not mint hCaptcha token: {exc}") from exc
        if not token:
            raise TokenUnavailable("hCaptcha returned an empty token")
        return token

    async def _ensure_page(self, *, create: bool) -> PageRef:
        pages = await self.cdp.find_pages(self.page_url_substr)
        if not pages and create and self.page_url:
            log.info("playground tab not found, opening %s", self.page_url)
            await self.cdp.create_target(self.page_url)
            pages = await self._wait_for_pages()

        if not pages:
            raise BrowserUnavailable(
                f"No Chrome tab matches {self.page_url_substr!r}. "
                "Open the Playground tab and keep it open."
            )

        page = await self._select_page(
            pages,
            wait_seconds=self.widget_timeout if create else 0.0,
        )
        if page is None:
            raise TokenUnavailable(
                "No matching Playground tab has a loaded hCaptcha widget. "
                "Reload the tab, wait for the composer, then retry."
            )
        self._page = page
        return page

    async def _select_page(
        self,
        pages: list[dict[str, object]],
        *,
        wait_seconds: float,
    ) -> PageRef | None:
        deadline = time.monotonic() + wait_seconds
        while True:
            for target in pages:
                target_id = str(target["targetId"])
                session_id: str | None = None
                try:
                    if self._page is not None and self._page.target_id == target_id:
                        try:
                            state = await self.cdp.evaluate(
                                self._page.session_id,
                                STATE_JS,
                                await_promise=False,
                                timeout=5,
                            )
                            session_id = self._page.session_id
                        except CDPError:
                            session_id = None
                    if session_id is None:
                        session_id = await self.cdp.attach(target_id)
                        state = await self.cdp.evaluate(
                            session_id,
                            STATE_JS,
                            await_promise=False,
                            timeout=5,
                        )

                    if state.get("hcaptcha") != "object":
                        continue
                    widget_id = await self.cdp.evaluate(
                        session_id,
                        WIDGET_JS,
                        await_promise=False,
                        timeout=5,
                    )
                    if widget_id:
                        return PageRef(
                            target_id=target_id,
                            session_id=session_id,
                            widget_id=widget_id,
                        )
                except Exception as exc:  # noqa: BLE001 - try the next tab
                    log.debug("candidate tab %s failed: %s", target_id, exc)
                    continue

            if time.monotonic() >= deadline:
                return None
            await asyncio.sleep(0.5)

    async def _wait_for_pages(self) -> list[dict[str, object]]:
        deadline = time.monotonic() + self.page_ready_timeout
        while time.monotonic() < deadline:
            pages = await self.cdp.find_pages(self.page_url_substr)
            if pages:
                return pages
            await asyncio.sleep(0.5)
        raise BrowserUnavailable(
            f"Opened {self.page_url!r} but no matching tab appeared within "
            f"{self.page_ready_timeout:.0f}s."
        )
