"""One browser node with isolated model contexts and request-scoped wakeups."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .cdp import CDPClient
from .errors import (
    BrowserUnavailable,
    OpenAIError,
    TokenUnavailable,
    UpstreamProtocolError,
)
from .image_api import ImageJob
from .image_models import IMAGE_MODELS, ImageModel
from .nebula_raf import PAUSE_NEBULA_JS, install_nebula_control
from .tokens import MINT_JS

log = logging.getLogger(__name__)

PAGE_STATE_JS = r"""(() => ({
  url: location.href,
  run: [...document.querySelectorAll('button')].some(e => e.innerText.trim() === 'Run'),
  modes: [...document.querySelectorAll('[role=combobox]')].map(e => e.innerText.trim()),
  prompt: !!document.querySelector('textarea'),
  inputs: [...document.querySelectorAll('input')].map(e => ({type: e.type, name: e.name, accept: e.accept})),
  upload: [...document.querySelectorAll('input')].some(e => e.type === 'file'),
  hcaptcha: typeof hcaptcha,
  widget: !!document.querySelector('iframe[data-hcaptcha-widget-id]'),
  uploadVisible: [...document.querySelectorAll('button')].some(e => /upload/i.test(e.innerText)),
  quota: document.body.innerText.match(/\d+ \/ \d+ requests remaining/)?.[0] || null,
  nebula: window.__nebulaRafControl?.state?.() || {installed: false},
  text: document.body.innerText.slice(-500),
  label: document.title,
  owner: document.documentElement.dataset.nimImageOwner || null
}))()"""


@dataclass
class Page:
    model: ImageModel
    target_id: str
    session_id: str
    context_id: str | None
    last_used: float = 0.0
    frozen: bool = False
    enabled: bool = True
    last_error: str | None = None

    def public(self) -> dict[str, Any]:
        return {
            "model": self.model.public_id,
            "target_id": self.target_id,
            "context_id": self.context_id,
            "enabled": self.enabled,
            "frozen": self.frozen,
            "idle_s": round(max(0.0, time.monotonic() - self.last_used), 1),
            "last_error": self.last_error,
        }


class ImageBrowser:
    """Browser lifetime is owned by the launcher; this class owns only its CDP."""

    def __init__(self, ws_url: str, *, idle_after_s: float = 120.0) -> None:
        self.cdp = CDPClient(ws_url, timeout=25)
        self.idle_after_s = idle_after_s
        self.pages: dict[str, Page] = {}
        self._desired = {model.public_id: model.available for model in IMAGE_MODELS}
        self._lock = asyncio.Lock()
        self._http: Any = None
        self.node_label = "Hongkong-02"

    async def close(self) -> None:
        await self.cdp.close()
        if self._http is not None:
            await self._http.aclose()
            self._http = None

    def set_enabled(self, public_id: str, enabled: bool) -> None:
        self._desired[public_id] = enabled
        page = self.pages.get(public_id)
        if page is not None:
            page.enabled = enabled
            page.last_error = None

    async def ensure_pages(self) -> None:
        for page in self.pages.values():
            if page.enabled and page.frozen:
                await self._set_frozen(page, False)

    async def set_model_state(self, model: ImageModel, enabled: bool) -> None:
        """Apply desired state only to one model's context."""
        async with self._lock:
            self.set_enabled(model.public_id, enabled)
            page = self.pages.get(model.public_id)
            if page is None:
                return
            page.enabled = enabled
            page.last_error = None
            if not enabled:
                await self._set_frozen(page, True)
                return
            await self._set_frozen(page, False)
            state = await self.cdp.evaluate(
                page.session_id, PAGE_STATE_JS, await_promise=False, timeout=15
            )
            if not (state["run"] and state["hcaptcha"] == "object" and state["widget"]):
                raise BrowserUnavailable(f"{model.public_id} is not ready after enable")

    async def _rebuild_model(self, model: ImageModel, *, node_label: str) -> None:
        old = self.pages.get(model.public_id)
        if old is not None:
            try:
                await self.cdp.send("Target.closeTarget", {"targetId": old.target_id})
                if old.context_id:
                    await self.cdp.send(
                        "Target.disposeBrowserContext",
                        {"browserContextId": old.context_id},
                    )
            except Exception as exc:
                log.debug("closing stale image context failed: %s", exc)
            self.pages.pop(model.public_id, None)
        if not model.available:
            return
        self.set_enabled(model.public_id, True)
        page = await create_page(self.cdp, model, node_label=node_label)
        page.enabled = True
        self.pages[model.public_id] = page

    async def retry_model(self, model: ImageModel, *, node_label: str) -> None:
        """Rebuild exactly one context and return only when it is actually ready."""
        async with self._lock:
            await self._rebuild_model(model, node_label=node_label)
            page = self.pages.get(model.public_id)
            if page is None:
                return
            if page.frozen:
                await self._set_frozen(page, False)
            state = await _wait_ready(self.cdp, page.session_id, timeout_s=45)
            if not (state["run"] and state["hcaptcha"] == "object" and state["widget"]):
                raise BrowserUnavailable(
                    f"{model.public_id} is not ready after rebuild"
                )
            await _label(self.cdp, page.session_id, model, node_label)
            page.enabled = True
            page.last_error = None

    async def freeze_idle(self) -> None:
        async with self._lock:
            for page in list(self.pages.values()):
                if not page.enabled or page.frozen:
                    continue
                if time.monotonic() - page.last_used < self.idle_after_s:
                    continue
                try:
                    state = await self.cdp.evaluate(
                        page.session_id, PAGE_STATE_JS, await_promise=False, timeout=5
                    )
                    if not (
                        state["run"]
                        and state["hcaptcha"] == "object"
                        and state["widget"]
                    ):
                        await self._prepare_page(page)
                except Exception as exc:
                    page.last_error = str(exc)[:500]
                    log.warning("idle image page recovery failed: %s", exc)
                current = self.pages.get(page.model.public_id)
                if current is not None and not current.frozen:
                    await self._set_frozen(current, True)

    async def snapshot(self, *, inspect: bool = False) -> list[dict[str, Any]]:
        """Live inspection may thaw pages. HTTP callers must hold a drain lease."""
        result = []
        for model, page in list(self.pages.items()):
            data = page.public()
            if inspect and page.enabled:
                try:
                    if page.frozen:
                        await self._set_frozen(page, False)
                    state = await self.cdp.evaluate(
                        page.session_id, PAGE_STATE_JS, await_promise=False, timeout=5
                    )
                    data.update(
                        {
                            "ready": state["run"] and state["hcaptcha"] == "object",
                            "upload": state["upload"],
                            "quota": state["quota"],
                            "nebula": state["nebula"],
                        }
                    )
                except Exception as exc:
                    data.update({"ready": False, "error": str(exc)[:300]})
            else:
                data.update(
                    {
                        "ready": page.enabled
                        and page.frozen
                        and page.last_error is None,
                        "upload": None,
                        "nebula": {"paused": page.frozen},
                    }
                )
            result.append(data)
        return result

    async def _set_frozen(self, page: Page, frozen: bool) -> None:
        await self.cdp.send(
            "Page.setWebLifecycleState",
            {"state": "frozen" if frozen else "active"},
            session_id=page.session_id,
        )
        page.frozen = frozen
        page.last_used = time.monotonic()

    async def _prepare_page(self, page: Page) -> Page:
        """Revalidate the current target before using its hCaptcha widget."""
        try:
            if page.frozen:
                await self._set_frozen(page, False)
            state = await self.cdp.evaluate(
                page.session_id, PAGE_STATE_JS, await_promise=False, timeout=15
            )
            owner = json.loads(state.get("owner") or "null")
            if (
                state["run"]
                and state["hcaptcha"] == "object"
                and state["widget"]
                and owner == {"model": page.model.public_id, "node": self.node_label}
            ):
                return page
        except Exception as exc:
            log.info("image page needs recovery before minting: %s", exc)
        try:
            await self.cdp.send(
                "Emulation.setFocusEmulationEnabled",
                {"enabled": True},
                session_id=page.session_id,
            )
            await self.cdp.send("Page.bringToFront", session_id=page.session_id)
            await self.cdp.send("Page.reload", session_id=page.session_id)
            state = await _wait_ready(self.cdp, page.session_id, timeout_s=45)
            if state["run"] and state["hcaptcha"] == "object" and state["widget"]:
                await _label(self.cdp, page.session_id, page.model, self.node_label)
                await install_nebula_control(self.cdp, page.session_id, paused=True)
                page.enabled = True
                page.frozen = False
                page.last_error = None
                page.last_used = time.monotonic()
                return page
        except Exception as exc:
            log.info("image page reload recovery failed: %s", exc)
        await self._rebuild_model(page.model, node_label=self.node_label)
        replacement = self.pages[page.model.public_id]
        if replacement.frozen:
            await self._set_frozen(replacement, False)
        state = await self.cdp.evaluate(
            replacement.session_id, PAGE_STATE_JS, await_promise=False, timeout=15
        )
        if not (state["run"] and state["hcaptcha"] == "object" and state["widget"]):
            replacement.enabled = False
            raise BrowserUnavailable(
                f"{page.model.public_id} did not recover a ready image composer"
            )
        return replacement

    async def recover_stale_pages(self) -> None:
        async with self._lock:
            stale = [
                page
                for page in self.pages.values()
                if page.model.available
                and page.last_error == "owned page needs recovery"
            ]
            for page in stale:
                self.pages[page.model.public_id] = await self._prepare_page(page)

    async def _mint(self, page: Page) -> str:
        try:
            token = await self.cdp.evaluate(
                page.session_id, MINT_JS, await_promise=True, timeout=45
            )
        except Exception as exc:
            text = str(exc)
            if "challenge" in text.lower() or "captcha" in text.lower():
                raise TokenUnavailable(
                    f"hCaptcha requires user attention: {text[:300]}"
                ) from exc
            raise TokenUnavailable(f"could not mint hCaptcha: {text[:300]}") from exc
        if not token:
            raise TokenUnavailable("hCaptcha returned no token")
        return token

    async def run(
        self, job: ImageJob, *, proxy: str | None, timeout_s: float
    ) -> dict[str, Any]:
        page = self.pages.get(job.model.public_id)
        if page is None:
            raise BrowserUnavailable("model browser context is not registered")
        if not page.enabled:
            raise OpenAIError(
                "model is disabled", status_code=503, code="model_disabled"
            )
        async with self._lock:
            if not page.enabled or not self._desired.get(job.model.public_id, False):
                raise OpenAIError(
                    "model is disabled", status_code=503, code="model_disabled"
                )
            page.last_used = time.monotonic()
            page = await self._prepare_page(page)
            page.last_used = time.monotonic()
            try:
                await self.cdp.send(
                    "Emulation.setFocusEmulationEnabled",
                    {"enabled": True},
                    session_id=page.session_id,
                )
                for attempt in range(2):
                    try:
                        token = await self._mint(page)
                        result = await self._predict(
                            job, token, proxy=proxy, timeout_s=timeout_s
                        )
                        page.last_error = None
                        return result
                    except TokenUnavailable:
                        if attempt == 1:
                            raise
                        log.info(
                            "image token failed; revalidating %s before one retry",
                            page.model.public_id,
                        )
                        await asyncio.sleep(0.5)
                        page = await self._prepare_page(page)
                        await self.cdp.send(
                            "Emulation.setFocusEmulationEnabled",
                            {"enabled": True},
                            session_id=page.session_id,
                        )
            except Exception as exc:
                page.last_error = str(exc)[:500]
                raise
            finally:
                page.last_used = time.monotonic()
                try:
                    await self.cdp.send(
                        "Emulation.setFocusEmulationEnabled",
                        {"enabled": False},
                        session_id=page.session_id,
                    )
                    await self.cdp.evaluate(
                        page.session_id,
                        PAUSE_NEBULA_JS,
                        await_promise=False,
                        timeout=10,
                    )
                except Exception as exc:
                    log.debug("request-scoped Nebula pause failed: %s", exc)

    async def _predict(
        self, job: ImageJob, token: str, *, proxy: str | None, timeout_s: float
    ) -> dict[str, Any]:
        import httpx

        if self._http is None:
            options = {"proxy": proxy, "trust_env": False} if proxy else {}
            self._http = httpx.AsyncClient(
                timeout=httpx.Timeout(timeout_s, connect=20.0),
                follow_redirects=False,
                **options,
            )
        assert job.model.function_id
        try:
            response = await self._http.post(
                job.model.buildapi_url,
                headers={
                    "accept": "application/json",
                    "content-type": "application/json",
                    "nv-function-id": job.model.function_id,
                    "nv-captcha-token": token,
                },
                json=job.upstream_payload(),
            )
        except httpx.HTTPError as exc:
            raise OpenAIError(
                f"NVIDIA transport failed: {exc}",
                status_code=502,
                code="upstream_transport",
            ) from exc
        raw = response.text
        if response.status_code != 200:
            low = raw.lower()
            if "captcha" in low or "token is invalid" in low:
                raise TokenUnavailable(
                    f"NVIDIA rejected the hCaptcha token: HTTP {response.status_code}"
                )
            raise OpenAIError(
                f"NVIDIA HTTP {response.status_code}: {raw[:500]}",
                status_code=429 if response.status_code == 429 else 502,
                code="upstream_error",
            )
        try:
            payload = response.json()
        except ValueError as exc:
            raise UpstreamProtocolError(
                "NVIDIA returned a non-JSON image response"
            ) from exc
        if not isinstance(payload, dict):
            raise UpstreamProtocolError("NVIDIA returned an invalid image response")
        return payload


async def create_page(
    cdp: CDPClient,
    model: ImageModel,
    *,
    node_label: str,
    keep_diagnostic: bool = False,
) -> Page:
    """Create one owned context; only ready models enter the request path."""
    context = await cdp.send("Target.createBrowserContext", {"disposeOnDetach": False})
    context_id = str(context["browserContextId"])
    created = await cdp.send(
        "Target.createTarget",
        {
            "url": "about:blank",
            "browserContextId": context_id,
            "background": False,
        },
    )
    target_id = str(created["targetId"])
    sid = await cdp.attach(target_id)
    page = Page(model, target_id, sid, context_id, last_used=time.monotonic())
    try:
        await cdp.send("Page.enable", session_id=sid)
        owner = json.dumps(
            {"model": model.public_id, "node": node_label}, separators=(",", ":")
        )
        await cdp.send(
            "Page.addScriptToEvaluateOnNewDocument",
            {
                "source": f"document.documentElement.dataset.nimImageOwner = {json.dumps(owner)};"
            },
            session_id=sid,
        )
        await install_nebula_control(cdp, sid, paused=True)
        await cdp.send(
            "Emulation.setFocusEmulationEnabled", {"enabled": True}, session_id=sid
        )
        await cdp.send("Page.navigate", {"url": model.page_url}, session_id=sid)
        await cdp.send("Page.bringToFront", session_id=sid)
        diagnostic = keep_diagnostic and not model.available
        state = await _wait_ready(cdp, sid, timeout_s=12 if diagnostic else 100)
        await _label(cdp, sid, model, node_label)
        ready = state["run"] and state["hcaptcha"] == "object" and state["widget"]
        if not ready and not diagnostic:
            raise BrowserUnavailable(
                f"{model.public_id} has no ready image composer: {json.dumps({k: v for k, v in state.items() if k != 'nebula'})}"
            )
        await install_nebula_control(cdp, sid, paused=True)
        await cdp.send(
            "Emulation.setFocusEmulationEnabled", {"enabled": False}, session_id=sid
        )
        page.enabled = ready and model.available
        page.frozen = True
        page.last_error = None if ready else model.unavailable_reason
        await cdp.send("Page.setWebLifecycleState", {"state": "frozen"}, session_id=sid)
        return page
    except Exception:
        await cdp.send("Target.closeTarget", {"targetId": target_id})
        await cdp.send("Target.disposeBrowserContext", {"browserContextId": context_id})
        raise


async def read_owner(cdp: CDPClient, target_id: str) -> str | None:
    """Read only the ownership marker; readiness is a separate concern."""
    sid = await cdp.attach(target_id)
    return await cdp.evaluate(
        sid,
        "document.documentElement.dataset.nimImageOwner || null",
        await_promise=False,
        timeout=10,
    )


async def _wait_ready(
    cdp: CDPClient, sid: str, timeout_s: float = 100
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_s
    state: dict[str, Any] = {}
    while time.monotonic() < deadline:
        try:
            state = await cdp.evaluate(
                sid, PAGE_STATE_JS, await_promise=False, timeout=8
            )
            if state["run"] and state["hcaptcha"] == "object" and state["widget"]:
                return state
            for label in ("Accept All", "Acknowledge & Continue"):
                clicked = await cdp.evaluate(
                    sid,
                    """(() => {
                  const b = [...document.querySelectorAll('button')].find(
                    e => e.innerText.trim() === %s && e.getBoundingClientRect().width > 0
                  ); if (!b) return false; b.click(); return true;
                })()"""
                    % json.dumps(label),
                    await_promise=False,
                )
                if clicked:
                    await asyncio.sleep(1)
        except Exception:
            pass
        await asyncio.sleep(1)
    return state


async def _label(cdp: CDPClient, sid: str, model: ImageModel, node_label: str) -> None:
    owner = {"model": model.public_id, "node": node_label}
    await cdp.evaluate(
        sid,
        """(() => {
          document.documentElement.dataset.nimImageOwner = %s;
          document.title = %s;
          return document.documentElement.dataset.nimImageOwner;
        })()"""
        % (
            json.dumps(json.dumps(owner, separators=(",", ":"))),
            json.dumps(f"{model.public_id} | {node_label}"),
        ),
        await_promise=False,
    )


async def adopt_pages(
    cdp: CDPClient,
    models: list[ImageModel],
    *,
    node_label: str,
    desired: dict[str, bool] | None = None,
    registry_path: Path | None = None,
) -> dict[str, Page]:
    """Adopt marked pages, or exact targets recorded by this node's preparer."""
    registry: dict[str, dict[str, str]] = {}
    if registry_path and registry_path.is_file():
        try:
            raw = json.loads(registry_path.read_text(encoding="utf-8"))
            if raw.get("node") == node_label:
                registry = {
                    item["model"]: item
                    for item in raw.get("pages", [])
                    if isinstance(item, dict)
                    and item.get("status") in {"ready", "adopted", "diagnostic_frozen"}
                }
        except (OSError, ValueError, TypeError, KeyError):
            log.warning("ignored invalid image page registry: %s", registry_path)
    targets = (await cdp.send("Target.getTargets")).get("targetInfos", [])
    pages: dict[str, Page] = {}
    for model in models:
        for target in targets:
            if target.get("type") != "page" or not model.matches_page_url(
                target.get("url") or ""
            ):
                continue
            try:
                sid = await cdp.attach(str(target["targetId"]))
                state = await cdp.evaluate(
                    sid, PAGE_STATE_JS, await_promise=False, timeout=10
                )
            except Exception as exc:
                log.debug(
                    "cannot inspect owned image candidate %s: %s",
                    target.get("targetId"),
                    exc,
                )
                continue
            log.debug(
                "image candidate model=%s target=%s owner=%r run=%r hcaptcha=%r widget=%r",
                model.slug,
                target.get("targetId"),
                state.get("owner"),
                state.get("run"),
                state.get("hcaptcha"),
                state.get("widget"),
            )
            marked = state.get("owner") == json.dumps(
                {"model": model.public_id, "node": node_label}, separators=(",", ":")
            )
            recorded = registry.get(model.public_id, {})
            registered = recorded.get("target_id") == target.get(
                "targetId"
            ) and recorded.get("context_id") == target.get("browserContextId")
            if not marked and not registered:
                continue
            if registered and not marked:
                await _label(cdp, sid, model, node_label)
            ready = state["run"] and state["hcaptcha"] == "object" and state["widget"]
            if not ready and model.available:
                try:
                    await cdp.send(
                        "Page.setWebLifecycleState",
                        {"state": "active"},
                        session_id=sid,
                    )
                    state = await cdp.evaluate(
                        sid, PAGE_STATE_JS, await_promise=False, timeout=15
                    )
                except Exception as exc:
                    raise BrowserUnavailable(
                        f"owned page could not be awakened: {model.public_id}: {exc}"
                    ) from exc
                ready = (
                    state["run"] and state["hcaptcha"] == "object" and state["widget"]
                )
            if not ready and model.available:
                log.warning(
                    "owned image page is stale and will be rebuilt: %s", model.public_id
                )
            if model.public_id in pages:
                # Keep the first deterministic owned target; preparation closes
                # only these positively identified duplicate contexts.
                continue
            page = Page(
                model,
                str(target["targetId"]),
                sid,
                target.get("browserContextId"),
                last_used=time.monotonic(),
            )
            desired_enabled = model.available
            if desired is not None and desired.get(model.public_id) is not None:
                desired_enabled = bool(desired[model.public_id])
            page.enabled = model.available and desired_enabled
            page.frozen = True
            page.last_error = (
                None
                if ready
                else model.unavailable_reason or "owned page needs recovery"
            )
            if page.frozen and model.available:
                await cdp.send(
                    "Page.setWebLifecycleState", {"state": "frozen"}, session_id=sid
                )
            pages[model.public_id] = page
    return pages
