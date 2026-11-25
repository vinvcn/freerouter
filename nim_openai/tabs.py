"""Create, inspect and remove one Playground model tab.

The node Chrome process is shared by every model on that node.  Lifecycle
operations must therefore act on exactly one model's pages and browser
contexts, never on the browser or another model's state.
"""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any

from .cdp import CDPClient
from .models import PlaygroundModel
from .nebula_raf import navigate_with_nebula_control, nebula_control
from .tokens import STATE_JS


async def _targets(cdp: CDPClient) -> list[dict[str, Any]]:
    result = await cdp.send("Target.getTargets")
    return list(result.get("targetInfos", []))


async def _model_pages(
    cdp: CDPClient, model: PlaygroundModel,
) -> list[dict[str, Any]]:
    return [
        target for target in await _targets(cdp)
        if target.get("type") == "page"
        and model.page_url_substr in (target.get("url") or "")
    ]


async def _wait_page(
    cdp: CDPClient, target_id: str, model: PlaygroundModel, timeout_s: float,
) -> dict[str, Any] | None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        for target in await _targets(cdp):
            if (
                target.get("targetId") == target_id
                and model.page_url_substr in (target.get("url") or "")
            ):
                return target
        await asyncio.sleep(0.5)
    return None


async def _wait_widget(
    cdp: CDPClient, session_id: str, timeout_s: float,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_s
    state: dict[str, Any] = {}
    while time.monotonic() < deadline:
        try:
            state = await cdp.evaluate(
                session_id, STATE_JS, await_promise=False, timeout=10,
            )
        except Exception as exc:  # page may still be navigating
            state = {"error": str(exc)}
        if state.get("hcaptcha") == "object" and state.get("widget") is True:
            return state
        await asyncio.sleep(1)
    return state


async def _label_tab(
    cdp: CDPClient, session_id: str, model: PlaygroundModel, node_label: str,
) -> None:
    title = f"{model.public_id} | {node_label}"
    label = json.dumps(title, ensure_ascii=False)
    await cdp.evaluate(
        session_id,
        f"""(() => {{
  const label = {label};
  const apply = () => {{ if (document.title !== label) document.title = label; }};
  apply();
  if (!window.__phLabelTimer) window.__phLabelTimer = setInterval(apply, 500);
  return document.title;
}})()""",
        await_promise=False,
        timeout=10,
    )


async def ensure_model_tab(
    ws_url: str,
    model: PlaygroundModel,
    node_label: str,
    *,
    timeout_s: float = 75,
    fresh: bool = False,
    nebula_paused: bool = True,
) -> dict[str, Any]:
    """Create or adopt one model tab, optionally replacing a broken one.

    Nebula control is installed before navigation on new tabs unless explicitly
    disabled. Adopting an existing page never reloads or changes its animation.
    """
    cdp = CDPClient(ws_url, timeout=20)
    await cdp.connect()
    try:
        pages = await _model_pages(cdp, model)
        if fresh:
            await _close_pages(cdp, pages)
            pages = []
        page = pages[0] if pages else None
        # Duplicate tabs are leftovers from older manual recovery paths.
        for duplicate in pages[1:]:
            try:
                await cdp.send(
                    "Target.closeTarget", {"targetId": duplicate["targetId"]},
                )
            except Exception:
                pass

        new_context: str | None = None
        target_id: str | None = None
        state: dict[str, Any] = {}
        if page is None:
            context = await cdp.send(
                "Target.createBrowserContext", {"disposeOnDetach": False},
            )
            new_context = str(context["browserContextId"])
            try:
                created = await cdp.send(
                    "Target.createTarget",
                    {
                        "url": "about:blank" if nebula_paused else model.page_url,
                        "browserContextId": new_context,
                        "background": False,
                    },
                )
                target_id = str(created["targetId"])
                if nebula_paused:
                    await navigate_with_nebula_control(
                        cdp, target_id, model.page_url, paused=True,
                    )
                page = await _wait_page(cdp, target_id, model, min(45, timeout_s))
                if page is None:
                    raise RuntimeError(
                        f"Playground tab was not created: {model.public_id}",
                    )
                session_id = await cdp.attach(target_id)
                state = await _wait_widget(
                    cdp, session_id, max(5, timeout_s - 20),
                )
                if not (
                    state.get("hcaptcha") == "object"
                    and state.get("widget") is True
                ):
                    raise RuntimeError(
                        f"Playground tab is not ready: {model.public_id}: {state}"
                    )
            except Exception:
                if target_id is not None:
                    try:
                        await cdp.send(
                            "Target.closeTarget", {"targetId": target_id},
                        )
                    except Exception:
                        pass
                try:
                    await cdp.send(
                        "Target.disposeBrowserContext",
                        {"browserContextId": new_context},
                    )
                except Exception:
                    pass
                raise

        session_id = await cdp.attach(str(page["targetId"]))
        if new_context is None:
            state = await _wait_widget(
                cdp, session_id, max(5, timeout_s - 20),
            )
            if not (
                state.get("hcaptcha") == "object" and state.get("widget") is True
            ):
                raise RuntimeError(
                    f"Playground tab is not ready: {model.public_id}: {state}"
                )
        await _label_tab(cdp, session_id, model, node_label)
        return {
            "target_id": page["targetId"],
            "browser_context_id": page.get("browserContextId") or new_context,
            "url": page.get("url"),
            "model": model.public_id,
            "hcaptcha": state.get("hcaptcha"),
            "widget": state.get("widget"),
        }
    finally:
        await cdp.close()


async def _close_pages(
    cdp: CDPClient, pages: list[dict[str, Any]],
) -> list[str]:
    contexts: list[str] = []
    for page in pages:
        target_id = page.get("targetId")
        if not target_id:
            continue
        context = page.get("browserContextId")
        if context and context not in contexts:
            contexts.append(str(context))
        try:
            await cdp.send("Target.closeTarget", {"targetId": target_id})
        except Exception:
            pass
    return contexts


async def close_model_tabs(ws_url: str, model: PlaygroundModel) -> int:
    """Close every page for one model and dispose only its idle contexts."""
    cdp = CDPClient(ws_url, timeout=20)
    await cdp.connect()
    try:
        pages = await _model_pages(cdp, model)
        contexts = await _close_pages(cdp, pages)
        await asyncio.sleep(0.5)
        remaining = await _targets(cdp)
        used = {
            str(target.get("browserContextId"))
            for target in remaining
            if target.get("browserContextId")
        }
        for context in contexts:
            if context in used:
                continue
            try:
                await cdp.send(
                    "Target.disposeBrowserContext",
                    {"browserContextId": context},
                )
            except Exception:
                pass
        return len(pages)
    finally:
        await cdp.close()


async def model_tab_health(
    ws_url: str, model: PlaygroundModel,
) -> dict[str, Any]:
    cdp = CDPClient(ws_url, timeout=15)
    await cdp.connect()
    try:
        pages = await _model_pages(cdp, model)
        if not pages:
            return {"ok": False, "error": "tab missing", "pages": 0}
        state: dict[str, Any] = {}
        for page in pages:
            try:
                session_id = await cdp.attach(str(page["targetId"]))
                state = await cdp.evaluate(
                    session_id, STATE_JS, await_promise=False, timeout=8,
                )
            except Exception as exc:
                state = {"error": str(exc)}
            if state.get("hcaptcha") == "object" and state.get("widget") is True:
                return {
                    "ok": True,
                    "pages": len(pages),
                    "target_id": page.get("targetId"),
                }
        return {"ok": False, "error": str(state), "pages": len(pages)}
    finally:
        await cdp.close()


def ensure_model_tab_sync(*args: Any, **kwargs: Any) -> dict[str, Any]:
    return asyncio.run(ensure_model_tab(*args, **kwargs))


def nebula_control_sync(
    ws_url: str, model: PlaygroundModel, action: str,
) -> dict[str, Any]:
    return asyncio.run(nebula_control(ws_url, model.page_url_substr, action))


def close_model_tabs_sync(*args: Any, **kwargs: Any) -> int:
    return asyncio.run(close_model_tabs(*args, **kwargs))


def model_tab_health_sync(*args: Any, **kwargs: Any) -> dict[str, Any]:
    return asyncio.run(model_tab_health(*args, **kwargs))
