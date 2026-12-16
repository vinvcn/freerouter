"""Reversible rAF control for the observed NVIDIA Nebula chunk only.

Enabled for Playground tabs by default, with an explicit node/environment opt-out.
A changed chunk fails open: its callbacks use the native requestAnimationFrame
path rather than being guessed from minified names.
"""
from __future__ import annotations

from typing import Any

from .cdp import CDPClient

NEBULA_RAF_INSTALL_JS = r"""(() => {
  if (window.__nebulaRafControl) return window.__nebulaRafControl.state();
  const nativeRequestFunction = window.requestAnimationFrame;
  const nativeCancelFunction = window.cancelAnimationFrame;
  const nativeRequest = nativeRequestFunction.bind(window);
  const nativeCancel = nativeCancelFunction.bind(window);
  // Current public build plus the exact chunk retained by already-open pages.
  // Any other source still fails open; never infer Nebula from minified names.
  const chunkSources = [
    'chunks/2byb0u2k1gvgd.js',
    'chunks/0zm327vdmyxvy.js',
    'chunks/1-6pvhbnk6lq-.js',
    'chunks/42fbteaand2v2.js',
    'chunks/27ux9loe0rq5z.js',
    'chunks/2pu-5ges11duc.js',
  ];
  let chunkSource = null;
  const pending = new Map();
  const counts = {
    requests: 0, callbacks: 0, cancels: 0,
    nebulaRequests: 0, nebulaCallbacks: 0, nebulaCancels: 0,
    legacyNebulaRequests: 0, legacyNebulaCallbacks: 0,
    otherRequests: 0, otherCallbacks: 0, otherCancels: 0,
    pauses: 0, resumes: 0, pauseCancels: 0, resumeSchedules: 0,
    pausedRequests: 0
  };
  let sequence = 0;
  let paused = false;
  let restored = false;

  function schedule(record) {
    const id = nativeRequest(timestamp => {
      pending.delete(record.key);
      record.nativeId = null;
      counts.callbacks++;
      counts.nebulaCallbacks++;
      chunkSource = record.chunkSource;
      if (record.legacy) counts.legacyNebulaCallbacks++;
      return record.callback(timestamp);
    });
    record.nativeId = id;
    pending.set(record.key, record);
    return id;
  }

  function state() {
    return {
      installed: true,
      paused,
      chunkSource,
      chunkSources,
      ...counts,
      pendingNebula: pending.size,
      pendingNativeNebula: [...pending.values()].filter(
        record => record.nativeId !== null
      ).length,
      nebulaNodes: document.querySelectorAll('[data-testid="nv-nebula"]').length,
      canvases: document.querySelectorAll('canvas').length
    };
  }

  function pause() {
    if (paused) return {paused: true, alreadyPaused: true, ...state()};
    paused = true;
    counts.pauses++;
    let cancelled = 0;
    for (const record of pending.values()) {
      if (record.nativeId === null) continue;
      nativeCancel(record.nativeId);
      record.nativeId = null;
      cancelled++;
      counts.pauseCancels++;
    }
    return {paused: true, cancelled, pending: pending.size};
  }

  function resume() {
    if (!paused) return {resumed: false, reason: 'not paused', ...state()};
    paused = false;
    counts.resumes++;
    let scheduled = 0;
    for (const record of pending.values()) {
      schedule(record);
      scheduled++;
      counts.resumeSchedules++;
    }
    return {resumed: true, scheduled};
  }

  function restore() {
    if (!paused) pause();
    restored = true;
    window.requestAnimationFrame = nativeRequestFunction;
    window.cancelAnimationFrame = nativeCancelFunction;
    const scheduled = resume().scheduled;
    delete window.__nebulaRafControl;
    return {restored: true, scheduled};
  }

  window.requestAnimationFrame = callback => {
    if (restored) return nativeRequest(callback);
    counts.requests++;
    const source = String(new Error().stack || '');
    const matchedChunk = chunkSources.find(candidate => source.includes(candidate));
    if (!matchedChunk) {
      counts.otherRequests++;
      return nativeRequest(timestamp => {
        counts.callbacks++;
        counts.otherCallbacks++;
        return callback(timestamp);
      });
    }
    counts.nebulaRequests++;
    chunkSource = matchedChunk;
    const legacy = matchedChunk === 'chunks/2pu-5ges11duc.js';
    if (legacy) counts.legacyNebulaRequests++;
    const record = {
      key: ++sequence, callback, nativeId: null, legacy,
      chunkSource: matchedChunk
    };
    if (paused) {
      counts.pausedRequests++;
      pending.set(record.key, record);
      return 0;
    }
    return schedule(record);
  };

  window.cancelAnimationFrame = id => {
    if (restored) return nativeCancel(id);
    counts.cancels++;
    if (id !== 0) {
      for (const [key, record] of pending) {
        if (record.nativeId !== id) continue;
        nativeCancel(id);
        pending.delete(key);
        counts.nebulaCancels++;
        return;
      }
    }
    counts.otherCancels++;
    return nativeCancel(id);
  };

  window.__nebulaRafControl = Object.freeze({pause, resume, restore, state});
  return state();
})()"""
NEBULA_RAF_STATE_JS = "window.__nebulaRafControl?.state() || {installed: false}"
PAUSE_NEBULA_JS = "window.__nebulaRafControl.pause()"
RESUME_NEBULA_JS = "window.__nebulaRafControl.resume()"
RESTORE_NEBULA_JS = "window.__nebulaRafControl.restore()"


def pause_nebula_expression() -> str:
    return f"{NEBULA_RAF_INSTALL_JS}; {PAUSE_NEBULA_JS};"


async def install_nebula_control(
    cdp: CDPClient, session_id: str, *, paused: bool,
) -> dict[str, Any]:
    """Install before page scripts, then optionally pause initial Nebula frames."""
    source = pause_nebula_expression() if paused else NEBULA_RAF_INSTALL_JS
    if paused:
        result = await cdp.send(
            "Page.addScriptToEvaluateOnNewDocument", {"source": source},
            session_id=session_id,
        )
        if not result.get("identifier"):
            raise RuntimeError("Nebula early injection was not registered")
    return await cdp.evaluate(session_id, source, await_promise=False, timeout=10)


async def navigate_with_nebula_control(
    cdp: CDPClient, target_id: str, page_url: str, *, paused: bool,
) -> str:
    """Attach to a blank target, install before navigation, then navigate."""
    if not paused:
        raise ValueError("early navigation requires explicit Nebula pause")
    session_id = await cdp.attach(target_id)
    await cdp.send("Page.enable", session_id=session_id)
    await install_nebula_control(cdp, session_id, paused=paused)
    await cdp.send("Page.navigate", {"url": page_url}, session_id=session_id)
    return session_id


async def nebula_control(
    ws_url: str, page_url_substr: str, action: str,
) -> dict[str, Any]:
    """Apply one explicit action only to matching pages; never reload or mint."""
    expressions = {
        "pause": PAUSE_NEBULA_JS,
        "resume": RESUME_NEBULA_JS,
        "restore": RESTORE_NEBULA_JS,
    }
    if action not in expressions:
        raise ValueError("action must be pause, resume, or restore")
    cdp = CDPClient(ws_url, timeout=15)
    await cdp.connect()
    results = []
    try:
        for page in await cdp.find_pages(page_url_substr):
            session_id = await cdp.attach(str(page["targetId"]))
            if action == "pause":
                await install_nebula_control(cdp, session_id, paused=False)
            elif await cdp.evaluate(
                session_id, NEBULA_RAF_STATE_JS, await_promise=False, timeout=10,
            ) == {"installed": False}:
                raise RuntimeError(f"Cannot {action}: Nebula controller is not installed")
            results.append(await cdp.evaluate(
                session_id, expressions[action], await_promise=False, timeout=10,
            ))
        return {"action": action, "pages": len(results), "results": results}
    finally:
        await cdp.close()
