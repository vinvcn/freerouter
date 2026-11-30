from __future__ import annotations

import json
from collections.abc import Mapping
from copy import deepcopy
from typing import Any, Literal

from .identity import canonical_json

ResultKind = Literal["success", "empty", "error", "unsupported"]
STALE_NOTICE = (
    "Context7 cache warning: the cached result has expired and refresh failed. "
    "Returning the previous successful result; it may be outdated."
)

# Context7 encodes some non-document states as successful, single-text results.
# They are intentionally not replayed for a full TTL while indexing is underway.
TRANSIENT_MARKERS = (
    "documentation not found or not finalized",
    "no documentation libraries found",
    "no documentation in ",
    "no snippets found",
    "no_relevant_snippets",
    "library_not_finalized",
    "version_not_found",
    "still being processed",
    "being indexed",
    "being prepared",
)


def text_content(result: Mapping[str, Any]) -> str:
    return "\n".join(
        block.get("text", "")
        for block in result.get("content", [])
        if isinstance(block, Mapping) and block.get("type") == "text"
    )


def classify_result(result: Mapping[str, Any]) -> ResultKind:
    if result.get("resultType", "complete") != "complete":
        return "unsupported"
    if result.get("isError") is True:
        return "error"
    content = result.get("content")
    if not isinstance(content, list) or not content:
        return "empty"
    text = text_content(result)
    if not text.strip() and not result.get("structuredContent"):
        return "empty"
    lowered = text.lower()
    if any(marker in lowered for marker in TRANSIENT_MARKERS):
        return "empty"
    return "success"


def result_size(result: Mapping[str, Any]) -> int:
    return len(canonical_json(result).encode())


def replayable_result(result: Mapping[str, Any]) -> dict[str, Any]:
    # Persist only model-visible fields. Never replay transport metadata, tasks,
    # or request-specific correlation data as if they belonged to a new call.
    return {
        key: deepcopy(result[key])
        for key in ("content", "structuredContent", "isError")
        if key in result
    }


def stale_result(
    cached_result: Mapping[str, Any], *, fetched_at: float, reason: str
) -> dict[str, Any]:
    result = deepcopy(dict(cached_result))
    content = deepcopy(result.get("content", []))
    if not isinstance(content, list):
        content = []
    warning = (
        f"{STALE_NOTICE} Last successful fetch: {fetched_at:.3f}. "
        f"Refresh error: {reason}"
    )
    content.insert(0, {"type": "text", "text": warning})
    result["content"] = content
    result["isError"] = False
    result["_meta"] = {
        "context7Cache": {
            "status": "STALE",
            "lastFetchedAt": fetched_at,
            "refreshError": reason,
        }
    }
    return result


def result_json(result: Mapping[str, Any]) -> str:
    return json.dumps(result, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
