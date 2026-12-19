"""Classify end-to-end request failures for lifecycle decisions.

The lifecycle controller reacts to request failures, but only by category.
Raw error text contains request ids, ports and provider messages, so it is
never used as the failure signature. Keeping classification in one module
also prevents the router and controller from disagreeing about what counts
as the same failure.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Failure:
    category: str
    signature: str
    detail: str


# Upstream gateway/backend capacity failures. They say "this model is busy
# right now", not "this node is broken": the local wrapper, its tab and its
# Chrome are all healthy. Rebuilding a tab cannot help, and treating them as
# node failures removed every node during one upstream capacity storm.
CAPACITY_STATUS = frozenset({429, 500, 502, 503, 504, 529})
_CAPACITY_MARKERS = (
    "upstream_capacity",
    "unknown status code [529]",
    "pool#acquire",
)


def is_capacity_failure(status: int, low: str) -> bool:
    """True for upstream overload, as opposed to a genuinely broken node.

    The body marker is required: the wrapper maps every capacity failure to a
    local 503, so the status alone would also swallow unrelated 503s.
    """
    if status not in CAPACITY_STATUS:
        return False
    return any(marker in low for marker in _CAPACITY_MARKERS)


def classify_failure(
    status_code: int | None = None,
    text: str | None = None,
    *,
    stage: str = "request",
) -> Failure:
    """Return a stable failure category for one failed request."""
    low = (text or "").lower()
    status = int(status_code or 0)

    if any(marker in low for marker in (
        "could not mint hcaptcha", "captcha_challenge", "captcha_unavailable",
    )):
        category = "captcha"
    elif "token is invalid" in low or "captcha required" in low:
        category = "captcha"
    elif status in (401, 403) or "invalid api key" in low or "permission denied" in low:
        category = "auth"
    elif status == 429 or "rate limit" in low or "too many requests" in low:
        category = "rate_limit"
    elif (
        "no chrome tab" in low
        or "playground tab" in low
        or "no matching playground tab" in low
        or "widget" in low
    ):
        category = "tab"
    elif "runtime.evaluate" in low or "cdp " in low or "browser unavailable" in low or "browser_unavailable" in low:
        category = "browser"
    elif is_capacity_failure(status, low):
        # Before the timeout branch: the gateway's pool-acquire capacity
        # error also says "timeout", but it means an overloaded upstream,
        # not a stuck node.
        category = "capacity"
    elif "timeout" in low or "timed out" in low:
        category = "timeout"
    elif "disconnect" in low or "connection" in low or "connect failed" in low:
        category = "transport"
    elif status >= 500 or "upstream" in low:
        category = "upstream_5xx"
    elif status >= 400:
        category = "upstream_4xx"
    else:
        category = "unknown"

    detail = (text or "").strip().replace("\n", " ")[:240]
    if not detail:
        detail = f"HTTP {status}" if status else "request failed"
    return Failure(category=category, signature=category, detail=detail)


PRESERVE_TAB_CATEGORIES = frozenset({
    "auth",
    "rate_limit",
    "capacity",
    "upstream_4xx",
    "upstream_5xx",
    "timeout",
    "transport",
})


def is_external_failure(failure: Failure) -> bool:
    """True when rebuilding a browser tab cannot fix the failure."""
    return failure.category in PRESERVE_TAB_CATEGORIES
