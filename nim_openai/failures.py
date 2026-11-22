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


def classify_failure(
    status_code: int | None = None,
    text: str | None = None,
    *,
    stage: str = "request",
) -> Failure:
    """Return a stable failure category for one failed request."""
    low = (text or "").lower()
    status = int(status_code or 0)

    if "could not mint hcaptcha" in low or "captcha_challenge" in low:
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
    elif "runtime.evaluate" in low or "cdp " in low or "browser unavailable" in low:
        category = "browser"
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
    "upstream_4xx",
    "upstream_5xx",
    "timeout",
    "transport",
})


def is_external_failure(failure: Failure) -> bool:
    """True when rebuilding a browser tab cannot fix the failure."""
    return failure.category in PRESERVE_TAB_CATEGORIES
