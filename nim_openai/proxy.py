"""Explicit proxy selection shared by the wrapper and launch scripts.

``direct`` is a sentinel, not a proxy URL. It forces browser and upstream
traffic to ignore inherited proxy environment variables and connect directly.
"""

from __future__ import annotations

DIRECT = "direct"
_DIRECT_VALUES = frozenset({"", DIRECT, "none", "off"})


def is_direct(value: str | None) -> bool:
    """True when the setting means "no proxy" rather than a proxy URL."""
    return value is None or value.strip().lower() in _DIRECT_VALUES


def normalized(value: str | None) -> str:
    """Return ``direct`` for a direct setting, otherwise the trimmed URL."""
    if value is None or is_direct(value):
        return DIRECT
    return value.strip()


def cli_args(value: str | None) -> list[str]:
    """Arguments for ``python -m nim_openai`` for this egress setting."""
    if value is None or is_direct(value):
        return ["--no-proxy"]
    return ["--proxy", value.strip()]
