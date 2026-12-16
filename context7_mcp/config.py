from __future__ import annotations

import math
import os
from dataclasses import dataclass
from pathlib import Path

DEFAULT_ENDPOINT = "https://mcp.context7.com/mcp"
DEFAULT_CACHE_DIR = str(
    Path(os.environ.get("XDG_DATA_HOME", "~/.local/share")).expanduser()
    / "context7-mcp"
)


def positive_float(value: str, name: str) -> float:
    try:
        result = float(value)
    except ValueError as exc:
        raise ValueError(f"{name} must be a number") from exc
    if not math.isfinite(result) or result <= 0:
        raise ValueError(f"{name} must be a finite positive number")
    return result


def comma_separated(name: str) -> tuple[str, ...]:
    return tuple(
        value.strip() for value in os.environ.get(name, "").split(",") if value.strip()
    )


def api_key_from_env() -> str | None:
    value = os.environ.get("CONTEXT7_API_KEY") or None
    if value:
        return value
    key_file = os.environ.get("CONTEXT7_API_KEY_FILE")
    if not key_file:
        return None
    path = Path(key_file).expanduser()
    try:
        value = path.read_text(encoding="utf-8").strip()
    except OSError as exc:
        raise ValueError(f"cannot read CONTEXT7_API_KEY_FILE: {path}") from exc
    return value or None


@dataclass(slots=True)
class Settings:
    endpoint: str
    api_key: str | None
    cache_path: Path
    secret_path: Path
    ttl_seconds: float
    connect_timeout: float
    read_timeout: float
    refresh_lease_seconds: float
    cache_unused_days: float
    history_retention_days: float
    log_level: str
    transport: str
    host: str
    port: int
    allowed_hosts: tuple[str, ...]
    allowed_origins: tuple[str, ...]

    @classmethod
    def from_env(cls) -> Settings:
        cache_path = Path(
            os.environ.get("CONTEXT7_CACHE_PATH", f"{DEFAULT_CACHE_DIR}/cache.sqlite3")
        ).expanduser()
        secret_path = Path(
            os.environ.get("CONTEXT7_CACHE_HMAC_KEY_FILE")
            or os.environ.get("CONTEXT7_CACHE_SECRET_PATH")
            or cache_path.parent / "hmac-secret"
        ).expanduser()
        api_key = api_key_from_env()
        transport = os.environ.get("CONTEXT7_MCP_TRANSPORT", "stdio")
        if transport not in ("stdio", "streamable-http"):
            raise ValueError("CONTEXT7_MCP_TRANSPORT must be stdio or streamable-http")
        return cls(
            endpoint=os.environ.get("CONTEXT7_MCP_URL", DEFAULT_ENDPOINT),
            api_key=api_key,
            cache_path=cache_path,
            secret_path=secret_path,
            ttl_seconds=positive_float(
                os.environ.get("CONTEXT7_CACHE_TTL_S", "86400"),
                "CONTEXT7_CACHE_TTL_S",
            ),
            connect_timeout=positive_float(
                os.environ.get("CONTEXT7_CONNECT_TIMEOUT_S", "30"),
                "CONTEXT7_CONNECT_TIMEOUT_S",
            ),
            read_timeout=positive_float(
                os.environ.get("CONTEXT7_READ_TIMEOUT_S", "90"),
                "CONTEXT7_READ_TIMEOUT_S",
            ),
            refresh_lease_seconds=positive_float(
                os.environ.get("CONTEXT7_REFRESH_LEASE_S", "180"),
                "CONTEXT7_REFRESH_LEASE_S",
            ),
            cache_unused_days=positive_float(
                os.environ.get("CONTEXT7_CACHE_UNUSED_DAYS", "90"),
                "CONTEXT7_CACHE_UNUSED_DAYS",
            ),
            history_retention_days=positive_float(
                os.environ.get("CONTEXT7_HISTORY_RETENTION_DAYS", "180"),
                "CONTEXT7_HISTORY_RETENTION_DAYS",
            ),
            log_level=os.environ.get("CONTEXT7_LOG_LEVEL", "INFO").upper(),
            transport=os.environ.get("CONTEXT7_MCP_TRANSPORT", "stdio"),
            host=os.environ.get("CONTEXT7_MCP_HOST", "127.0.0.1"),
            port=int(os.environ.get("CONTEXT7_MCP_PORT", "8081")),
            allowed_hosts=comma_separated("CONTEXT7_MCP_ALLOWED_HOSTS"),
            allowed_origins=comma_separated("CONTEXT7_MCP_ALLOWED_ORIGINS"),
        )
