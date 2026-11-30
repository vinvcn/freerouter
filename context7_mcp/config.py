from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

DEFAULT_ENDPOINT = "https://mcp.context7.com/mcp"
DEFAULT_CACHE_DIR = Path(__file__).resolve().parents[1] / ".tmp" / "context7-mcp"


def positive_float(value: str, name: str) -> float:
    try:
        result = float(value)
    except ValueError as exc:
        raise ValueError(f"{name} must be a number") from exc
    if result <= 0:
        raise ValueError(f"{name} must be positive")
    return result


@dataclass(slots=True)
class Settings:
    endpoint: str
    api_key: str | None
    cache_path: Path
    secret_path: Path
    ttl_seconds: float
    connect_timeout: float
    read_timeout: float
    log_level: str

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
        api_key = os.environ.get("CONTEXT7_API_KEY") or None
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
            log_level=os.environ.get("CONTEXT7_LOG_LEVEL", "INFO").upper(),
        )
