from __future__ import annotations

import os
import sqlite3
import time
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs

from .config import DEFAULT_CACHE_DIR, positive_float
from .store import CacheStore


def _settings() -> tuple[Path, float]:
    path = Path(
        os.environ.get("CONTEXT7_CACHE_PATH", f"{DEFAULT_CACHE_DIR}/cache.sqlite3")
    ).expanduser()
    ttl = positive_float(os.environ.get("CONTEXT7_CACHE_TTL_S", "86400"), "CONTEXT7_CACHE_TTL_S")
    return path, ttl


def _open() -> tuple[CacheStore, Path, float]:
    path, ttl = _settings()
    return CacheStore(path, read_only=True), path, ttl


def _state(
    entry: dict[str, Any], now: float, ttl: float, store: CacheStore,
) -> dict[str, Any]:
    remaining = ttl - (now - entry["last_fetched_at"])
    refresh = store.refresh_status(entry["cache_key"])
    refreshing = bool(
        refresh
        and refresh["status"] == "running"
        and refresh["lease_until"] > now
    )
    latest = store.events(cache_key=entry["cache_key"], limit=1)
    last = latest[0] if latest else {}
    return entry | {
        "state": "refreshing" if refreshing else "fresh" if remaining > 0 else "expired",
        "remaining_ttl_s": round(remaining, 3),
        "age_s": round(max(0, now - entry["last_fetched_at"]), 3),
        "last_outcome": last.get("outcome"),
        "last_error_kind": last.get("error_kind"),
    }


def summary() -> dict[str, Any]:
    try:
        store, path, ttl = _open()
        with store:
            now = time.time()
            entries = store.list_entries(include_result=False)
            states = [_state(entry, now, ttl, store) for entry in entries]
            db_bytes = sum(
                item.stat().st_size
                for item in (path, Path(str(path) + "-wal"), Path(str(path) + "-shm"))
                if item.exists()
            )
            return {
                "ok": True,
                "now": now,
                "ttl_seconds": ttl,
                "database_bytes": db_bytes,
                "fresh": sum(item["state"] == "fresh" for item in states),
                "expired": sum(item["state"] == "expired" for item in states),
                "refreshing": sum(item["state"] == "refreshing" for item in states),
                **store.summary(),
            }
    except (sqlite3.Error, OSError, ValueError) as exc:
        return {"ok": False, "error": "cache_unavailable", "detail": type(exc).__name__}


def entries(query: str = "") -> dict[str, Any]:
    filters = parse_qs(query)
    search = (filters.get("q", [""])[0]).strip().lower()
    tool = filters.get("tool", ["all"])[0]
    state = filters.get("state", ["all"])[0]
    try:
        limit = max(1, min(int(filters.get("limit", ["200"])[0]), 1000))
    except ValueError:
        limit = 200
    try:
        store, _, ttl = _open()
        with store:
            now = time.time()
            items = []
            for entry in store.list_entries(include_result=False):
                item = _state(entry, now, ttl, store)
                haystack = " ".join(str(item.get(key) or "") for key in (
                    "library_id", "tool_name", "language", "version", "content_hash", "cache_key"
                )).lower()
                if search and search not in haystack:
                    continue
                if tool != "all" and item["tool_name"] != tool:
                    continue
                if state != "all" and item["state"] != state:
                    continue
                items.append(item)
            return {"ok": True, "entries": items[:limit], "total": len(items)}
    except (sqlite3.Error, OSError, ValueError) as exc:
        return {"ok": False, "error": "cache_unavailable", "detail": type(exc).__name__}


def detail(cache_key: str) -> dict[str, Any]:
    try:
        store, _, ttl = _open()
        with store:
            entry = store.get(cache_key, include_result=False)
            if entry is None:
                return {"ok": False, "error": "not_found"}
            return {
                "ok": True,
                "entry": _state(entry, time.time(), ttl, store),
                "history": store.history(cache_key),
                "events": store.events(cache_key=cache_key, limit=100),
            }
    except (sqlite3.Error, OSError, ValueError) as exc:
        return {"ok": False, "error": "cache_unavailable", "detail": type(exc).__name__}


def events(query: str = "") -> dict[str, Any]:
    filters = parse_qs(query)
    try:
        limit = max(1, min(int(filters.get("limit", ["100"])[0]), 1000))
    except ValueError:
        limit = 100
    try:
        store, _, _ = _open()
        with store:
            return {"ok": True, "events": store.events(limit=limit)}
    except (sqlite3.Error, OSError, ValueError) as exc:
        return {"ok": False, "error": "cache_unavailable", "detail": type(exc).__name__}


def api(kind: str, query: str = "") -> tuple[int, dict[str, Any]]:
    if kind == "summary":
        result = summary()
    elif kind == "entries":
        result = entries(query)
    elif kind == "events":
        result = events(query)
    elif kind.startswith("entries/"):
        result = detail(kind[len("entries/"):])
    else:
        return 404, {"ok": False, "error": "not_found"}
    status = 200 if result.get("ok") else 503 if result.get("error") == "cache_unavailable" else 404
    return status, result
