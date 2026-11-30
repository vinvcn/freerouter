from __future__ import annotations

import sqlite3

from context7_mcp import dashboard
from context7_mcp.identity import cache_key, content_hash
from context7_mcp.results import result_size
from context7_mcp.store import CacheStore

SECRET = bytes(range(32))
ENDPOINT = "https://mcp.context7.com/mcp"
ARGS = {"libraryId": "/org/docs", "query": "cache"}


def _seed(store: CacheStore, *, fetched_at: float) -> str:
    principal = "principal"
    key = cache_key(
        SECRET,
        endpoint=ENDPOINT,
        principal=principal,
        tool_name="query-docs",
        arguments=ARGS,
    )
    result = {"content": [{"type": "text", "text": "documentation"}]}
    store.record_success(
        cache_key=key,
        endpoint=ENDPOINT,
        principal=principal,
        tool_name="query-docs",
        arguments=ARGS,
        result=result,
        content_hash=content_hash(result),
        response_bytes=result_size(result),
        trigger="MISS",
        requested_at=fetched_at,
        fetched_at=fetched_at,
    )
    return key


def test_dashboard_reports_refreshing_and_last_outcome(tmp_path, monkeypatch):
    path = tmp_path / "cache.sqlite3"
    monkeypatch.setenv("CONTEXT7_CACHE_PATH", str(path))
    monkeypatch.setenv("CONTEXT7_CACHE_TTL_S", "100")
    monkeypatch.setattr(dashboard.time, "time", lambda: 2000.0)
    with CacheStore(path) as store:
        key = _seed(store, fetched_at=1900.0)
        claim = store.try_acquire_refresh(
            key,
            owner="worker",
            now=2000.0,
            lease_seconds=30,
            ttl_seconds=100,
        )
        assert claim is not None
        store.record_request(
            cache_key=key,
            principal="principal",
            tool_name="query-docs",
            created_at=1999.0,
            outcome="STALE",
            upstream_attempts=1,
            error_kind="TimeoutError",
        )

    status, result = dashboard.api("entries")
    assert status == 200
    entry = result["entries"][0]
    assert entry["state"] == "refreshing"
    assert entry["last_outcome"] == "STALE"
    assert entry["last_error_kind"] == "TimeoutError"

    status, summary = dashboard.api("summary")
    assert status == 200
    assert summary["refreshing"] == 1
    assert summary["stale_serves"] == 1


def test_dashboard_reads_legacy_schema_without_new_tables(tmp_path, monkeypatch):
    path = tmp_path / "legacy.sqlite3"
    db = sqlite3.connect(path)
    db.executescript("""
        CREATE TABLE cache_entries (
            cache_key TEXT PRIMARY KEY, endpoint TEXT NOT NULL,
            principal TEXT NOT NULL, tool_name TEXT NOT NULL, library_id TEXT,
            language TEXT, version TEXT, result_json TEXT NOT NULL,
            result_kind TEXT NOT NULL, content_hash TEXT NOT NULL,
            response_bytes INTEGER NOT NULL, first_fetched_at REAL NOT NULL,
            last_fetched_at REAL NOT NULL, last_verified_at REAL,
            content_changed_at REAL, revision INTEGER NOT NULL,
            unchanged_fetch_count INTEGER NOT NULL, created_at REAL NOT NULL,
            updated_at REAL NOT NULL
        );
        CREATE TABLE fetch_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT, cache_key TEXT NOT NULL,
            trigger_kind TEXT NOT NULL, requested_at REAL NOT NULL,
            completed_at REAL NOT NULL, outcome TEXT NOT NULL,
            previous_hash TEXT, content_hash TEXT, response_bytes INTEGER,
            error_kind TEXT
        );
    """)
    db.commit()
    db.close()
    monkeypatch.setenv("CONTEXT7_CACHE_PATH", str(path))

    assert dashboard.api("summary")[0] == 200
    assert dashboard.api("entries")[0] == 200
    assert dashboard.api("events") == (200, {"ok": True, "events": []})


def test_dashboard_query_errors_return_json_unavailable(tmp_path, monkeypatch):
    path = tmp_path / "broken.sqlite3"
    sqlite3.connect(path).close()
    monkeypatch.setenv("CONTEXT7_CACHE_PATH", str(path))

    status, result = dashboard.api("summary")
    assert status == 503
    assert result["ok"] is False
    assert result["error"] == "cache_unavailable"
