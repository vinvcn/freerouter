from __future__ import annotations

import asyncio
import importlib.util
import json
import pathlib
import sqlite3
import threading
import urllib.error
import urllib.request

import pytest

from context7_mcp import dashboard
from context7_mcp.identity import cache_key, content_hash
from context7_mcp.results import result_size
from context7_mcp.proxy import CacheProxy
from context7_mcp.store import CacheStore

ROOT = pathlib.Path(__file__).resolve().parents[1]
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


class Upstream:
    async def call_tool(self, name, arguments):
        return {"content": [{"type": "text", "text": "private documentation body"}]}


def seed_cache(path):
    store = CacheStore(path)
    proxy = CacheProxy(
        store=store,
        upstream=Upstream(),
        secret=SECRET,
        credential="synthetic-private-key",
    )
    args = {"query": "secret query text", "libraryId": "/org/docs"}
    asyncio.run(proxy.call_tool("query-docs", args))
    asyncio.run(proxy.call_tool("query-docs", args))
    key = proxy.key("query-docs", args)
    store.close()
    return key


def test_dashboard_api_is_read_only_and_redacts_content(monkeypatch, tmp_path):
    path = tmp_path / "cache.sqlite3"
    key = seed_cache(path)
    monkeypatch.setenv("CONTEXT7_CACHE_PATH", str(path))

    status, summary = dashboard.api("summary")
    assert status == 200
    assert summary["entries"] == 1
    assert summary["requests"] == 2
    assert summary["upstream_attempts"] == 1
    assert summary["local_serves"] == 1
    assert summary["hit_rate"] == .5

    status, listing = dashboard.api("entries")
    assert status == 200
    entry = listing["entries"][0]
    assert entry["cache_key"] == key
    assert "result" not in entry
    assert "result_json" not in entry

    status, detail = dashboard.api(f"entries/{key}")
    assert status == 200
    assert detail["entry"]["cache_key"] == key
    assert detail["history"][0]["outcome"] == "INITIAL"
    assert detail["events"][0]["outcome"] == "HIT"

    status, events = dashboard.api("events", "limit=10")
    assert status == 200
    assert len(events["events"]) == 2

    serialized = json.dumps([summary, listing, detail, events])
    for forbidden in (
        "private documentation body", "secret query text", "private-key",
        "result_json", '"result"',
    ):
        assert forbidden not in serialized


def test_dashboard_api_missing_cache_and_unknown_key(monkeypatch, tmp_path):
    missing = tmp_path / "missing.sqlite3"
    monkeypatch.setenv("CONTEXT7_CACHE_PATH", str(missing))
    status, payload = dashboard.api("summary")
    assert status == 503
    assert payload["error"] == "cache_unavailable"
    assert not missing.exists()

    path = tmp_path / "cache.sqlite3"
    seed_cache(path)
    monkeypatch.setenv("CONTEXT7_CACHE_PATH", str(path))
    assert dashboard.api("entries/not-a-key")[0] == 404
    assert dashboard.api("unknown")[0] == 404


def test_dashboard_http_routes_and_live_page(monkeypatch, tmp_path):
    path = tmp_path / "cache.sqlite3"
    key = seed_cache(path)
    monkeypatch.setenv("CONTEXT7_CACHE_PATH", str(path))
    spec = importlib.util.spec_from_file_location(
        "nim_dashboard_context7_test", ROOT / "scripts" / "nim_dashboard.py"
    )
    mod = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(mod)
    server = mod.ThreadingHTTPServer(("127.0.0.1", 0), mod.Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        with urllib.request.urlopen(base + "/api/context7-cache/summary", timeout=5) as response:
            assert json.load(response)["entries"] == 1
        with urllib.request.urlopen(
            base + f"/api/context7-cache/entries/{key}", timeout=5
        ) as response:
            assert json.load(response)["entry"]["cache_key"] == key
        with urllib.request.urlopen(base + "/context7-cache.html", timeout=5) as response:
            html = response.read().decode("utf-8")
            assert "Context7 文档缓存" in html
            assert "/api/context7-cache/summary" in html
            assert "private documentation body" not in html
        with urllib.request.urlopen(base + "/", timeout=5) as response:
            assert 'href="/context7-cache.html"' in response.read().decode("utf-8")
        with pytest.raises(urllib.error.HTTPError) as excinfo:
            urllib.request.urlopen(base + "/api/context7-cache/nope", timeout=5)
        assert excinfo.value.code == 404
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
