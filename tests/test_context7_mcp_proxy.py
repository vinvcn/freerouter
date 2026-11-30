from __future__ import annotations

import asyncio
import multiprocessing
from collections.abc import Mapping
from typing import Any

import pytest

from context7_mcp.identity import principal_id
from context7_mcp.proxy import CacheProxy
from context7_mcp.store import CacheStore

SECRET = bytes(range(32))
ARGS = {"query": "How to cache", "libraryId": "/org/docs"}


class FakeUpstream:
    def __init__(self, results=()):
        self.results = list(results)
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    async def call_tool(self, name: str, arguments: Mapping[str, Any]):
        self.calls.append((name, dict(arguments)))
        if self.results:
            result = self.results.pop(0)
            if isinstance(result, Exception):
                raise result
            return result
        return document("latest documentation")


def document(text: str, **extra) -> dict[str, Any]:
    return {"content": [{"type": "text", "text": text}], **extra}


class Clock:
    def __init__(self, value=1_000_000.0):
        self.value = value

    def __call__(self):
        return self.value

    def advance(self, seconds):
        self.value += seconds


def _store_worker(path, start, output):
    start.wait()
    try:
        with CacheStore(path) as store:
            store.get("missing")
        output.put(("ok", ""))
    except Exception as exc:
        output.put(("error", f"{type(exc).__name__}: {exc}"))


def test_existing_parent_directory_permissions_are_preserved(tmp_path):
    parent = tmp_path / "shared"
    parent.mkdir(mode=0o755)
    parent.chmod(0o755)
    with CacheStore(parent / "cache.sqlite3") as store:
        assert store.path.stat().st_mode & 0o777 == 0o600
    assert parent.stat().st_mode & 0o777 == 0o755


def test_concurrent_fresh_store_initialization(tmp_path):
    path = tmp_path / "shared" / "cache.sqlite3"
    context = multiprocessing.get_context("fork")
    start = context.Barrier(2)
    output = context.Queue()
    workers = [context.Process(target=_store_worker, args=(path, start, output)) for _ in range(2)]
    for worker in workers:
        worker.start()
    results = [output.get(timeout=10) for _ in workers]
    for worker in workers:
        worker.join(timeout=10)
        assert worker.exitcode == 0
    assert all(kind == "ok" for kind, _ in results), results


def make_proxy(tmp_path, upstream, clock, **kwargs):
    store = CacheStore(tmp_path / "cache.sqlite3")
    proxy = CacheProxy(
        store=store,
        upstream=upstream,
        secret=SECRET,
        credential="test-credential",
        now=clock,
        **kwargs,
    )
    return store, proxy


@pytest.mark.asyncio
async def test_first_hit_and_restart_persist(tmp_path):
    clock = Clock()
    upstream = FakeUpstream([document("original")])
    store, proxy = make_proxy(tmp_path, upstream, clock)
    first = await proxy.call_tool("query-docs", ARGS)
    assert first.outcome == "INITIAL"
    assert first.upstream_attempts == 1
    assert first.entry["revision"] == 1
    assert first.entry["content_changed_at"] is None
    assert first.entry["first_fetched_at"] == first.entry["last_fetched_at"]
    assert first.entry["last_verified_at"] is None
    assert store.path.stat().st_mode & 0o777 == 0o600
    clock.advance(3600)
    second = await proxy.call_tool("query-docs", dict(reversed(list(ARGS.items()))))
    assert second.outcome == "HIT"
    assert second.upstream_attempts == 0
    assert len(upstream.calls) == 1
    assert store.history(proxy.key("query-docs", ARGS))[0]["outcome"] == "INITIAL"
    store.close()

    # Reopening the same DB uses the original content and all timestamps.
    store, proxy = make_proxy(tmp_path, upstream, clock)
    restored = await proxy.call_tool("query-docs", ARGS)
    assert restored.outcome == "HIT"
    assert restored.entry["first_fetched_at"] == first.entry["first_fetched_at"]
    assert restored.entry["last_fetched_at"] == first.entry["last_fetched_at"]
    assert restored.entry["content_hash"] == first.entry["content_hash"]
    assert len(upstream.calls) == 1
    store.close()


@pytest.mark.asyncio
async def test_expired_refresh_changed_unchanged_and_timestamps(tmp_path):
    clock = Clock()
    upstream = FakeUpstream([
        document("revision one"),
        document("revision one"),
        document("revision two"),
        document("revision three"),
    ])
    store, proxy = make_proxy(tmp_path, upstream, clock, ttl_seconds=24 * 3600)
    initial = await proxy.call_tool("query-docs", ARGS)
    clock.advance(24 * 3600 + 1)
    unchanged = await proxy.call_tool("query-docs", ARGS)
    assert unchanged.outcome == "UNCHANGED"
    assert unchanged.entry["revision"] == 1
    assert unchanged.entry["content_hash"] == initial.entry["content_hash"]
    assert unchanged.entry["content_changed_at"] is None
    assert unchanged.entry["last_fetched_at"] == clock.value
    assert unchanged.entry["last_verified_at"] == clock.value
    assert unchanged.entry["unchanged_fetch_count"] == 1
    clock.advance(24 * 3600 + 1)
    changed = await proxy.call_tool("query-docs", ARGS)
    assert changed.outcome == "CHANGED"
    assert changed.entry["revision"] == 2
    assert changed.entry["content_changed_at"] == clock.value
    assert changed.entry["last_verified_at"] is None
    assert changed.entry["first_fetched_at"] == initial.entry["first_fetched_at"]
    assert changed.entry["unchanged_fetch_count"] == 0
    assert [event["outcome"] for event in store.history(proxy.key("query-docs", ARGS))] == [
        "CHANGED", "UNCHANGED", "INITIAL"
    ]
    clock.advance(3600)
    hit = await proxy.call_tool("query-docs", ARGS)
    assert hit.outcome == "HIT"
    assert len(upstream.calls) == 3
    clock.advance(24 * 3600 + 1)
    third = await proxy.call_tool("query-docs", ARGS)
    assert third.entry["revision"] == 3
    assert third.entry["content_changed_at"] == clock.value
    store.close()


@pytest.mark.asyncio
async def test_stale_preserves_all_success_metadata(tmp_path):
    clock = Clock()
    upstream = FakeUpstream([document("good result")])
    store, proxy = make_proxy(tmp_path, upstream, clock)
    initial = await proxy.call_tool("query-docs", ARGS)
    before = dict(initial.entry)
    upstream.results.append(TimeoutError("offline"))
    clock.advance(86401)
    stale = await proxy.call_tool("query-docs", ARGS)
    assert stale.outcome == "STALE"
    assert stale.upstream_attempts == 1
    assert stale.error == "TimeoutError"
    assert stale.result["content"][1] == before["result"]["content"][0]
    assert stale.result["_meta"]["context7Cache"]["status"] == "STALE"
    after = store.get(proxy.key("query-docs", ARGS))
    for field in (
        "content_hash", "revision", "first_fetched_at", "last_fetched_at",
        "last_verified_at", "content_changed_at", "unchanged_fetch_count",
    ):
        assert after[field] == before[field], field
    assert after["last_fetched_at"] != clock.value
    assert store.history(proxy.key("query-docs", ARGS))[0]["outcome"] == "ERROR"
    assert store.history(proxy.key("query-docs", ARGS))[0]["error_kind"] == "TimeoutError"
    # Another request retries the expired refresh; it is not converted to a fresh hit.
    upstream.results.append(document("good result"))
    unchanged = await proxy.call_tool("query-docs", ARGS)
    assert unchanged.outcome == "UNCHANGED"
    assert len(upstream.calls) == 3
    store.close()


@pytest.mark.parametrize("response,reason", [
    (document("rate limited", isError=True), "upstream_error"),
    (document("Documentation not found or not finalized for this library"), "upstream_empty"),
    (document("library source is being indexed"), "upstream_empty"),
])
@pytest.mark.asyncio
async def test_non_document_response_does_not_pollute_success_cache(tmp_path, response, reason):
    clock = Clock()
    upstream = FakeUpstream([document("previous success"), response])
    store, proxy = make_proxy(tmp_path, upstream, clock)
    initial = await proxy.call_tool("query-docs", ARGS)
    clock.advance(86401)
    result = await proxy.call_tool("query-docs", ARGS)
    assert result.outcome == "STALE"
    assert result.error == reason
    assert store.get(proxy.key("query-docs", ARGS))["content_hash"] == initial.entry["content_hash"]
    assert store.get(proxy.key("query-docs", ARGS))["last_fetched_at"] == initial.entry["last_fetched_at"]
    store.close()


@pytest.mark.asyncio
async def test_task_result_is_not_cached_as_complete_document(tmp_path):
    clock = Clock()
    upstream = FakeUpstream([
        document("task accepted", resultType="task"),
        document("complete documentation"),
    ])
    store, proxy = make_proxy(tmp_path, upstream, clock)
    first = await proxy.call_tool("query-docs", ARGS)
    assert first.outcome == "ERROR"
    assert first.error == "upstream_unsupported"
    assert first.result["isError"] is True
    assert store.get(proxy.key("query-docs", ARGS)) is None
    second = await proxy.call_tool("query-docs", ARGS)
    assert second.outcome == "INITIAL"
    assert len(upstream.calls) == 2
    store.close()


@pytest.mark.asyncio
async def test_error_without_cache_is_not_replayed(tmp_path):
    clock = Clock()
    upstream = FakeUpstream([TimeoutError("offline")])
    store, proxy = make_proxy(tmp_path, upstream, clock)
    result = await proxy.call_tool("query-docs", ARGS)
    assert result.outcome == "ERROR"
    assert result.result["isError"] is True
    assert store.get(proxy.key("query-docs", ARGS)) is None
    second = await proxy.call_tool("query-docs", ARGS)
    assert second.outcome == "INITIAL"
    assert len(upstream.calls) == 2
    store.close()


def test_zero_upstream_error_is_not_a_local_hit(tmp_path):
    store = CacheStore(tmp_path / "cache.sqlite3")
    store.record_request(
        cache_key="missing",
        principal="principal",
        tool_name="query-docs",
        created_at=1000.0,
        outcome="ERROR",
        upstream_attempts=0,
        error_kind="ValueError",
    )
    summary = store.summary()
    assert summary["requests"] == 1
    assert summary["upstream_attempts"] == 0
    assert summary["local_serves"] == 0
    assert summary["request_errors"] == 1
    assert summary["hit_rate"] == 0
    store.close()


@pytest.mark.asyncio
async def test_expired_parallel_requests_share_one_refresh(tmp_path):
    clock = Clock()
    upstream = FakeUpstream([document("old")])
    store, proxy = make_proxy(tmp_path, upstream, clock)
    await proxy.call_tool("query-docs", ARGS)
    clock.advance(86401)
    upstream.calls.clear()

    async def slow_refresh(name, arguments):
        upstream.calls.append((name, dict(arguments)))
        upstream.started.set()
        await upstream.release.wait()
        return document("new")

    upstream.call_tool = slow_refresh
    tasks = [asyncio.create_task(proxy.call_tool("query-docs", ARGS)) for _ in range(5)]
    await asyncio.wait_for(upstream.started.wait(), 1)
    assert len(upstream.calls) == 1
    upstream.release.set()
    results = await asyncio.gather(*tasks)
    assert results[0].outcome == "CHANGED"
    assert all(result.outcome == "COALESCED" for result in results[1:])
    assert sum(result.upstream_attempts for result in results) == 1
    assert len(upstream.calls) == 1
    assert store.get(proxy.key("query-docs", ARGS))["revision"] == 2
    store.close()


@pytest.mark.asyncio
async def test_cancelled_leader_still_counts_started_upstream_attempt(tmp_path):
    clock = Clock()
    upstream = FakeUpstream([document("old")])
    store, proxy = make_proxy(tmp_path, upstream, clock)
    await proxy.call_tool("query-docs", ARGS)
    clock.advance(86401)
    upstream.calls.clear()
    started, release = asyncio.Event(), asyncio.Event()

    async def slow(name, arguments):
        upstream.calls.append((name, dict(arguments)))
        started.set()
        await release.wait()
        return document("new")

    upstream.call_tool = slow
    leader = asyncio.create_task(proxy.call_tool("query-docs", ARGS))
    await asyncio.wait_for(started.wait(), 1)
    leader.cancel()
    with pytest.raises(asyncio.CancelledError):
        await leader
    release.set()
    key = proxy.key("query-docs", ARGS)
    for _ in range(100):
        if store.get(key)["result"]["content"][0]["text"] == "new":
            break
        await asyncio.sleep(.01)

    events = store.events(cache_key=key)
    cancelled = next(event for event in events if event["outcome"] == "CANCELLED")
    assert cancelled["upstream_attempts"] == 1
    assert store.summary()["upstream_attempts"] == 2
    assert store.summary()["request_errors"] == 1
    store.close()


@pytest.mark.asyncio
async def test_cancelled_waiter_does_not_cancel_shared_refresh(tmp_path):
    clock = Clock()
    upstream = FakeUpstream([document("old")])
    store, proxy = make_proxy(tmp_path, upstream, clock)
    await proxy.call_tool("query-docs", ARGS)
    clock.advance(86401)
    upstream.calls.clear()
    started, release = asyncio.Event(), asyncio.Event()

    async def slow_refresh(name, arguments):
        upstream.calls.append((name, dict(arguments)))
        started.set()
        await release.wait()
        return document("new")

    upstream.call_tool = slow_refresh
    cancelled = asyncio.create_task(proxy.call_tool("query-docs", ARGS))
    survivor = asyncio.create_task(proxy.call_tool("query-docs", ARGS))
    await asyncio.wait_for(started.wait(), 1)
    cancelled.cancel()
    with pytest.raises(asyncio.CancelledError):
        await cancelled
    assert not survivor.done()
    release.set()
    result = await survivor
    assert result.outcome in {"CHANGED", "COALESCED"}
    assert len(upstream.calls) == 1
    clock.advance(86401)
    assert store.get(proxy.key("query-docs", ARGS))["last_fetched_at"] == clock.value - 86401
    store.close()


def test_old_history_schema_migrates_without_losing_entries(tmp_path):
    import sqlite3

    path = tmp_path / "old.sqlite3"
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
    db.execute(
        "INSERT INTO fetch_history (cache_key, trigger_kind, requested_at, "
        "completed_at, outcome) VALUES ('orphan-key', 'MISS', 1, 2, 'ERROR')"
    )
    db.commit()
    db.close()
    with CacheStore(path) as store:
        history = store.history("orphan-key")
        assert history[0]["principal"] == ""
        assert history[0]["outcome"] == "ERROR"
        columns = {row["name"] for row in store._db.execute("PRAGMA table_info(fetch_history)")}
        assert "principal" in columns


def test_concurrent_legacy_history_migration(tmp_path):
    import sqlite3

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
    db.execute(
        "INSERT INTO fetch_history (cache_key, trigger_kind, requested_at, "
        "completed_at, outcome) VALUES ('orphan-key', 'MISS', 1, 2, 'ERROR')"
    )
    db.commit()
    db.close()

    context = multiprocessing.get_context("fork")
    start = context.Barrier(2)
    output = context.Queue()
    workers = [context.Process(target=_store_worker, args=(path, start, output)) for _ in range(2)]
    for worker in workers:
        worker.start()
    results = [output.get(timeout=10) for _ in workers]
    for worker in workers:
        worker.join(timeout=10)
        assert worker.exitcode == 0
    assert all(kind == "ok" for kind, _ in results), results
    with CacheStore(path) as store:
        assert store.history("orphan-key")[0]["principal"] == ""


def test_try_acquire_refresh_rechecks_freshness_atomically(tmp_path):
    import asyncio

    clock = Clock()
    upstream = FakeUpstream([document("fresh")])
    store, proxy = make_proxy(tmp_path, upstream, clock)
    asyncio.run(proxy.call_tool("query-docs", ARGS))
    key = proxy.key("query-docs", ARGS)
    before = store.refresh_status(key)

    claim = store.try_acquire_refresh(
        key,
        owner="late-process",
        now=clock.value,
        lease_seconds=30,
        ttl_seconds=86400,
    )

    assert claim is None
    assert store.refresh_status(key)["generation"] == before["generation"]
    assert len(upstream.calls) == 1
    store.close()


@pytest.mark.asyncio
async def test_two_processes_share_one_refresh(tmp_path):
    clock = Clock()
    path = tmp_path / "shared.sqlite3"
    first_store, second_store = CacheStore(path), CacheStore(path)
    first_upstream, second_upstream = FakeUpstream([document("old")]), FakeUpstream()
    first = CacheProxy(
        store=first_store, upstream=first_upstream, secret=SECRET,
        credential="same", now=clock, refresh_lease_seconds=30,
    )
    second = CacheProxy(
        store=second_store, upstream=second_upstream, secret=SECRET,
        credential="same", now=clock, refresh_lease_seconds=30,
        poll_interval_seconds=.01,
    )
    await first.call_tool("query-docs", ARGS)
    clock.advance(86401)
    first_upstream.calls.clear()
    started, release = asyncio.Event(), asyncio.Event()

    async def slow(name, arguments):
        first_upstream.calls.append((name, dict(arguments)))
        started.set()
        await release.wait()
        return document("new")

    first_upstream.call_tool = slow
    leader = asyncio.create_task(first.call_tool("query-docs", ARGS))
    await asyncio.wait_for(started.wait(), 1)
    waiter = asyncio.create_task(second.call_tool("query-docs", ARGS))
    await asyncio.sleep(.05)
    assert len(first_upstream.calls) == 1
    assert not second_upstream.calls
    release.set()
    results = await asyncio.gather(leader, waiter)
    assert results[0].outcome == "CHANGED"
    assert results[1].outcome == "COALESCED"
    assert results[1].upstream_attempts == 0
    assert first_store.summary()["requests"] == 3
    assert first_store.summary()["upstream_attempts"] == 2
    first_store.close()
    second_store.close()


@pytest.mark.asyncio
async def test_expired_claim_takeover_rejects_late_old_response(tmp_path):
    clock = Clock()
    path = tmp_path / "takeover.sqlite3"
    old_store, new_store = CacheStore(path), CacheStore(path)
    old_upstream, new_upstream = FakeUpstream([document("base")]), FakeUpstream()
    old = CacheProxy(
        store=old_store, upstream=old_upstream, secret=SECRET, credential="same",
        now=clock, refresh_lease_seconds=10, poll_interval_seconds=.01,
    )
    new = CacheProxy(
        store=new_store, upstream=new_upstream, secret=SECRET, credential="same",
        now=clock, refresh_lease_seconds=10, poll_interval_seconds=.01,
    )
    await old.call_tool("query-docs", ARGS)
    clock.advance(86401)
    old_upstream.calls.clear()
    started, release = asyncio.Event(), asyncio.Event()

    async def slow_old(name, arguments):
        old_upstream.calls.append((name, dict(arguments)))
        started.set()
        await release.wait()
        return document("obsolete")

    async def current(name, arguments):
        new_upstream.calls.append((name, dict(arguments)))
        return document("current")

    old_upstream.call_tool = slow_old
    new_upstream.call_tool = current
    stale_task = asyncio.create_task(old.call_tool("query-docs", ARGS))
    await asyncio.wait_for(started.wait(), 1)
    clock.advance(11)
    winner = await new.call_tool("query-docs", ARGS)
    assert winner.outcome == "CHANGED"
    release.set()
    late = await stale_task
    assert late.outcome == "COALESCED"
    assert late.result["content"][0]["text"] == "current"
    entry = new_store.get(old.key("query-docs", ARGS))
    assert entry["result"]["content"][0]["text"] == "current"
    assert entry["revision"] == 2
    assert any(event["error_kind"] == "RefreshClaimLost" for event in new_store.history(entry["cache_key"]))
    old_store.close()
    new_store.close()


@pytest.mark.asyncio
async def test_failed_leader_after_takeover_returns_newer_result(tmp_path):
    clock = Clock()
    path = tmp_path / "failed-takeover.sqlite3"
    old_store, new_store = CacheStore(path), CacheStore(path)
    old_upstream, new_upstream = FakeUpstream([document("base")]), FakeUpstream()
    old = CacheProxy(
        store=old_store,
        upstream=old_upstream,
        secret=SECRET,
        credential="same",
        now=clock,
        refresh_lease_seconds=10,
        poll_interval_seconds=.01,
    )
    new = CacheProxy(
        store=new_store,
        upstream=new_upstream,
        secret=SECRET,
        credential="same",
        now=clock,
        refresh_lease_seconds=10,
        poll_interval_seconds=.01,
    )
    await old.call_tool("query-docs", ARGS)
    clock.advance(86401)
    old_upstream.calls.clear()
    started, release = asyncio.Event(), asyncio.Event()

    async def slow_old(name, arguments):
        old_upstream.calls.append((name, dict(arguments)))
        started.set()
        await release.wait()
        raise TimeoutError("old leader failed")

    async def current(name, arguments):
        new_upstream.calls.append((name, dict(arguments)))
        return document("current")

    old_upstream.call_tool = slow_old
    new_upstream.call_tool = current
    stale_task = asyncio.create_task(old.call_tool("query-docs", ARGS))
    await asyncio.wait_for(started.wait(), 1)
    clock.advance(11)
    winner = await new.call_tool("query-docs", ARGS)
    assert winner.outcome == "CHANGED"
    release.set()
    late = await stale_task
    assert late.outcome == "COALESCED"
    assert late.result["content"][0]["text"] == "current"
    old_store.close()
    new_store.close()


def test_retention_and_request_summary(tmp_path):
    import asyncio

    clock = Clock(1_000_000)
    upstream = FakeUpstream([document("one")])
    store, proxy = make_proxy(tmp_path, upstream, clock)
    asyncio.run(proxy.call_tool("query-docs", ARGS))
    key = proxy.key("query-docs", ARGS)
    clock.advance(3600)
    asyncio.run(proxy.call_tool("query-docs", ARGS))
    summary = store.summary()
    assert summary["requests"] == 2
    assert summary["upstream_attempts"] == 1
    assert summary["local_serves"] == 1
    assert summary["hit_rate"] == .5
    assert store.get(key)["last_accessed_at"] == clock.value
    removed = store.prune(now=clock.value + 181 * 86400, unused_days=90, history_days=180)
    assert removed["entries"] == 1
    assert removed["history"] == 1
    assert removed["events"] == 2
    assert store.get(key) is None
    store.close()


def test_prune_expires_live_entry_claims_and_cleans_old_attempts(tmp_path):
    import asyncio

    clock = Clock()
    upstream = FakeUpstream([document("one")])
    store, proxy = make_proxy(tmp_path, upstream, clock)
    asyncio.run(proxy.call_tool("query-docs", ARGS))
    key = proxy.key("query-docs", ARGS)
    clock.advance(86401)
    claim = store.try_acquire_refresh(
        key,
        owner="abandoned-worker",
        now=clock.value,
        lease_seconds=10,
        ttl_seconds=86400,
    )
    assert claim is not None
    clock.advance(181 * 86400)
    store.touch(key, clock.value)

    store.prune(now=clock.value, unused_days=90, history_days=180)

    assert store.get(key) is not None
    status = store.refresh_status(key)
    assert status["generation"] == claim.generation
    assert status["status"] == "done"
    assert status["outcome"] == "ABANDONED"
    assert status["error_kind"] == "LeaseExpired"
    assert store.refresh_attempt(key, claim.generation) is None
    replacement = store.try_acquire_refresh(
        key,
        owner="replacement-worker",
        now=clock.value,
        lease_seconds=30,
        ttl_seconds=1,
    )
    assert replacement is not None
    assert replacement.generation == claim.generation + 1
    store.close()


def test_prune_removes_orphan_claims_and_expired_running_claims(tmp_path):
    import asyncio

    clock = Clock()
    upstream = FakeUpstream([document("one")])
    store, proxy = make_proxy(tmp_path, upstream, clock)
    asyncio.run(proxy.call_tool("query-docs", ARGS))
    key = proxy.key("query-docs", ARGS)

    orphan = store.try_acquire_refresh(
        "orphan-key",
        owner="failed-process",
        now=clock.value,
        lease_seconds=10,
        ttl_seconds=86400,
    )
    store.record_failure(
        cache_key="orphan-key",
        principal=proxy.principal,
        trigger="MISS",
        requested_at=clock.value,
        completed_at=clock.value,
        error_kind="TimeoutError",
        claim=orphan,
    )

    clock.advance(86401)
    running = store.try_acquire_refresh(
        key,
        owner="abandoned-process",
        now=clock.value,
        lease_seconds=10,
        ttl_seconds=86400,
    )
    assert running is not None
    clock.advance(91 * 86400 + 11)

    store.prune(now=clock.value, unused_days=90, history_days=180)

    assert store.get(key) is None
    assert store.refresh_status(key) is None
    assert store.refresh_status("orphan-key") is None
    assert store.refresh_attempt("orphan-key", orphan.generation) is None
    store.close()


@pytest.mark.asyncio
async def test_expiration_alone_never_calls_upstream(tmp_path):
    clock = Clock()
    upstream = FakeUpstream([document("one")])
    store, proxy = make_proxy(tmp_path, upstream, clock)
    await proxy.call_tool("query-docs", ARGS)
    clock.advance(86400 * 365)
    assert len(upstream.calls) == 1
    assert store.get(proxy.key("query-docs", ARGS))["revision"] == 1
    assert len(store.history(proxy.key("query-docs", ARGS))) == 1
    store.close()


@pytest.mark.asyncio
async def test_principal_isolation_and_tool_passthrough(tmp_path):
    clock = Clock()
    upstream = FakeUpstream()
    store, proxy = make_proxy(tmp_path, upstream, clock)
    await proxy.call_tool("query-docs", ARGS)
    other = CacheProxy(
        store=store, upstream=upstream, secret=SECRET,
        credential="different-credential", now=clock,
    )
    assert other.principal != proxy.principal
    other_result = await other.call_tool("query-docs", ARGS)
    assert other_result.outcome == "INITIAL"
    assert len(upstream.calls) == 2
    passthrough = await proxy.call_tool("submit-docs-feedback", {"comment": "test"})
    assert passthrough.outcome == "SKIPPED"
    assert len(upstream.calls) == 3
    assert store.summary()["entries"] == 2
    assert principal_id(SECRET, "test-credential") == proxy.principal
    store.close()
