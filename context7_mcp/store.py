from __future__ import annotations

import fcntl
import json
import os
import sqlite3
import threading
from collections.abc import Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator, Literal

from .results import result_json

FetchOutcome = Literal["INITIAL", "CHANGED", "UNCHANGED"]

SCHEMA = """
CREATE TABLE IF NOT EXISTS cache_entries (
    cache_key TEXT PRIMARY KEY,
    endpoint TEXT NOT NULL,
    principal TEXT NOT NULL,
    tool_name TEXT NOT NULL,
    library_id TEXT,
    language TEXT,
    version TEXT,
    result_json TEXT NOT NULL,
    result_kind TEXT NOT NULL,
    content_hash TEXT NOT NULL,
    response_bytes INTEGER NOT NULL,
    first_fetched_at REAL NOT NULL,
    last_fetched_at REAL NOT NULL,
    last_verified_at REAL,
    content_changed_at REAL,
    revision INTEGER NOT NULL,
    unchanged_fetch_count INTEGER NOT NULL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS cache_entries_principal
    ON cache_entries(principal, tool_name, last_fetched_at);
CREATE INDEX IF NOT EXISTS cache_entries_library
    ON cache_entries(principal, library_id);
CREATE TABLE IF NOT EXISTS fetch_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    cache_key TEXT NOT NULL,
    principal TEXT NOT NULL,
    trigger_kind TEXT NOT NULL,
    requested_at REAL NOT NULL,
    completed_at REAL NOT NULL,
    outcome TEXT NOT NULL,
    previous_hash TEXT,
    content_hash TEXT,
    response_bytes INTEGER,
    error_kind TEXT
);
CREATE INDEX IF NOT EXISTS fetch_history_key
    ON fetch_history(cache_key, id DESC);
"""


class CacheStore:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path).expanduser()
        try:
            self.path.parent.mkdir(mode=0o700, parents=True)
        except FileExistsError:
            pass
        else:
            self.path.parent.chmod(0o700)
        self._lock = threading.RLock()
        try:
            descriptor = os.open(
                self.path,
                os.O_RDWR | os.O_CREAT | os.O_EXCL,
                0o600,
            )
        except FileExistsError:
            self.path.chmod(0o600)
        else:
            os.close(descriptor)
        self._db = sqlite3.connect(
            self.path, timeout=30, isolation_level=None, check_same_thread=False
        )
        self._db.row_factory = sqlite3.Row
        lock_path = self.path.with_name(self.path.name + ".init.lock")
        with lock_path.open("a+b") as lock:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
            try:
                self._db.execute("PRAGMA busy_timeout=30000")
                self._db.execute("PRAGMA journal_mode=WAL")
                self._db.execute("PRAGMA synchronous=FULL")
                self._db.execute("PRAGMA foreign_keys=ON")
                self._db.executescript(SCHEMA)
                self._migrate_history_principal()
                self._db.execute(
                    "CREATE INDEX IF NOT EXISTS fetch_history_principal "
                    "ON fetch_history(principal, id DESC)"
                )
            finally:
                fcntl.flock(lock.fileno(), fcntl.LOCK_UN)

    def _migrate_history_principal(self) -> None:
        with self._transaction() as db:
            columns = {
                row["name"] for row in db.execute("PRAGMA table_info(fetch_history)")
            }
            if "principal" in columns:
                return
            db.execute(
                "ALTER TABLE fetch_history ADD COLUMN principal TEXT NOT NULL DEFAULT ''"
            )
            db.execute(
                "UPDATE fetch_history SET principal = COALESCE((SELECT principal "
                "FROM cache_entries WHERE cache_key = fetch_history.cache_key), '')"
            )

    def close(self) -> None:
        with self._lock:
            self._db.close()

    def __enter__(self) -> CacheStore:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            self._db.execute("BEGIN IMMEDIATE")
            try:
                yield self._db
            except BaseException:
                self._db.execute("ROLLBACK")
                raise
            else:
                self._db.execute("COMMIT")

    @staticmethod
    def _decode(row: sqlite3.Row | None) -> dict[str, Any] | None:
        if row is None:
            return None
        entry = dict(row)
        entry["result"] = json.loads(entry.pop("result_json"))
        return entry

    def get(self, cache_key: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._db.execute(
                "SELECT * FROM cache_entries WHERE cache_key = ?", (cache_key,)
            ).fetchone()
        return self._decode(row)

    def list_entries(self, *, principal: str | None = None) -> list[dict[str, Any]]:
        query = "SELECT * FROM cache_entries"
        params: tuple[str, ...] = ()
        if principal is not None:
            query += " WHERE principal = ?"
            params = (principal,)
        query += " ORDER BY last_fetched_at DESC"
        with self._lock:
            rows = self._db.execute(query, params).fetchall()
        return [self._decode(row) for row in rows]

    def history(self, cache_key: str, *, limit: int = 100) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM fetch_history WHERE cache_key = ? "
                "ORDER BY id DESC LIMIT ?",
                (cache_key, min(max(limit, 1), 1000)),
            ).fetchall()
        return [dict(row) for row in rows]

    def summary(self, *, principal: str | None = None) -> dict[str, Any]:
        entry_sql = (
            "SELECT COUNT(*) AS entries, COALESCE(SUM(response_bytes), 0) AS bytes, "
            "COALESCE(SUM(revision), 0) AS revisions FROM cache_entries"
        )
        history_sql = (
            "SELECT outcome, COUNT(*) AS count FROM fetch_history"
        )
        params: tuple[str, ...] = ()
        if principal is not None:
            entry_sql += " WHERE principal = ?"
            history_sql += " WHERE principal = ?"
            params = (principal,)
        history_sql += " GROUP BY outcome"
        with self._lock:
            entry = self._db.execute(entry_sql, params).fetchone()
            history = self._db.execute(history_sql, params).fetchall()
        return {
            "entries": entry["entries"],
            "response_bytes": entry["bytes"],
            "revisions": entry["revisions"],
            "history": {row["outcome"]: row["count"] for row in history},
        }

    @staticmethod
    def _argument_values(arguments: Mapping[str, Any]) -> tuple[Any, Any, Any]:
        return (
            arguments.get("libraryId") or arguments.get("libraryName"),
            arguments.get("language"),
            arguments.get("version"),
        )

    def record_success(
        self,
        *,
        cache_key: str,
        endpoint: str,
        principal: str,
        tool_name: str,
        arguments: Mapping[str, Any],
        result: Mapping[str, Any],
        content_hash: str,
        response_bytes: int,
        trigger: Literal["MISS", "TTL_EXPIRED"],
        requested_at: float,
        fetched_at: float,
    ) -> FetchOutcome:
        with self._transaction() as db:
            previous = db.execute(
                "SELECT * FROM cache_entries WHERE cache_key = ?", (cache_key,)
            ).fetchone()
            if previous is None:
                outcome: FetchOutcome = "INITIAL"
                revision = 1
                first_fetched_at = fetched_at
                content_changed_at = None
                last_verified_at = None
                unchanged_fetch_count = 0
            elif content_hash == previous["content_hash"]:
                outcome = "UNCHANGED"
                revision = previous["revision"]
                first_fetched_at = previous["first_fetched_at"]
                content_changed_at = previous["content_changed_at"]
                last_verified_at = fetched_at
                unchanged_fetch_count = previous["unchanged_fetch_count"] + 1
            else:
                outcome = "CHANGED"
                revision = previous["revision"] + 1
                first_fetched_at = previous["first_fetched_at"]
                content_changed_at = fetched_at
                last_verified_at = None
                unchanged_fetch_count = 0
            library_id, language, version = self._argument_values(arguments)
            db.execute(
                """
                INSERT INTO cache_entries (
                    cache_key, endpoint, principal, tool_name, library_id, language,
                    version, result_json, result_kind, content_hash, response_bytes,
                    first_fetched_at, last_fetched_at, last_verified_at,
                    content_changed_at, revision, unchanged_fetch_count,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'success', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(cache_key) DO UPDATE SET
                    endpoint=excluded.endpoint, principal=excluded.principal,
                    tool_name=excluded.tool_name, library_id=excluded.library_id,
                    language=excluded.language, version=excluded.version,
                    result_json=excluded.result_json, result_kind='success',
                    content_hash=excluded.content_hash,
                    response_bytes=excluded.response_bytes,
                    last_fetched_at=excluded.last_fetched_at,
                    last_verified_at=excluded.last_verified_at,
                    content_changed_at=excluded.content_changed_at,
                    revision=excluded.revision,
                    unchanged_fetch_count=excluded.unchanged_fetch_count,
                    updated_at=excluded.updated_at
                """,
                (
                    cache_key, endpoint, principal, tool_name, library_id, language,
                    version, result_json(result), content_hash, response_bytes,
                    first_fetched_at, fetched_at, last_verified_at,
                    content_changed_at, revision, unchanged_fetch_count,
                    fetched_at, fetched_at,
                ),
            )
            db.execute(
                """
                INSERT INTO fetch_history (
                    cache_key, principal, trigger_kind, requested_at, completed_at,
                    outcome, previous_hash, content_hash, response_bytes
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    cache_key, principal, trigger, requested_at, fetched_at, outcome,
                    previous["content_hash"] if previous else None,
                    content_hash, response_bytes,
                ),
            )
        return outcome

    def record_failure(
        self,
        *,
        cache_key: str,
        principal: str,
        trigger: Literal["MISS", "TTL_EXPIRED"],
        requested_at: float,
        completed_at: float,
        error_kind: str,
    ) -> None:
        # Deliberately do not touch cache_entries. An upstream error cannot
        # change revision, content freshness or any successful-fetch timestamp.
        with self._transaction() as db:
            previous = db.execute(
                "SELECT content_hash FROM cache_entries WHERE cache_key = ?", (cache_key,)
            ).fetchone()
            db.execute(
                """
                INSERT INTO fetch_history (
                    cache_key, principal, trigger_kind, requested_at, completed_at,
                    outcome, previous_hash, error_kind
                ) VALUES (?, ?, ?, ?, ?, 'ERROR', ?, ?)
                """,
                (
                    cache_key, principal, trigger, requested_at, completed_at,
                    previous["content_hash"] if previous else None,
                    error_kind[:120],
                ),
            )
