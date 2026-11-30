from __future__ import annotations

import fcntl
import json
import os
import sqlite3
import threading
from collections.abc import Mapping
from contextlib import contextmanager
from dataclasses import dataclass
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
    last_accessed_at REAL NOT NULL,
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
CREATE TABLE IF NOT EXISTS request_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    cache_key TEXT NOT NULL,
    principal TEXT NOT NULL,
    tool_name TEXT NOT NULL,
    created_at REAL NOT NULL,
    outcome TEXT NOT NULL,
    upstream_attempts INTEGER NOT NULL,
    error_kind TEXT
);
CREATE INDEX IF NOT EXISTS request_events_principal
    ON request_events(principal, id DESC);
CREATE INDEX IF NOT EXISTS request_events_key
    ON request_events(cache_key, id DESC);
CREATE TABLE IF NOT EXISTS refresh_claims (
    cache_key TEXT PRIMARY KEY,
    generation INTEGER NOT NULL,
    owner TEXT NOT NULL,
    status TEXT NOT NULL,
    requested_at REAL NOT NULL,
    lease_until REAL NOT NULL,
    completed_at REAL,
    outcome TEXT,
    error_kind TEXT
);
CREATE TABLE IF NOT EXISTS refresh_attempts (
    cache_key TEXT NOT NULL,
    generation INTEGER NOT NULL,
    owner TEXT NOT NULL,
    status TEXT NOT NULL,
    requested_at REAL NOT NULL,
    lease_until REAL NOT NULL,
    completed_at REAL,
    outcome TEXT,
    error_kind TEXT,
    PRIMARY KEY (cache_key, generation)
);
CREATE INDEX IF NOT EXISTS refresh_attempts_key
    ON refresh_attempts(cache_key, generation);
"""


class RefreshClaimLost(RuntimeError):
    """The response belongs to a superseded cross-process refresh lease."""


@dataclass(frozen=True, slots=True)
class RefreshClaim:
    cache_key: str
    generation: int
    owner: str
    requested_at: float
    lease_until: float


class CacheStore:
    def __init__(self, path: str | Path, *, read_only: bool = False) -> None:
        self.path = Path(path).expanduser()
        self.read_only = read_only
        self._lock = threading.RLock()
        if read_only:
            self._db = sqlite3.connect(
                self.path.resolve().as_uri() + "?mode=ro",
                uri=True,
                timeout=5,
                isolation_level=None,
                check_same_thread=False,
            )
            self._db.row_factory = sqlite3.Row
            self._db.execute("PRAGMA query_only=ON")
            self._db.execute("PRAGMA busy_timeout=5000")
            return
        try:
            self.path.parent.mkdir(mode=0o700, parents=True)
        except FileExistsError:
            pass
        else:
            self.path.parent.chmod(0o700)
        try:
            descriptor = os.open(
                self.path, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600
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
        lock_fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o600)
        with os.fdopen(lock_fd, "a+b") as lock:
            lock_path.chmod(0o600)
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
            try:
                self._db.execute("PRAGMA busy_timeout=30000")
                self._db.execute("PRAGMA journal_mode=WAL")
                self._db.execute("PRAGMA synchronous=FULL")
                self._db.execute("PRAGMA foreign_keys=ON")
                self._db.executescript(SCHEMA)
                self._migrate()
                self._db.execute(
                    "CREATE INDEX IF NOT EXISTS cache_entries_access "
                    "ON cache_entries(last_accessed_at)"
                )
                self._db.execute(
                    "CREATE INDEX IF NOT EXISTS fetch_history_principal "
                    "ON fetch_history(principal, id DESC)"
                )
            finally:
                fcntl.flock(lock.fileno(), fcntl.LOCK_UN)

    def _migrate(self) -> None:
        with self._transaction() as db:
            entry_columns = {
                row["name"] for row in db.execute("PRAGMA table_info(cache_entries)")
            }
            if "last_accessed_at" not in entry_columns:
                db.execute(
                    "ALTER TABLE cache_entries ADD COLUMN "
                    "last_accessed_at REAL NOT NULL DEFAULT 0"
                )
                db.execute(
                    "UPDATE cache_entries SET last_accessed_at = last_fetched_at "
                    "WHERE last_accessed_at = 0"
                )
            history_columns = {
                row["name"] for row in db.execute("PRAGMA table_info(fetch_history)")
            }
            if "principal" not in history_columns:
                db.execute(
                    "ALTER TABLE fetch_history ADD COLUMN "
                    "principal TEXT NOT NULL DEFAULT ''"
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
    def _decode(
        row: sqlite3.Row | None, *, include_result: bool = True
    ) -> dict[str, Any] | None:
        if row is None:
            return None
        entry = dict(row)
        if include_result:
            entry["result"] = json.loads(entry.pop("result_json"))
        else:
            entry.pop("result_json", None)
        return entry

    def get(
        self, cache_key: str, *, include_result: bool = True
    ) -> dict[str, Any] | None:
        with self._lock:
            row = self._db.execute(
                "SELECT * FROM cache_entries WHERE cache_key = ?", (cache_key,)
            ).fetchone()
        return self._decode(row, include_result=include_result)

    def touch(self, cache_key: str, accessed_at: float) -> None:
        with self._transaction() as db:
            db.execute(
                "UPDATE cache_entries SET last_accessed_at = ? WHERE cache_key = ?",
                (accessed_at, cache_key),
            )

    def list_entries(
        self, *, principal: str | None = None, include_result: bool = True
    ) -> list[dict[str, Any]]:
        query = "SELECT * FROM cache_entries"
        params: tuple[str, ...] = ()
        if principal is not None:
            query += " WHERE principal = ?"
            params = (principal,)
        query += " ORDER BY last_fetched_at DESC"
        with self._lock:
            rows = self._db.execute(query, params).fetchall()
        return [
            self._decode(row, include_result=include_result)
            for row in rows
        ]

    def history(self, cache_key: str, *, limit: int = 100) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM fetch_history WHERE cache_key = ? "
                "ORDER BY id DESC LIMIT ?",
                (cache_key, min(max(limit, 1), 1000)),
            ).fetchall()
        return [dict(row) for row in rows]

    def _has_table(self, name: str) -> bool:
        with self._lock:
            row = self._db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name = ?",
                (name,),
            ).fetchone()
        return row is not None

    def events(
        self,
        *,
        principal: str | None = None,
        cache_key: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        if not self._has_table("request_events"):
            return []
        query = (
            "SELECT e.*, c.library_id FROM request_events AS e "
            "LEFT JOIN cache_entries AS c ON c.cache_key = e.cache_key"
        )
        conditions: list[str] = []
        params: list[Any] = []
        if principal is not None:
            conditions.append("e.principal = ?")
            params.append(principal)
        if cache_key is not None:
            conditions.append("e.cache_key = ?")
            params.append(cache_key)
        if conditions:
            query += " WHERE " + " AND ".join(conditions)
        query += " ORDER BY e.id DESC LIMIT ?"
        params.append(min(max(limit, 1), 1000))
        with self._lock:
            rows = self._db.execute(query, params).fetchall()
        return [dict(row) for row in rows]

    def summary(self, *, principal: str | None = None) -> dict[str, Any]:
        suffix = " WHERE principal = ?" if principal is not None else ""
        params: tuple[str, ...] = (principal,) if principal is not None else ()
        with self._lock:
            entry = self._db.execute(
                "SELECT COUNT(*) AS entries, COALESCE(SUM(response_bytes), 0) AS bytes, "
                "COALESCE(SUM(revision), 0) AS revisions FROM cache_entries" + suffix,
                params,
            ).fetchone()
            history = self._db.execute(
                "SELECT outcome, COUNT(*) AS count FROM fetch_history" + suffix
                + " GROUP BY outcome",
                params,
            ).fetchall()
            requests = (
                self._db.execute(
                    "SELECT COUNT(*) AS requests, "
                    "COALESCE(SUM(upstream_attempts), 0) AS upstream, "
                    "COALESCE(SUM(CASE WHEN upstream_attempts = 0 "
                    "AND outcome NOT IN ('ERROR', 'CANCELLED') "
                    "THEN 1 ELSE 0 END), 0) AS local, "
                    "COALESCE(SUM(CASE WHEN outcome = 'STALE' THEN 1 ELSE 0 END), 0) AS stale, "
                    "COALESCE(SUM(CASE WHEN outcome IN ('ERROR', 'CANCELLED') "
                    "THEN 1 ELSE 0 END), 0) AS errors FROM request_events" + suffix,
                    params,
                ).fetchone()
                if self._has_table("request_events")
                else None
            )
        return {
            "entries": entry["entries"],
            "response_bytes": entry["bytes"],
            "revisions": entry["revisions"],
            "history": {row["outcome"]: row["count"] for row in history},
            "requests": requests["requests"] if requests else 0,
            "upstream_attempts": requests["upstream"] if requests else 0,
            "local_serves": requests["local"] if requests else 0,
            "stale_serves": requests["stale"] if requests else 0,
            "request_errors": requests["errors"] if requests else 0,
            "hit_rate": (
                requests["local"] / requests["requests"]
                if requests and requests["requests"]
                else 0
            ),
        }

    @staticmethod
    def _argument_values(arguments: Mapping[str, Any]) -> tuple[Any, Any, Any]:
        return (
            arguments.get("libraryId") or arguments.get("libraryName"),
            arguments.get("language"),
            arguments.get("version"),
        )

    def try_acquire_refresh(
        self,
        cache_key: str,
        *,
        owner: str,
        now: float,
        lease_seconds: float,
        ttl_seconds: float,
    ) -> RefreshClaim | None:
        with self._transaction() as db:
            entry = db.execute(
                "SELECT last_fetched_at FROM cache_entries WHERE cache_key = ?",
                (cache_key,),
            ).fetchone()
            if entry is not None and now - entry["last_fetched_at"] < ttl_seconds:
                db.execute(
                    "UPDATE cache_entries SET last_accessed_at = ? "
                    "WHERE cache_key = ?",
                    (now, cache_key),
                )
                return None
            previous = db.execute(
                "SELECT * FROM refresh_claims WHERE cache_key = ?", (cache_key,)
            ).fetchone()
            if (
                previous is not None
                and previous["status"] == "running"
                and previous["lease_until"] > now
            ):
                return None
            generation = previous["generation"] + 1 if previous else 1
            values = (cache_key, generation, owner, now, now + lease_seconds)
            db.execute(
                """
                INSERT INTO refresh_claims (
                    cache_key, generation, owner, status, requested_at, lease_until
                ) VALUES (?, ?, ?, 'running', ?, ?)
                ON CONFLICT(cache_key) DO UPDATE SET
                    generation=excluded.generation, owner=excluded.owner,
                    status='running', requested_at=excluded.requested_at,
                    lease_until=excluded.lease_until, completed_at=NULL,
                    outcome=NULL, error_kind=NULL
                """,
                values,
            )
            db.execute(
                """
                INSERT INTO refresh_attempts (
                    cache_key, generation, owner, status, requested_at, lease_until
                ) VALUES (?, ?, ?, 'running', ?, ?)
                """,
                values,
            )
        return RefreshClaim(cache_key, generation, owner, now, now + lease_seconds)

    def refresh_status(self, cache_key: str) -> dict[str, Any] | None:
        if not self._has_table("refresh_claims"):
            return None
        with self._lock:
            row = self._db.execute(
                "SELECT * FROM refresh_claims WHERE cache_key = ?", (cache_key,)
            ).fetchone()
        return dict(row) if row else None

    def refresh_attempt(
        self, cache_key: str, generation: int
    ) -> dict[str, Any] | None:
        if not self._has_table("refresh_attempts"):
            return None
        with self._lock:
            row = self._db.execute(
                "SELECT * FROM refresh_attempts WHERE cache_key = ? AND generation = ?",
                (cache_key, generation),
            ).fetchone()
        return dict(row) if row else None

    @staticmethod
    def _claim_matches(db: sqlite3.Connection, claim: RefreshClaim) -> bool:
        row = db.execute(
            "SELECT generation, owner, status FROM refresh_claims WHERE cache_key = ?",
            (claim.cache_key,),
        ).fetchone()
        return bool(
            row
            and row["generation"] == claim.generation
            and row["owner"] == claim.owner
            and row["status"] == "running"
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
        claim: RefreshClaim | None = None,
    ) -> FetchOutcome:
        with self._transaction() as db:
            if claim is not None and not self._claim_matches(db, claim):
                raise RefreshClaimLost(cache_key)
            previous = db.execute(
                "SELECT * FROM cache_entries WHERE cache_key = ?", (cache_key,)
            ).fetchone()
            if previous is not None and previous["last_fetched_at"] > fetched_at:
                raise RefreshClaimLost(cache_key)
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
                    first_fetched_at, last_fetched_at, last_accessed_at,
                    last_verified_at, content_changed_at, revision,
                    unchanged_fetch_count, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(cache_key) DO UPDATE SET
                    endpoint=excluded.endpoint, principal=excluded.principal,
                    tool_name=excluded.tool_name, library_id=excluded.library_id,
                    language=excluded.language, version=excluded.version,
                    result_json=excluded.result_json, result_kind=excluded.result_kind,
                    content_hash=excluded.content_hash,
                    response_bytes=excluded.response_bytes,
                    last_fetched_at=excluded.last_fetched_at,
                    last_accessed_at=excluded.last_accessed_at,
                    last_verified_at=excluded.last_verified_at,
                    content_changed_at=excluded.content_changed_at,
                    revision=excluded.revision,
                    unchanged_fetch_count=excluded.unchanged_fetch_count,
                    updated_at=excluded.updated_at
                """,
                (
                    cache_key, endpoint, principal, tool_name, library_id, language,
                    version, result_json(result), "success", content_hash, response_bytes,
                    first_fetched_at, fetched_at, fetched_at, last_verified_at,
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
            if claim is not None:
                db.execute(
                    "UPDATE refresh_attempts SET status='done', completed_at=?, "
                    "outcome=?, error_kind=NULL WHERE cache_key=? AND generation=? "
                    "AND owner=?",
                    (
                        fetched_at, outcome, claim.cache_key,
                        claim.generation, claim.owner,
                    ),
                )
                db.execute(
                    "UPDATE refresh_claims SET status='done', completed_at=?, "
                    "outcome=?, error_kind=NULL WHERE cache_key=? AND generation=? "
                    "AND owner=?",
                    (
                        fetched_at, outcome, claim.cache_key,
                        claim.generation, claim.owner,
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
        claim: RefreshClaim | None = None,
    ) -> None:
        # Deliberately do not touch cache_entries. An upstream error cannot
        # change revision, content freshness or any successful-fetch timestamp.
        with self._transaction() as db:
            previous = db.execute(
                "SELECT content_hash FROM cache_entries WHERE cache_key = ?",
                (cache_key,),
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
            if claim is not None:
                db.execute(
                    "UPDATE refresh_attempts SET status='done', completed_at=?, "
                    "outcome='ERROR', error_kind=? WHERE cache_key=? AND generation=? "
                    "AND owner=?",
                    (
                        completed_at, error_kind[:120], claim.cache_key,
                        claim.generation, claim.owner,
                    ),
                )
                if self._claim_matches(db, claim):
                    db.execute(
                        "UPDATE refresh_claims SET status='done', completed_at=?, "
                        "outcome='ERROR', error_kind=? WHERE cache_key=? "
                        "AND generation=? AND owner=?",
                        (
                            completed_at, error_kind[:120], claim.cache_key,
                            claim.generation, claim.owner,
                        ),
                    )

    def record_request(
        self,
        *,
        cache_key: str,
        principal: str,
        tool_name: str,
        created_at: float,
        outcome: str,
        upstream_attempts: int,
        error_kind: str | None = None,
    ) -> None:
        with self._transaction() as db:
            db.execute(
                """
                INSERT INTO request_events (
                    cache_key, principal, tool_name, created_at, outcome,
                    upstream_attempts, error_kind
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    cache_key, principal, tool_name, created_at, outcome,
                    upstream_attempts, error_kind,
                ),
            )

    def prune(
        self,
        *,
        now: float,
        unused_days: float = 90,
        history_days: float = 180,
        principal: str | None = None,
    ) -> dict[str, int]:
        if unused_days <= 0 or history_days <= 0:
            raise ValueError("retention days must be positive")
        access_cutoff = now - unused_days * 86400
        history_cutoff = now - history_days * 86400
        principal_filter = " AND principal = ?" if principal is not None else ""
        params: tuple[Any, ...] = (principal,) if principal is not None else ()
        with self._transaction() as db:
            db.execute(
                "UPDATE refresh_attempts SET status='done', completed_at=?, "
                "outcome='ABANDONED', error_kind='LeaseExpired' "
                "WHERE status='running' AND lease_until < ?",
                (now, now),
            )
            db.execute(
                "UPDATE refresh_claims SET status='done', completed_at=?, "
                "outcome='ABANDONED', error_kind='LeaseExpired' "
                "WHERE status='running' AND lease_until < ?",
                (now, now),
            )
            keys = [
                row["cache_key"]
                for row in db.execute(
                    "SELECT cache_key FROM cache_entries WHERE last_accessed_at < ?"
                    + principal_filter
                    + " AND cache_key NOT IN (SELECT cache_key FROM refresh_claims "
                    "WHERE status='running' AND lease_until > ?)",
                    (access_cutoff, *params, now),
                ).fetchall()
            ]
            removed_entries = 0
            removed_history = 0
            removed_events = 0
            for key in keys:
                cursor = db.execute("DELETE FROM fetch_history WHERE cache_key = ?", (key,))
                removed_history += cursor.rowcount
                cursor = db.execute("DELETE FROM cache_entries WHERE cache_key = ?", (key,))
                removed_entries += cursor.rowcount
                cursor = db.execute("DELETE FROM request_events WHERE cache_key = ?", (key,))
                removed_events += cursor.rowcount
                db.execute("DELETE FROM refresh_attempts WHERE cache_key = ?", (key,))
                db.execute("DELETE FROM refresh_claims WHERE cache_key = ?", (key,))
            cursor = db.execute(
                "DELETE FROM fetch_history WHERE completed_at < ?" + principal_filter,
                (history_cutoff, *params),
            )
            removed_history += cursor.rowcount
            cursor = db.execute(
                "DELETE FROM request_events WHERE created_at < ?" + principal_filter,
                (history_cutoff, *params),
            )
            removed_events += cursor.rowcount
            db.execute(
                "DELETE FROM refresh_attempts WHERE status='done' "
                "AND requested_at < ?",
                (history_cutoff,),
            )
            db.execute(
                "DELETE FROM refresh_attempts WHERE cache_key NOT IN "
                "(SELECT cache_key FROM cache_entries) AND "
                "(status='done' OR lease_until < ?)",
                (now,),
            )
            db.execute(
                "DELETE FROM refresh_claims WHERE cache_key NOT IN "
                "(SELECT cache_key FROM cache_entries) AND "
                "(status='done' OR lease_until < ?)",
                (now,),
            )
        return {
            "entries": removed_entries,
            "history": removed_history,
            "events": removed_events,
        }
