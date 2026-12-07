"""Durable single-writer maintenance fence for the unified Router.

Each transition is first appended to a small JSON-lines journal and fsynced.
The readable JSON state file is only a snapshot. Startup replays the last
complete journal entry, so a crash before, during, or after the snapshot commit
cannot silently reopen traffic. Corrupt or truncated evidence fails closed.
An exclusive process lock prevents another Router from diverging from it.
"""

from __future__ import annotations

import errno
import fcntl
import json
import logging
import math
import os
import threading
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .errors import OpenAIError

if TYPE_CHECKING:
    from .metrics import Metrics


log = logging.getLogger(__name__)


class MaintenanceState:
    """Serialize admission and durable transitions across async control tasks."""

    def __init__(self, state_file: str = "") -> None:
        self.path = Path(state_file).expanduser() if state_file else None
        self._lock = threading.Lock()
        self._enabled = False
        self._since_ts: float | None = None
        self._updated_ts: float | None = None
        self._updated_by: str | None = None
        self._degraded = False
        self._lock_handle: Any = None
        if self.path is not None:
            self._journal_path = self.path.with_name(self.path.name + ".journal")
            try:
                self._acquire_process_lock()
                self._load()
            except OSError as exc:
                self._enabled = True
                self._degraded = True
                self._updated_by = "state-io-unavailable"
                log.error("cannot prepare maintenance state %s: %s", self.path, exc)

    def _acquire_process_lock(self) -> None:
        assert self.path is not None
        self.path.parent.mkdir(parents=True, exist_ok=True)
        lock_path = self.path.with_name(self.path.name + ".lock")
        handle = lock_path.open("a+")
        os.chmod(lock_path, 0o600)
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            handle.close()
            if exc.errno in (errno.EACCES, errno.EAGAIN):
                raise RuntimeError(
                    f"another Router process holds maintenance state {self.path}"
                ) from exc
            # ENOLCK/EIO/EROFS are storage failures, not lock contention. Let
            # the constructor degrade closed instead of crashing into restart.
            raise
        self._lock_handle = handle

    def _load(self) -> None:
        assert self.path is not None
        try:
            raw = self._journal_path.read_bytes()
            if not raw:
                # Only a journal explicitly created by this format may be empty.
                # A legacy snapshot beside it is conflicting evidence, not off.
                if self.path.exists():
                    raise ValueError("empty journal with legacy snapshot")
                self._append_intent(self._initial_document())
                return
            if not raw.endswith(b"\n"):
                raise ValueError("truncated maintenance journal")
            records = [json.loads(line) for line in raw.splitlines()]
            if not records:
                raise ValueError("maintenance journal has no records")
            for record in records:
                self._validate(record)
            saved = records[-1]
            self._validate(saved)
            self._enabled = saved["enabled"]
            self._since_ts = self._timestamp(saved.get("since_ts"), "since_ts")
            self._updated_ts = self._timestamp(saved.get("updated_ts"), "updated_ts")
            self._updated_by = saved.get("updated_by")
        except FileNotFoundError:
            # Legacy releases wrote only the JSON snapshot. Continue to honour
            # that file when upgrading, and never ignore a corrupt legacy file.
            if self.path is not None and self.path.exists():
                self._load_legacy_snapshot()
            else:
                self._append_intent(self._initial_document())
        except (OSError, ValueError, TypeError, OverflowError) as exc:
            self._enabled = True
            self._degraded = True
            self._updated_by = "recovered-from-unreadable-journal"
            log.error("cannot load maintenance journal %s: %s", self._journal_path, exc)

    @staticmethod
    def _initial_document() -> dict[str, Any]:
        return {
            "format": 1, "enabled": False, "since_ts": None,
            "updated_ts": time.time(), "updated_by": "initial-state",
        }

    def _load_legacy_snapshot(self) -> None:
        assert self.path is not None
        try:
            saved = json.loads(self.path.read_text(encoding="utf-8"))
            self._validate(saved)
            if "format" in saved:
                raise ValueError("new-format snapshot requires its journal")
            self._enabled = saved["enabled"]
            self._since_ts = self._timestamp(saved.get("since_ts"), "since_ts")
            self._updated_ts = self._timestamp(saved.get("updated_ts"), "updated_ts")
            self._updated_by = saved.get("updated_by")
        except (OSError, ValueError, TypeError, OverflowError) as exc:
            self._enabled = True
            self._degraded = True
            self._updated_by = "recovered-from-unreadable-state"
            log.error("cannot load maintenance state %s: %s", self.path, exc)

    @staticmethod
    def _validate(saved: Any) -> None:
        if not isinstance(saved, dict) or not isinstance(saved.get("enabled"), bool):
            raise ValueError("maintenance journal requires boolean enabled")
        MaintenanceState._timestamp(saved.get("since_ts"), "since_ts")
        MaintenanceState._timestamp(saved.get("updated_ts"), "updated_ts")
        updated_by = saved.get("updated_by")
        if not isinstance(updated_by, str) or not updated_by:
            raise ValueError("maintenance journal requires updated_by")
        if saved["enabled"] and saved.get("since_ts") is None:
            raise ValueError("enabled maintenance state requires since_ts")
        if saved.get("format") not in {None, 1}:
            raise ValueError("unsupported maintenance journal format")

    @staticmethod
    def _timestamp(value: Any, field: str) -> float | None:
        if value is None:
            return None
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"{field} must be a finite number")
        converted = float(value)
        if not math.isfinite(converted):
            raise ValueError(f"{field} must be finite")
        return converted

    def close(self) -> None:
        if self._lock_handle is not None:
            fcntl.flock(self._lock_handle.fileno(), fcntl.LOCK_UN)
            self._lock_handle.close()
            self._lock_handle = None

    @property
    def enabled(self) -> bool:
        with self._lock:
            return self._enabled

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return self._snapshot_unlocked()

    def _snapshot_unlocked(self) -> dict[str, Any]:
        return {
            "enabled": self._enabled,
            "since_ts": self._since_ts,
            "updated_ts": self._updated_ts,
            "updated_by": self._updated_by,
            "state_file": str(self.path) if self.path is not None else None,
            "persistent": self.path is not None,
            "degraded": self._degraded,
        }

    def admit(self, metrics: Metrics, *, stream: bool) -> bool:
        """Accept and count business work atomically with respect to ``on``."""
        with self._lock:
            if self._enabled:
                return False
            metrics.record_start(stream=stream)
            return True

    def set_enabled(self, enabled: bool) -> dict[str, Any]:
        """Commit the intent durably before exposing it to request handlers."""
        with self._lock:
            if self._degraded:
                raise OpenAIError(
                    "maintenance state is degraded; repair storage and restart before changing it",
                    status_code=500,
                    code="maintenance_recovery_required",
                )
            if self.path is not None and self._lock_handle is None:
                self._enabled = True
                self._degraded = True
                raise OpenAIError(
                    "maintenance state lock is unavailable; fence remains enabled",
                    status_code=500,
                    code="maintenance_recovery_required",
                )
            now = time.time()
            previous = self._enabled
            next_since = (
                now if enabled and not self._enabled
                else self._since_ts if enabled
                else None
            )
            document = {
                "format": 1,
                "enabled": enabled,
                "since_ts": next_since,
                "updated_ts": now,
                "updated_by": "maintenance-control",
            }
            self._validate(document)
            try:
                if self.path is not None:
                    # Once this append is durable, recovery follows the intent
                    # even if the snapshot write or any later fsync fails.
                    self._append_intent(document)
                    self._write_snapshot(document)
            except (OSError, ValueError, TypeError, OverflowError) as exc:
                self._enabled = True
                self._degraded = True
                self._updated_by = "persistence-failure"
                log.error("cannot persist maintenance state %s: %s", self.path, exc)
                raise OpenAIError(
                    "maintenance state could not be persisted; fence remains enabled",
                    status_code=500,
                    code="maintenance_persistence_failed",
                ) from exc
            self._enabled = enabled
            self._since_ts = next_since
            self._updated_ts = now
            self._updated_by = "maintenance-control"
            self._degraded = False
            log.info("router maintenance changed enabled=%s (was %s)", enabled, previous)
            return self._snapshot_unlocked()

    def _append_intent(self, document: dict[str, Any]) -> None:
        assert self.path is not None
        line = (json.dumps(document, sort_keys=True, allow_nan=False) + "\n").encode()
        with self._journal_path.open("ab") as handle:
            os.chmod(self._journal_path, 0o600)
            handle.write(line)
            handle.flush()
            os.fsync(handle.fileno())
        self._fsync_dir(self.path.parent)

    def _write_snapshot(self, document: dict[str, Any]) -> None:
        assert self.path is not None
        self._write_snapshot_to(self.path, document)

    def _write_snapshot_to(self, path: Path, document: dict[str, Any]) -> None:
        tmp = path.with_name(
            f".{path.name}.{os.getpid()}.{threading.get_ident()}.tmp"
        )
        try:
            with tmp.open("x", encoding="utf-8") as handle:
                os.chmod(tmp, 0o600)
                json.dump(document, handle, sort_keys=True, allow_nan=False)
                handle.write("\n")
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp, path)
            self._fsync_dir(path.parent)
        except BaseException:
            try:
                tmp.unlink()
            except OSError:
                pass
            raise

    @staticmethod
    def _fsync_dir(path: Path) -> None:
        directory = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        except OSError as exc:
            if exc.errno not in (errno.EINVAL, errno.ENOTSUP):
                raise
        finally:
            os.close(directory)
