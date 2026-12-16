"""Per-model keeper leases and best-effort Playground lifecycle freezing.

A single process per model is the keeper. Others freeze after their idle
threshold. Short-lived flocks protect atomic updates; heartbeats allow a
stuck keeper to be replaced even when its process is still alive.
"""

from __future__ import annotations

import asyncio
import fcntl
import json
import logging
import os
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

from .drain import admission

log = logging.getLogger(__name__)

KEEPER_HEARTBEAT_S = 5.0
KEEPER_STALE_S = 15.0


class KeeperLease:
    """A model-scoped heartbeat lease shared by independent wrappers."""

    def __init__(self, directory: str, model: str) -> None:
        root = Path(directory).expanduser()
        root.mkdir(parents=True, exist_ok=True)
        safe = model.replace("/", "__").replace("@", "__")
        self.path = root / f"{safe}.json"
        self.model = model
        self.owner = uuid.uuid4().hex
        self.generation = 0
        self.takeovers = 0
        self.last_transition = time.monotonic()
        self.heartbeat = 0.0
        self._is_keeper = False
        self.just_acquired = False

    @contextmanager
    def _locked_file(self) -> Iterator[tuple[int, dict[str, Any]]]:
        fd = os.open(self.path, os.O_CREAT | os.O_RDWR, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            try:
                raw = os.read(fd, 65536)
                current = json.loads(raw) if raw else {}
                if not isinstance(current, dict):
                    current = {}
            except ValueError:
                current = {}
            yield fd, current
        finally:
            os.close(fd)

    @staticmethod
    def _write(fd: int, record: dict[str, Any]) -> None:
        raw = json.dumps(record, separators=(",", ":")).encode("utf-8")
        os.ftruncate(fd, 0)
        os.lseek(fd, 0, os.SEEK_SET)
        os.write(fd, raw)
        os.fsync(fd)

    def _read(self) -> dict[str, Any]:
        try:
            with self._locked_file() as (_, record):
                return record
        except (OSError, ValueError):
            return {}

    def poll(self) -> bool:
        """Refresh ownership, or acquire an empty/expired lease atomically."""
        now = time.time()
        previous = self._is_keeper
        try:
            with self._locked_file() as (fd, current):
                owner = current.get("owner")
                heartbeat = float(current.get("heartbeat") or 0)
                if owner == self.owner:
                    acquired = True
                else:
                    acquired = (
                        not owner
                        or now - heartbeat > KEEPER_STALE_S
                    ) and not (previous and owner)
                if acquired:
                    if owner != self.owner:
                        self.generation = int(current.get("generation") or 0) + 1
                        self.takeovers += 1
                    self.heartbeat = now
                    self._write(fd, {
                        "owner": self.owner,
                        "pid": os.getpid(),
                        "heartbeat": now,
                        "generation": self.generation,
                        "model": self.model,
                    })
        except (OSError, TypeError, ValueError) as exc:
            # Coordination failures must not prevent request-path wakeups.
            log.warning("idle keeper coordination failed model=%s: %s", self.model, exc)
            return previous

        self.just_acquired = acquired and not previous
        self._is_keeper = acquired
        if acquired != previous:
            self.last_transition = time.monotonic()
            log.info(
                "idle keeper %s model=%s pid=%s",
                "acquired" if acquired else "yielded",
                self.model,
                os.getpid(),
            )
        return acquired

    @property
    def is_keeper(self) -> bool:
        return self._is_keeper

    def close(self) -> None:
        """Release a healthy lease immediately; stale recovery covers crashes."""
        if not self._is_keeper:
            return
        try:
            with self._locked_file() as (fd, current):
                if current.get("owner") == self.owner:
                    self._write(fd, {})
        except OSError as exc:
            log.debug("idle keeper close model=%s: %s", self.model, exc)
        finally:
            self._is_keeper = False

    def snapshot(self, state: str, enabled: bool = True) -> dict[str, Any]:
        record = self._read()
        heartbeat = float(record.get("heartbeat") or 0)
        return {
            "enabled": enabled,
            "state": state if enabled else "disabled",
            "is_keeper": self._is_keeper,
            "model": self.model,
            "heartbeat_age_s": round(time.time() - heartbeat, 1) if heartbeat else None,
            "takeovers": self.takeovers,
            "last_transition_age_s": round(time.monotonic() - self.last_transition, 1),
        }


class IdleFreezer:
    """Keep one model page active; freeze the other pages when idle."""

    def __init__(
        self,
        cdp: Any,
        page_url_substr: str,
        *,
        idle_after_s: float = 120.0,
        model: str = "playground/moonshotai/kimi-k3.1-pro",
        keeper_dir: str = "~/.local/share/nim-openai/idle-keeper",
        enabled: bool = True,
    ) -> None:
        self.cdp = cdp
        self.page_url_substr = page_url_substr
        self.idle_after_s = idle_after_s
        self.enabled = enabled
        self.lease = KeeperLease(keeper_dir, model)
        self.last_activity = time.monotonic()
        self.inflight = 0
        self._frozen = False
        self._lock = asyncio.Lock()

    @property
    def frozen(self) -> bool:
        return self._frozen

    async def wake(self) -> None:
        """Activate the page for an incoming request or a keeper takeover."""
        self.last_activity = time.monotonic()
        async with self._lock:
            if self._frozen:
                await self._set_state("active")
                log.info("playground page activated")

    def begin(self) -> None:
        self.inflight += 1
        self.last_activity = time.monotonic()

    async def begin_request(self) -> None:
        """Mark traffic and finish any pending wake before minting a token."""
        async with self._lock:
            self.begin()
            if self._frozen:
                await self._set_state("active")

    async def done(self) -> None:
        self.inflight = max(0, self.inflight - 1)
        self.last_activity = time.monotonic()

    async def freeze_if_idle(self) -> None:
        """Single lease/lifecycle check, called by the watchdog."""
        if not self.enabled:
            return
        is_keeper = self.lease.poll()
        if is_keeper:
            if self.frozen or (
                self.lease.just_acquired and self.lease.generation > 1
            ):
                await self.wake()
            return
        if self.inflight or self._frozen or time.monotonic() - self.last_activity < self.idle_after_s:
            return
        async with self._lock:
            if self.inflight or self._frozen:
                return
            await self._set_state("frozen")
        log.info("page frozen after %.0fs idle", self.idle_after_s)

    async def watchdog(self, interval_s: float = KEEPER_HEARTBEAT_S) -> None:
        while True:
            try:
                with admission("wrapper") as accepted:
                    if accepted:
                        await self.freeze_if_idle()
            except Exception as exc:  # noqa: BLE001 - freezing is best effort
                log.warning("idle watchdog failed: %s", exc)
            await asyncio.sleep(interval_s)

    def snapshot(self) -> dict[str, Any]:
        return self.lease.snapshot("frozen" if self._frozen else "active", self.enabled)

    async def close(self) -> None:
        self.lease.close()

    async def _set_state(self, state: str) -> None:
        try:
            await self.cdp.connect()
            pages = await self.cdp.find_pages(self.page_url_substr)
            if not pages:
                return
            sid = await self.cdp.attach(pages[0]["targetId"])
            await self.cdp.send(
                "Page.setWebLifecycleState",
                {"state": state},
                session_id=sid,
            )
            self._frozen = state == "frozen"
        except Exception as exc:  # noqa: BLE001 - lifecycle is best effort
            log.debug("freeze state=%s failed: %s", state, exc)
