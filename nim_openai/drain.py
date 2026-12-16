"""Opt-in, host-local admission barrier. All participants share a private directory."""

from contextlib import contextmanager
import asyncio
from contextvars import ContextVar
import fcntl
import os
from pathlib import Path
import time

from starlette.responses import JSONResponse


# Keep the original inode alive. Unlinking/recreating a live barrier must
# never silently open a second admission domain in a running participant.
_pins = {}
_lease = ContextVar("drain_lease", default=None)


def tracked_task(coro, **kwargs):
    """Keep a shared flock alive even if a client disconnects before cleanup."""
    lease = _lease.get()
    if lease is None:
        return asyncio.create_task(coro, **kwargs)
    try:
        child = os.fdopen(os.dup(lease.fileno()), "rb")
    except OSError:
        coro.close()
        raise
    token = _lease.set(child)
    try:
        task = asyncio.create_task(coro, **kwargs)
        task.add_done_callback(lambda _: child.close())
        return task
    except BaseException:
        child.close()
        raise
    finally:
        _lease.reset(token)


def phase(role):
    return {
        "router": "producer",
        "frontend": "producer",
        "wrapper": "leaf",
        "worker": "leaf",
        "lifecycle": "lifecycle",
    }[role]


def acquire(root, name, exclusive=False):
    path = Path(root) / name
    handle = path.open("a+b")
    try:
        if path not in _pins:
            pin = path.open("rb")
            if _pins.setdefault(path, pin) is not pin:
                pin.close()
        if not os.path.samestat(
            os.fstat(handle.fileno()), os.fstat(_pins[path].fileno())
        ):
            raise OSError(f"replaced admission lock: {name}")
        mode = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
        fcntl.flock(handle, mode | fcntl.LOCK_NB)
        return handle
    except BaseException:
        handle.close()
        raise


@contextmanager
def admission(role):
    root = os.environ.get("NIM_DRAIN_DIR")
    if root is None:
        yield True
        return
    stage = phase(role)
    try:
        # Serialize registration with closing the gate. Never wait on the
        # event loop, and keep the second lease through the final ASGI send.
        with acquire(root, stage):
            if (Path(root) / "recovery-required").exists():
                raise OSError("unresolved release recovery")
            lease = acquire(root, stage + ".active")
    except OSError:
        yield False
        return
    with lease:
        token = _lease.set(lease)
        try:
            yield True
        finally:
            _lease.reset(token)


class Barrier:
    def __init__(self, app, role, *, protect_reads=False):
        self.protect_reads = protect_reads
        self.app = app
        self.role = role

    async def __call__(self, scope, receive, send):
        if (
            scope["type"] != "http"
            or (scope["method"] != "POST" and not self.protect_reads)
            or scope["path"] in ("/control/maintenance", "/api/session")
        ):
            return await self.app(scope, receive, send)
        with admission(self.role) as accepted:
            if accepted:
                return await self.app(scope, receive, send)
            response = JSONResponse(
                {"error": {"code": "maintenance", "message": "New requests paused"}},
                status_code=503,
            )
            await response(scope, receive, send)


def evidence(role):
    root = os.environ.get("NIM_DRAIN_DIR")
    if root is None:
        return {}
    stage = phase(role)
    try:
        with acquire(root, stage):
            closed = False
    except BlockingIOError:
        closed = True
    stat = (Path(root) / stage).stat()
    return {
        "drain": {
            "role": role,
            "instance": os.environ.get("NIM_DRAIN_ID"),
            "pid": os.getpid(),
            "gate": [stat.st_dev, stat.st_ino],
            "closed": closed,
            "sample_ns": time.monotonic_ns(),
        }
    }
