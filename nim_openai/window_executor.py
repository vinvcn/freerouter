"""Sole release writer. Owns all admission locks from the start of drain."""

from contextlib import ExitStack
import json
import os
from pathlib import Path
import select
import socket
import struct
import sys
import time
import uuid

from .drain import acquire


def require(condition, message):
    if not condition:
        raise ValueError(message)


def endpoint(path, *, confirm=False):
    """Resolve the *active route* to a live process, without trusting a PID file."""
    with socket.socket(socket.AF_UNIX) as conn:
        conn.settimeout(0.25)
        conn.connect(str(path / "service.sock"))
        pid, uid, _ = struct.unpack(
            "3i", conn.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12)
        )
        require(uid == os.getuid(), "foreign release process")
        if confirm:
            # Check the serving process as well as the listener. The local
            # adapter replies with its decimal PID followed by EOF.
            conn.sendall(b"?")
            expected = str(pid).encode("ascii")
            with conn.makefile("rb") as stream:
                require(
                    stream.read(len(expected) + 1) == expected, "serving PID mismatch"
                )
        return pid


def replace(path, old, new):
    tmp = path.with_name("." + uuid.uuid4().hex)
    tmp.symlink_to(new)
    try:
        require(os.readlink(path) == old, f"concurrent change at {path}")
        tmp.replace(path)
    finally:
        tmp.unlink(missing_ok=True)


def restore(path, new, old, pid):
    replace(path, new, old)
    require(endpoint(path) == pid, "rollback process mismatch")


def validate_handoffs(plan):
    """Only replace roles without process-local Router maintenance authority."""
    nodes = {n["id"]: n for n in plan["nodes"]}
    for change in plan["links"]:
        before = nodes.get(change.get("old_id"))
        after = nodes.get(change.get("new_id"))
        require(
            before is not None and after is not None, "missing process routing evidence"
        )
        require(
            "router" not in (before["role"], after["role"]),
            "Router handoff requires coordinated maintenance writes",
        )
        require(
            before["role"] == after["role"]
            and before["role"] in {"wrapper", "frontend", "worker"},
            "unsupported handoff or role mismatch",
        )
    return nodes


def prepare(plan, live, stack):
    nodes = validate_handoffs(plan)
    changes = {}
    used = set()
    for change in plan["links"]:
        path = Path(change["path"])
        old, new = change["old"], change["new"]
        require(path.is_absolute() and path not in changes, "invalid release path")
        require(os.readlink(path) == old, f"concurrent change at {path}")
        before, after = nodes[change["old_id"]], nodes[change["new_id"]]
        for target, node in ((old, before), (new, after)):
            pid = node["pid"]
            require(pid not in used, "duplicate release process")
            used.add(pid)
            fd = os.pidfd_open(pid)
            stack.callback(os.close, fd)
            live.register(fd, select.POLLIN)
            require(endpoint(path.parent / target) == pid, "release process mismatch")
        changes[path] = (old, new, before["pid"], after["pid"])
    return changes


def execute(plan, deadline):
    # Only this process mutates routes. Losing the parent closes the command pipe.
    live = select.poll()
    root = Path(plan["directory"])
    marker = root / "recovery-required"
    with ExitStack() as stack:
        active = {}
        held = {}
        require(time.monotonic() < deadline, "executor deadline")
        held["window"] = stack.enter_context(acquire(root, "window", True))

        def drain_lock(name):
            while True:
                remaining = deadline - time.monotonic()
                require(remaining > 0, "executor deadline")
                try:
                    held[name] = stack.enter_context(acquire(root, name, True))
                    return
                except BlockingIOError:
                    # No next command is legal until both stage locks are held.
                    if select.select([sys.stdin], [], [], min(0.025, remaining))[0]:
                        raise ValueError("guardian disconnected while draining")

        def check_locks():
            require(not live.poll(0), "release process exited")
            for name, lock in held.items():
                require(
                    os.path.samestat(os.fstat(lock.fileno()), (root / name).stat()),
                    "barrier replaced",
                )

        def check():
            require(time.monotonic() < deadline, "executor deadline")
            check_locks()
            for path, (target, pid) in active.items():
                require(os.readlink(path) == target, f"concurrent change at {path}")
                require(endpoint(path) == pid, "active process mismatch")
            require(time.monotonic() < deadline, "executor deadline")

        def command(expected):
            check()
            print("ready", flush=True)
            remaining = max(0, deadline - time.monotonic())
            require(
                select.select([sys.stdin], [], [], remaining)[0], "executor deadline"
            )
            require(os.read(0, 1) == expected, "guardian disconnected")
            check()

        require(not marker.exists(), "unresolved recovery")
        for stage, action in (("lifecycle", b"L"), ("producer", b"P"), ("leaf", b"F")):
            command(action)
            drain_lock(stage)
            drain_lock(stage + ".active")
        command(b"V")
        changes = prepare(plan, live, stack)

        def verify_routes(*, original):
            # Include untouched routes: a failed switch may coincide with
            # another writer or a lost service elsewhere in the inventory.
            check_locks()
            for path, (old, new, before, after) in changes.items():
                target, pid = (old, before) if original else (new, after)
                require(os.readlink(path) == target, f"concurrent change at {path}")
                require(endpoint(path, confirm=True) == pid, "route process mismatch")
            check_locks()

        rollback = ExitStack()
        marked = False
        pending = None
        try:
            for path, (old, new, before, after) in changes.items():
                command(b"S")
                if not marked:
                    marker.touch(exist_ok=False)
                    marked = True
                # A signal or cleanup failure can escape after rename but
                # before replace returns. Register compensation first.
                pending = path
                rollback.callback(restore, path, new, old, before)
                replace(path, old, new)
                active[path] = (new, after)
                pending = None
            command(b"C")
            verify_routes(original=False)
            require(time.monotonic() < deadline, "executor deadline")
        except BaseException:
            # ExitStack attempts all reversals even if one fails. An uncertain
            # rename or a failed reversal always requires manual recovery.
            rollback.close()
            if marked and pending is None:
                verify_routes(original=True)
                marker.unlink()
            raise
        else:
            if marked:
                marker.unlink()


if __name__ == "__main__":
    # Read the plan from a separate descriptor so stdin carries single-byte decisions.
    with os.fdopen(int(sys.argv[1])) as stream:
        plan = json.load(stream)
    try:
        execute(plan, float(sys.argv[2]))
    except Exception as exc:
        print(f"refused: {exc}", flush=True)
        sys.exit(1)
    print("committed", flush=True)
