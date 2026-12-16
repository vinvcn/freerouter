"""Offline drill: only loopback ephemeral ports, temporary symlinks and synthetic data."""

import asyncio
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import multiprocessing
import os
from pathlib import Path
import socket
import socketserver
import time
import threading
import tempfile
import subprocess
import sys

import httpx
import pytest

from nim_openai.drain import Barrier, acquire, admission, evidence, phase, tracked_task
from nim_openai.window_executor import endpoint
from nim_openai.window import activity, inventory, transaction
from nim_openai.router import RouterBackend
from nim_openai.maintenance import MaintenanceState
from nim_openai.metrics import Metrics


def metrics():
    return dict(
        ok=True,
        active_requests=0,
        active_streams=0,
        requests_total=3,
        running_requests=0,
        waiting_requests=0,
        probe_timings=[],
        queue=dict(in_use=0, queued=0),
        maintenance=dict(enabled=False, persistent=True, degraded=False),
        routing=dict(
            inflight={"wrapper": 0},
            probe_inflight={},
            queued_now=0,
            playground_race={"models": {}},
        ),
    )


def service(root, name, pipe):
    role = name.split("-")[0]
    os.environ.update(NIM_DRAIN_DIR=str(root), NIM_DRAIN_ID=name)

    state = MaintenanceState(str(root / f"{name}.json")) if role == "router" else None

    class Route(socketserver.BaseRequestHandler):
        def handle(self):
            # Actual local process selected by the service link.
            message = self.request.recv(1)
            if state is not None and message in (b"0", b"1"):
                state.set_enabled(message == b"1")
                self.request.sendall(b"ok")
            elif state is not None and message == b"B":
                with admission(role) as accepted:
                    allowed = accepted and state.admit(Metrics(), stream=False)
                    self.request.sendall(b"yes" if allowed else b"no")
            elif message:
                pid = os.getpid()
                if (root / "fault").read_text() == f"bad-reply:{name}":
                    pid += 1
                self.request.sendall(str(pid).encode())

    release = root / role / ("new" if "-" in name else "old")
    release.mkdir(parents=True)
    route = socketserver.UnixStreamServer(str(release / "service.sock"), Route)
    thread = threading.Thread(target=route.serve_forever, args=(0.05,))
    thread.start()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            with admission(role) as accepted:
                self.send_response(200 if accepted else 503)
                self.end_headers()

        def do_GET(self):
            if (
                role in ("frontend", "worker")
                and self.headers.get("Authorization") != "Bearer synthetic"
            ):
                self.send_error(401)
                return
            data = metrics() | evidence(role)
            if state is not None:
                data["maintenance"] = state.snapshot()
                if (root / "fault").read_text() == "unknown-maintenance":
                    data["maintenance"]["enabled"] = None
            if role in ("router", "frontend"):
                ports = json.loads((root / "ports").read_text())
                data["drain"]["wrappers"] = {
                    k: v for k, v in ports.items() if k.startswith("wrapper")
                }
                data["routing"]["inflight"]["wrapper-new"] = 0
                data["drain"]["worker_ports"] = sorted(
                    v for k, v in ports.items() if k.startswith("worker")
                )
            if role == "wrapper":
                fault = (root / "fault").read_text()
                if fault == "legacy":
                    del data["drain"]
                if fault == "stale":
                    data["drain"]["sample_ns"] = 0
                if fault == "wrong":
                    data["drain"]["instance"] = "other"
                if fault == "missing":
                    del data["queue"]
                if fault == "busy":
                    data["queue"]["queued"] = 1
            self.send_response(200)
            self.end_headers()
            self.wfile.write(json.dumps(data).encode())

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        server.timeout = 0.05
        pipe.send(server.server_port)
        while not pipe.poll():
            server.handle_request()
    route.shutdown()
    route.server_close()
    thread.join()
    if state is not None:
        state.close()


@pytest.fixture(scope="module")
def fleet():
    temp = tempfile.TemporaryDirectory(dir="/tmp")
    root = Path(temp.name)
    (root / "fault").write_text("")
    ctx = multiprocessing.get_context("spawn")
    processes = []
    nodes = []
    with acquire(root, f"lifecycle-{os.getpid()}", True):
        try:
            for role in (
                "router",
                "frontend",
                "wrapper",
                "worker",
                "wrapper-new",
                "worker-new",
                "router-new",
                "frontend-new",
            ):
                parent, child = ctx.Pipe()
                proc = ctx.Process(target=service, args=(root, role, child))
                proc.start()
                processes.append((proc, parent))
                assert parent.poll(10)
                nodes.append(
                    dict(
                        id=role,
                        role=role.split("-")[0],
                        port=parent.recv(),
                        pid=proc.pid,
                    )
                )
            (root / "ports").write_text(json.dumps({n["id"]: n["port"] for n in nodes}))
            yield root, nodes
        finally:
            for proc, pipe in processes:
                pipe.send("done")
                proc.join(5)
                assert proc.exitcode == 0
            temp.cleanup()


@pytest.fixture
def plan(fleet, tmp_path):
    root, nodes = fleet
    (root / "fault").write_text("")
    # Reset only the private drill fleet between independent cases.
    (root / "recovery-required").unlink(missing_ok=True)
    links = []
    for name in ("wrapper", "worker"):
        path = root / name / "current"
        path.unlink(missing_ok=True)
        path.symlink_to("old")
        links.append(
            dict(
                path=str(path), old="old", new="new", old_id=name, new_id=name + "-new"
            )
        )
    return dict(
        directory=str(root),
        nodes=nodes,
        expected=[n["id"] for n in nodes],
        lifecycle_pid=os.getpid(),
        seconds=5,
        links=links,
    )


async def commit():
    return b"commit\n"


def targets(plan):
    return [os.readlink(link["path"]) for link in plan["links"]]


async def test_post_zero_arrival(plan):
    async def after_zero():
        assert targets(plan) == ["new", "new"]
        assert_processes(plan, "new")
        async with httpx.AsyncClient(trust_env=False) as client:
            results = await asyncio.gather(
                *(
                    client.post(f"http://127.0.0.1:{n['port']}/v1/test")
                    for n in plan["nodes"]
                    for _ in range(3)
                )
            )
            assert all(r.status_code == 503 for r in results)
        return await commit()

    await transaction(plan, "synthetic", after_zero)
    assert targets(plan) == ["new", "new"]


@pytest.mark.parametrize(
    "fault", ["legacy", "wrong", "stale", "missing", "busy", "401"]
)
async def test_unknown_blocks(plan, fault):
    (Path(plan["directory"]) / "fault").write_text(fault)
    plan["seconds"] = 1
    with pytest.raises((ValueError, KeyError, TimeoutError)):
        await transaction(plan, "wrong" if fault == "401" else "synthetic", commit)
    assert targets(plan) == ["old", "old"]


async def test_partial_failure_and_concurrent_edit(plan):
    plan["links"][1]["old"] = "other"
    with pytest.raises(ValueError, match="concurrent"):
        await transaction(plan, "synthetic", commit)
    assert targets(plan) == ["old", "old"]
    plan["links"][1]["old"] = "old"

    async def edit():
        path = Path(plan["links"][1]["path"])
        path.unlink()
        path.symlink_to("other")
        return b"abort\n"

    with pytest.raises(ValueError, match="concurrent"):
        await transaction(plan, "synthetic", edit)
    assert targets(plan) == ["old", "other"]
    assert (Path(plan["directory"]) / "recovery-required").exists()


@pytest.mark.parametrize("disconnect", [True, False])
def test_guardian_recovers(plan, tmp_path, disconnect):
    plan["seconds"] = 2
    path = tmp_path / "plan.json"
    path.write_text(json.dumps(plan))
    with subprocess.Popen(
        [sys.executable, "-m", "nim_openai.window", str(path)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        start_new_session=True,
        env={**os.environ, "NIM_WINDOW_IMAGE_KEY": "synthetic"},
    ) as child:
        assert child.stdout.readline() == b"isolated\n"
        assert targets(plan) == ["new", "new"]
        if disconnect:
            child.stdin.close()
        assert child.wait(timeout=5) == 1
        assert (
            b"disconnected" if disconnect else b"TimeoutError"
        ) in child.stderr.read()
    assert targets(plan) == ["old", "old"]
    with acquire(plan["directory"], "producer", True):
        pass


@pytest.mark.parametrize("role", ["router", "wrapper", "frontend", "worker"])
async def test_inflight_and_detached_cleanup(tmp_path, monkeypatch, role):
    monkeypatch.setenv("NIM_DRAIN_DIR", str(tmp_path))
    started, finish, cleanup = asyncio.Event(), asyncio.Event(), asyncio.Event()
    events = []
    tasks = []

    async def app(scope, receive, send):
        tasks.append(tracked_task(cleanup.wait()))
        started.set()
        await finish.wait()
        await send({"status": 200})

    async def send(event):
        if "status" in event:
            events.append(event["status"])

    gate = Barrier(app, role)
    scope = dict(type="http", method="POST", path="/v1/test")
    running = asyncio.create_task(gate(scope, None, send))
    await started.wait()
    with acquire(tmp_path, phase(role), True):
        await gate(scope, None, send)
        finish.set()
        await running
        assert events == [503, 200]
        with pytest.raises(BlockingIOError):
            acquire(tmp_path, phase(role) + ".active", True)
        cleanup.set()
        await asyncio.gather(*tasks)
        with acquire(tmp_path, phase(role) + ".active", True):
            pass


async def test_probe_recovery_paused(tmp_path, monkeypatch):
    monkeypatch.setenv("NIM_DRAIN_DIR", str(tmp_path))
    with acquire(tmp_path, "producer", True):
        await RouterBackend._probe_cycle(object())


def test_manifest_and_counters(plan):
    with pytest.raises(ValueError):
        inventory({**plan, "expected": plan["expected"] + ["missing"]})
    data = metrics()
    data["routing"]["playground_race"]["models"]["m"] = dict(
        active_lanes=1, active_races=1
    )
    assert activity("router", data, {"wrapper"}) == 2
    for invalid in (False, None, -1, 0.0, "0"):
        data["active_requests"] = invalid
        with pytest.raises(ValueError):
            activity("worker", data, set())


async def test_upstream_drains_before_leaf_gate(plan, monkeypatch):
    root = plan["directory"]
    monkeypatch.setenv("NIM_DRAIN_DIR", root)
    with admission("router") as active:
        assert active
        window = asyncio.create_task(transaction(plan, "synthetic", commit))
        async with asyncio.timeout(2):
            while not evidence("router")["drain"]["closed"]:
                await asyncio.sleep(0.01)
        with admission("router") as new, admission("wrapper") as forwarded:
            assert not new and forwarded
        assert targets(plan) == ["old", "old"]
    await window
    assert targets(plan) == ["new", "new"]


def test_coordinator_process_exit(plan, tmp_path):
    path = tmp_path / "plan.json"
    path.write_text(json.dumps(plan))
    # The coordinator exits without sending a decision or waiting on its child.
    # The inherited stderr pipe reaches EOF only after the guardian exits too.
    coordinator = """
import os, subprocess, sys
p = subprocess.Popen([sys.executable, '-m', 'nim_openai.window', sys.argv[1]],
                     start_new_session=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE)
assert p.stdout.readline() == b'isolated\\n'
os._exit(0)
"""
    result = subprocess.run(
        [sys.executable, "-c", coordinator, str(path)],
        env={**os.environ, "NIM_WINDOW_IMAGE_KEY": "synthetic"},
        capture_output=True,
        timeout=10,
        check=True,
    )
    assert b"coordinator disconnected" in result.stderr
    assert targets(plan) == ["old", "old"]


def test_replacing_closed_gate_does_not_reopen_admission(tmp_path, monkeypatch):
    monkeypatch.setenv("NIM_DRAIN_DIR", str(tmp_path))
    with acquire(tmp_path, "leaf", True):
        (tmp_path / "leaf").unlink()
        with admission("worker") as accepted:
            assert not accepted


def assert_processes(plan, generation):
    pids = {node["id"]: node["pid"] for node in plan["nodes"]}
    for change in plan["links"]:
        path = Path(change["path"])
        expected = pids[change[generation + "_id"]]
        assert endpoint(path) == expected
        with socket.socket(socket.AF_UNIX) as conn:
            conn.settimeout(1)
            conn.connect(str(path / "service.sock"))
            conn.sendall(b"?")
            assert int(conn.recv(32)) == expected


async def test_missing_process_route_refused(plan):
    del plan["links"][1]["new_id"]
    with pytest.raises(ValueError, match="missing process routing"):
        await transaction(plan, "synthetic", commit)
    assert_processes(plan, "old")


@pytest.mark.parametrize("count", [1, 2])
def test_abrupt_guardian_exit_after_switch(plan, tmp_path, count):
    config = tmp_path / "plan.json"
    config.write_text(json.dumps(plan))
    stub = """
import asyncio, json, os, sys
from pathlib import Path
import nim_openai.window as window
from nim_openai.window_executor import endpoint
plan = json.load(open(sys.argv[1]))
original = window.sample
async def crash_after_switch(*args):
    switched = [c for c in plan["links"] if os.readlink(c["path"]) == "new"]
    if len(switched) == int(sys.argv[2]):
        for c in switched:
            pid = next(n["pid"] for n in plan["nodes"] if n["id"] == c["new_id"])
            assert endpoint(Path(c["path"])) == pid
        os._exit(43)
    return await original(*args)
window.sample = crash_after_switch
asyncio.run(window.transaction(plan, "synthetic", None))
"""
    result = subprocess.run(
        [sys.executable, "-c", stub, str(config), str(count)],
        capture_output=True,
        timeout=8,
    )
    assert result.returncode == 43, result.stderr
    assert targets(plan) == ["old", "old"]
    assert_processes(plan, "old")
    assert not (Path(plan["directory"]) / "recovery-required").exists()
    with acquire(plan["directory"], "window", True):
        pass


def test_stalled_guardian_cannot_extend_window(plan, tmp_path):
    plan["seconds"] = 2
    config = tmp_path / "plan.json"
    config.write_text(json.dumps(plan))
    stub = """
import asyncio, json, sys, time
from nim_openai.window import transaction
async def stall():
    time.sleep(4)
    return b"commit\\n"
asyncio.run(transaction(json.load(open(sys.argv[1])), "synthetic", stall))
"""
    with subprocess.Popen(
        [sys.executable, "-c", stub, str(config)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    ) as guardian:
        assert guardian.stdout.readline() == b"isolated\n"
        assert_processes(plan, "new")
        deadline = time.monotonic() + 3
        while True:
            try:
                with acquire(plan["directory"], "window", True):
                    assert guardian.poll() is None
                    assert_processes(plan, "old")
                    assert targets(plan) == ["old", "old"]
                    break
            except BlockingIOError:
                assert time.monotonic() < deadline
                time.sleep(0.025)
        assert guardian.wait(timeout=5) != 0


async def test_wrong_release_process_never_switches(plan):
    first = plan["links"][0]
    first["old_id"], first["new_id"] = first["new_id"], first["old_id"]
    with pytest.raises(ValueError, match="release process mismatch"):
        await transaction(plan, "synthetic", commit)
    assert targets(plan) == ["old", "old"]


async def test_metric_failure_after_partial_switch(plan, monkeypatch):
    import nim_openai.window as window

    original = window.sample
    observed = []

    async def verify_partial(*args):
        if targets(plan) == ["new", "old"]:
            observed.append(endpoint(Path(plan["links"][0]["path"])))
            raise ValueError("lost metric source")
        return await original(*args)

    monkeypatch.setattr(window, "sample", verify_partial)
    with pytest.raises(ValueError, match="lost metric source"):
        await transaction(plan, "synthetic", commit)
    assert observed == [n["pid"] for n in plan["nodes"] if n["id"] == "wrapper-new"]
    assert targets(plan) == ["old", "old"]
    assert_processes(plan, "old")


@pytest.mark.parametrize("abrupt", [False, True])
def test_guardian_loss_during_first_sample(plan, tmp_path, abrupt):
    plan["seconds"] = 1
    config = tmp_path / "plan.json"
    config.write_text(json.dumps(plan))
    stub = """
import asyncio, json, os, sys, time
import nim_openai.window as window
async def sample(*args):
    print("sampling", flush=True)
    if sys.argv[2] == "True":
        os._exit(43)
    time.sleep(3)
    return 0, (0,)
window.sample = sample
asyncio.run(window.transaction(json.load(open(sys.argv[1])), "synthetic", None))
"""
    with subprocess.Popen(
        [sys.executable, "-c", stub, str(config), str(abrupt)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    ) as guardian:
        assert guardian.stdout.readline() == b"sampling\n"
        root = plan["directory"]
        if not abrupt:
            for name in ("window", "lifecycle", "producer"):
                with pytest.raises(BlockingIOError):
                    acquire(root, name, True)
        limit = time.monotonic() + 1.6
        while True:
            try:
                with acquire(root, "window", True):
                    for name in (
                        "lifecycle",
                        "lifecycle.active",
                        "producer",
                        "producer.active",
                        "leaf",
                        "leaf.active",
                    ):
                        with acquire(root, name, True):
                            pass
                    break
            except BlockingIOError:
                assert time.monotonic() < limit
                time.sleep(0.02)
        assert targets(plan) == ["old", "old"]
        if not abrupt:
            assert guardian.poll() is None
        assert guardian.wait(timeout=5) != 0
    assert_processes(plan, "old")


async def test_preconnected_client_stays_on_original_process(plan):
    with socket.socket(socket.AF_UNIX) as client:
        client.settimeout(2)
        client.connect(plan["links"][0]["path"] + "/service.sock")
        await transaction(plan, "synthetic", commit)
        client.sendall(b"?")
        assert int(client.recv(32)) == next(
            n["pid"] for n in plan["nodes"] if n["id"] == "wrapper"
        )
        assert_processes(plan, "new")


async def test_executor_exit_fences_partial_switch_until_manual_recovery(
    plan, monkeypatch
):
    from nim_openai.window_executor import restore

    root = Path(plan["directory"])
    monkeypatch.setenv("NIM_DRAIN_DIR", str(root))
    original = asyncio.create_subprocess_exec
    # Inject a voluntary exit into the synthetic executor immediately after rename.
    stub = """
import json, os, sys
import nim_openai.window_executor as worker
original = worker.replace
def crash(*args):
    original(*args)
    os._exit(43)
worker.replace = crash
worker.execute(json.load(os.fdopen(int(sys.argv[1]))), float(sys.argv[2]))
"""

    async def spawn(python, flag, module, *args, **kwargs):
        assert (flag, module) == ("-m", "nim_openai.window_executor")
        return await original(python, "-c", stub, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(asyncio, "create_subprocess_exec", spawn)
        with pytest.raises(ValueError, match="rollback incomplete"):
            await transaction(plan, "synthetic", commit)
    marker = root / "recovery-required"
    assert marker.exists() and targets(plan) == ["new", "old"]
    with pytest.raises(ValueError, match="recovery"):
        await transaction(plan, "synthetic", commit)
    with acquire(root, "window", True):
        for role in ("router", "wrapper", "frontend", "worker", "lifecycle"):
            with admission(role) as accepted:
                assert not accepted
        old_pid = next(n["pid"] for n in plan["nodes"] if n["id"] == "wrapper")
        restore(Path(plan["links"][0]["path"]), "new", "old", old_pid)
        assert targets(plan) == ["old", "old"]
        assert_processes(plan, "old")
        with admission("wrapper") as accepted:
            assert not accepted
        marker.unlink()
    with admission("wrapper") as accepted:
        assert accepted


def add_route(plan, role):
    path = Path(plan["directory"]) / role / "current"
    path.unlink(missing_ok=True)
    path.symlink_to("old")
    plan["links"].append(
        dict(path=str(path), old="old", new="new", old_id=role, new_id=role + "-new")
    )
    return plan


@pytest.fixture
def three_routes(plan):
    return add_route(plan, "router")


@pytest.fixture
def supported_routes(plan):
    return add_route(plan, "frontend")


def assert_fenced(root):
    assert (root / "recovery-required").exists()
    for role in ("router", "frontend", "wrapper", "worker", "lifecycle"):
        with admission(role) as accepted:
            assert not accepted


@pytest.mark.parametrize("position", [1, 2, 3])
@pytest.mark.parametrize("fault", ["interrupt", "cleanup", "exit", "rollback"])
async def test_rename_fault_stays_fenced(
    supported_routes, monkeypatch, position, fault
):
    plan = supported_routes
    root = Path(plan["directory"])
    monkeypatch.setenv("NIM_DRAIN_DIR", str(root))
    spawn = asyncio.create_subprocess_exec
    trace = root / "trace"
    trace.write_text("")
    stub = """
import json, os, signal, sys
from pathlib import Path
from nim_openai.drain import admission
from nim_openai.window_executor import execute
plan = json.load(os.fdopen(int(sys.argv[1])))
root = Path(plan["directory"])
fault, position = sys.argv[3], int(sys.argv[4])
rename, unlink = Path.replace, Path.unlink
counts = {"new": 0, "old": 0}
def replace(self, target):
    direction = os.readlink(self)
    counts[direction] += 1
    if fault == "rollback" and direction == "old" and counts[direction] == position:
        raise OSError("undo failed")
    result = rename(self, target)
    assert (root / "recovery-required").exists()
    for role in ("router", "wrapper", "worker", "frontend", "lifecycle"):
        with admission(role) as accepted:
            assert not accepted
    with (root / "trace").open("a") as log:
        print(direction, file=log)
    if direction == "new" and counts[direction] == position:
        if fault == "interrupt":
            signal.raise_signal(signal.SIGINT)
        if fault == "exit":
            os._exit(43)
    return result
def clean(self, *args, **kwargs):
    if (fault == "cleanup" and self.name.startswith(".")
            and counts["new"] == position and not counts["old"]):
        raise OSError("cleanup after rename")
    return unlink(self, *args, **kwargs)
Path.replace, Path.unlink = replace, clean
execute(plan, float(sys.argv[2]))
"""

    async def inject(python, flag, module, *args, **kwargs):
        return await spawn(python, "-c", stub, *args, fault, str(position), **kwargs)

    async def abort():
        return b"abort\n"

    monkeypatch.setattr(asyncio, "create_subprocess_exec", inject)
    with pytest.raises(ValueError, match="rollback incomplete"):
        await transaction(plan, "synthetic", abort)
    assert_fenced(root)
    if fault == "exit":
        assert targets(plan) == ["new"] * position + ["old"] * (3 - position)
        assert trace.read_text().splitlines() == ["new"] * position
    elif fault == "rollback":
        expected = ["old"] * 3
        expected[-position] = "new"
        assert targets(plan) == expected
        assert trace.read_text().splitlines() == ["new"] * 3 + ["old"] * 2
    else:
        assert targets(plan) == ["old"] * 3
        assert trace.read_text().splitlines() == ["new"] * position + ["old"] * position
        assert_processes(plan, "old")


@pytest.mark.parametrize("fault", ["wrong_pid", "changed_link"])
async def test_rollback_checks_untouched_route(supported_routes, monkeypatch, fault):
    import nim_openai.window as window

    plan = supported_routes
    root = Path(plan["directory"])
    monkeypatch.setenv("NIM_DRAIN_DIR", str(root))
    sample = window.sample

    async def fail_after_first(*args):
        if targets(plan) == ["new", "old", "old"]:
            if fault == "wrong_pid":
                (root / "fault").write_text("bad-reply:frontend")
            else:
                link = Path(plan["links"][-1]["path"])
                link.unlink()
                link.symlink_to("other")
            raise ValueError("sample failed")
        return await sample(*args)

    monkeypatch.setattr(window, "sample", fail_after_first)
    with pytest.raises(ValueError, match="rollback incomplete"):
        await transaction(plan, "synthetic", commit)
    assert_fenced(root)
    assert targets(plan) == ["old", "old", "old" if fault == "wrong_pid" else "other"]


async def test_all_routes_verified_before_commit(supported_routes, monkeypatch):
    plan = supported_routes
    root = Path(plan["directory"])
    monkeypatch.setenv("NIM_DRAIN_DIR", str(root))

    async def confirm():
        assert_fenced(root)
        assert_processes(plan, "new")
        return await commit()

    await transaction(plan, "synthetic", confirm)
    assert not (root / "recovery-required").exists()
    assert_processes(plan, "new")
    with admission("wrapper") as accepted:
        assert accepted


def router_message(route, message=b"B"):
    with socket.socket(socket.AF_UNIX) as client:
        client.settimeout(2)
        client.connect(str(route / "service.sock"))
        client.sendall(message)
        return client.recv(32)


@pytest.mark.parametrize("old", [False, True])
@pytest.mark.parametrize("new", [False, True])
async def test_router_generation_change_refused(three_routes, old, new):
    from nim_openai.window_executor import prepare
    from contextlib import ExitStack
    import select

    plan = three_routes
    route = Path(plan["links"][-1]["path"])
    other = route.parent / "new"
    assert router_message(route, b"1" if old else b"0") == b"ok"
    assert router_message(other, b"1" if new else b"0") == b"ok"
    expected = (b"no" if old else b"yes", b"no" if new else b"yes")
    assert (router_message(route), router_message(other)) == expected
    with pytest.raises(ValueError, match="Router handoff"):
        await transaction(plan, "synthetic", commit)
    with ExitStack() as stack, pytest.raises(ValueError, match="Router handoff"):
        prepare(plan, select.poll(), stack)
    assert targets(plan) == ["old"] * 3
    assert_processes(plan, "old")
    assert (router_message(route), router_message(other)) == expected
    assert not (Path(plan["directory"]) / "recovery-required").exists()


@pytest.mark.parametrize("success", [False, True])
@pytest.mark.parametrize("initial", [False, True])
async def test_active_router_control_during_leaf_switch(
    three_routes, monkeypatch, success, initial
):
    from contextlib import asynccontextmanager
    import nim_openai.window as window

    plan = three_routes
    route = Path(plan["links"].pop()["path"])
    assert router_message(route, b"1" if initial else b"0") == b"ok"
    assert router_message(route) == (b"no" if initial else b"yes")
    old_pid = endpoint(route)
    original = window.executor
    writes = []

    async def write():
        assert router_message(route) == b"no"
        assert (
            await asyncio.to_thread(router_message, route, b"0" if initial else b"1")
            == b"ok"
        )
        writes.append(True)
        assert router_message(route) == b"no"

    @asynccontextmanager
    async def intercept(*args):
        async with original(*args) as exchange:

            async def send(action):
                if action == b"C":
                    # The last guardian metrics read has already completed.
                    await write()
                await exchange(action)

            yield send

    monkeypatch.setattr(window, "executor", intercept)

    async def abort():
        await write()
        return b"abort\n"

    if success:
        await transaction(plan, "synthetic", commit)
    else:
        with pytest.raises(ValueError, match="disconnected"):
            await transaction(plan, "synthetic", abort)
    assert writes == [True]
    assert_processes(plan, "new" if success else "old")
    assert endpoint(route) == old_pid
    assert router_message(route) == (b"yes" if initial else b"no")


async def test_unknown_router_maintenance_blocks_leaf_switch(plan):
    (Path(plan["directory"]) / "fault").write_text("unknown-maintenance")
    with pytest.raises(ValueError, match="unknown maintenance state"):
        await transaction(plan, "synthetic", commit)
    assert targets(plan) == ["old", "old"]
    assert_processes(plan, "old")
