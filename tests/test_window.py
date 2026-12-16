"""Offline drill: only loopback ephemeral ports, temporary symlinks and synthetic data."""

import asyncio
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import multiprocessing
import os
from pathlib import Path
import subprocess
import sys

import httpx
import pytest

from nim_openai.drain import Barrier, acquire, admission, evidence, phase, tracked_task
from nim_openai.window import activity, inventory, transaction
from nim_openai.router import RouterBackend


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


def service(root, role, pipe):
    os.environ.update(NIM_DRAIN_DIR=str(root), NIM_DRAIN_ID=role)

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
            if role in ("router", "frontend"):
                ports = json.loads((root / "ports").read_text())
                data["drain"]["wrappers"] = {"wrapper": ports["wrapper"]}
                data["drain"]["worker_ports"] = [ports["worker"]]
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


@pytest.fixture(scope="module")
def fleet(tmp_path_factory):
    root = tmp_path_factory.mktemp("fleet")
    (root / "fault").write_text("")
    ctx = multiprocessing.get_context("spawn")
    processes = []
    nodes = []
    with acquire(root, f"lifecycle-{os.getpid()}", True):
        try:
            for role in ("router", "frontend", "wrapper", "worker"):
                parent, child = ctx.Pipe()
                proc = ctx.Process(target=service, args=(root, role, child))
                proc.start()
                processes.append((proc, parent))
                assert parent.poll(10)
                nodes.append(dict(id=role, role=role, port=parent.recv(), pid=proc.pid))
            (root / "ports").write_text(json.dumps({n["id"]: n["port"] for n in nodes}))
            yield root, nodes
        finally:
            for proc, pipe in processes:
                pipe.send("done")
                proc.join(5)
                assert proc.exitcode == 0


@pytest.fixture
def plan(fleet, tmp_path):
    root, nodes = fleet
    (root / "fault").write_text("")
    for d in ("old", "new", "other"):
        (tmp_path / d).mkdir()
    links = []
    for name in ("a", "b"):
        path = tmp_path / name
        path.symlink_to("old")
        links.append(dict(path=str(path), old="old", new="new"))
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
