"""Local maintenance guardian. Run as a separate session with a private stdin pipe."""

import asyncio
from contextlib import ExitStack, asynccontextmanager
import json
import os
from pathlib import Path
import select
import sys
import time
import tempfile

import httpx

from .drain import acquire, phase


def require(condition, message):
    if not condition:
        raise ValueError(message)


def counters(values):
    require(isinstance(values, dict), "unknown counters")
    require(all(type(n) is int and n >= 0 for n in values.values()), "invalid counter")
    return sum(values.values())


def activity(role, data, wrappers):
    require(data["ok"] is True, "unhealthy")
    busy = counters({"requests": data["active_requests"]})
    if role in ("worker", "frontend"):
        return busy + counters(
            {k: data[k] for k in ("running_requests", "waiting_requests")}
        )
    busy += counters({"streams": data["active_streams"]})
    if role == "wrapper":
        timing = data["probe_timings"]
        require(isinstance(timing, list), "unknown probes")
        return (
            busy
            + len(timing)
            + counters({k: data["queue"][k] for k in ("in_use", "queued")})
        )
    state = data["maintenance"]
    require(
        state["degraded"] is False
        and state["persistent"] is True
        and type(state["enabled"]) is bool,
        "unknown maintenance state",
    )
    routing = data["routing"]
    require(wrappers <= routing["inflight"].keys(), "missing wrapper gauges")
    busy += counters(routing["inflight"]) + counters(routing["probe_inflight"])
    busy += counters({"queued": routing["queued_now"]})
    models = routing["playground_race"]["models"]
    require(isinstance(models, dict), "unknown race state")
    for model in models.values():
        busy += counters({k: model[k] for k in ("active_lanes", "active_races")})
    return busy


def inventory(plan):
    nodes = plan["nodes"]
    require(
        {n["role"] for n in nodes} == {"router", "wrapper", "frontend", "worker"},
        "incomplete roles",
    )
    for key in ("id", "pid", "port"):
        require(len({n[key] for n in nodes}) == len(nodes), f"duplicate {key}")
    for n in nodes:
        require(
            type(n["port"]) is int
            and 0 < n["port"] < 65536
            and type(n["pid"]) is int
            and n["pid"] > 0
            and isinstance(n["id"], str)
            and n["id"],
            "invalid instance",
        )
    require(
        set(plan["expected"]) == {n["id"] for n in nodes}
        and len(plan["expected"]) == len(nodes),
        "incomplete inventory",
    )
    return nodes


async def sample(client, root, nodes, stage, key):
    wrappers = {n["id"] for n in nodes if n["role"] == "wrapper"}
    started = time.monotonic_ns()
    stat = (root / stage).stat()

    async def read(node):
        role = node["role"]
        headers = (
            {"Authorization": f"Bearer {key}"} if role in ("frontend", "worker") else {}
        )
        response = await client.get(
            f"http://127.0.0.1:{node['port']}/metrics", headers=headers
        )
        require(
            response.status_code == 200,
            f"{node['id']} metrics HTTP {response.status_code}",
        )
        data = response.json()
        require("drain" in data, f"{node['id']} lacks continuous admission barrier")
        proof = data["drain"]
        require(
            proof["closed"] is True
            and proof["instance"] == node["id"]
            and proof["role"] == role
            and type(proof["pid"]) is int
            and proof["pid"] == node["pid"]
            and proof["gate"] == [stat.st_dev, stat.st_ino]
            and type(proof["sample_ns"]) is int
            and started <= proof["sample_ns"] <= time.monotonic_ns(),
            f"{node['id']} stale or inconsistent isolation",
        )
        if role == "router":
            require(
                proof["wrappers"]
                == {n["id"]: n["port"] for n in nodes if n["role"] == "wrapper"},
                "wrapper inventory mismatch",
            )
        if role == "frontend":
            require(
                proof["worker_ports"]
                == sorted(n["port"] for n in nodes if n["role"] == "worker"),
                "worker inventory mismatch",
            )
        return activity(role, data, wrappers), counters(
            {"total": data["requests_total"]}
        )

    result = await asyncio.gather(
        *(read(n) for n in nodes if phase(n["role"]) == stage)
    )
    require(time.monotonic_ns() - started < 3_000_000_000, "expired snapshot")
    return sum(b for b, _ in result), tuple(t for _, t in result)


def lifecycle(root, pid):
    require(type(pid) is int and pid > 0, "missing lifecycle pid")
    try:
        with acquire(root, f"lifecycle-{pid}", True):
            raise ValueError("lifecycle lacks live admission barrier")
    except BlockingIOError:
        pass


@asynccontextmanager
async def executor(plan, deadline, leases):
    # Separate session, private pipe and shared open file descriptions. The
    # executor can finish compensations even after abrupt guardian exit.
    with tempfile.TemporaryFile() as config:
        config.write(json.dumps(plan).encode())
        config.seek(0)
        child = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "nim_openai.window_executor",
            str(config.fileno()),
            str(deadline),
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            pass_fds=(config.fileno(), *(handle.fileno() for handle in leases)),
            start_new_session=True,
            env={k: v for k, v in os.environ.items() if k != "NIM_WINDOW_IMAGE_KEY"},
        )

    # Transfer ownership before the first route mutation. A wedged guardian
    # must not keep a second reference beyond the executor's deadline.
    for handle in leases:
        handle.close()

    async def exchange(action=b""):
        if action:
            child.stdin.write(action)
            await child.stdin.drain()
        result = await child.stdout.readline()
        expected = b"committed\n" if action == b"C" else b"ready\n"
        require(result == expected, result.decode().strip() or "executor unavailable")

    try:
        await exchange()
        yield exchange
    finally:
        child.stdin.close()
        await child.wait()
        if (Path(plan["directory"]) / "recovery-required").exists():
            raise ValueError(
                "rollback incomplete or concurrent change, admission remains closed"
            )


async def lock(stack, root, name):
    while True:
        try:
            return stack.enter_context(acquire(root, name, True))
        except BlockingIOError:
            await asyncio.sleep(0.025)


async def transaction(plan, key, command):
    nodes = inventory(plan)
    root = Path(plan["directory"])
    require(
        root.is_absolute() and root.is_dir() and key,
        "private directory and Images key required",
    )
    require(
        root.stat().st_uid == os.getuid() and not root.stat().st_mode & 0o077,
        "barrier directory must be private",
    )
    deadline = plan["seconds"]
    require(type(deadline) is int and 0 < deadline <= 900, "invalid deadline")
    expires = time.monotonic() + deadline
    async with (
        asyncio.timeout(deadline),
        httpx.AsyncClient(trust_env=False, timeout=2) as client,
    ):
        with ExitStack() as stack:
            window = stack.enter_context(acquire(root, "window", True))
            require(not (root / "recovery-required").exists(), "unresolved recovery")
            leases = [window]
            # pidfds pin process generations even if Linux later reuses a PID.
            live = select.poll()
            for pid in [plan["lifecycle_pid"], *(n["pid"] for n in nodes)]:
                fd = os.pidfd_open(pid)
                stack.callback(os.close, fd)
                live.register(fd, select.POLLIN)
            gates = {}
            installed = {}
            totals = {}

            async def verify():
                require(not live.poll(0), "participant exited")
                for path, target in installed.items():
                    require(os.readlink(path) == target, f"concurrent change at {path}")
                lifecycle(root, plan["lifecycle_pid"])
                started = time.monotonic()
                for stage, gate in gates.items():
                    require(
                        os.path.samestat(gate, (root / stage).stat()),
                        "gate replaced",
                    )
                    busy, counts = await sample(client, root, nodes, stage, key)
                    require(
                        not busy and counts == totals[stage], "activity after drain"
                    )

                require(time.monotonic() - started < 3, "expired inventory")
                require(not live.poll(0), "participant exited")

            for stage in ("lifecycle", "producer", "leaf"):
                gate = await lock(stack, root, stage)
                active = await lock(stack, root, stage + ".active")
                leases.extend((gate, active))
                if stage == "lifecycle":
                    lifecycle(root, plan["lifecycle_pid"])
                    continue
                gates[stage] = os.fstat(gate.fileno())
                while True:
                    busy, totals[stage] = await sample(client, root, nodes, stage, key)
                    if not busy:
                        break
                    await asyncio.sleep(0.1)
            await verify()
            async with executor(plan, expires, leases) as exchange:
                await verify()
                for change in plan["links"]:
                    await exchange(b"S")
                    installed[Path(change["path"])] = change["new"]
                    await verify()
                print("isolated", flush=True)
                async with asyncio.TaskGroup() as group:
                    decision = group.create_task(command())
                    while not decision.done():
                        if not (await asyncio.wait({decision}, timeout=0.5))[0]:
                            await verify()
                require(decision.result() == b"commit\n", "coordinator disconnected")
                await verify()
                await exchange(b"C")


async def guardian(plan, key):
    reader = asyncio.StreamReader()
    loop = asyncio.get_running_loop()
    transport, _ = await loop.connect_read_pipe(
        lambda: asyncio.StreamReaderProtocol(reader), sys.stdin
    )
    try:
        await transaction(plan, key, reader.readline)
    finally:
        transport.close()


if __name__ == "__main__":
    try:
        asyncio.run(
            guardian(
                json.loads(Path(sys.argv[1]).read_text()),
                os.environ["NIM_WINDOW_IMAGE_KEY"],
            )
        )
    except Exception as exc:
        print(f"window refused: {type(exc).__name__}: {exc}", file=sys.stderr)
        sys.exit(1)
