from __future__ import annotations

import json
import multiprocessing as mp
from pathlib import Path
from typing import Any

import pytest

from nim_openai.idle import KEEPER_STALE_S, IdleFreezer, KeeperLease
from nim_openai.models import PLAYGROUND_MODELS


class FakeCDP:
    """Minimal fake CDP with the shape IdleFreezer uses."""

    def __init__(self, fail: bool = False) -> None:
        self.fail = fail
        self.states: list[str] = []

    async def connect(self) -> None:
        pass

    async def find_pages(self, substr: str) -> list[dict[str, Any]]:
        if substr == "missing":
            return []
        return [{"targetId": "T1", "url": "https://build.nvidia.com/x"}]

    async def attach(self, tid: str) -> str:
        return "sid-1"

    async def send(
        self,
        method: str,
        params: dict[str, Any],
        *,
        session_id: str | None = None,
    ) -> dict[str, Any]:
        if method == "Page.setWebLifecycleState":
            self.states.append(params["state"])
        return {}


def freezer(tmp_path: Path, cdp: FakeCDP | None = None, model: str = "m") -> IdleFreezer:
    return IdleFreezer(
        cdp or FakeCDP(), "substr", idle_after_s=0.05,
        model=model, keeper_dir=str(tmp_path),
    )


@pytest.mark.asyncio
async def test_wake_is_noop_when_active(tmp_path):
    cdp = FakeCDP()
    f = freezer(tmp_path, cdp)
    await f.wake()
    assert f.frozen is False
    assert cdp.states == []
    await f.close()


@pytest.mark.asyncio
async def test_single_instance_stays_active(tmp_path):
    cdp = FakeCDP()
    f = freezer(tmp_path, cdp)
    f.last_activity = 0
    await f.freeze_if_idle()
    assert f.frozen is False
    assert f.snapshot()["is_keeper"] is True
    await f.close()


@pytest.mark.asyncio
async def test_second_instance_freezes_and_closed_keeper_is_replaced(tmp_path):
    keeper = freezer(tmp_path)
    standby = freezer(tmp_path, FakeCDP())
    keeper.last_activity = standby.last_activity = 0
    await keeper.freeze_if_idle()
    await standby.freeze_if_idle()
    assert keeper.snapshot()["is_keeper"] is True
    assert standby.frozen is True
    await keeper.close()
    await standby.freeze_if_idle()
    assert standby.frozen is False
    assert standby.snapshot()["is_keeper"] is True
    assert standby.snapshot()["takeovers"] == 1
    assert standby.cdp.states[-2:] == ["frozen", "active"]
    await standby.close()


@pytest.mark.asyncio
async def test_stale_keeper_is_replaced_and_old_owner_yields(tmp_path, monkeypatch):
    monkeypatch.setattr("nim_openai.idle.time.monotonic", lambda: 1000.0)
    old = freezer(tmp_path)
    new = freezer(tmp_path)
    old.last_activity = new.last_activity = 0
    await old.freeze_if_idle()
    record = json.loads(old.lease.path.read_text())
    record["heartbeat"] -= KEEPER_STALE_S + 1
    old.lease.path.write_text(json.dumps(record))
    await new.freeze_if_idle()
    assert new.snapshot()["is_keeper"] is True
    await old.freeze_if_idle()
    assert old.snapshot()["is_keeper"] is False
    assert old.frozen is True
    assert json.loads(new.lease.path.read_text())["owner"] == new.lease.owner
    await old.close()
    await new.close()


@pytest.mark.asyncio
async def test_each_model_has_an_independent_keeper(tmp_path):
    freezers = [freezer(tmp_path, model=model.public_id) for model in PLAYGROUND_MODELS]
    for f in freezers:
        await f.freeze_if_idle()
    assert all(f.snapshot()["is_keeper"] for f in freezers)
    assert len({f.lease.path for f in freezers}) == len(PLAYGROUND_MODELS)
    for f in freezers:
        await f.close()


@pytest.mark.asyncio
async def test_watchdog_does_not_freeze_recent_activity(tmp_path):
    f = freezer(tmp_path)
    await f.done()
    await f.freeze_if_idle()
    assert f.frozen is False
    await f.close()


@pytest.mark.asyncio
async def test_done_updates_activity(tmp_path):
    f = freezer(tmp_path)
    await f.done()
    assert f.frozen is False
    await f.close()


@pytest.mark.asyncio
async def test_active_request_is_never_frozen(tmp_path):
    keeper = freezer(tmp_path)
    standby = freezer(tmp_path, FakeCDP())
    keeper.last_activity = standby.last_activity = 0
    await keeper.freeze_if_idle()
    await standby.begin_request()
    standby.last_activity = 0
    await standby.freeze_if_idle()
    assert standby.frozen is False
    assert standby.inflight == 1
    await standby.done()
    standby.last_activity = 0
    await standby.freeze_if_idle()
    assert standby.frozen is True
    assert standby.inflight == 0
    await keeper.close()
    await standby.close()


def _contend(path: str, model: str, count: int, queue: Any) -> None:
    lease = KeeperLease(path, model)
    won = sum(lease.poll() for _ in range(count))
    queue.put(won)


def test_cross_process_election_has_one_owner_per_model(tmp_path):
    ctx = mp.get_context("fork")
    queue = ctx.Queue()
    processes = [
        ctx.Process(target=_contend, args=(str(tmp_path), "shared-model", 30, queue))
        for _ in range(4)
    ]
    for process in processes:
        process.start()
    results = [queue.get(timeout=10) for _ in processes]
    for process in processes:
        process.join(timeout=10)
        assert process.exitcode == 0
    assert sorted(results) == [0, 0, 0, 30]
    record = json.loads(next(tmp_path.glob("*.json")).read_text())
    assert record["generation"] == 1
