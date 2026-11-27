from __future__ import annotations

import asyncio
import json
import time
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

import httpx
import pytest

from nim_openai.errors import TokenUnavailable, UpstreamHTTPError
from ttft_monitor import monitor as continuous


def node(name: str = "hk") -> dict[str, str]:
    return {"name": name, "region": "hk", "region_zh": "香港"}


class FakeUpstream:
    def __init__(self) -> None:
        self.close = AsyncMock()


class FakeBroker:
    def __init__(self, outcomes: list[object]) -> None:
        self.outcomes = outcomes
        self.calls = 0

    async def acquire(self) -> object:
        outcome = self.outcomes[min(self.calls, len(self.outcomes) - 1)]
        self.calls += 1
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


def test_full_stream_computes_both_tps_and_ttft() -> None:
    class Clock:
        value = 0.0

        def __call__(self) -> float:
            return self.value

    clock = Clock()
    request_body = {}

    class Stream(httpx.AsyncByteStream):
        async def __aiter__(self):
            clock.value = 2.0
            yield b'data: {"choices":[{"delta":{"reasoning_content":"a"}}]}\n\n'
            clock.value = 3.0
            yield b'data: {"choices":[{"delta":{"content":"answer"},"finish_reason":"length"}],"usage":{"completion_tokens":60}}\n\n'
            clock.value = 6.0
            yield b"data: [DONE]\n\n"

    def respond(request: httpx.Request) -> httpx.Response:
        request_body.update(json.loads(request.content))
        return httpx.Response(200, stream=Stream())

    upstream = continuous.UpstreamClient("http://lab.invalid", function_id=None)
    upstream._client = httpx.AsyncClient(transport=httpx.MockTransport(respond))

    async def scenario() -> dict:
        try:
            return await continuous.probe_stream(
                upstream, "unused", mint_ms=500, monotonic=clock,
            )
        finally:
            await upstream.close()

    with patch.object(continuous, "MAX_TOKENS", 150):
        record = asyncio.run(scenario())
    assert record["success"] is True
    assert record["first_any_ms"] == 2000
    assert record["ttft_ms"] == 2500
    assert record["generation_ms"] == 4000
    assert record["generation_tps"] == 15
    assert record["end_to_end_tps"] == pytest.approx(60 / 6.5)
    assert record["finish_reason"] == "length"
    assert request_body["max_tokens"] == 150
    assert request_body["reasoning_effort"] == "low"
    assert "token" not in record


def test_incomplete_stream_has_no_tps() -> None:
    class Stream(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield b'data: {"choices":[{"delta":{"content":"partial"}}]}\n\n'

    transport = httpx.MockTransport(lambda request: httpx.Response(200, stream=Stream()))
    upstream = continuous.UpstreamClient("http://lab.invalid", function_id=None)
    upstream._client = httpx.AsyncClient(transport=transport)
    partial = {}
    record = asyncio.run(continuous.probe_stream(
        upstream, "unused", mint_ms=200, partial=partial,
    ))
    assert record["success"] is False
    assert record["generation_tps"] is None
    assert record["end_to_end_tps"] is None
    assert partial["ttft_ms"] == record["ttft_ms"]


def test_probe_deadline_preserves_partial_ttft_and_closes_upstream(tmp_path: Path) -> None:
    worker = continuous.ProbeWorker(0, continuous.LabProcesses(tmp_path))
    worker.switch = AsyncMock()
    worker.verify_egress = AsyncMock(return_value=("203.0.113.1", "203.0.113.1"))
    worker.broker = AsyncMock()
    worker.broker.acquire = AsyncMock(return_value=type("Lease", (), {"value": "secret"})())
    upstream = AsyncMock()
    worker.upstream = upstream

    async def slow_stream(*args, **kwargs):
        kwargs["partial"].update({"mint_ms": kwargs["mint_ms"], "first_any_ms": 1000, "ttft_ms": 1200})
        await asyncio.sleep(10)

    with (
        patch.object(continuous, "PROBE_TIMEOUT", 0.1),
        patch.object(continuous, "probe_stream", side_effect=slow_stream),
        patch.object(continuous, "UpstreamClient", return_value=upstream),
    ):
        record = asyncio.run(worker.probe({
            "attempt_id": "a", "cycle_id": "c", "planned_ts": 0, **node(),
        }))
    assert record["success"] is False
    assert record["error_type"] == "timeout"
    assert record["error_phase"] == "stream"
    assert record["ttft_ms"] == 1200
    assert upstream.close.await_count == 1
    assert worker.upstream is None
    assert "secret" not in json.dumps(record)


def test_probe_recovers_captcha_within_same_budget(tmp_path: Path) -> None:
    worker = continuous.ProbeWorker(0, continuous.LabProcesses(tmp_path))
    worker.switch = AsyncMock()
    worker.verify_egress = AsyncMock(return_value=("203.0.113.1", "203.0.113.1"))
    lease = type("Lease", (), {"value": "secret"})()
    worker.broker = FakeBroker([TokenUnavailable("widget missing"), lease])
    worker.cdp = AsyncMock()
    worker.cdp.send.return_value = {
        "identifier": "nebula-script", "targetId": "new-page",
    }
    worker.cdp.find_pages = AsyncMock(return_value=[])
    original_recover = worker.recover

    async def recover_and_stub(kind, record, **kwargs):
        await original_recover(kind, record, **kwargs)
        worker.broker.acquire = AsyncMock(return_value=lease)

    worker.recover = recover_and_stub
    upstream = FakeUpstream()
    result = {
        "success": True, "ttft_ms": 1200, "generation_tps": 10,
        "end_to_end_tps": 5, "completion_tokens": 60,
    }
    with (
        patch.object(continuous, "UpstreamClient", return_value=upstream),
        patch.object(continuous, "probe_stream", AsyncMock(return_value=result)) as stream,
    ):
        record = asyncio.run(worker.probe({
            "attempt_id": "a", "cycle_id": "c", "planned_ts": 0, **node(),
        }))
    assert record["success"] is True
    assert record["request_sent"] is True
    assert record["recovery_count"] == 1
    assert record["recoveries"][0]["type"] == "browser_tab_renew"
    assert record["recoveries"][0]["cause"]["code"] == "captcha_unavailable"
    assert record["recoveries"][0]["status"] == "completed"
    navigate = next(call for call in worker.cdp.send.await_args_list
                    if call.args[0] == "Page.navigate")
    assert navigate.args[1] == {"url": continuous.Config.page_url}
    assert navigate.kwargs["session_id"] == worker.cdp.attach.return_value
    assert record["first_failure"]["code"] == "captcha_unavailable"
    assert stream.await_count == 1
    assert "secret" not in json.dumps(record)


def test_verification_fallback_uses_same_node(tmp_path: Path) -> None:
    worker = continuous.ProbeWorker(0, continuous.LabProcesses(tmp_path))
    worker.switch = AsyncMock()
    worker.verify_egress = AsyncMock(side_effect=[
        continuous.ProbeFailure("egress_verification_failed", "browser page error"),
        ("203.0.113.1", "203.0.113.1"),
    ])
    lease = type("Lease", (), {"value": "secret"})()
    worker.broker = FakeBroker([lease])
    worker.cdp = AsyncMock()
    worker.cdp.send.return_value = {
        "identifier": "nebula-script", "targetId": "new-page",
    }
    worker.cdp.find_pages = AsyncMock(return_value=[])
    original_recover = worker.recover

    async def recover_and_stub(kind, record, **kwargs):
        await original_recover(kind, record, **kwargs)
        worker.broker.acquire = AsyncMock(return_value=lease)

    worker.recover = recover_and_stub
    with (
        patch.object(continuous, "UpstreamClient", return_value=FakeUpstream()),
        patch.object(continuous, "probe_stream", AsyncMock(return_value={"success": True})),
    ):
        record = asyncio.run(worker.probe({
            "attempt_id": "a", "cycle_id": "c", "planned_ts": 0, **node(),
        }))
    assert record["success"] is True
    assert worker.switch.await_args.args == (node()["name"],)
    assert worker.verify_egress.await_args_list[0].args == (continuous.IP_VERIFICATION_URL,)
    assert worker.verify_egress.await_args_list[1].args == (
        continuous.IP_VERIFICATION_FALLBACK_URL,
    )
    assert record["egress_verification_url"] == continuous.IP_VERIFICATION_FALLBACK_URL
    assert record["first_failure"]["code"] == "egress_verification_failed"


def test_upstream_failure_never_resends_request(tmp_path: Path) -> None:
    worker = continuous.ProbeWorker(0, continuous.LabProcesses(tmp_path))
    worker.switch = AsyncMock()
    worker.verify_egress = AsyncMock(return_value=("203.0.113.1", "203.0.113.1"))
    worker.broker = FakeBroker([type("Lease", (), {"value": "secret"})()])
    with (
        patch.object(continuous, "UpstreamClient", return_value=FakeUpstream()),
        patch.object(continuous, "probe_stream", AsyncMock(
            side_effect=UpstreamHTTPError(500, "pool acquire timeout"),
        )) as stream,
    ):
        record = asyncio.run(worker.probe({
            "attempt_id": "a", "cycle_id": "c", "planned_ts": 0, **node(),
        }))
    assert record["success"] is False
    assert record["request_sent"] is True
    assert record["error_code"] == "upstream_http_error"
    assert record["exception_type"] == "UpstreamHTTPError"
    assert record["upstream_status"] == 500
    assert record["recoveries"] == []
    assert stream.await_count == 1
    assert record["final_error"]["code"] == "upstream_http_error"


def test_recovery_is_cut_off_by_hard_deadline(tmp_path: Path) -> None:
    worker = continuous.ProbeWorker(0, continuous.LabProcesses(tmp_path))
    worker.switch = AsyncMock()
    worker.verify_egress = AsyncMock(return_value=("203.0.113.1", "203.0.113.1"))
    worker.broker = FakeBroker([TokenUnavailable("widget missing")])

    async def slow_recover(kind, record, **kwargs):
        recovery = {"type": kind, "started_ts": time.time(), "status": "started"}
        record["recoveries"].append(recovery)
        await asyncio.sleep(10)

    worker.recover = slow_recover
    with (
        patch.object(continuous, "PROBE_TIMEOUT", 0.1),
        patch.object(continuous, "UpstreamClient", return_value=FakeUpstream()),
        patch.object(continuous, "probe_stream", AsyncMock()) as stream,
    ):
        record = asyncio.run(worker.probe({
            "attempt_id": "a", "cycle_id": "c", "planned_ts": 0, **node(),
        }))
    assert record["success"] is False
    assert record["error_code"] == "deadline_exceeded"
    assert record["error_type"] == "timeout"
    assert record["elapsed_s"] < 1
    assert record["request_sent"] is False
    stream.assert_not_awaited()


def test_browser_error_page_is_not_an_ip(tmp_path: Path) -> None:
    worker = continuous.ProbeWorker(0, continuous.LabProcesses(tmp_path))
    worker.cdp = AsyncMock()
    worker.cdp.create_target = AsyncMock(return_value="ip-page")
    worker.cdp.find_pages = AsyncMock(return_value=[{"targetId": "ip-page"}])
    worker.cdp.attach = AsyncMock(return_value="session")
    worker.cdp.evaluate = AsyncMock(return_value="ERR_CONNECTION_CLOSED")
    with (
        patch.object(continuous, "IP_CHECK_TIMEOUT", 0),
        pytest.raises(continuous.ProbeFailure) as error,
    ):
        asyncio.run(worker.browser_egress_ip(continuous.IP_VERIFICATION_URL))
    assert error.value.code == "egress_verification_failed"


def test_browser_egress_mismatch_prevents_mint(tmp_path: Path) -> None:
    worker = continuous.ProbeWorker(0, continuous.LabProcesses(tmp_path))
    worker.switch = AsyncMock()
    worker.verify_egress = AsyncMock(side_effect=continuous.ProbeFailure(
        "egress_ip_mismatch", "browser and BuildAPI listeners resolved different egress IPs",
    ))
    worker.broker = AsyncMock()
    upstream = AsyncMock()
    with patch.object(continuous, "UpstreamClient", return_value=upstream):
        record = asyncio.run(worker.probe({
            "attempt_id": "a", "cycle_id": "c", "planned_ts": 0, **node(),
        }))
    assert record["success"] is False
    assert "different egress IPs" in record["error"]
    worker.broker.acquire.assert_not_awaited()
    upstream.close.assert_not_awaited()


def test_renew_browser_keeps_shared_cdp_connection(tmp_path: Path) -> None:
    worker = continuous.ProbeWorker(0, continuous.LabProcesses(tmp_path))
    cdp = AsyncMock()
    cdp.send.return_value = {
        "identifier": "nebula-script", "targetId": "new-page",
    }
    cdp.find_pages = AsyncMock(return_value=[{"targetId": "page-one"}])
    worker.cdp = cdp
    worker.broker = Mock()
    original_cdp = worker.cdp
    asyncio.run(worker.renew_browser_egress())
    assert worker.cdp is original_cdp
    cdp.close.assert_not_awaited()
    navigate = next(call for call in cdp.send.await_args_list
                    if call.args[0] == "Page.navigate")
    assert navigate.args[1] == {"url": continuous.Config.page_url}
    assert navigate.kwargs["session_id"] == cdp.attach.return_value
    cdp.send.assert_any_await("Target.closeTarget", {"targetId": "page-one"})
    methods = [call.args[0] for call in cdp.send.await_args_list]
    assert methods.index("Target.createTarget") < methods.index("Page.navigate")
    assert worker.broker is not None


def test_bucket_statistics_include_requests_and_empty_buckets() -> None:
    records = [{
        "node": "hk", "kind": "measure", "started_ts": 3601,
        "success": True, "ttft_ms": 1000, "generation_tps": 10, "end_to_end_tps": 5,
    }, {
        "node": "hk", "kind": "measure", "started_ts": 3602,
        "success": True, "ttft_ms": 3000, "generation_tps": 20, "end_to_end_tps": 10,
    }, {
        "node": "hk", "kind": "measure", "started_ts": 3603,
        "success": False, "error": "timeout",
    }]
    result = continuous.bucket_samples(records, node="hk", now=7200.0, hours=1)
    assert len(result["buckets"]) == 12
    first = result["buckets"][0]
    assert first["requests"] == 3
    assert first["successes"] == 2
    assert first["ttft_avg_s"] == 2
    assert first["ttft_p90_s"] == pytest.approx(2.8)
    assert first["tps_avg"] == 15
    assert all(bucket["requests"] == 0 for bucket in result["buckets"][1:])
    end_to_end = continuous.bucket_samples(
        records, node="hk", now=7200.0, hours=1, generation=False,
    )
    assert end_to_end["buckets"][0]["tps_avg"] == 7.5


def test_latest_success_is_separate_from_latest_error() -> None:
    records = [
        {"node": "hk", "kind": "measure", "started_ts": 3500, "success": True,
         "ttft_ms": 1000, "generation_tps": 10, "end_to_end_tps": 5},
        {"node": "hk", "kind": "measure", "started_ts": 3600.5, "success": False,
         "error": "upstream timeout", "error_type": "timeout"},
    ]
    row = continuous.node_latest(records, node(), now=3600)
    assert row["ttft_s"] == 1
    assert row["latest_success_ts"] == 3500
    assert row["latest_attempt_ts"] == 3600.5
    assert row["latest_error"] == "upstream timeout"
    assert row["hour_success_rate"] == 0.5
    assert continuous.sort_nodes([row, continuous.node_latest([], node("zz"), 3600)])[0] == row
    for key in ("ttft", "generation_tps", "end_to_end_tps", "latest", "error_rate"):
        assert continuous.sort_nodes([row], key) == [row]
    with pytest.raises(ValueError):
        continuous.sort_nodes([row], "unknown")


def test_proxy_listeners_have_independent_groups(tmp_path: Path) -> None:
    source = tmp_path / "source.yaml"
    source.write_text("proxies:\n- {name: hk, server: hk1}\nlisteners:\n- {port: 17897}\n")
    config = continuous.prepare_config([node()], source)
    assert [listener["proxy"] for listener in config["listeners"]] == list(continuous.GROUPS)
    assert [group["name"] for group in config["proxy-groups"]] == list(continuous.GROUPS)
    assert len({listener["port"] for listener in config["listeners"]}) == 3
    assert "mixed-port" not in config
    assert config["rules"] == ["MATCH,DIRECT"]


def test_schedule_and_reserve_rules() -> None:
    slots = continuous.schedule_nodes([node(str(i)) for i in range(36)], 1800, 1)
    assert len(slots) == 36
    assert slots[0]["planned_ts"] == 1850
    assert slots[-1]["planned_ts"] == 3600
    assert not continuous.reserve_wanted(slots, now=1801, active_workers=1)
    assert continuous.reserve_wanted(slots, now=1850, active_workers=1)
    assert not continuous.reserve_wanted(slots, now=1850, active_workers=3)


def test_recovery_marks_interrupted_without_retry(tmp_path: Path) -> None:
    store = continuous.ContinuousStore(tmp_path)
    slot = {**node(), "status": "running", "claimed_by": 1, "attempt_id": "one"}
    cycle = {"cycle_id": "one", "slots": [slot]}
    store.cycles["one"] = cycle
    recovered = store.recover_interrupted(1000)
    assert len(recovered) == 1
    assert recovered[0]["attempt_id"] == "one"
    assert recovered[0]["error_type"] == "interrupted"
    assert slot["status"] == "failed"
    assert not store.recover_interrupted(1001)
    stored = json.loads((tmp_path / "cycles/one.json").read_text())
    assert stored["slots"][0]["status"] == "failed"


def test_index_and_retention(tmp_path: Path) -> None:
    async def scenario() -> None:
        store = continuous.ContinuousStore(tmp_path)
        record = {
            "node": "hk", "kind": "measure", "started_ts": 3600,
            "success": True, "ttft_ms": 1000, "generation_tps": 10, "end_to_end_tps": 5,
        }
        await store.record(record)
        path = next((tmp_path / "indexes").glob("*.json"))
        assert json.loads(path.read_text())["hours"][0]["ttft"]["requests"] == 1
        old = tmp_path / "results/2020-01/2020-01-01.jsonl"
        old.parent.mkdir(parents=True)
        old.write_text("{}\n")
        legacy = tmp_path / "results/2020-01/old.jsonl"
        legacy.write_text("{}\n")
        store.cleanup(time.time())
        assert not old.exists()
        assert legacy.exists()
    asyncio.run(scenario())


def test_chrome_start_failure_and_reserve_close_cleanup(tmp_path: Path) -> None:
    processes = continuous.LabProcesses(tmp_path)
    processes._stop_profile_chrome = Mock()
    failed = Mock()
    failed.poll.return_value = None
    processes.chrome[2] = failed
    processes.stop_chrome(2)
    failed.terminate.assert_called_once_with()
    processes._stop_profile_chrome.assert_called_once_with(2)
    assert 2 not in processes.chrome


def test_next_cycle_resumes_old_pending_and_skips_only_new_expired(tmp_path: Path) -> None:
    (tmp_path / "nodes.json").write_text(json.dumps([node()]))
    monitor = continuous.ContinuousMonitor(tmp_path)
    start = 3600.0
    old, created = monitor.load_cycle(start, now=start + 200)
    assert created is True
    asyncio.run(monitor.store.save_cycle(old))
    resumed, created = monitor.next_cycle(start + 400)
    assert created is False
    assert resumed["slots"][0]["status"] == "pending"
    fresh = {"slots": [{"planned_ts": 7200 + (index + 1) * 50, "status": "pending"} for index in range(6)]}
    for slot in fresh["slots"]:
        if slot["planned_ts"] < 7400:
            slot["status"] = "skipped"
    assert [slot["status"] for slot in fresh["slots"]] == ["skipped"] * 3 + ["pending"] * 3


def test_reserve_does_not_restart_after_catching_up(tmp_path: Path) -> None:
    (tmp_path / "nodes.json").write_text(json.dumps([node()]))
    monitor = continuous.ContinuousMonitor(tmp_path)
    worker = Mock()
    worker.broker = None
    worker.start = AsyncMock()

    async def complete_other_lane() -> None:
        cycle["slots"][0]["status"] = "success"

    cycle = {
        "slots": [{**node(), "planned_ts": time.time() - 10, "status": "pending"}],
    }
    worker.start.side_effect = complete_other_lane
    result = asyncio.run(monitor.run_worker(2, worker, cycle))
    assert result is None
    assert worker.start.await_count == 1
    assert "attempt_id" not in cycle["slots"][0]


def test_one_claim_per_slot_and_old_oldest_first(tmp_path: Path) -> None:
    (tmp_path / "nodes.json").write_text(json.dumps([node("a"), node("b")]))
    monitor = continuous.ContinuousMonitor(tmp_path)
    cycle = {
        "cycle_id": "c",
        "slots": [
            {**node("a"), "planned_ts": time.time() - 5, "status": "pending", "attempt_id": None},
            {**node("b"), "planned_ts": time.time() - 10, "status": "pending", "attempt_id": None},
        ],
    }

    class Worker:
        def __init__(self, lane: int) -> None:
            self.lane = lane
            self.broker = object()
            self.probe = AsyncMock(return_value={"success": True})

    async def scenario() -> None:
        first = await monitor.run_worker(0, Worker(0), cycle)
        second = await monitor.run_worker(1, Worker(1), cycle)
        assert first[0]["name"] == "b"
        assert second[0]["name"] == "a"
        assert first[0]["attempt_id"] != second[0]["attempt_id"]
        assert await monitor.run_worker(2, Worker(2), cycle) is None
    asyncio.run(scenario())


def test_monitor_keeps_baseline_and_closes_reserves(tmp_path: Path) -> None:
    nodes = [node(str(index)) for index in range(4)]
    (tmp_path / "nodes.json").write_text(json.dumps(nodes))
    monitor = continuous.ContinuousMonitor(tmp_path)
    start = time.time() // continuous.CYCLE_SECONDS * continuous.CYCLE_SECONDS
    cycle, _ = monitor.load_cycle(start, now=start)
    for slot in cycle["slots"]:
        slot["planned_ts"] = time.time() - 1
    asyncio.run(monitor.store.save_cycle(cycle))
    starts = []
    closes = []

    class Worker:
        def __init__(self, lane: int, processes: object) -> None:
            self.lane = lane
            self.broker = None

        async def start(self) -> None:
            starts.append(self.lane)
            self.broker = object()
            await asyncio.sleep(0.02)

        async def probe(self, slot: dict) -> dict:
            await asyncio.sleep(0.01)
            return {
                "node": slot["name"], "kind": "measure",
                "started_ts": time.time(), "success": True,
            }

        async def close(self) -> None:
            closes.append(self.lane)
            self.broker = None

    monitor.processes.start_mihomo = Mock()
    monitor.processes.close = Mock()
    monitor.store.cleanup = Mock()
    original_record = monitor.store.record

    async def record_and_stop(record: dict) -> None:
        await original_record(record)
        if len(monitor.store.results) == len(nodes):
            monitor.request_stop()

    monitor.store.record = record_and_stop
    with patch.object(continuous, "ProbeWorker", Worker):
        asyncio.run(asyncio.wait_for(monitor.run(), 10))
    assert starts.count(0) == 1
    assert starts
    assert all(slot["status"] == "success" for slot in cycle["slots"])
    assert len({slot["attempt_id"] for slot in cycle["slots"]}) == 4
    assert 0 not in closes[:-1]
    assert closes[-1] == 0
    assert len([record for record in monitor.store.results if record["kind"] == "measure"]) == 4


def test_stop_persists_cancelled_probe_without_retry(tmp_path: Path) -> None:
    (tmp_path / "nodes.json").write_text(json.dumps([node()]))
    monitor = continuous.ContinuousMonitor(tmp_path)
    start = time.time() // continuous.CYCLE_SECONDS * continuous.CYCLE_SECONDS
    cycle, _ = monitor.load_cycle(start, now=start)
    asyncio.run(monitor.store.save_cycle(cycle))
    closes = []

    class Worker:
        def __init__(self, lane: int, processes: object) -> None:
            self.broker = None

        async def start(self) -> None:
            self.broker = object()

        async def probe(self, slot: dict) -> dict:
            try:
                await asyncio.sleep(100)
            except asyncio.CancelledError:
                return {
                    "attempt_id": slot["attempt_id"], "cycle_id": slot["cycle_id"],
                    "node": slot["name"], "kind": "measure", "started_ts": time.time(),
                    "success": False, "error_type": "cancelled",
                    "error_phase": "stream", "error": "controller stopping",
                }
            raise AssertionError("probe should have been cancelled")

        async def close(self) -> None:
            closes.append(0)

    monitor.processes.start_mihomo = Mock()
    monitor.processes.close = Mock()

    async def scenario() -> None:
        with patch.object(continuous, "ProbeWorker", Worker):
            task = asyncio.create_task(monitor.run())
            for _ in range(100):
                if cycle["slots"][0]["status"] == "running":
                    break
                await asyncio.sleep(0.01)
            assert cycle["slots"][0]["status"] == "running"
            monitor.request_stop()
            await asyncio.wait_for(task, 5)

    asyncio.run(scenario())
    assert cycle["slots"][0]["status"] == "failed"
    assert closes == [0]
    records = [record for record in monitor.store.results if record["kind"] == "measure"]
    assert len(records) == 1
    assert records[0]["error_type"] == "cancelled"
    stored = continuous.read_jsonl(
        monitor.store._raw_path(records[0]["started_ts"]),
    )
    assert stored == records


def test_pause_reaps_finished_probe_without_starting_next(tmp_path: Path) -> None:
    nodes = [node("a"), node("b")]
    (tmp_path / "nodes.json").write_text(json.dumps(nodes))
    monitor = continuous.ContinuousMonitor(tmp_path)
    start = time.time() // continuous.CYCLE_SECONDS * continuous.CYCLE_SECONDS
    cycle, _ = monitor.load_cycle(start, now=start)
    for slot in cycle["slots"]:
        slot["planned_ts"] = time.time() - 1
    asyncio.run(monitor.store.save_cycle(cycle))
    first = min(cycle["slots"], key=lambda slot: slot["planned_ts"])
    started: list[str] = []
    finish = asyncio.Event()

    class Worker:
        def __init__(self, lane: int, processes: object) -> None:
            self.lane = lane
            self.broker = None

        async def start(self) -> None:
            self.broker = object()

        async def probe(self, slot: dict) -> dict:
            started.append(slot["name"])
            await finish.wait()
            return {
                "attempt_id": slot["attempt_id"], "cycle_id": slot["cycle_id"],
                "node": slot["name"], "region": slot["region"],
                "region_zh": slot["region_zh"], "worker": self.lane,
                "kind": "measure", "started_ts": time.time(),
                "success": True, "error_type": None,
            }

        async def close(self) -> None:
            self.broker = None

    monitor.processes.start_mihomo = Mock()
    monitor.processes.close = Mock()
    monitor.store.cleanup = Mock()

    async def scenario() -> None:
        with patch.object(continuous, "ProbeWorker", Worker):
            task = asyncio.create_task(monitor.run())
            try:
                for _ in range(200):
                    if first["status"] == "running":
                        break
                    await asyncio.sleep(0.01)
                assert first["status"] == "running"
                monitor.pause()
                finish.set()
                for _ in range(200):
                    if monitor.store.results and first["status"] == "success":
                        break
                    await asyncio.sleep(0.01)
                assert monitor.state()["paused"] is True
                assert monitor.current == {}
                assert cycle["slots"][1]["status"] == "pending"
                assert started == [first["name"]]
            finally:
                monitor.resume()
                monitor.request_stop()
                try:
                    await asyncio.wait_for(task, 5)
                except TimeoutError:
                    pass

    asyncio.run(scenario())
    assert len(monitor.store.results) == 1


def test_classify_worker_nebula_matches_controller_evidence() -> None:
    assert continuous.classify_worker_nebula({
        "installed": True, "paused": True, "nebulaRequests": 6,
        "nebulaCallbacks": 0,
    })["status"] == "ok"
    assert continuous.classify_worker_nebula({
        "installed": False,
    })["status"] == "missing"
    assert continuous.classify_worker_nebula({
        "installed": True, "paused": False,
    })["status"] == "resumed"
    assert continuous.classify_worker_nebula({
        "installed": True, "paused": True, "nebulaCallbacks": 3,
    })["status"] == "callbacks"
    assert continuous.classify_worker_nebula({
        "installed": True, "paused": True, "nebulaRequests": 0,
    })["status"] == "unverified"
    assert continuous.classify_worker_nebula(None)["status"] == "unverified"


def test_probe_worker_refresh_reads_nebula_without_mutating_page() -> None:
    class FakeCDP:
        def __init__(self) -> None:
            self.calls: list[str] = []

        async def find_pages(self, needle: str) -> list[dict[str, str]]:
            self.calls.append(f"find:{needle}")
            return [{"targetId": "target-1"}]

        async def attach(self, target_id: str) -> str:
            self.calls.append(f"attach:{target_id}")
            return "session-1"

        async def evaluate(self, session: str, expression: str, **kwargs: object) -> dict:
            self.calls.append(f"evaluate:{session}")
            assert expression == continuous.NEBULA_RAF_STATE_JS
            return {
                "installed": True, "paused": True, "nebulaRequests": 6,
                "nebulaCallbacks": 0, "chunkSource": "chunks/known.js",
            }

    worker = continuous.ProbeWorker(0, Mock())
    cdp = FakeCDP()
    worker.cdp = cdp
    result = asyncio.run(worker.refresh_nebula_state())
    assert result["status"] == "ok"
    assert result["paused"] is True
    assert result["callbacks"] == 0
    assert result["chunk"] == "chunks/known.js"
    assert result["checked_ts"] is not None
    assert result["verified_ts"] == result["checked_ts"]
    assert cdp.calls == [
        f"find:{continuous.Config.page_url_substr}",
        "attach:target-1", "evaluate:session-1",
    ]


def test_probe_worker_refresh_failure_is_unverified_not_fatal() -> None:
    class BrokenCDP:
        async def find_pages(self, needle: str) -> list[dict[str, str]]:
            raise OSError("CDP unavailable")

    worker = continuous.ProbeWorker(0, Mock())
    worker.cdp = BrokenCDP()
    result = asyncio.run(worker.refresh_nebula_state())
    assert result["status"] == "unverified"
    assert "OSError" in result["reason"]
    assert result["verified_ts"] is None


def test_run_worker_exposes_worker_status_and_nebula(tmp_path: Path) -> None:
    (tmp_path / "nodes.json").write_text(json.dumps([node("a")]))
    monitor = continuous.ContinuousMonitor(tmp_path)
    start = time.time() // continuous.CYCLE_SECONDS * continuous.CYCLE_SECONDS
    cycle, _ = monitor.load_cycle(start, now=start)
    cycle["slots"][0].update({
        "planned_ts": time.time() - 1, "status": "pending",
    })

    class Worker:
        def __init__(self) -> None:
            self.broker = None
            self.nebula_state = {
                "status": "ok", "reason": "Nebula 回调为 0",
                "installed": True, "paused": True,
            }

        async def start(self) -> None:
            self.broker = object()

        async def probe(self, slot: dict) -> dict:
            return {"success": True}

    async def scenario() -> None:
        await monitor.run_worker(0, Worker(), cycle)
        current = monitor.current[0]
        assert current["status"] == "probing"
        assert current["phase"] == "probe"
        assert current["nebula"]["status"] == "ok"

    asyncio.run(scenario())


def test_run_worker_pause_marks_active_worker_without_new_probe(tmp_path: Path) -> None:
    (tmp_path / "nodes.json").write_text(json.dumps([node("a")]))
    monitor = continuous.ContinuousMonitor(tmp_path)
    start = time.time() // continuous.CYCLE_SECONDS * continuous.CYCLE_SECONDS
    cycle, _ = monitor.load_cycle(start, now=start)
    cycle["slots"][0].update({
        "planned_ts": time.time() - 1, "status": "pending",
    })
    monitor.pause()

    class Worker:
        def __init__(self) -> None:
            self.broker = object()
            self.nebula_state = {"status": "ok", "installed": True, "paused": True}

        async def probe(self, slot: dict) -> dict:
            return {"success": True}

    async def scenario() -> None:
        await monitor.run_worker(0, Worker(), cycle)
        assert monitor.current[0]["status"] == "paused"

    asyncio.run(scenario())


def test_renew_browser_egress_uses_nebula_pause_navigation() -> None:
    calls: list[tuple[str, object]] = []

    class FakeCDP:
        async def find_pages(self, needle: str) -> list[dict[str, str]]:
            return [{"targetId": "old-page"}]

        async def send(
            self, method: str, params: dict[str, object] | None = None, **kwargs: object,
        ) -> dict[str, object]:
            calls.append((method, params if params is not None else kwargs))
            if method == "Target.createTarget":
                return {"targetId": "new-page"}
            if method == "Page.addScriptToEvaluateOnNewDocument":
                return {"identifier": "nebula-script"}
            return {}

        async def attach(self, target_id: str) -> str:
            calls.append(("Target.attachToTarget", {"targetId": target_id}))
            return "session-new"

        async def evaluate(self, session_id: str, expression: str, **kwargs: object) -> dict:
            calls.append(("Runtime.evaluate", {"sessionId": session_id, "expression": expression}))
            return {
                "installed": True, "paused": True,
                "nebulaRequests": 6, "nebulaCallbacks": 0,
            }

    worker = continuous.ProbeWorker(0, Mock())
    worker.cdp = FakeCDP()
    worker.broker = object()

    async def scenario() -> None:
        await worker.renew_browser_egress()
        assert worker.nebula_state["status"] == "ok"

    asyncio.run(scenario())
    methods = [method for method, _ in calls]
    assert methods[:3] == ["Target.createTarget", "Target.attachToTarget", "Page.enable"]
    create = next(params for method, params in calls if method == "Target.createTarget")
    assert create["url"] == "about:blank"
    assert any(method == "Page.addScriptToEvaluateOnNewDocument" for method, _ in calls)
    navigate = next(params for method, params in calls if method == "Page.navigate")
    assert navigate["url"] == continuous.Config.page_url
    assert ("Target.closeTarget", {"targetId": "old-page"}) in calls
    assert any(method == "Target.detachFromTarget" for method, _ in calls)
