from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from scripts.race_benchmark import JsonlStore, export_committed, stream_request
from scripts.race_benchmark_analysis import analyze
from scripts.race_benchmark_render import _progress_section, _scan_requests


CELL = {
    "experiment": "benefit", "concurrency": 3, "lanes": 2,
    "block": 1, "rep": 1, "cell_id": "benefit-c3-b01-p1-n2",
}


def test_checkpoint_recovers_cost_and_rejects_changed_config(tmp_path: Path) -> None:
    config = {"max_tokens": 300, "stability_reps": 8}
    store = JsonlStore(tmp_path, config)
    request = {"record_type": "request", "cell_id": "finished", "attempt_id": "a1"}
    asyncio.run(store.append_requests([request]))
    asyncio.run(store.append_cost({"record_type": "cost", "cell_id": "finished", "attempt_id": "a1"}))
    # Simulate a crash between the durable cost append and checkpoint rename.
    JsonlStore._write_json(tmp_path / "checkpoint.json", {
        "schema_version": 1, "completed_cells": [], "resumed_cells": [],
    })
    recovered = JsonlStore(tmp_path, config)
    assert recovered.completed == {"finished"}
    with pytest.raises(RuntimeError, match="configuration differs"):
        JsonlStore(tmp_path, {**config, "stability_reps": 4})


def test_export_excludes_partial_cells_and_empty_race_model(tmp_path: Path) -> None:
    store = JsonlStore(tmp_path, {"max_tokens": 300})
    asyncio.run(store.append_requests([
        {"record_type": "request", "cell_id": "complete"},
        {"record_type": "request", "cell_id": "partial"},
    ]))
    asyncio.run(store.append_cost({"record_type": "cost", "cell_id": "complete"}))
    asyncio.run(store.commit({"cell_id": "complete"}, resumed=False))
    assert store.resumed_cells == []
    export_committed(tmp_path)
    records = json.loads((tmp_path / "committed-records.json").read_text())
    assert {record["cell_id"] for record in records} == {"complete"}
    assert len(records) == 2


def test_commit_rejects_duplicate_cost_without_marking_cell(tmp_path: Path) -> None:
    store = JsonlStore(tmp_path, {})
    asyncio.run(store.append_cost({"record_type": "cost", "cell_id": "cell"}))
    with pytest.raises(RuntimeError, match="cost already committed"):
        asyncio.run(store.append_cost({"record_type": "cost", "cell_id": "cell"}))
    assert store.completed == set()


def test_bare_cost_is_not_recovered_without_requests(tmp_path: Path) -> None:
    JsonlStore._append(tmp_path / "costs.jsonl", [{"record_type": "cost", "cell_id": "cell"}])
    store = JsonlStore(tmp_path, {})
    assert store.completed == set()
    with pytest.raises(RuntimeError, match="cost already committed"):
        asyncio.run(store.append_cost({"record_type": "cost", "cell_id": "cell"}))


def test_export_keeps_only_committed_attempt(tmp_path: Path) -> None:
    store = JsonlStore(tmp_path, {})
    for attempt in ("old", "new"):
        for name in ("requests.jsonl", "costs.jsonl", "snapshots.jsonl"):
            JsonlStore._append(tmp_path / name, [{
                "record_type": "cost" if name == "costs.jsonl" else "request",
                "cell_id": "cell", "attempt_id": attempt,
            }])
    asyncio.run(store.append_cost({
        "record_type": "cost", "cell_id": "cell", "attempt_id": "old",
    }))
    asyncio.run(store.commit({"cell_id": "cell", "attempt_id": "new"}, resumed=True))
    export_committed(tmp_path)
    records = json.loads((tmp_path / "committed-records.json").read_text())
    snapshots = json.loads((tmp_path / "committed-snapshots.json").read_text())
    assert [(r["record_type"], r["attempt_id"]) for r in records] == [
        ("request", "new"), ("cost", "new"),
    ]
    assert [r["attempt_id"] for r in snapshots] == ["new"]
    assert store.resumed_cells == ["cell"]


def test_recovery_matches_new_attempt_and_preserves_legacy(tmp_path: Path) -> None:
    JsonlStore(tmp_path, {})
    for name in ("requests.jsonl", "costs.jsonl", "snapshots.jsonl"):
        JsonlStore._append(tmp_path / name, [{
            "record_type": "cost" if name == "costs.jsonl" else "request",
            "cell_id": "new", "attempt_id": "a1",
        }])
    JsonlStore._append(tmp_path / "requests.jsonl", [
        {"record_type": "request", "cell_id": "new", "attempt_id": "old"},
        {"record_type": "request", "cell_id": "legacy"},
    ])
    JsonlStore._append(tmp_path / "costs.jsonl", [{"record_type": "cost", "cell_id": "legacy"}])
    JsonlStore._write_json(tmp_path / "checkpoint.json", {"completed_cells": [], "resumed_cells": []})
    recovered = JsonlStore(tmp_path, {})
    assert recovered.committed_attempts == {"new": "a1", "legacy": "legacy"}
    export_committed(tmp_path)
    records = json.loads((tmp_path / "committed-records.json").read_text())
    assert [r for r in records if r["cell_id"] == "new"] == [
        {"record_type": "request", "cell_id": "new", "attempt_id": "a1"},
        {"record_type": "cost", "cell_id": "new", "attempt_id": "a1"},
    ]


def test_corrupt_jsonl_tail_is_quarantined_before_append(tmp_path: Path) -> None:
    JsonlStore._append(tmp_path / "requests.jsonl", [{"record_type": "request", "cell_id": "good"}])
    with (tmp_path / "requests.jsonl").open("ab") as stream:
        stream.write(b'{"record_type":"request"')
    store = JsonlStore(tmp_path, {})
    asyncio.run(store.append_requests([{"record_type": "request", "cell_id": "later"}]))
    assert [r["cell_id"] for r in JsonlStore._read_jsonl(tmp_path / "requests.jsonl")] == ["good", "later"]
    assert len(store.corrupt_tail_files) == 1


def test_analysis_rejects_sse_protocol_errors() -> None:
    record = {
        "record_type": "request", "experiment": "stability", "cell_id": "cell",
        "concurrency": 1, "lanes": 1, "block": 1, "rep": 1, "status": 200,
        "done": True, "ttft_ms": 10, "total_ms": 20, "sse_errors": ["bad event"],
    }
    result = analyze([record], [])
    assert result["overall"]["stability"]["success_count"] == 0
    assert result["overall"]["stability"]["error_count"] == 1
    assert result["stability_error_taxonomy"] == {"sse_protocol": 1}


def test_report_filters_attempts_and_stale_analysis(tmp_path: Path) -> None:
    for attempt, status in (("old", 503), ("new", 200)):
        JsonlStore._append(tmp_path / "requests.jsonl", [{
            "record_type": "request", "cell_id": "cell", "attempt_id": attempt,
            "experiment": "stability", "status": status,
            "error_body": '{"error":{"code":"upstream_capacity"}}',
        }])
    counts, failures = _scan_requests(tmp_path / "requests.jsonl", {"cell"}, {"cell": "new"})
    assert counts == {"records": 2, "committed": 1}
    assert not failures
    checkpoint = {
        "completed_cells": ["cell"], "committed_attempts": {"cell": "new"},
        "updated_at": "new",
    }
    analysis = {
        "export": {"checkpoint_updated_at": "old", "committed_attempts": {"cell": "new"}},
        "overall": {"benefit": {}, "stability": {}},
    }
    lines, complete = _progress_section({}, checkpoint, analysis, tmp_path)
    assert not complete
    assert any("STALE_ANALYSIS" in line for line in lines)


class FakeReader:

    async def read(self) -> dict[str, Any]:
        return {"production": {"inflight": {}, "queue_waits_total": 0}, "wrapper": {"queue_waits_total": 0}}

    @staticmethod
    def external_inflight(snapshot: dict[str, Any]) -> int:
        return 0


@pytest.mark.parametrize("final_delimiter", [True, False])
def test_stream_request_detects_split_token_usage_and_done(final_delimiter: bool) -> None:
    role = b'data: {"choices":[{"delta":{"role":"assistant","content":""}}]}\n\n'
    token = b'data: {"choices":[{"delta":{"reasoning_content":"Kimi"},"finish_reason":null}]}\n\n'
    usage = b'data: {"choices":[{"delta":{},"finish_reason":"length"}],"usage":{"prompt_tokens":41,"completion_tokens":300,"total_tokens":341}}\n\n'
    done = b"data: [DONE]\n\n" if final_delimiter else b"data: [DONE]"
    payload = role + token + usage + done
    fragments = [payload[:17], payload[17:93], payload[93:153], payload[153:]]
    captured: list[dict[str, Any]] = []

    class Fragments(httpx.AsyncByteStream):
        async def __aiter__(self):
            for fragment in fragments:
                yield fragment

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(json.loads(request.content))
        return httpx.Response(200, stream=Fragments())

    async def run() -> dict[str, Any]:
        async with httpx.AsyncClient(
            base_url="http://isolated.test", transport=httpx.MockTransport(handler)
        ) as client:
            return await stream_request(client, CELL, 0, 300, FakeReader())  # pyright: ignore[reportArgumentType]

    record = asyncio.run(run())
    assert captured[0]["max_tokens"] == 300
    assert captured[0]["stream_options"] == {"include_usage": True}
    assert record["error"] is None, record
    assert record["ttft_ms"] is not None
    assert record["done"] is True
    assert record["finish_reasons"] == ["length"]
    assert record["usage"]["completion_tokens"] == 300
    assert record["error"] is None, record
