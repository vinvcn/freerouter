from __future__ import annotations

import pytest

from nim_openai.usage_events import UsageEventLog


@pytest.fixture()
def clock(monkeypatch):
    current = {"value": 1000.0}
    monkeypatch.setattr(
        "nim_openai.usage_events.time.perf_counter", lambda: current["value"]
    )
    monkeypatch.setattr(
        "nim_openai.usage_events.time.time", lambda: current["value"]
    )
    return current


def test_incremental_snapshot_reports_overflow(clock) -> None:
    log = UsageEventLog(max_events=2)
    for token in (10, 20, 30):
        clock["value"] += 1
        log.record(
            provider="nim", model="nim/model", account="account-1",
            started=clock["value"] - 1, first_token_s=0.25, stream=True,
            status="ok", usage={"prompt_tokens": 5, "completion_tokens": token},
        )
    snapshot = log.snapshot(1)
    assert snapshot["first_seq"] == 2
    assert snapshot["seq"] == 3
    assert snapshot["dropped"] == 0  # seq 1 has already been confirmed.
    assert snapshot["dropped_total"] == 1
    assert log.snapshot(0)["dropped"] == 1
    assert log.snapshot(2)["dropped"] == 0
    assert [event["completion_tokens"] for event in snapshot["events"]] == [20, 30]
    assert snapshot["generation"] == log.snapshot(3)["generation"]
    assert log.snapshot(3)["events"] == []


def test_non_stream_interval_and_generation(clock) -> None:
    log = UsageEventLog()
    log.record(
        provider="opencode-go", model="opencode-go/model", account="account-1",
        started=998, first_token_s=None, stream=False, status="ok",
        usage={"completion_tokens": 4},
    )
    event = log.snapshot()["events"][0]
    assert event["start_ts"] == 998
    assert event["end_ts"] == 1000
    assert event["first_token_ts"] is None
    restarted = UsageEventLog()
    assert restarted.snapshot()["generation"] != log.snapshot()["generation"]
