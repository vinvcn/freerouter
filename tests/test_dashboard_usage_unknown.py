"""API usage unknown-token regressions through the real polling boundary."""
from __future__ import annotations

from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading
import time
from urllib.parse import parse_qs, urlsplit

import pytest

from nim_openai.usage_events import UsageEventLog
from tests.test_dashboard import load_dashboard


def record_usage(log: UsageEventLog, usage: dict, *, first_token_s: float) -> None:
    log.record(
        provider="nim", model="model", account="account-1",
        started=time.perf_counter() - 10, first_token_s=first_token_s,
        stream=True, status="ok", usage=usage,
    )


@contextmanager
def usage_router(log: UsageEventLog):
    state = {"log": log}
    lock = threading.Lock()
    requested_cursors = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            parsed = urlsplit(self.path)
            if parsed.path != "/usage-events":
                self.send_error(404)
                return
            since = int(parse_qs(parsed.query).get("since", ["0"])[0])
            with lock:
                payload = state["log"].snapshot(since)
            requested_cursors.append(since)
            body = json.dumps(payload).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    def replace_log(replacement: UsageEventLog) -> None:
        with lock:
            state["log"] = replacement

    try:
        host, port = server.server_address
        yield f"http://{host}:{port}", replace_log, requested_cursors
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def test_unknown_usage_never_becomes_zero_rates_after_real_cursor_polling(
    monkeypatch,
) -> None:
    dash = load_dashboard()
    log = UsageEventLog()
    scope = "nim|model|account-1"

    def totals() -> dict:
        now = max(event["end_ts"] for event in dash._api_usage_events) + 1
        return dash._request_window_totals([scope], now, 60)

    # Both an omitted key and an explicit JSON null mean unknown, not zero.
    record_usage(log, {"prompt_tokens": 5}, first_token_s=2)
    record_usage(
        log, {"prompt_tokens": 5, "completion_tokens": None}, first_token_s=2,
    )
    with usage_router(log) as (base_url, replace_log, requested_cursors):
        monkeypatch.setattr(dash, "ROUTER_BASE", base_url)
        dash.poll_usage_events()
        assert [event["completion_tokens"] for event in dash._api_usage_events] == [
            None, None,
        ]
        unknown = totals()
        assert unknown["tps_samples"] == 0
        assert unknown["tps"] is None
        assert unknown["gtps_samples"] == 0
        assert unknown["gtps"] is None
        assert unknown["duration_s_total"] == 0
        assert unknown["generation_s_total"] == 0
        assert unknown["tokens"] == 0
        assert unknown["ttft_samples"] == 2
        assert unknown["ttft_mean_ms"] == pytest.approx(2000)
        assert unknown["ttft_p90_ms"] == pytest.approx(2000)

        # An idle incremental poll must neither replay nor deduplicate by value.
        dash.poll_usage_events()
        assert dash.usage_event_health()["seq"] == 2
        assert len(dash._api_usage_events) == 2

        # A measured zero remains a real zero-token TPS/GTPS sample.
        record_usage(log, {"completion_tokens": 0}, first_token_s=4)
        dash.poll_usage_events()
        known_zero = totals()
        assert known_zero["tps_samples"] == 1
        assert known_zero["tps"] == 0
        assert known_zero["gtps_samples"] == 1
        assert known_zero["gtps"] == 0
        assert known_zero["duration_s_total"] == pytest.approx(10)
        assert known_zero["generation_s_total"] == pytest.approx(6)
        assert known_zero["ttft_samples"] == 3
        assert known_zero["ttft_mean_ms"] == pytest.approx(8000 / 3)
        dash.poll_usage_events()
        assert len(dash._api_usage_events) == 3
        assert requested_cursors == [0, 2, 2, 3]

        # A restarted router clears the old generation and resets the cursor.
        restarted = UsageEventLog()
        record_usage(restarted, {"completion_tokens": None}, first_token_s=2)
        replace_log(restarted)
        dash.poll_usage_events()
        assert dash.usage_event_health() == {
            "available": True, "seq": 1, "dropped": 1,
        }
        assert requested_cursors[-1] == 3
        assert list(dash._api_usage_events) == []
