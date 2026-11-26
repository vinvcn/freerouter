from __future__ import annotations

import json
import re
import subprocess
import urllib.request
from pathlib import Path
from unittest.mock import AsyncMock, patch

import yaml

from scripts import ttft_egress as egress
from scripts.ttft_egress_dashboard import serve_dashboard


def source(tmp_path: Path) -> Path:
    path = tmp_path / "source.yaml"
    path.write_text(yaml.safe_dump({
        "listeners": [{"name": "production", "port": 17897}],
        "proxies": [
            {"name": "49.73 GB | 300 GB", "type": "ss", "server": "unused"},
            {"name": "🇭🇰 Hong Kong丨01", "type": "anytls", "server": "hk1"},
            {"name": "🇭🇰 Hong Kong丨02", "type": "anytls", "server": "hk2"},
            {"name": "🇯🇵 Japan丨01", "type": "anytls", "server": "jp1"},
            {"name": "🇫🇷 France | 01", "type": "anytls", "server": "fr1"},
        ],
    }, allow_unicode=True))
    return path


def test_load_first_nodes_excludes_information_rows(tmp_path: Path) -> None:
    assert [n["name"] for n in egress.load_nodes(source(tmp_path), all_variants=False)] == [
        "🇭🇰 Hong Kong丨01", "🇯🇵 Japan丨01", "🇫🇷 France | 01",
    ]
    assert len(egress.load_nodes(source(tmp_path))) == 4
    assert [n["name"] for n in egress.select_nodes(
        egress.load_nodes(source(tmp_path)), regions="香港,日本", variants="02",
    )] == ["🇭🇰 Hong Kong丨02"]


def test_prepare_respects_explicit_nodes(tmp_path: Path) -> None:
    lab = tmp_path / "lab"
    selected = egress.select_nodes(
        egress.load_nodes(source(tmp_path)), regions="香港", variants="02",
    )
    with patch.object(egress, "LAB", lab):
        prepared = egress.prepare(source(tmp_path), nodes=selected)
    assert [n["name"] for n in prepared] == ["🇭🇰 Hong Kong丨02"]
    assert [n["name"] for n in json.loads((lab / "nodes.json").read_text())] == [
        "🇭🇰 Hong Kong丨02",
    ]


def test_isolated_config_does_not_inherit_production(tmp_path: Path) -> None:
    nodes = egress.load_nodes(source(tmp_path), all_variants=False)
    config = egress.lab_config(source(tmp_path), nodes)
    assert config["mixed-port"] == egress.MIXED_PORT
    assert config["external-controller"] == f"127.0.0.1:{egress.API_PORT}"
    assert config["allow-lan"] is False
    assert "listeners" not in config
    assert config["proxy-groups"][0]["proxies"] == [n["name"] for n in nodes]
    assert config["rules"] == ["MATCH,LabEgress"]


def test_summary_separates_warmup_errors_and_latest_success() -> None:
    nodes = [{"name": "hk", "region": "hk", "region_zh": "香港"}]
    records = [
        {"node": "hk", "region": "hk", "kind": "warmup", "success": True, "ttft_ms": 100},
        {"node": "hk", "region": "hk", "kind": "measure", "round": 1, "success": True, "ttft_ms": 1000, "started_ts": 1},
        {"node": "hk", "region": "hk", "kind": "measure", "round": 2, "success": True, "ttft_ms": 3000, "started_ts": 2},
        {"node": "hk", "region": "hk", "kind": "measure", "round": 3, "success": True, "ttft_ms": 2000, "started_ts": 3},
        {"node": "hk", "region": "hk", "kind": "measure", "round": 4, "success": False, "error": "denied", "started_ts": 4},
    ]
    summary = egress.summarize(records, nodes)
    node = summary["nodes"][0]
    assert node["latest_s"] == 2
    assert node["median_s"] == 2
    assert node["p90_s"] == 2.8
    assert node["success_rate"] == 0.75
    assert node["last_error"] == "denied"
    assert summary["overall"]["attempts"] == 4
    assert summary["warmups"] == 1
    assert summary["regions"][0]["rounds"][3]["last_error"] == "denied"
    assert summary["regions"][0]["rounds"][0]["attempts"] == 1


def test_region_rounds_are_aggregated_across_nodes() -> None:
    nodes = [
        {"name": "hk02", "region": "hk", "region_zh": "香港"},
        {"name": "hk03", "region": "hk", "region_zh": "香港"},
    ]
    records = [
        {"node": "hk02", "region": "hk", "kind": "measure", "round": 1, "success": True, "ttft_ms": 1000},
        {"node": "hk03", "region": "hk", "kind": "measure", "round": 1, "success": True, "ttft_ms": 3000},
    ]
    summary = egress.summarize(records, nodes)
    assert len(summary["regions"]) == 1
    assert summary["regions"][0]["rounds"][0]["median_s"] == 2
    assert summary["regions"][0]["rounds"][0]["attempts"] == 2


def test_empty_regions_and_failed_nodes_have_explicit_rows() -> None:
    nodes = [
        {"name": "bad", "region": "a", "region_zh": "甲"},
        {"name": "untested", "region": "b", "region_zh": "乙"},
    ]
    records = [{"node": "bad", "region": "a", "kind": "measure", "success": False}]
    summary = egress.summarize(records, nodes)
    assert summary["nodes"][0]["rank"] == 1
    assert summary["nodes"][1]["samples"] == 0
    assert len(summary["regions"]) == 2
    assert summary["regions"][1]["attempts"] == 0


def test_resume_counts_and_balanced_order() -> None:
    records = [
        {"node": "hk", "kind": "warmup", "round": 0},
        {"node": "hk", "kind": "measure", "round": 1, "success": False},
    ]
    counts = egress.completed_counts(records)
    assert counts[("hk", "warmup", 0)] == 1
    assert counts[("hk", "measure", 1)] == 1
    nodes = [{"name": str(index)} for index in range(16)]
    assert egress.round_order(nodes, 1) == nodes
    assert egress.round_order(nodes, 2) == list(reversed(nodes))
    assert egress.round_order(nodes, 3) == nodes[8:] + nodes[:8]


def test_switch_uses_proxy_on_client(tmp_path: Path) -> None:
    (tmp_path / "nodes.json").write_text("[]")
    runner = egress.Runner(tmp_path)
    control = AsyncMock()
    control.__aenter__.return_value = control
    control.put.return_value.raise_for_status = lambda: None
    proxied = AsyncMock()
    proxied.__aenter__.return_value = proxied
    proxied.get.return_value.text = "203.0.113.1"
    proxied.get.return_value.raise_for_status = lambda: None
    with (
        patch.object(egress.httpx, "AsyncClient", side_effect=[control, proxied]) as client,
        patch.object(egress.asyncio, "sleep", new=AsyncMock()),
    ):
        import asyncio
        assert asyncio.run(runner.switch("node")) == "203.0.113.1"
    assert client.call_args_list[1].kwargs["proxy"] == "http://127.0.0.1:21035"
    assert "proxy" not in proxied.get.call_args.kwargs


def test_early_stream_exit_closes_byte_iterator(tmp_path: Path) -> None:
    import asyncio
    import gc
    import warnings

    import httpx

    from scripts.ttft_lab_bench import send

    class Stream(httpx.AsyncByteStream):
        def __init__(self) -> None:
            self.closed = False

        async def __aiter__(self):
            yield b'data: {"choices":[{"delta":{"content":"ok"}}]}\n\n'
            raise AssertionError("TTFT sampling must stop after the first token")

        async def aclose(self) -> None:
            self.closed = True

    stream = Stream()
    transport = httpx.MockTransport(lambda request: httpx.Response(200, stream=stream))
    upstream = egress.UpstreamClient("http://lab.invalid", function_id=None)
    upstream._client = httpx.AsyncClient(transport=transport)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        record = asyncio.run(send(upstream, {}, None, label="test"))
        gc.collect()
    assert record["first_any_ms"] is not None
    assert "error" not in record
    assert stream.closed
    assert not [w for w in caught if "was never awaited" in str(w.message)]


def test_completed_run_does_not_cancel_itself(tmp_path: Path) -> None:
    (tmp_path / "nodes.json").write_text(
        '[{"name":"hk","region":"hk","region_zh":"香港"}]'
    )
    (tmp_path / "results").mkdir()
    (tmp_path / "results/egress.jsonl").write_text("\n".join(
        json.dumps({"node": "hk", "kind": kind, "round": round_number})
        for kind, round_number in (("warmup", 0), ("measure", 1), ("measure", 2), ("measure", 3))
    ) + "\n")
    runner = egress.Runner(tmp_path)
    instance = tmp_path / "instances/egress-kimi"
    instance.mkdir(parents=True)
    (instance / "ph-chrome.ws").write_text("ws://lab.invalid")
    broker = AsyncMock()
    upstream = AsyncMock()
    import asyncio
    with (
        patch.object(runner.runtime, "start"),
        patch.object(egress, "CDPClient"),
        patch.object(egress, "TokenBroker", return_value=broker),
        patch.object(egress, "UpstreamClient", return_value=upstream) as upstream_type,
    ):
        asyncio.run(runner.run())
    assert upstream_type.call_args.kwargs["proxy"] == "http://127.0.0.1:21035"
    assert runner.status == "completed"
    assert runner.last_error is None
    assert (tmp_path / "state.json").exists()
    state = egress.load_dashboard_state(tmp_path, runner.results_path, read_only=True)
    assert state["read_only"]
    assert state["samples_per_node"] == 3
    assert state["status"] == "read-only"


def test_combined_dashboard_includes_both_disjoint_batches(tmp_path: Path) -> None:
    from scripts.ttft_egress_dashboard import load_combined_state

    (tmp_path / "nodes.json").write_text("[]")
    paths = {"first": tmp_path / "first.jsonl", "second": tmp_path / "second.jsonl"}
    for batch, name in (("first", "hk01"), ("second", "hk02")):
        paths[batch].write_text("".join(json.dumps({
            "node": name, "region": "hk", "region_zh": "香港",
            "kind": "measure", "round": round_number, "success": True, "ttft_ms": 1000,
        }) + "\n" for round_number in range(1, 4)))
    state = load_combined_state(tmp_path, paths)
    assert state["read_only"]
    assert state["summary"]["overall"]["attempts"] == 6
    assert [n["batch"] for n in state["summary"]["nodes"]] == ["first", "second"]
    assert [b["node_count"] for b in state["batches"]] == [1, 1]


def test_combined_dashboard_api_and_export(tmp_path: Path) -> None:
    class ReadOnly:
        lab = tmp_path
        results_path = tmp_path / "egress.jsonl"
        read_only = True
        batch_paths = {"first": results_path, "second": tmp_path / "egress-second.jsonl"}

        def pause(self) -> None:
            pass

        resume = stop = pause

    runner = ReadOnly()
    (tmp_path / "nodes.json").write_text("[]")
    for batch, name in (("first", "hk01"), ("second", "hk02")):
        runner.batch_paths[batch].write_text(json.dumps({
            "node": name, "region": "hk", "region_zh": "香港",
            "kind": "measure", "round": 1, "success": True, "ttft_ms": 1000,
        }) + "\n")
    server = serve_dashboard(runner, port=0)
    port = server.server_address[1]
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/state") as response:
            state = json.load(response)
        assert len(state["summary"]["nodes"]) == 2
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/state?batch=first") as response:
            assert len(json.load(response)["summary"]["nodes"]) == 1
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/export.jsonl") as response:
            assert len(response.read().splitlines()) == 2
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/samples?limit=1") as response:
            assert len(json.load(response)["samples"]) == 1
    finally:
        server.shutdown()
        server.server_close()


def test_dashboard_api_controls_and_exports(tmp_path: Path) -> None:
    class FakeRunner:
        def __init__(self) -> None:
            self.lab = tmp_path
            self.results_path = tmp_path / "egress.jsonl"
            self.actions: list[str] = []

        def pause(self) -> None:
            self.actions.append("pause")

        def resume(self) -> None:
            self.actions.append("resume")

        def stop(self) -> None:
            self.actions.append("stop")

    runner = FakeRunner()
    (tmp_path / "nodes.json").write_text(
        '[{"name":"hk","region":"hk","region_zh":"香港"}]'
    )
    runner.results_path.write_text(
        '{"node":"hk","region":"hk","kind":"measure","success":true,"ttft_ms":1000}\n'
    )
    (tmp_path / "state.json").write_text('{"status":"running","running":true}')
    server = serve_dashboard(runner, port=0)
    port = server.server_address[1]
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/") as response:
            html = response.read().decode()
        assert "TTFT 出口实验台" in html
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/state") as response:
            assert json.load(response)["summary"]["overall"]["attempts"] == 1
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/samples?limit=1") as response:
            assert json.load(response)["samples"][0]["kind"] == "measure"
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/export.jsonl") as response:
            assert response.read() == runner.results_path.read_bytes()
        runner.read_only = True
        request = urllib.request.Request(
            f"http://127.0.0.1:{port}/api/pause", method="POST", data=b"",
        )
        try:
            urllib.request.urlopen(request)
        except urllib.error.HTTPError as exc:
            assert exc.code == 409
        else:
            raise AssertionError("read-only dashboard accepted a control request")
        runner.read_only = False
        for action in ("pause", "resume", "stop"):
            request = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/{action}", method="POST", data=b"",
            )
            with urllib.request.urlopen(request) as response:
                assert response.status == 200
        assert runner.actions == ["pause", "resume", "stop"]
    finally:
        server.shutdown()
        server.server_close()
    script = re.search(r"<script>(.*)</script>", html, re.S)
    assert script
    result = subprocess.run(
        ["node", "--check", "-"], input=script.group(1), text=True,
        capture_output=True, check=False,
    )
    assert result.returncode == 0, result.stderr
