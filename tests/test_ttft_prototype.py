from __future__ import annotations

import importlib.util
import json
import re
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "build_ttft_prototype.py"
SPEC = importlib.util.spec_from_file_location("ttft_prototype", SCRIPT)
prototype = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(prototype)


@pytest.fixture(scope="module")
def page() -> str:
    reference = ROOT / "reports" / "ttft-prototype"
    html = (reference / "dashboard-reference.html").read_text()
    stats = json.loads((reference / "dashboard-reference.json").read_text())
    return prototype.build(html, stats)


def test_weighted_mock_aggregation(page: str) -> None:
    assert prototype.metrics([100, 300], 300) == {
        "ttft_ms": 200, "ttft_samples": 2, "ttft_is_mock": True,
    }
    assert prototype.combine([[100], [300, 500]], 300)["ttft_ms"] == 300
    assert prototype.metrics([], 300)["ttft_ms"] is None
    match = re.search(r"const mockWindows = (\{.*?\});\nconst state", page, re.S)
    assert match
    data = json.loads(match.group(1))["300"]
    by_id = {provider["id"]: provider for provider in data["providers"]}
    nim = by_id["nim"]["models"][0]
    assert nim["metrics"]["ttft_samples"] == 12
    assert nim["metrics"]["ttft_ms"] == round(
        sum(map(sum, prototype.NIM_LEAF_SAMPLES)) / 12
    )
    assert nim["leaves"][2]["metrics"]["ttft_ms"] is None
    assert nim["leaves"][2]["metrics"]["ttft_samples"] == 0
    assert data["metrics"]["ttft_samples"] == 20
    expected = (
        sum(map(sum, prototype.NIM_LEAF_SAMPLES))
        + sum(map(sum, prototype.PG_LEAF_SAMPLES))
    ) / 20
    assert data["metrics"]["ttft_ms"] == round(expected)


def test_ttft_time_series_is_weighted_and_omits_empty_samples(page: str) -> None:
    assert prototype.ttft_series([], [100, 104], 300) == []
    points = prototype.combine_series([
        [[100, 500, 1]], [[100, 1000, 3], [104, 800, 2]],
    ])
    assert points == [[100, 875, 4], [104, 800, 2]]
    match = re.search(r"const mockWindows = (\{.*?\});\nconst state", page, re.S)
    assert match
    data = json.loads(match.group(1))["300"]
    by_id = {provider["id"]: provider for provider in data["providers"]}
    empty = by_id["nim"]["models"][0]["leaves"][2]
    assert empty["series"]["ttft"] == []
    global_series = data["metrics"]["series"]["ttft"]
    assert sum(point[2] for point in global_series) == 20
    mean = sum(point[1] * point[2] for point in global_series) / 20
    assert round(mean) == data["metrics"]["ttft_ms"]
    assert len(global_series) < len(data["metrics"]["series"]["tps"])
    assert all(point[2] > 0 for point in global_series)
    tps = data["metrics"]["series"]["tps"]
    assert any(point[1] > 0 for point in tps)
    assert data["metrics"]["tps_window"] == round(
        sum(point[1] for point in tps) / len(tps), 3
    )
    nim_model = by_id["nim"]["models"][0]
    assert nim_model["metrics"]["tps_window"] > 0


def test_prototype_is_offline_and_preserves_table_shape(page: str) -> None:
    assert "fetch(" not in page
    assert "setInterval(" not in page
    assert "prototype-banner" in page
    assert "紫色折线 = TTFT（右轴 ms）" in page
    assert page.count("TTFT 检测") >= 1
    assert "TTFT 实测" not in page
    assert 'colspan="11"' in page
    assert 'colspan="12"' not in page
    assert "setText(cells[11], values[11])" not in page
    assert 'drawTtftSpark(cells[9].querySelector("canvas.spark")' in page
    assert 'data-right-axis", "TTFT ms"' in page
    assert 'chartType: "ttftCombo"' in page
    assert 'c.lines || [{name: "TPS"' in page
    assert 'p[1] != null && p[0] >= chartStart' in page
    assert "drawTtftCombo(cv, lines, c.ttftPoints || [], opts)" in page
    assert "每秒自动刷新 · 点击账号行" not in page
    script = re.search(r"<script>(.*)</script>", page, re.S)
    assert script
    result = subprocess.run(
        ["node", "--check", "-"], input=script.group(1), text=True,
        capture_output=True, check=False,
    )
    assert result.returncode == 0, result.stderr
