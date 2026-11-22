#!/usr/bin/env python3
"""Build a standalone TTFT dashboard prototype from a captured 8010 page.

The output has no upstream/API dependency: the current dashboard layout comes
from a local capture. TPS and TTFT series are explicitly synthetic so both axes
can be compared; the live 8010 dashboard and its source are never changed.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUTPUT = ROOT / "reports" / "ttft-prototype" / "index.html"

# One number is one synthetic completed stream. Aggregation is deliberately
# weighted by sample count, not by tokens, requests, or an average of averages.
NIM_LEAF_SAMPLES = [
    [438, 512, 604],
    [736, 821],
    [],
    [1150, 1290, 1412, 1560],
    [682],
    [],
    [1870, 2040],
]
PG_LEAF_SAMPLES = [
    [890, 1040, 1180],
    [720, 835, 910],
    [],
    [1490, 1710],
]
SYNTHETIC_PROBE_MS = {"nim": 448, "playground": 892}
WINDOW_FACTORS = {
    1: 1.12, 10: 1.08, 60: 1.03, 300: 1.0, 600: 0.98, 1800: 0.96,
    3600: 0.94, 7200: 0.92, 21600: 0.90, 43200: 0.88, 86400: 0.87,
    172800: 0.86,
}


def metrics(samples: list[int], window: int) -> dict:
    factor = WINDOW_FACTORS[window]
    return {
        "ttft_ms": round(sum(samples) / len(samples) * factor) if samples else None,
        "ttft_samples": len(samples),
        "ttft_is_mock": True,
    }


def ttft_series(
    samples: list[int], timestamps: list[float], window: int,
) -> list[list[float]]:
    """Distribute synthetic samples across the captured chart's time grid."""
    if not samples or not timestamps:
        return []
    bucket_count = len(timestamps)
    points = []
    for index, value in enumerate(samples):
        bucket = round(index * (bucket_count - 1) / max(1, len(samples) - 1))
        ts = timestamps[bucket]
        points.append([ts, value * WINDOW_FACTORS[window], 1])
    return points


def combine_series(
    groups: list[list[list[float]]],
) -> list[list[float]]:
    """Aggregate each bucket by sample count; an empty bucket stays empty."""
    buckets: dict[float, list[float]] = {}
    for points in groups:
        for ts, value, count in points:
            bucket = buckets.setdefault(ts, [0.0, 0.0])
            bucket[0] += value * count
            bucket[1] += count
    return [
        [ts, total / count, int(count)]
        for ts, (total, count) in sorted(buckets.items()) if count
    ]


def combine(groups: list[list[int]], window: int) -> dict:
    return metrics([value for group in groups for value in group], window)


def mock_tps_series(
    samples: list[int], timestamps: list[float], window: int,
) -> list[list[float]]:
    """Create a nonzero, time-varying TPS shape that follows completed streams."""
    if not samples or not timestamps:
        return [[ts, 0.0] for ts in timestamps]
    points = []
    for index, ts in enumerate(timestamps):
        progress = index / max(1, len(timestamps) - 1)
        completed = min(len(samples), int(progress * (len(samples) + 1)))
        if completed == 0:
            points.append([ts, 0.0])
        else:
            wave = 1.0 + 0.22 * ((index % 7) - 3) / 3
            points.append([ts, round(completed * 6.0 * wave, 3)])
    return points


def sum_tps_series(
    groups: list[list[list[float]]],
) -> list[list[float]]:
    buckets: dict[float, float] = {}
    for points in groups:
        for ts, value in points:
            buckets[ts] = buckets.get(ts, 0.0) + value
    return [[ts, round(value, 3)] for ts, value in sorted(buckets.items())]


def add_mock_ttft(data: dict) -> dict:
    window = int(data["window"]["seconds"])
    provider_groups: dict[str, list[list[int]]] = {}
    provider_series: dict[str, list[list[list[float]]]] = {}
    timestamps = [point[0] for point in data["metrics"]["series"]["tps"]]
    provider_tps = []
    for provider in data["providers"]:
        groups: list[list[int]] = []
        series_groups = []
        provider_models = []
        for model in provider["models"]:
            samples = (
                NIM_LEAF_SAMPLES if provider["id"] == "nim" else PG_LEAF_SAMPLES
            )
            if len(samples) != len(model["leaves"]):
                raise ValueError("fixture no longer matches the captured topology")
            model_series = []
            model_tps = []
            for leaf, values in zip(model["leaves"], samples, strict=True):
                leaf["metrics"].update(metrics(values, window))
                leaf["series"]["ttft"] = ttft_series(values, timestamps, window)
                leaf["series"]["tps"] = mock_tps_series(values, timestamps, window)
                model_series.append(leaf["series"]["ttft"])
                model_tps.append(leaf["series"]["tps"])
            model["metrics"].update(combine(samples, window))
            model["series"]["ttft"] = combine_series(model_series)
            model["series"]["tps"] = sum_tps_series(model_tps)
            provider_tps.append(model["series"]["tps"])
            # Replace the captured probe only for this static, reproducible demo.
            model["probe"]["ttft_ms"] = SYNTHETIC_PROBE_MS[provider["id"]]
            model["probe"]["checked_age_s"] = 12
            model["probe"]["stale"] = False
            groups.extend(samples)
            series_groups.extend(model_series)
            provider_models.append(model)
        provider["metrics"].update(combine(groups, window))
        provider["metrics"].setdefault("series", {})["tps"] = sum_tps_series(
            [model["series"]["tps"] for model in provider["models"]]
        )
        provider_models.append({"series": provider["metrics"].setdefault("series", {})})
        provider_groups[provider["id"]] = groups
        provider_series[provider["id"]] = series_groups
        for item in provider_models:
            item.setdefault("series", {})["ttft"] = combine_series(series_groups)
    all_tps = [
        leaf["series"]["tps"]
        for provider in data["providers"]
        for model in provider["models"] for leaf in model["leaves"]
    ]
    for provider in data["providers"]:
        for model in provider["models"]:
            model_tps = model["series"]["tps"]
            model["metrics"]["tps_window"] = round(
                sum(point[1] for point in model_tps) / len(model_tps), 3
            )
            for leaf in model["leaves"]:
                leaf_tps = leaf["series"]["tps"]
                leaf["metrics"]["tps_window"] = round(
                    sum(point[1] for point in leaf_tps) / len(leaf_tps), 3
                )
        provider_tps = provider["metrics"]["series"]["tps"]
        provider["metrics"]["tps_window"] = round(
            sum(point[1] for point in provider_tps) / len(provider_tps), 3
        )
    data["metrics"].update(
        combine(
            [sample for groups in provider_groups.values() for sample in groups],
            window,
        )
    )
    data["metrics"]["series"]["ttft"] = combine_series([
        point for groups in provider_series.values() for point in groups
    ])
    data["metrics"]["series"]["tps"] = sum_tps_series(all_tps)
    data["metrics"]["tps_window"] = round(
        sum(point[1] for point in data["metrics"]["series"]["tps"])
        / len(data["metrics"]["series"]["tps"]), 3
    )
    data["prototype"] = {"ttft_is_mock": True, "tps_is_mock": True}
    return data


def replace_exact(html: str, old: str, new: str) -> str:
    if html.count(old) != 1:
        raise ValueError(f"expected one source fragment, found {html.count(old)}")
    return html.replace(old, new)


def build(html: str, captured: dict) -> str:
    html = replace_exact(
        html, "<title>NIM instances — live TPS</title>",
        "<title>TTFT 数据口径原型 · 独立演示</title>",
    )
    html = replace_exact(
        html, "</style>",
        """
  /* TTFT prototype additions; production dashboard CSS is not modified. */
  .prototype-banner { display: flex; align-items: center; justify-content: space-between;
                      gap: 12px; margin: 0 0 14px; padding: 10px 14px;
                      border: 1px solid #9e6a03; border-radius: 8px;
                      background: #211a0c; color: #e3b341; font-size: 13px; }
  .prototype-banner strong { color: #f0d17a; }
  .prototype-banner .sub { color: #b5a177; font-size: 12px; }
  .prototype-banner a { color: #79c0ff; white-space: nowrap; }
  .ttft-value { color: #d2a8ff !important; }
  .spark.combo { width: 190px; height: 48px; display: block; }
  .account-table { min-width: 1130px; }
  .trend-legend { display: inline-block; width: 12px; height: 3px;
                  vertical-align: middle; margin: 0 4px 2px 0; }
  .prototype-definition { margin-top: 14px; padding: 12px 16px; border-left: 3px solid #8957e5;
                          background: #10161f; color: #8b949e; font-size: 12px; }
  .prototype-definition strong { color: #c9d1d9; }
  .prototype-definition code { font-size: 11px; }
  .prototype-badge { display: inline-block; margin-left: 4px; color: #b5a177; font-size: 10px; }
  @media (max-width: 650px) {
    .prototype-banner { align-items: flex-start; flex-direction: column; }
  }
</style>""",
    )
    html = replace_exact(
        html,
        "<main>\n  <div id=\"overview\"",
        """<main>
  <aside class="prototype-banner" aria-label="原型说明">
    <div><strong>TTFT 数据口径原型 · 模拟数据</strong><br>
      <span class="sub">TPS 与 TTFT 趋势均为模拟数据；非趋势数值取自页面快照。不连接、不修改 8010。</span><br>
      <span class="sub">柱 = TPS（左轴 tokens/s） · <span class="ttft-value">紫色折线 = TTFT（右轴 ms / s）</span> · 探针仍单独列出</span></div>
    <span>worktree <strong>ttft-metrics</strong> · <a href="#ttft-definition">查看口径</a></span>
  </aside>
  <div id="overview\"""",
    )
    html = replace_exact(
        html,
        "<th>TTFT<br><span class=\"sub\">ms</span></th>",
        "<th>TTFT 检测<br><span class=\"sub\">上次采样 · ms / s</span></th>",
    )
    html = replace_exact(
        html,
        "<th>TPS 趋势 · <span data-window-label>5min</span></th>",
        """<th>TPS + TTFT 趋势 · <span data-window-label>5min</span><br>
          <span class="sub">左 tokens/s · 右 ms / s</span></th>""",
    )
    html = replace_exact(
        html, "<main>\n  <aside class=\"prototype-banner\"",
        "<main id=\"main-content\">\n  <aside class=\"prototype-banner\"",
    )
    html = replace_exact(
        html, "<footer>每秒自动刷新 · 点击账号行可展开该账号的完整指标 · 点击节点名称查看技术详情</footer>",
        """<section class="prototype-definition" id="ttft-definition">
    <strong>拟采用口径：</strong>从服务接收请求到首个有效 token（content / reasoning / tool call），单位 ms。
    仅统计正常完成的流式请求，按请求完成时间进入窗口；非流式、探测、失败及取消请求不纳入。
    节点 / 账号 → 模型 → 提供者 → 全局均按样本数加权，无样本不画线、不补零。
    <strong>本页面全部 TPS 与 TTFT 趋势均为模拟值。</strong>Playground 在 wrapper 侧测量，NIM 在 router 侧测量，不代表端到端客户端时延。
  </section>
</main>
<footer>静态原型 · 不自动刷新 · 点击账号行可展开指标 · 当前 8010 页面保持不变</footer>""",
    )
    # Remove the original closing main immediately before the replaced footer.
    html = replace_exact(
        html, "  </div>\n</main>\n<section class=\"prototype-definition\"",
        "  </div>\n<section class=\"prototype-definition\"",
    )
    html = replace_exact(
        html, "const fmtPct = v => v == null ? \"–\" : (100 * v).toFixed(1) + \"%\";",
        """const fmtPct = v => v == null ? "–" : (100 * v).toFixed(1) + "%";
const fmtTtft = m => !m || m.ttft_ms == null ? "–" : fmtTtftMs(m.ttft_ms);
const fmtTtftSamples = m => !m || !m.ttft_samples ? "无样本" : `${m.ttft_samples} 条成功流式`;""",
    )
    html = replace_exact(
        html, "const state = {", "const mockWindows = __MOCK_WINDOWS__;\nconst state = {",
    )
    for builder in ("nimCells(m, level) {", "pgCells(m, level) {"):
        start = html.index("function " + builder)
        end = html.index("\n}", start)
        block = html[start:end]
        block = replace_exact(
            block,
            'points: (m.series || {}).tps, color: BLUE, chartLabel: `${trendLabel()} · 桶内输出 Tokens / 桶秒数`',
            '''points: (m.series || {}).tps, color: BLUE, chartType: "ttftCombo",
     ttftPoints: (m.series || {}).ttft,
     legend: legendHTML([[BLUE, "TPS · 左轴 tokens/s"], ["#d2a8ff", "TTFT · 右轴 ms / s"]]),
     chartLabel: `${trendLabel()} · 柱：TPS · 紫线：TTFT（按样本数加权，无样本不补零）`''',
        )
        html = html[:start] + block + html[end:]
    html = replace_exact(
        html,
        '  drawSpark(cells[9].querySelector("canvas.spark"), ((leaf.series || {}).tps || []).map(p => p[1]));',
        '  drawTtftSpark(cells[9].querySelector("canvas.spark"), (leaf.series || {}).tps, (leaf.series || {}).ttft, leaf.metrics);',
    )
    html = replace_exact(
        html,
        '  drawSpark(\n    tr.querySelector("canvas.spark"),\n    ((m.series || {}).tps || []).map(point => point[1]),\n  );',
        '  drawTtftSpark(tr.querySelector("canvas.spark"), (m.series || {}).tps, (m.series || {}).ttft, metrics);',
    )
    html = html.replace(
        '<td><canvas class="spark" width="140" height="34"></canvas></td>',
        '<td><canvas class="spark combo" width="190" height="48" role="img" aria-label="TPS 柱状图与 TTFT 折线组合图"></canvas></td>',
    )
    html = replace_exact(
        html,
        '  const legend = legendHTML([[NIM_COLOR, "NIM API"], [PG_COLOR, "Playground"]]);',
        '  const legend = legendHTML([[NIM_COLOR, "NIM TPS · 左轴"], [PG_COLOR, "Playground TPS · 左轴"], ["#d2a8ff", "TTFT · 右轴 ms / s"]]);',
    )
    html = replace_exact(
        html,
        '    {label: `TPS · ${windowLabel()}`, value: cellHeadline("tps", g, nim, pg), sub: "全局 / NIM API / Playground",\n     lines: lines("tps"), legend,\n     chartLabel: `${trendLabel()} · 桶内输出 Tokens / 桶秒数`},',
        '''    {label: `TPS · ${windowLabel()}`, value: cellHeadline("tps", g, nim, pg), sub: "全局 / NIM API / Playground",
     lines: lines("tps"), legend, chartType: "ttftCombo",
     ttftPoints: [
       {name: "全局 TTFT", values: (g.series || {}).ttft, color: "#d2a8ff", dash: []},
       {name: "NIM TTFT", values: (nim.series || {}).ttft, color: NIM_COLOR, dash: [4, 3]},
       {name: "Playground TTFT", values: (pg.series || {}).ttft, color: PG_COLOR, dash: [4, 3]},
     ],
     chartLabel: `${trendLabel()} · 柱：TPS（左轴）· 线：TTFT（右轴 ms / s，无样本不补零）`},''',
    )
    chart_js = Path(__file__).with_name("ttft_charts.js").read_text()
    html = replace_exact(
        html, "// -- cell builders", chart_js + "\n// -- cell builders",
    )
    html = replace_exact(
        html,
        '    if (c.chartType === "line") drawLines(cv, lines, opts);\n    else drawStackedBars(cv, lines, opts);',
        '''    if (c.chartType === "ttftCombo") {
      drawTtftCombo(cv, lines, c.ttftPoints || [], opts);
    } else if (c.chartType === "line") drawLines(cv, lines, opts);
    else drawStackedBars(cv, lines, opts);''',
    )
    html = replace_exact(
        html,
        '''    const lines = (c.lines || [{values: c.points || [], color: c.color}])
      .map(l => ({...l, values: (l.values || []).filter(p =>
                  p[1] != null && p[0] >= chartStart && p[0] < chartStart + windowSeconds()),
                  alwaysVisible: c.allowSingle}));''',
        '''    const lines = (c.lines || [{name: "TPS", values: c.points || [], color: c.color || BLUE}])
      .map(l => ({...l, values: (l.values || []).filter(p =>
                  p[1] != null && p[0] >= chartStart && p[0] < chartStart + windowSeconds()),
                  alwaysVisible: c.allowSingle}));''',
    )
    html = replace_exact(
        html,
        '    cv.classList.toggle("is-empty", !lines.some(l => l.values.length >= enough));',
        '''    const comboHasPoints = c.chartType === "ttftCombo" && (
      lines.some(l => l.values.length) ||
      (c.ttftPoints || []).some(series => (series.values || []).some(p =>
        p[0] >= chartStart && p[0] < chartStart + windowSeconds())));
    cv.classList.toggle("is-empty", c.chartType === "ttftCombo"
      ? !comboHasPoints : !lines.some(l => l.values.length >= enough));''',
    )
    html = replace_exact(
        html,
        '    const chartType = c.chartType === "line" ? "折线图"',
        '    const chartType = c.chartType === "ttftCombo" ? "TPS 柱状图 + TTFT 右轴折线图"\n      : c.chartType === "line" ? "折线图"',
    )
    # No network, timers, production navigation, or client storage in the demo.
    start = html.index("// -- main loop")
    html = html[:start] + """// -- standalone prototype ---------------------------------------------------
// The captured dashboard's fetch loop is intentionally not included.
document.addEventListener("click", event => {
  const link = event.target.closest && event.target.closest('a[href^="/"]');
  if (link) { event.preventDefault(); return; }
});
let selectedWindow = DEFAULT_WINDOW_S;
function renderPrototype() {
  DATA = mockWindows[selectedWindow];
  update(DATA);
}
document.getElementById("window-selector").addEventListener("change", event => {
  selectedWindow = Number(event.target.value);
  renderPrototype();
});
renderPrototype();
</script>
</body>
</html>
"""
    html = html.replace("__MOCK_WINDOWS__", json.dumps({
        str(window): add_mock_ttft(json.loads(json.dumps(captured)) | {
            "window": captured["window"] | {
                "seconds": window,
                "bucket_s": max(1, (window + 95) // 96),
                "label": {1: "1s", 10: "10s", 60: "60s", 300: "5min", 600: "10min",
                          1800: "30min", 3600: "1h", 7200: "2h", 21600: "6h",
                          43200: "12h", 86400: "24h", 172800: "48h"}[window],
            }
        }) for window in WINDOW_FACTORS
    }, ensure_ascii=False, separators=(",", ":")))
    if "fetch(" in html or "setInterval(" in html:
        raise ValueError("prototype must not retain live polling")
    if "TTFT 实测" in html:
        raise ValueError("standalone TTFT displays must not remain")
    return html


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--capture", type=Path, required=True)
    parser.add_argument("--stats", type=Path, required=True)
    args = parser.parse_args()
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT.write_text(build(
        args.capture.read_text(), json.loads(args.stats.read_text())
    ))
    print(OUTPUT)


if __name__ == "__main__":
    main()
