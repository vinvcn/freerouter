#!/usr/bin/env python3
"""Render an offline, evidence-first Markdown report for a race benchmark run."""

from __future__ import annotations

import argparse
from collections import Counter
from collections.abc import Iterator, Mapping
import json
import math
from pathlib import Path
import shlex
import sys
from typing import Any

MISSING = "—"
EXPERIMENT_NAMES = {"benefit": "配对收益", "stability": "稳定性"}
COUNTER_LABELS = {
    "attempts_total": "尝试数",
    "winner_selected_total": "选中 winner",
    "losers_cancelled_total": "取消 loser",
    "headers_errors_total": "响应头错误",
    "routes_total": "路由数",
    "queue_waits_total": "排队等待数",
}
NODE_COUNTERS = (
    "attempts_total",
    "wins_total",
    "cancelled_total",
    "headers_errors_total",
)
ERROR_LABELS = {
    "sse_protocol": "SSE 协议错误",
    "rate_limit": "限流",
    "authentication": "认证/授权",
    "timeout": "超时",
    "cancelled": "取消",
    "connection": "连接",
    "client_error": "客户端错误",
    "server_error": "服务端错误",
    "other_error": "其他错误",
    "non_200": "其他非 200",
    "incomplete": "响应未完成",
    "missing_ttft": "缺少 TTFT",
}


def _mapping(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _get(value: Any, *keys: str) -> Any:
    current = value
    for key in keys:
        if not isinstance(current, Mapping):
            return None
        current = current.get(key)
    return current


def _number(value: Any) -> float | int | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return value if math.isfinite(value) else None


def _integer(value: Any) -> int | None:
    number = _number(value)
    return int(number) if number is not None else None


def _text(value: Any) -> str:
    if value is None or value == "":
        return MISSING
    return str(value).replace("|", "\\|").replace("\n", "<br>")


def _fixed(value: Any, digits: int) -> str:
    number = _number(value)
    return MISSING if number is None else f"{number:.{digits}f}"


def _exact_integer(value: Any) -> str:
    number = _number(value)
    if number is None:
        return MISSING
    return str(int(number)) if float(number).is_integer() else str(number)


def _percent(numerator: Any, denominator: Any) -> str:
    top, bottom = _number(numerator), _number(denominator)
    if top is None or bottom is None or bottom == 0:
        return MISSING
    return f"{100.0 * top / bottom:.1f}%"


def _ci(metric: Any) -> str:
    low, high = _get(metric, "ci95_low"), _get(metric, "ci95_high")
    if _number(low) is None or _number(high) is None:
        return MISSING
    return f"[{_fixed(low, 3)}, {_fixed(high, 3)}]"


def _table(headers: list[str], rows: list[list[str]]) -> str:
    if not rows:
        return ""
    lines = [
        "| " + " | ".join(headers) + " |",
        "| " + " | ".join("---" for _ in headers) + " |",
    ]
    lines.extend("| " + " | ".join(row) + " |" for row in rows)
    return "\n".join(lines)


def _load_json(path: Path) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except OSError as exc:
        raise ValueError(f"无法读取必需文件 {path}: {exc}") from exc
    except json.JSONDecodeError as exc:
        raise ValueError(f"JSON 文件无效 {path}: {exc}") from exc
    if not isinstance(value, dict):
        raise ValueError(f"JSON 顶层必须是对象: {path}")
    return value


def _jsonl(path: Path) -> Iterator[dict[str, Any]]:
    try:
        with path.open(encoding="utf-8") as stream:
            for line_number, line in enumerate(stream, 1):
                if not line.strip():
                    continue
                try:
                    value = json.loads(line)
                except json.JSONDecodeError as exc:
                    raise ValueError(f"JSONL 无效 {path}:{line_number}: {exc}") from exc
                if isinstance(value, dict):
                    yield value
    except OSError as exc:
        raise ValueError(f"无法读取可选文件 {path}: {exc}") from exc


def _expected_cells(config: Mapping[str, Any]) -> tuple[set[str], set[str]]:
    concurrency = _integer(config.get("benefit_concurrency"))
    blocks = _integer(config.get("benefit_blocks"))
    reps = _integer(config.get("stability_reps"))
    concurrencies = config.get("concurrencies")
    lanes = config.get("lanes")
    if not all(
        value is not None and value > 0 for value in (concurrency, blocks, reps)
    ) or not isinstance(concurrencies, list) or not isinstance(lanes, list):
        return set(), set()
    benefit = {
        f"benefit-c{concurrency}-b{block:02d}-p{phase}-n{lane}"
        for block in range(1, blocks + 1)
        for phase, lane in enumerate((1, 2, 3, 4, 5, 1))
    }
    stability = {
        f"stability-c{current}-n{lane}-r{rep:02d}"
        for current in concurrencies
        for lane in lanes
        for rep in range(1, reps + 1)
    }
    return benefit, stability


def _error_code(record: Mapping[str, Any]) -> str:
    body = record.get("error_body")
    parsed: Any = None
    if isinstance(body, str):
        try:
            parsed = json.loads(body)
        except json.JSONDecodeError:
            parsed = None
    elif isinstance(body, Mapping):
        parsed = body
    code = _get(parsed, "error", "code")
    if code:
        return str(code)
    if isinstance(body, str):
        for known in ("upstream_capacity", "upstream_timeout"):
            if known in body:
                return known
    return MISSING


def _scan_requests(
    path: Path, committed: set[str], attempts: Mapping[str, str]
) -> tuple[dict[str, int], Counter[tuple[str, str, str]]]:
    counts = {"records": 0, "committed": 0}
    failures: Counter[tuple[str, str, str]] = Counter()
    if not path.is_file():
        return counts, failures
    for record in _jsonl(path):
        if record.get("record_type") != "request":
            continue
        counts["records"] += 1
        cell_id = str(record.get("cell_id"))
        if cell_id not in committed or str(record.get("attempt_id") or "legacy") != attempts.get(cell_id, "legacy"):
            continue
        counts["committed"] += 1
        if record.get("status") == 200:
            continue
        failures[(
            str(record.get("experiment") or MISSING),
            _exact_integer(record.get("status")),
            _error_code(record),
        )] += 1
    return counts, failures


def _scan_events(path: Path) -> dict[str, Any]:
    summary: dict[str, Any] = {"count": 0, "last_event": None, "last_ts": None}
    if not path.is_file():
        return summary
    for record in _jsonl(path):
        summary["count"] += 1
        summary["last_event"] = record.get("event")
        summary["last_ts"] = record.get("ts")
    return summary


def _main_matrix(config: Mapping[str, Any]) -> bool:
    return config.get("schema_version") == 2 and _integer(config.get("main_requests_per_lane")) is not None


def _expected_main_cells(config: Mapping[str, Any]) -> set[str]:
    total = _integer(config.get("main_requests_per_lane"))
    lanes = config.get("lanes")
    if total is None or total <= 0 or not isinstance(lanes, list):
        return set()
    return {
        f"main-c3-n{lane}-start{start:04d}"
        for lane in lanes
        for start in range(1, total + 1, 3)
    }


def _pressure_only(config: Mapping[str, Any]) -> bool:
    return _main_matrix(config) and bool(config.get("pressure_only"))


def _expected_pressure_cells(config: Mapping[str, Any]) -> set[str]:
    total = _integer(config.get("pressure_requests_per_lane"))
    concurrencies = config.get("pressure_concurrencies")
    lanes = config.get("lanes")
    if total is None or total <= 0 or not isinstance(concurrencies, list) or not isinstance(lanes, list):
        return set()
    return {
        f"pressure-c{concurrency}-c{concurrency}-n{lane}-start{start:04d}"
        for concurrency in concurrencies
        for lane in lanes
        for start in range(1, total + 1, concurrency)
    }


def _progress_section(
    config: Mapping[str, Any],
    checkpoint: Mapping[str, Any],
    analysis: Mapping[str, Any],
    root: Path,
) -> tuple[list[str], bool]:
    committed = {str(cell) for cell in checkpoint.get("completed_cells") or []}
    attempts = {
        str(cell): str(attempt) for cell, attempt in _mapping(checkpoint.get("committed_attempts")).items()
    }
    export = _mapping(analysis.get("export"))
    analysis_matches = (
        export.get("checkpoint_updated_at") == checkpoint.get("updated_at")
        and export.get("committed_attempts") == attempts
    )
    main = _main_matrix(config)
    pressure_only = _pressure_only(config)
    expected_main = _expected_main_cells(config) if main else set()
    expected_pressure = _expected_pressure_cells(config) if pressure_only else set()
    expected_benefit, expected_stability = (set(), set()) if main else _expected_cells(config)
    main_done = len(committed & expected_main)
    pressure_done = len(committed & expected_pressure)
    benefit_done = len(committed & expected_benefit)
    stability_done = len(committed & expected_stability)
    expected_total = len(expected_main) + len(expected_pressure) + len(expected_benefit) + len(expected_stability)
    expected_cells = expected_main | expected_pressure | expected_benefit | expected_stability
    events = _scan_events(root / "events.jsonl")
    finished = events.get("last_event") == "benchmark_finished"
    complete = bool(expected_total) and expected_cells <= committed and (finished if main else True)
    errors = [_get(analysis, "overall", name, "error_count") for name in EXPERIMENT_NAMES]
    has_errors = any((_number(value) or 0) > 0 for value in errors)

    if not analysis_matches:
        verdict = "**STALE_ANALYSIS**。分析与 checkpoint 不一致；重新导出后才可作最终判定。"
    elif not complete:
        verdict = (
            "**RUNNING**。计划单元尚未全部提交；以下仅为中间观测，"
            "不作最终性能结论。"
        )
    elif has_errors:
        total_errors = sum(_integer(value) or 0 for value in errors)
        verdict = (
            f"**COMPLETE_WITH_ERRORS**。全部 {expected_total} 个计划单元已提交，"
            f"但分析中有 {total_errors} 个错误；不得宣称验收成功。"
        )
    else:
        verdict = (
            f"**COMPLETE**。全部 {expected_total} 个计划单元已提交；"
            "是否获益仍须依据下表的配对区间与限制判断。"
        )

    lines = ["## 1. 判定与进度", "", verdict, ""]
    progress_rows = []
    if pressure_only:
        progress_rows.append(["压力切片（C1/C5/C10 × disabled/N2/3/4/5）", f"{pressure_done} / {len(expected_pressure)}"])
    elif main:
        progress_rows.append(["主矩阵（disabled + N2/3/4/5）", f"{main_done} / {len(expected_main)}"])
    else:
        progress_rows.extend([
            [
                "配对收益",
                f"{benefit_done} / {len(expected_benefit)}" if expected_benefit else MISSING,
            ],
            [
                "稳定性",
                f"{stability_done} / {len(expected_stability)}" if expected_stability else MISSING,
            ],
        ])
    progress_rows.extend([
        ["检查点更新时间", _text(checkpoint.get("updated_at"))],
        ["checkpoint 唯一已提交单元", _exact_integer(len(committed))],
    ])
    if export:
        progress_rows.extend([
            ["分析导出：请求记录", _exact_integer(export.get("request_records"))],
            ["分析导出：成本记录", _exact_integer(export.get("cost_records"))],
            ["分析导出：指标快照", _exact_integer(export.get("snapshots"))],
        ])
    lines.extend([_table(["证据", "值"], progress_rows), ""])

    request_counts, _ = _scan_requests(root / "requests.jsonl", committed, attempts)
    if (root / "requests.jsonl").is_file():
        lines.append(
            "原始 `requests.jsonl`：request 记录 "
            f"{request_counts['records']} 条，其中属于已提交单元 "
            f"{request_counts['committed']} 条；未提交记录不进入分析与失败分类。"
        )
    else:
        lines.append("原始 `requests.jsonl`：—（未提供，无法给出原始记录计数与错误码细分）。")
    if (root / "events.jsonl").is_file():
        events = _scan_events(root / "events.jsonl")
        lines.append(
            f"原始 `events.jsonl`：{events['count']} 个事件；最后事件 "
            f"`{_text(events['last_event'])}`，时间 {_text(events['last_ts'])}。"
        )
    else:
        lines.append("原始 `events.jsonl`：—（未提供）。")
    lines.extend([
        "",
        "以上原始文件计数是报告生成时的读数；各统计表来自调用时读取的 `analysis.json`。"
        "若运行仍在继续，二者的采集时刻可能不同，不应据此推断差异原因。",
        "",
    ])
    return lines, complete


def _environment_section(
    config: Mapping[str, Any], environment: Mapping[str, Any]
) -> list[str]:
    health = _mapping(environment.get("health"))
    rows = [
        ["运行创建时间", _text(config.get("created_at"))],
        ["环境采集时间", _text(environment.get("captured_at"))],
        ["模型 / router", _text(config.get("model") or health.get("router"))],
        ["隔离服务 base URL", _text(environment.get("base_url"))],
        ["生产指标 URL", _text(environment.get("production_metrics_url"))],
        ["健康检查实例数", _exact_integer(health.get("instance_count"))],
        ["非活跃实例数", _exact_integer(health.get("inactive_instance_count"))],
        ["健康检查 proxy", _text(health.get("proxy"))],
        ["max_tokens", _exact_integer(config.get("max_tokens"))],
        ["单请求超时（秒）", _fixed(config.get("request_timeout_s"), 1)],
        ["scope / admission / canary", " / ".join([
            _text(config.get("scope")), _text(config.get("admission")), _text(config.get("canary")),
        ])],
        *([["压力切片并发 / 每 lane 请求", " / ".join([
            _text(config.get("pressure_concurrencies")),
            _exact_integer(config.get("pressure_requests_per_lane")),
        ])], ["独立提交 waves（C1 / C5 / C10）", "30 / 6 / 3"]] if _pressure_only(config) else [
            ["主矩阵并发 / 每 lane 请求", " / ".join([
                _exact_integer(config.get("main_concurrency")), _exact_integer(config.get("main_requests_per_lane")),
            ])],
        ] if _main_matrix(config) else []),
        *([] if _pressure_only(config) else [
            ["配对并发", _exact_integer(config.get("benefit_concurrency"))],
            ["配对 block 数", _exact_integer(config.get("benefit_blocks"))],
            ["稳定性每单元重复数", _exact_integer(config.get("stability_reps"))],
            ["稳定性并发梯度", _text(config.get("concurrencies"))],
        ]),
        ["lane 梯度", _text(config.get("lanes"))],
        ["外部 in-flight 限制", _exact_integer(config.get("external_limit"))],
        ["queue limit", _exact_integer(config.get("queue_limit"))],
        ["固定 prompt", _text(config.get("prompt"))],
    ]
    return [
        "## 2. 环境与固定请求配置",
        "",
        _table(["项目", "文件中的值"], rows),
        "",
        "环境是运行开始时的快照，不代表后续每个单元都处于相同上游状态。",
        "",
    ]


def _benefit_section(analysis: Mapping[str, Any], *, pressure_only: bool = False) -> list[str]:
    if pressure_only:
        return [
            "## 3. 配对收益：压力切片不适用",
            "",
            "本目录按设计只执行 `pressure-only`；原始请求保持 `experiment=stability`，"
            "没有 main/benefit 配对，因此不生成收益比值、配对时间差或 bootstrap CI。"
            "压力切片用于观察各并发和 lane 配置的分布、失败与成本，不支持因果收益或 SLA 结论。",
            "",
        ]
    contrasts = analysis.get("benefit_contrasts")
    rows = []
    for contrast in contrasts if isinstance(contrasts, list) else []:
        ttft, total = _mapping(contrast.get("ttft")), _mapping(contrast.get("total"))
        rows.append([
            _exact_integer(contrast.get("concurrency")),
            _exact_integer(contrast.get("lanes")),
            _fixed(ttft.get("geometric_mean_ratio"), 3),
            _ci(ttft),
            _exact_integer(ttft.get("pair_count")),
            _fixed(ttft.get("median_paired_delta_ms"), 1),
            _fixed(total.get("geometric_mean_ratio"), 3),
            _ci(total),
            _exact_integer(total.get("pair_count")),
            _fixed(total.get("median_paired_delta_ms"), 1),
        ])
    lines = [
        "## 3. 配对 TTFT 与总耗时收益",
        "",
        "比值为 **enabled / disabled**，小于 1 才表示该指标有利于 racing；"
        "时间差为配对中位数（enabled − disabled，ms）。CI 为 95% cluster bootstrap 区间。",
        "",
    ]
    if rows:
        lines.append(_table(
            [
                "并发", "lanes", "TTFT 比值", "TTFT 95% CI", "TTFT 对数",
                "TTFT 时间差", "总耗时比值", "总耗时 95% CI", "总耗时对数",
                "总耗时时间差",
            ],
            rows,
        ))
    else:
        lines.append("配对对比：—（当前分析没有可用对比）。")
    lines.extend([
        "",
        "TTFT 与 total 仅纳入协议成功流；失败仍完整保留在可靠性、错误和成本统计中。"
        "每个单元的原始时间先取中位数，再组成相同 `(concurrency, block, rep)` 的配对；"
        "不同指标的可用对数可不同。区间仅描述已观测 block 的重采样不确定性，"
        "不代表检验具有充分 power，也不覆盖上游模型或工作负载变化。",
        "",
    ])
    return lines


def _stability_section(
    analysis: Mapping[str, Any], *, main: bool = False, pressure_only: bool = False,
) -> list[str]:
    groups = _get(analysis, "groups", "benefit" if main else "stability")
    rows = []
    for group in groups if isinstance(groups, list) else []:
        requests = group.get("request_count")
        successes = group.get("success_count")
        attempts = group.get("attempts_per_client")
        if _number(attempts) is None:
            total_attempts, count = _number(group.get("attempts")), _number(requests)
            if total_attempts is not None and count:
                attempts = total_attempts / count
        rows.append([
            _exact_integer(group.get("concurrency")),
            "disabled" if (main or pressure_only) and group.get("lanes") == 1 else _exact_integer(group.get("lanes")),
            f"{_exact_integer(successes)} / {_exact_integer(requests)}",
            _percent(successes, requests),
            _fixed(_get(group, "ttft_ms", "p50"), 1),
            _fixed(_get(group, "ttft_ms", "p95"), 1),
            _fixed(_get(group, "total_ms", "p50"), 1),
            _fixed(_get(group, "total_ms", "p95"), 1),
            _fixed(attempts, 3),
            _fixed(_get(group, "throughput", "successes_per_s"), 4),
        ])
    title = (
        "## 4. 压力切片分布（C1/C5/C10 × disabled/N2/3/4/5）" if pressure_only
        else "## 4. 主矩阵分布（disabled + N2/3/4/5）" if main
        else "## 4. 稳定性分布"
    )
    lines = [
        title,
        "",
        "主矩阵原始实验名保持 `benefit`；本表直接读取 `groups.benefit`，不改写原始实验分类。" if main else
        "压力切片原始实验名保持 `stability`；本表直接读取 `groups.stability` 的 15 个分组，不改写原始实验分类。" if pressure_only else "",
        "TTFT 与 total 单位均为 ms，仅纳入协议成功流；失败保留在成功率和错误分类中。"
        "吞吐为成功请求数 / 分析所得活动墙钟秒数。"
        "尝试/请求来自成本计数器，不是额外推算的 lane 数。",
        "",
    ]
    if rows:
        lines.append(_table(
            [
                "并发", "配置" if main or pressure_only else "lanes", "成功/请求", "成功率", "TTFT p50", "TTFT p95",
                "TTFT p99", "total p50", "total p95", "total p99", "尝试/请求", "成功吞吐/s",
            ],
            [row[:6] + [
                _fixed(_get(group, "ttft_ms", "p99"), 1),
                *row[6:8],
                _fixed(_get(group, "total_ms", "p99"), 1),
                *row[8:],
            ] for row, group in zip(rows, groups, strict=True)],
        ))
    else:
        lines.append("压力切片分组：—（当前尚无已提交并分析的分组）。" if pressure_only else "主矩阵分组：—（当前尚无已提交并分析的分组）。" if main else "稳定性分组：—（当前尚无已提交并分析的分组）。")
    if pressure_only:
        lines.extend([
            "",
            "独立提交 waves：C1=30、C5=6、C10=3；每 lane 每并发均为 30 个 ended requests。"
            "这些是顺序执行的观察性切片，不是随机对照或 SLA 证明；C10 每 lane 仅 3 个独立 waves，推断尤其弱。",
        ])
    lines.append("")
    return lines


def _cost_section(analysis: Mapping[str, Any], *, pressure_only: bool = False) -> list[str]:
    overall = _mapping(analysis.get("overall"))
    names = {"stability": "压力切片"} if pressure_only else EXPERIMENT_NAMES
    experiments = ("stability",) if pressure_only else EXPERIMENT_NAMES
    lines = ["## 5. 精确成本计数器与节点", ""]
    rows = []
    for experiment in experiments:
        counters = _get(overall, experiment, "counters")
        for name, label in COUNTER_LABELS.items():
            rows.append([
                names[experiment], label, _exact_integer(_get(counters, name)),
            ])
    lines.extend([
        _table(["实验", "计数器", "精确增量"], rows),
        "",
        "计数器来自 cell/phase 成本记录，不能归因到单个并发请求。"
        "容量重试可能使 attempts 大于 `客户端请求数 × lanes`；取消数也不等于上游已节省的 token。",
        "",
    ])
    node_rows = []
    for experiment in experiments:
        nodes = _get(overall, experiment, "nodes")
        for node, counters in nodes.items() if isinstance(nodes, Mapping) else []:
            node_rows.append([
                names[experiment], _text(node),
                *[_exact_integer(_get(counters, name)) for name in NODE_COUNTERS],
            ])
    if node_rows:
        lines.append(_table(
            ["实验", "节点", "attempts", "wins", "cancelled", "headers errors"],
            node_rows,
        ))
    else:
        lines.append("节点计数：—（当前分析没有节点记录）。")
    lines.append("")
    return lines


def _capacity_section(
    analysis: Mapping[str, Any], root: Path, checkpoint: Mapping[str, Any], *,
    main: bool = False, pressure_only: bool = False,
) -> list[str]:
    overall = _mapping(analysis.get("overall"))
    names = {"stability": "压力切片"} if pressure_only else EXPERIMENT_NAMES
    experiments = ("stability",) if pressure_only else EXPERIMENT_NAMES
    lines = ["## 6. 容量、饱和与失败分类", ""]
    capacity_rows = []
    status_rows = []
    for experiment in experiments:
        metrics = _mapping(overall.get(experiment))
        saturation = _mapping(metrics.get("saturation"))
        queue = _mapping(saturation.get("queue"))
        capacity_rows.append([
            names[experiment],
            _fixed(_get(metrics, "external_inflight", "max"), 1),
            _fixed(saturation.get("external_inflight_threshold"), 1),
            _fixed(queue.get("router_queued_max"), 1),
            _fixed(queue.get("wrapper_queue_wait_delta"), 1),
            _exact_integer(saturation.get("non_200_count")),
            _text(saturation.get("external_inflight_saturated")),
            _text(saturation.get("queue_growth")),
        ])
        for status, count in _mapping(metrics.get("status_counts")).items():
            status_rows.append([names[experiment], _text(status), _exact_integer(count)])
    lines.extend([
        _table(
            ["实验", "外部 in-flight max", "饱和阈值", "queued max", "queue wait 增量",
             "非 200", "达到饱和阈值", "queue 增长"],
            capacity_rows,
        ),
        "",
        "### HTTP 状态",
        "",
    ])
    lines.append(_table(["实验", "状态", "请求数"], status_rows) if status_rows else "状态记录：—")
    taxonomy_title = (
        "### 压力切片错误分类（原始 error_body.code）" if pressure_only
        else "### 主矩阵错误分类（原始 error_body.code）" if main
        else "### 稳定性错误分类（分析器）"
    )
    lines.extend(["", taxonomy_title, ""])
    taxonomy = analysis.get("stability_error_taxonomy")
    if main or pressure_only:
        taxonomy = Counter()
        committed = {str(cell) for cell in checkpoint.get("completed_cells") or []}
        attempts = {
            str(cell): str(attempt) for cell, attempt in _mapping(checkpoint.get("committed_attempts")).items()
        }
        _, failures = _scan_requests(root / "requests.jsonl", committed, attempts)
        for (_, _, code), count in failures.items():
            taxonomy[code] += count
    if not isinstance(taxonomy, Mapping):
        taxonomy = _get(overall, "stability", "error_taxonomy")
    taxonomy_rows = [
        [_text(ERROR_LABELS.get(str(category), str(category))), _exact_integer(count)]
        for category, count in _mapping(taxonomy).items()
    ]
    lines.append(_table(["类别", "请求数"], taxonomy_rows) if taxonomy_rows else "分类记录：—")
    lines.extend(["", "### 已提交原始非 200 的 error_body.code", ""])
    committed = {str(cell) for cell in checkpoint.get("completed_cells") or []}
    attempts = {
        str(cell): str(attempt) for cell, attempt in _mapping(checkpoint.get("committed_attempts")).items()
    }
    _, failures = _scan_requests(root / "requests.jsonl", committed, attempts)
    failure_rows = [
        [names.get(experiment, experiment), status, _text(code), str(count)]
        for (experiment, status, code), count in sorted(failures.items())
    ]
    if failure_rows:
        lines.append(_table(["实验", "HTTP 状态", "错误码", "请求数"], failure_rows))
    elif (root / "requests.jsonl").is_file():
        lines.append("已提交原始非 200 错误码记录：—（没有记录）。")
    else:
        lines.append("已提交原始非 200 错误码记录：—（未提供 requests.jsonl）。")
    lines.extend([
        "",
        "`upstream_capacity` 表示上游容量错误，`upstream_timeout` 表示上游超时；"
        "HTTP 503 也可能携带 `upstream_capacity`，不能仅凭状态码归为普通服务端故障。"
        "达到阈值与 queue 增长是观测信号，不是容量的完整因果证明。",
        "",
    ])
    return lines


def _token_section(analysis: Mapping[str, Any], *, pressure_only: bool = False) -> list[str]:
    overall = _mapping(analysis.get("overall"))
    names = {"stability": "压力切片"} if pressure_only else EXPERIMENT_NAMES
    experiments = ("stability",) if pressure_only else EXPERIMENT_NAMES
    rows, aggregate_rows = [], []
    for experiment in experiments:
        metrics = _mapping(overall.get(experiment))
        accounting = _mapping(metrics.get("token_accounting"))
        usage = _mapping(metrics.get("usage"))
        rows.append([
            names[experiment],
            _exact_integer(accounting.get("winner_usage_sample_count")),
            _exact_integer(_get(usage, "prompt_tokens", "sum")),
            _exact_integer(accounting.get("winner_completion_tokens")),
            _exact_integer(_get(usage, "total_tokens", "sum")),
            _text(accounting.get("loser_completion_tokens")),
        ])
        aggregates = _mapping(metrics.get("observed_aggregate_deltas"))
        for source in ("wrapper", "production"):
            values = _get(aggregates, source)
            aggregate_rows.append([
                names[experiment], source,
                _exact_integer(_get(values, "requests_total")),
                _exact_integer(_get(values, "errors_total")),
                _exact_integer(_get(values, "prompt_tokens_total")),
                _exact_integer(_get(values, "completion_tokens_total")),
            ])
    return [
        "## 7. Token 记账与限制",
        "",
        _table(
            ["实验", "winner usage 样本", "winner prompt", "winner completion",
             "winner total", "loser completion"],
            rows,
        ),
        "",
        "winner usage 来自返回流；被取消 loser 的 token 不可单独观测，因此显示 `—`，"
        "不能把取消解释为上游零 token 消耗。",
        "",
        _table(
            ["实验", "聚合来源", "requests 增量", "errors 增量",
             "prompt tokens", "completion tokens"],
            aggregate_rows,
        ),
        "",
        "上述 wrapper / production 增量是共享生产流量的聚合上界或上下文，"
        "包含无关流量，不是对应 lane 的精确 token 归因，也不应与 winner usage 相加。",
        "",
    ]


def _risk_section(
    analysis: Mapping[str, Any], complete: bool, *, pressure_only: bool = False,
) -> list[str]:
    overall = _mapping(analysis.get("overall"))
    errors = {
        name: _integer(_get(overall, name, "error_count")) for name in EXPERIMENT_NAMES
    }
    total_errors = sum(value or 0 for value in errors.values())
    saturated = any(
        _get(overall, name, "saturation", "external_inflight_saturated") is True
        for name in EXPERIMENT_NAMES
    )
    lines = ["## 8. 风险与建议", ""]
    if not complete:
        lines.append("- 运行尚未完成：不作最终性能判定，不据中间 CI 选择或推广 lane 配置。")
    elif total_errors:
        lines.append(
            f"- 已提交全量单元仍有 {total_errors} 个分析错误：先按状态码与 "
            "`error_body.code` 排查容量/超时，再重跑受影响配置；当前不建议验收推广。"
        )
    else:
        contrasts = analysis.get("benefit_contrasts")
        contrasts = contrasts if isinstance(contrasts, list) else []
        supported = sum(
            _number(_get(contrast, metric, "ci95_high")) is not None
            and _get(contrast, metric, "ci95_high") < 1
            for contrast in contrasts
            for metric in ("ttft", "total")
        )
        metric_comparisons = 2 * len(contrasts)
        if contrasts:
            lines.append(
                f"- 完整观测中，{supported}/{metric_comparisons} 个指标对比的 95% CI "
                "上界低于 1。该计数不是因果证明；仅可对相应配置做受控复验与灰度评估，"
                "不能自动外推到其他流量。"
            )
        else:
            lines.append("- 完整运行没有可用配对对比：无法给出 lane 的性能采纳建议。")
    if saturated:
        lines.append("- 至少一个实验达到分析器的外部 in-flight 饱和阈值；容量干扰是现实风险。")
    if pressure_only:
        lines.append(
            "- 压力切片没有配对收益或 CI，不能用于因果、SLA 或推广承诺；"
            "C10 每 lane 仅 3 个独立 waves，分布和吞吐推断尤其弱。"
        )
    lines.extend([
        "- 所有收益都是**非随机化观察结果**；顺序执行、缓存、上游健康及其他生产流量构成共享上游混杂，不能表述为随机因果效应。",
        "- 成本结论受精确计数器粒度与 loser token 不可见限制；容量重试会增加 attempts，最终成本不能只看返回流 winner usage。",
        "- 本压力报告不生成 CI；已观测分布受共享上游、准入等待和独立 waves 数限制，C10 不能外推为稳定 SLA。" if pressure_only else "- bootstrap CI 只反映已观测 block 的重采样波动，不意味着样本量或统计 power 已充分；建议复验时保留相同固定请求与完整错误分类。",
        "",
    ])
    return lines


def _reproduction_section(
    root: Path, config: Mapping[str, Any], environment: Mapping[str, Any], analysis: Mapping[str, Any]
) -> list[str]:
    run_command = [
        "python3", "-m", "scripts.race_benchmark",
        "--output", str(root),
        "--base-url", str(environment.get("base_url") or ""),
        "--production-url", str(environment.get("production_metrics_url") or ""),
        "--max-tokens", _exact_integer(config.get("max_tokens")),
        "--request-timeout", _fixed(config.get("request_timeout_s"), 1),
    ]
    if _main_matrix(config):
        run_command.extend([
            "--scope", str(config.get("scope") or "canary"),
        ])
        if _pressure_only(config):
            run_command.extend([
                "--pressure-only", "--pressure-requests",
                _exact_integer(config.get("pressure_requests_per_lane")),
            ])
        else:
            run_command.extend([
                "--main-requests", _exact_integer(config.get("main_requests_per_lane")),
            ])
        if not config.get("canary", True):
            run_command.append("--no-canary")
    else:
        run_command.extend([
            "--benefit-concurrency", _exact_integer(config.get("benefit_concurrency")),
            "--benefit-blocks", _exact_integer(config.get("benefit_blocks")),
            "--stability-reps", _exact_integer(config.get("stability_reps")),
        ])
    run_command.extend([
        "--external-limit", _exact_integer(config.get("external_limit")),
        "--queue-limit", _exact_integer(config.get("queue_limit")),
    ])
    analysis_command = [
        "python3", "-m", "scripts.race_benchmark_report", str(root),
        "--bootstrap-samples", _exact_integer(analysis.get("bootstrap_samples")),
        "--seed", _exact_integer(analysis.get("seed")),
    ]
    render_command = ["python3", "-m", "scripts.race_benchmark_render", str(root)]
    commands = "\n".join(shlex.join(command) for command in (
        run_command, analysis_command, render_command,
    ))
    return [
        "## 9. 复现命令",
        "",
        "在仓库根目录执行。第一条命令可断点续跑；报告生成只读取离线文件，不发流量。",
        "",
        "```bash",
        commands,
        "```",
        "",
    ]


def render_report(
    root: Path,
    config: Mapping[str, Any],
    checkpoint: Mapping[str, Any],
    analysis: Mapping[str, Any],
    environment: Mapping[str, Any],
) -> tuple[str, bool]:
    progress, complete = _progress_section(config, checkpoint, analysis, root)
    main = _main_matrix(config) and not _pressure_only(config)
    pressure_only = _pressure_only(config)
    sections = [
        ["# Playground Race Benchmark 证据报告", ""],
        progress,
        _environment_section(config, environment),
        _benefit_section(analysis, pressure_only=pressure_only),
        _stability_section(analysis, main=main, pressure_only=pressure_only),
        _cost_section(analysis, pressure_only=pressure_only),
        _capacity_section(analysis, root, checkpoint, main=main, pressure_only=pressure_only),
        _token_section(analysis, pressure_only=pressure_only),
        _risk_section(analysis, complete, pressure_only=pressure_only),
        _reproduction_section(root, config, environment, analysis),
    ]
    return "\n".join(line for section in sections for line in section), complete


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path, help="benchmark report directory")
    args = parser.parse_args(argv)
    root = args.root.expanduser().resolve()
    if not root.is_dir():
        parser.error(f"报告目录不存在或不是目录: {root}")
    try:
        inputs = {
            name: _load_json(root / f"{name}.json")
            for name in ("run-config", "checkpoint", "analysis", "environment")
        }
        report, _ = render_report(
            root,
            inputs["run-config"],
            inputs["checkpoint"],
            inputs["analysis"],
            inputs["environment"],
        )
        output = root / "REPORT.md"
        output.write_text(report.rstrip() + "\n", encoding="utf-8")
    except (OSError, ValueError) as exc:
        print(f"race_benchmark_render: error: {exc}", file=sys.stderr)
        return 2
    print(output)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
