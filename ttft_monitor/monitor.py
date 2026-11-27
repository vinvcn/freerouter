#!/usr/bin/env python3
"""Persistent, isolated NVIDIA TTFT/TPS probe across all geographic egresses.

The controller owns only its lab runtime. Production Clash and NIM services
are neither configured nor restarted. No hCaptcha token is persisted.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import math
import os
import re
import signal
import socket
import statistics
import subprocess
import sys
import time
import uuid
from collections import defaultdict
from pathlib import Path
from typing import Any

import httpx
import yaml

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from nim_openai.cdp import CDPClient  # noqa: E402
from nim_openai.config import Config  # noqa: E402
from nim_openai.nebula_raf import (  # noqa: E402
    NEBULA_RAF_STATE_JS, navigate_with_nebula_control,
)
from nim_openai.errors import (  # noqa: E402
    TokenUnavailable, UpstreamHTTPError, UpstreamProtocolError, UpstreamTimeout,
)
from nim_openai.tokens import TokenBroker  # noqa: E402
from nim_openai.upstream import UpstreamClient  # noqa: E402
from scripts.ttft_lab_bench import payload_for  # noqa: E402
from ttft_monitor.config import (  # noqa: E402
    API_PORT, CHROME_PORTS, CYCLE_SECONDS, DASHBOARD_PORT, DISPLAY, GROUPS,
    INDEX_DAYS, IP_CHECK_TIMEOUT, IP_VERIFICATION_FALLBACK_URL,
    IP_VERIFICATION_URL, LAB, MAX_TOKENS, PROBE_TIMEOUT, PROXY_PORTS, RAW_DAYS,
    RECOVERY_ACTIONS, SLOT_SECONDS, SOURCE, XAUTHORITY, load_nodes,
)


def append_jsonl(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(value, ensure_ascii=False) + "\n")
        handle.flush()


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except FileNotFoundError:
        return []
    records = []
    for line in lines:
        try:
            value = json.loads(line)
        except ValueError:
            continue
        if isinstance(value, dict):
            records.append(value)
    return records


def atomic_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")
    temporary.replace(path)


def percentile(values: list[float], fraction: float) -> float | None:
    if not values:
        return None
    values = sorted(values)
    position = (len(values) - 1) * fraction
    lower, upper = math.floor(position), math.ceil(position)
    return values[lower] + (values[upper] - values[lower]) * (position - lower)


def metrics_for_samples(
    samples: list[dict[str, Any]], *, generation: bool = True,
) -> dict[str, Any]:
    key = "generation_tps" if generation else "end_to_end_tps"
    samples = [
        sample for sample in samples
        if sample.get("error_code", sample.get("error_type")) not in {"cancelled", "interrupted"}
    ]
    ttft = [s["ttft_ms"] / 1000 for s in samples if s.get("ttft_ms") is not None]
    tps = [s[key] for s in samples if s.get(key) is not None]
    return {
        "requests": len(samples),
        "successes": sum(s.get("success") is True for s in samples),
        "ttft_avg_s": statistics.mean(ttft) if ttft else None,
        "ttft_p90_s": percentile(ttft, 0.9),
        "tps_avg": statistics.mean(tps) if tps else None,
        "tps_p90": percentile(tps, 0.9),
    }


def bucket_samples(
    records: list[dict[str, Any]], *, node: str, now: float, hours: int,
    generation: bool = True,
) -> dict[str, Any]:
    bucket_minutes = {1: 5, 2: 5, 6: 10, 12: 20}[hours]
    width = bucket_minutes * 60
    end = math.ceil(now / width) * width
    start = end - hours * 3600
    samples = [
        record for record in records
        if record.get("node") == node and record.get("kind") == "measure"
        and start <= float(record.get("started_ts") or 0) < end
    ]
    grouped: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for record in samples:
        index = math.floor((float(record["started_ts"]) - start) / width)
        if 0 <= index < hours * 3600 // width:
            grouped[index].append(record)
    buckets = []
    for index in range(hours * 3600 // width):
        group = grouped[index]
        buckets.append({
            "start_ts": start + index * width,
            "end_ts": start + (index + 1) * width,
            **metrics_for_samples(group, generation=generation),
        })
    return {"hours": hours, "bucket_seconds": width, "buckets": buckets}


def node_latest(records: list[dict[str, Any]], node: dict[str, str], now: float) -> dict[str, Any]:
    attempts = sorted(
        (
            record for record in records
            if record.get("node") == node["name"] and record.get("kind") == "measure"
        ),
        key=lambda record: record.get("started_ts") or 0,
    )
    successful = [r for r in attempts if r.get("success")]
    latest_success = successful[-1] if successful else {}
    latest = attempts[-1] if attempts else {}
    recent = [
        r for r in attempts
        if (r.get("ended_ts", r.get("started_ts")) or 0) >= now - 3600
        and r.get("error_code", r.get("error_type")) not in {"cancelled", "interrupted"}
        and r.get("success") is not None
    ]
    return {
        **node,
        "ttft_s": latest_success.get("ttft_ms", 0) / 1000 or None,
        "generation_tps": latest_success.get("generation_tps"),
        "end_to_end_tps": latest_success.get("end_to_end_tps"),
        "completion_tokens": latest_success.get("completion_tokens"),
        "generation_s": latest_success.get("generation_ms", 0) / 1000 or None,
        "latest_success_ts": latest_success.get("ended_ts", latest_success.get("started_ts")),
        "latest_attempt_ts": latest.get("started_ts"),
        "latest_attempt_ended_ts": latest.get("ended_ts"),
        "latest_attempt_error_phase": latest.get("error_phase"),
        "latest_request_sent": latest.get("request_sent"),
        "latest_recovery_count": latest.get("recovery_count", 0),
        "latest_recoveries": latest.get("recoveries", []),
        "latest_first_failure": latest.get("first_failure"),
        "latest_final_error": latest.get("final_error"),
        "data_age_s": (
            max(0.0, now - float(latest_success.get("ended_ts", latest_success["started_ts"])))
            if latest_success else None
        ),
        "latest_error": None if latest.get("success") else latest.get("error"),
        "latest_error_code": latest.get("error_code", latest.get("error_type")),
        "latest_error_type": latest.get("error_code", latest.get("error_type")),
        "hour_attempts": len(recent),
        "hour_success_rate": (
            sum(r.get("success") is True for r in recent) / len(recent) if recent else None
        ),
    }


BEST_WINDOW_SECONDS = 3 * 3600
BEST_MINIMUM_SAMPLES = 3
BEST_SUCCESS_RATE_FLOOR = 0.8
BEST_MAXIMUM_AGE_SECONDS = 3600.0
BEST_RECENT_CYCLES = 6
BEST_PROFILES = {"interactive", "throughput", "reliability"}


BEST_EXCLUSION_ZH = {
    "insufficient_samples": "近3小时有效样本不足3个",
    "latest_attempt_failed": "最新有效尝试未成功",
    "low_success_rate": "近3小时成功率低于80%",
    "no_complete_success": "最新成功缺少完整TTFT或TPS指标",
    "stale_success": "最近完整成功已超过1小时",
}


def select_best_nodes(
    records: list[dict[str, Any]], nodes: list[dict[str, str]], *,
    count: int, now: float, profile: str = "interactive",
    completed_cycles: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Rank currently eligible routes without hiding reliability tradeoffs."""
    if isinstance(count, bool) or not isinstance(count, int) or not 1 <= count <= 36:
        raise ValueError("count must be an integer between 1 and 36")
    if profile not in BEST_PROFILES:
        raise ValueError("profile must be interactive, throughput or reliability")

    # A cycle file establishes membership only. Raw attempts are authoritative
    # for success/failure so cancelled and interrupted records stay excluded.
    completed_by_id = {}
    for cycle in completed_cycles or []:
        if not isinstance(cycle, dict) or cycle.get("completed_ts") is None:
            continue
        cycle_id = cycle.get("cycle_id")
        if not cycle_id:
            continue
        try:
            float(cycle["completed_ts"])
        except (TypeError, ValueError):
            continue
        completed_by_id[str(cycle_id)] = cycle
    ordered_completed = sorted(
        completed_by_id.values(), key=lambda cycle: float(cycle["completed_ts"]),
    )
    recent_cycles = ordered_completed[-BEST_RECENT_CYCLES:]
    recent_cycle_ids = {str(cycle["cycle_id"]) for cycle in recent_cycles}
    eligible = []
    excluded = []
    for metadata in nodes:
        attempts = sorted(
            (
                record for record in records
                if record.get("kind") == "measure" and record.get("node") == metadata["name"]
                and record.get("success") is not None
                and record.get("error_code", record.get("error_type"))
                not in {"cancelled", "interrupted"}
            ),
            key=lambda record: record.get("started_ts") or 0,
        )
        recent = [
            record for record in attempts
            if float(record.get("ended_ts", record.get("started_ts")) or 0)
            >= now - BEST_WINDOW_SECONDS
        ]
        successes = [
            record for record in recent
            if record.get("success") is True
            and record.get("ttft_ms") is not None
            and record.get("generation_tps") is not None
            and record.get("end_to_end_tps") is not None
        ]
        latest_attempt = attempts[-1] if attempts else None
        latest_raw_success = next(
            (record for record in reversed(attempts) if record.get("success") is True),
            None,
        )
        latest_success = successes[-1] if successes else None
        recent_successes = sum(record.get("success") is True for record in recent)
        success_rate = recent_successes / len(recent) if recent else None
        freshness = (
            now - float(
                latest_raw_success.get("ended_ts", latest_raw_success["started_ts"])
            )
            if latest_raw_success else None
        )
        cycle_attempts = [
            record for record in attempts
            if str(record.get("cycle_id")) in recent_cycle_ids
        ]
        cycle_ids = {str(record["cycle_id"]) for record in cycle_attempts}
        cycle_successes = sum(record.get("success") is True for record in cycle_attempts)
        cycle_success_rate = (
            cycle_successes / len(cycle_attempts) if cycle_attempts else None
        )
        if recent_cycles:
            statistics_source = "completed_cycles"
            statistics_attempts = cycle_attempts
        else:
            statistics_source = "rolling_window"
            statistics_attempts = recent
        covered_cycles = [
            cycle for cycle in recent_cycles if str(cycle["cycle_id"]) in cycle_ids
        ]
        coverage_cycles = covered_cycles or recent_cycles
        if coverage_cycles:
            coverage_seconds = max(
                float(cycle["completed_ts"]) for cycle in coverage_cycles
            ) - min(
                float(cycle.get("cycle_start_ts") or cycle["completed_ts"])
                for cycle in coverage_cycles
            )
        elif recent:
            coverage_seconds = max(
                float(record.get("ended_ts", record.get("started_ts")) or 0)
                for record in recent
            ) - min(float(record.get("started_ts") or 0) for record in recent)
        else:
            coverage_seconds = 0.0
        statistics_successes = [
            record for record in statistics_attempts
            if record.get("success") is True
            and record.get("ttft_ms") is not None
            and record.get("generation_tps") is not None
            and record.get("end_to_end_tps") is not None
        ]
        consecutive_failures = next((
            index for index, record in enumerate(reversed(attempts))
            if record.get("success") is True
        ), len(attempts))
        cycle_recent = {
            "completed_cycles": len(covered_cycles),
            "cycle_attempts": len(cycle_attempts),
            "cycle_successes": cycle_successes,
            "cycle_success_rate": cycle_success_rate,
            "coverage_seconds": max(0.0, coverage_seconds),
            "statistics_source": statistics_source,
        }
        exclusion = None
        if len(recent) < BEST_MINIMUM_SAMPLES:
            exclusion = (
                "stale_success"
                if latest_raw_success and freshness > BEST_MAXIMUM_AGE_SECONDS
                else "insufficient_samples"
            )
        elif latest_attempt is None or latest_attempt.get("success") is not True:
            exclusion = "latest_attempt_failed"
        elif success_rate is None or success_rate < BEST_SUCCESS_RATE_FLOOR:
            exclusion = "low_success_rate"
        elif latest_success is None:
            exclusion = "no_complete_success"
        elif latest_raw_success != latest_success:
            exclusion = "no_complete_success"
        elif freshness is None or freshness > BEST_MAXIMUM_AGE_SECONDS:
            exclusion = "stale_success"
        if exclusion:
            excluded.append({
                **metadata, "excluded": True, "exclusion_reason": exclusion,
                "exclusion_reason_zh": BEST_EXCLUSION_ZH[exclusion],
                "latest_attempt_ts": (
                    latest_attempt.get("started_ts") if latest_attempt else None
                ),
                "latest_error": latest_attempt.get("error") if latest_attempt else None,
                "latest_error_code": (
                    latest_attempt.get("error_code", latest_attempt.get("error_type"))
                    if latest_attempt else None
                ),
                "recent": {
                    "attempts": len(recent), "successes": recent_successes,
                    "success_rate": success_rate, **cycle_recent,
                },
                "freshness_seconds": freshness,
                "consecutive_failures": consecutive_failures,
            })
            continue

        def median(key: str) -> float:
            return statistics.median(
                float(record[key]) for record in statistics_successes
            )

        high_confidence = (
            len(recent) >= 6 and coverage_seconds >= BEST_WINDOW_SECONDS
            and (
                len(covered_cycles) >= BEST_RECENT_CYCLES
                if statistics_source == "completed_cycles" else not recent_cycles
            )
        )
        eligible.append({
            **metadata,
            "latest_success": {
                "attempt_id": latest_success.get("attempt_id"),
                "cycle_id": latest_success.get("cycle_id"),
                "started_ts": latest_success.get("started_ts"),
                "ended_ts": latest_success.get("ended_ts", latest_success["started_ts"]),
                "ttft_s": float(latest_success["ttft_ms"]) / 1000,
                "generation_tps": latest_success["generation_tps"],
                "end_to_end_tps": latest_success["end_to_end_tps"],
                "completion_tokens": latest_success.get("completion_tokens"),
            },
            "recent": {
                "attempts": len(recent), "successes": recent_successes,
                "success_rate": success_rate, **cycle_recent,
                "ttft_samples": len(statistics_successes),
                "ttft_median_s": median("ttft_ms") / 1000,
                "ttft_p90_s": percentile([
                    float(record["ttft_ms"]) / 1000
                    for record in statistics_successes
                ], 0.9),
                "generation_tps_median": median("generation_tps"),
                "end_to_end_tps_median": median("end_to_end_tps"),
            },
            "freshness_seconds": freshness,
            "confidence": "high" if high_confidence else "medium",
            "consecutive_failures": consecutive_failures,
            "latest_attempt_ts": latest_attempt.get("started_ts"),
            "latest_error": None,
            "excluded": False,
        })

    def common_key(row: dict[str, Any]) -> tuple[Any, ...]:
        recent = row["recent"]
        effective_success_rate = (
            recent["cycle_success_rate"] if recent["cycle_success_rate"] is not None
            else recent["success_rate"]
        )
        return (
            -effective_success_rate, -recent["success_rate"], row["freshness_seconds"],
            -recent["generation_tps_median"], -recent["end_to_end_tps_median"],
            row["name"],
        )

    if profile == "throughput":
        eligible.sort(key=lambda row: (
            *common_key(row)[:2], -row["recent"]["generation_tps_median"],
            row["recent"]["ttft_p90_s"], -row["recent"]["end_to_end_tps_median"],
            *common_key(row)[2:],
        ))
    elif profile == "reliability":
        eligible.sort(key=lambda row: (
            *common_key(row)[:2], row["recent"]["ttft_p90_s"],
            *common_key(row)[2:],
        ))
    else:
        eligible.sort(key=lambda row: (
            *common_key(row)[:2], row["recent"]["ttft_p90_s"],
            row["recent"]["ttft_median_s"], *common_key(row)[2:],
        ))
    for rank, row in enumerate(eligible, 1):
        recent = row["recent"]
        row["rank"] = rank
        statistics_text = (
            f"近6个完成周期{recent['cycle_successes']}/{recent['cycle_attempts']}次成功"
            if recent["statistics_source"] == "completed_cycles"
            else f"近3小时{recent['successes']}/{recent['attempts']}次成功"
        )
        row["reason"] = (
            f"{statistics_text}，完整成功TTFT中位数{recent['ttft_median_s']:.2f}秒、"
            f"p90 {recent['ttft_p90_s']:.2f}秒，"
            f"最近成功{row['freshness_seconds'] / 60:.1f}分钟前"
        )
    selected = eligible[:count]
    watchlist = eligible[count:count + 3]
    for row in watchlist:
        row["watchlist"] = True
    excluded.sort(key=lambda row: (
        -(row["recent"]["success_rate"] or 0), row["name"],
    ))
    return {
        "as_of_ts": now, "count": len(selected), "requested_count": count,
        "selection": {
            "window_seconds": BEST_WINDOW_SECONDS,
            "minimum_samples": BEST_MINIMUM_SAMPLES,
            "success_rate_floor": BEST_SUCCESS_RATE_FLOOR,
            "maximum_age_seconds": BEST_MAXIMUM_AGE_SECONDS,
            "latest_attempt_must_succeed": True,
            "profile": profile,
            "recent_completed_cycles": len(recent_cycles),
            "available_completed_cycles": len(ordered_completed),
            "completed_cycle_limit": BEST_RECENT_CYCLES,
            "statistics_source": "completed_cycles" if recent_cycles else "rolling_window",
            "cycle_success_rate_fallback": "success_rate",
            "sort": {
                "interactive": [
                    "cycle_success_rate_desc", "success_rate_desc", "ttft_p90_asc",
                    "ttft_median_asc", "freshness_asc", "generation_tps_median_desc",
                ],
                "throughput": [
                    "cycle_success_rate_desc", "success_rate_desc",
                    "generation_tps_median_desc", "ttft_p90_asc",
                    "end_to_end_tps_median_desc", "freshness_asc",
                ],
                "reliability": [
                    "cycle_success_rate_desc", "success_rate_desc",
                    "ttft_p90_asc", "freshness_asc", "generation_tps_median_desc",
                ],
            }[profile],
            "read_only": True,
        },
        "primary": selected[0]["name"] if selected else None,
        "backups": [row["name"] for row in selected[1:]],
        "watchlist": watchlist,
        "excluded": excluded,
        "nodes": selected,
    }


def sort_nodes(rows: list[dict[str, Any]], key: str = "ttft") -> list[dict[str, Any]]:
    fields = {
        "ttft": ("ttft_s", False),
        "generation_tps": ("generation_tps", True),
        "end_to_end_tps": ("end_to_end_tps", True),
        "latest": ("latest_attempt_ts", True),
        "error_rate": ("hour_success_rate", False),
    }
    if key not in fields:
        raise ValueError("unknown node sort")
    field, descending = fields[key]
    return sorted(rows, key=lambda row: (
        row.get(field) is None,
        -(row[field]) if descending and row.get(field) is not None else row.get(field),
        row["name"],
    ))


def cycle_id_for(started_ts: float) -> str:
    return time.strftime("%Y%m%dT%H%M%SZ", time.gmtime(started_ts))


def schedule_nodes(
    nodes: list[dict[str, str]], cycle_start: float, cycle_number: int,
) -> list[dict[str, Any]]:
    ordered = list(reversed(nodes)) if cycle_number % 2 == 0 else list(nodes)
    if cycle_number % 3 == 0:
        shift = len(ordered) // 2
        ordered = ordered[shift:] + ordered[:shift]
    return [
        {
            **node, "cycle_id": cycle_id_for(cycle_start),
            "cycle_start_ts": cycle_start,
            "planned_ts": cycle_start + (index + 1) * SLOT_SECONDS,
            "status": "pending", "claimed_by": None, "attempt_id": None,
        }
        for index, node in enumerate(ordered)
    ]


def reserve_wanted(
    pending: list[dict[str, Any]], *, now: float, active_workers: int,
) -> bool:
    """Start only for overdue unclaimed slots; never exceed the global cap."""
    if active_workers >= 3:
        return False
    return any(
        slot.get("status") == "pending" and slot["planned_ts"] <= now
        for slot in pending
    )


def prepare_config(nodes: list[dict[str, str]], source: Path = SOURCE) -> dict[str, Any]:
    raw = yaml.safe_load(source.read_text(encoding="utf-8")) or {}
    selected = {node["name"] for node in nodes}
    proxies = [
        dict(proxy) for proxy in raw.get("proxies") or []
        if proxy.get("name") in selected
    ]
    return {
        "allow-lan": False,
        "bind-address": "127.0.0.1",
        "mode": "rule",
        "log-level": "info",
        "ipv6": False,
        "external-controller": f"127.0.0.1:{API_PORT}",
        "profile": {"store-selected": False, "store-fake-ip": False},
        "dns": {"enable": False},
        "proxies": proxies,
        "proxy-groups": [
            {"name": group, "type": "select", "proxies": [node["name"] for node in nodes]}
            for group in GROUPS
        ],
        "listeners": [
            {
                "name": f"ttft-monitor-lane-{index}", "type": "mixed",
                "listen": "127.0.0.1", "port": port, "proxy": GROUPS[index],
            }
            for index, port in enumerate(PROXY_PORTS)
        ],
        "rules": ["MATCH,DIRECT"],
    }


def configure(nodes: list[dict[str, str]] | None = None) -> list[dict[str, str]]:
    nodes = nodes or load_nodes()
    if len(nodes) != 36:
        raise ValueError("continuous monitoring requires exactly 36 geographic nodes")
    for directory in ("logs", "results", "cycles", "indexes", "instances", "xvfb"):
        (LAB / directory).mkdir(parents=True, exist_ok=True)
    config = LAB / "mihomo.yaml"
    config.write_text(yaml.safe_dump(prepare_config(nodes), allow_unicode=True, sort_keys=False))
    config.chmod(0o600)
    atomic_json(LAB / "nodes.json", nodes)
    for index, port in enumerate(CHROME_PORTS):
        instance = LAB / f"instances/lane-{index}"
        instance.mkdir(parents=True, exist_ok=True)
        atomic_json(instance / "playground-models.json", {
            "version": 1, "managed": True, "models": [Config.public_model],
        })
        env = instance / "env"
        env.write_text("\n".join((
            f"NIM_INSTANCE=monitor-lane-{index}",
            f"NIM_INSTANCE_DIR={instance}",
            f"NIM_PH_CHROME_PORT={port}",
            f"NIM_PH_PROXY=http://127.0.0.1:{PROXY_PORTS[index]}",
            'NIM_NODE_LABEL="TTFT-CONTINUOUS-LAB"',
            f'NIM_INSTANCE_LABEL="monitor-lane-{index}"',
            "NIM_CHROME_HEADLESS=0",
            f'NIM_TAB_LABEL="TTFT monitor lane {index}"',
            "NIM_FREEZE_IDLE=0",
            f"NIM_DISPLAY={DISPLAY}",
            f"NIM_XAUTHORITY={XAUTHORITY}",
            f"NIM_PLAYGROUND_PAGES_FILE={instance / 'playground-models.json'}",
            "",
        )))
        env.chmod(0o600)
    return nodes


async def probe_stream(
    upstream: UpstreamClient, token: str, *, mint_ms: int,
    partial: dict[str, Any] | None = None,
    monotonic: Any = time.monotonic,
) -> dict[str, Any]:
    """Read a complete stream and retain server-token-based TPS metrics."""
    partial = partial if partial is not None else {}
    started = monotonic()
    first_any: int | None = None
    first_content: int | None = None
    usage: dict[str, Any] | None = None
    finish_reason: str | None = None
    done = False
    buffer = ""
    async with upstream.open_stream(
        payload_for(max_tokens=MAX_TOKENS), token=token,
    ) as response:
        headers_ms = round((monotonic() - started) * 1000)
        chunks = response.aiter_bytes()
        try:
            async for chunk in chunks:
                buffer += chunk.decode("utf-8", "replace")
                buffer = buffer.replace("\r\n", "\n")
                while "\n\n" in buffer:
                    event, buffer = buffer.split("\n\n", 1)
                    for line in event.splitlines():
                        if not line.startswith("data:"):
                            continue
                        raw = line[5:].strip()
                        if not raw:
                            continue
                        if raw == "[DONE]":
                            done = True
                            continue
                        try:
                            body = json.loads(raw)
                        except ValueError:
                            continue
                        if not isinstance(body, dict):
                            continue
                        if isinstance(body.get("usage"), dict):
                            usage = body["usage"]
                        for choice in body.get("choices") or []:
                            delta = choice.get("delta") or {}
                            if first_any is None and (
                                delta.get("content") or delta.get("reasoning_content")
                            ):
                                first_any = round((monotonic() - started) * 1000)
                            if first_content is None and delta.get("content"):
                                first_content = round((monotonic() - started) * 1000)
                            if choice.get("finish_reason") is not None:
                                finish_reason = str(choice["finish_reason"])
                    if first_any is not None:
                        partial.update({
                            "mint_ms": mint_ms, "first_any_ms": first_any,
                            "ttft_ms": mint_ms + first_any,
                        })
        finally:
            await chunks.aclose()
    total_ms = round((monotonic() - started) * 1000)
    tokens = usage.get("completion_tokens") if usage else None
    generation_ms = total_ms - first_any if first_any is not None else None
    valid = (
        (done or finish_reason is not None)
        and first_any is not None and isinstance(tokens, int) and tokens > 0
        and generation_ms is not None and generation_ms > 0
    )
    return {
        "mint_ms": mint_ms,
        "headers_ms": headers_ms,
        "first_any_ms": first_any,
        "first_content_ms": first_content,
        "ttft_ms": mint_ms + first_any if first_any is not None else None,
        "generation_ms": generation_ms,
        "total_ms": total_ms + mint_ms,
        "completion_tokens": tokens,
        "generation_tps": tokens * 1000 / generation_ms if valid else None,
        "end_to_end_tps": tokens * 1000 / (total_ms + mint_ms) if valid else None,
        "finish_reason": finish_reason,
        "done": done,
        "success": valid,
        "error": None if valid else "incomplete stream or missing completion usage",
    }


class LabProcesses:
    """Own one lab Mihomo and independently disposable lane Chrome workers."""

    def __init__(self, lab: Path = LAB) -> None:
        self.lab = lab
        self.children: list[subprocess.Popen[Any]] = []
        self.chrome: dict[int, subprocess.Popen[Any]] = {}
        self.stopping: set[int] = set()

    def spawn(
        self, name: str, command: list[str], env: dict[str, str] | None = None,
    ) -> subprocess.Popen[Any]:
        handle = (self.lab / "logs" / f"{name}.log").open("a", encoding="utf-8")
        process = subprocess.Popen(  # noqa: S603 - fixed local commands
            command, cwd=ROOT, env=env, stdout=handle, stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        handle.close()
        self.children.append(process)
        return process

    @staticmethod
    def _terminate(process: subprocess.Popen[Any], timeout: float = 12) -> None:
        if process.poll() is None:
            process.terminate()
        deadline = time.monotonic() + timeout
        while process.poll() is None and time.monotonic() < deadline:
            time.sleep(0.1)
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)

    def _stop_profile_chrome(self, lane: int) -> None:
        """Last-resort cleanup is scoped to this lane's exact profile."""
        profile = self.lab / f"instances/lane-{lane}/chrome-profile"
        result = subprocess.run(  # noqa: S603 - fixed executable and scoped profile
            ["pgrep", "-f", f"--user-data-dir={profile}"],
            text=True, capture_output=True, check=False,
        )
        pids = [int(line) for line in result.stdout.splitlines() if line.isdigit()]
        for pid in pids:
            if pid == os.getpid():
                continue
            with contextlib.suppress(ProcessLookupError):
                os.kill(pid, signal.SIGTERM)
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            alive = []
            for pid in pids:
                try:
                    os.kill(pid, 0)
                except ProcessLookupError:
                    continue
                alive.append(pid)
            if not alive:
                break
            time.sleep(0.1)
        for pid in pids:
            with contextlib.suppress(ProcessLookupError):
                os.kill(pid, signal.SIGKILL)

    def start_mihomo(self) -> None:
        if not Path(f"/tmp/.X{DISPLAY[1:]}-lock").exists():
            self.spawn("xvfb", [
                "Xvfb", DISPLAY, "-screen", "0", "1440x900x24", "-nolisten", "tcp", "-ac",
            ])
            time.sleep(1)
        self.spawn("mihomo", [
            "/usr/bin/verge-mihomo", "-d", str(self.lab), "-f", str(self.lab / "mihomo.yaml"),
        ])
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            try:
                with socket.create_connection(("127.0.0.1", API_PORT), timeout=1):
                    return
            except OSError:
                time.sleep(0.1)
        raise RuntimeError("continuous lab Mihomo did not become ready")

    def start_chrome(self, lane: int) -> Path:
        instance = self.lab / f"instances/lane-{lane}"
        env = os.environ.copy()
        for line in (instance / "env").read_text().splitlines():
            key, separator, value = line.partition("=")
            if separator and key:
                env[key] = value.strip().strip('"')
        self.stopping.discard(lane)
        process = self.spawn(
            f"chrome-lane-{lane}", [sys.executable, "scripts/ph_chrome.py", "serve"], env,
        )
        self.chrome[lane] = process
        ws = instance / "ph-chrome.ws"
        ws.unlink(missing_ok=True)
        deadline = time.monotonic() + 120
        try:
            while time.monotonic() < deadline:
                if lane in self.stopping:
                    raise RuntimeError(f"lane {lane} Chrome startup cancelled")
                if ws.exists() and ws.stat().st_size:
                    return ws
                if process.poll() is not None:
                    raise RuntimeError(f"lane {lane} Chrome failed to start")
                time.sleep(0.5)
            raise RuntimeError(f"lane {lane} Chrome did not become ready")
        except BaseException:
            if lane in self.stopping:
                raise
            self.stop_chrome(lane)
            raise

    def stop_chrome(self, lane: int) -> None:
        self.stopping.add(lane)
        process = self.chrome.pop(lane, None)
        if process is not None:
            self._terminate(process)
        self._stop_profile_chrome(lane)
        for marker in ("ph-chrome.ws", "ph-chrome.json", "ph-chrome.pid"):
            (self.lab / f"instances/lane-{lane}" / marker).unlink(missing_ok=True)
        self.stopping.discard(lane)

    def close(self) -> None:
        for lane in list(self.chrome):
            self.stop_chrome(lane)
        for child in reversed(self.children):
            if child.poll() is None:
                self._terminate(child)


class ContinuousStore:
    """Single-writer durable attempts, claims, indexes, and retention."""

    def __init__(self, lab: Path = LAB) -> None:
        self.lab = lab
        self.results: list[dict[str, Any]] = []
        self.cycles: dict[str, dict[str, Any]] = {}
        self._write_lock = asyncio.Lock()

    def load(self) -> None:
        for path in sorted((self.lab / "results").glob("*/*.jsonl")):
            self.results.extend(read_jsonl(path))
        for path in sorted((self.lab / "cycles").glob("*.json")):
            try:
                cycle = json.loads(path.read_text())
            except (OSError, ValueError):
                continue
            if isinstance(cycle, dict) and isinstance(cycle.get("slots"), list):
                self.cycles[cycle["cycle_id"]] = cycle

    def _raw_path(self, started_ts: float) -> Path:
        stamp = time.gmtime(started_ts)
        return self.lab / "results" / time.strftime("%Y-%m", stamp) / (
            time.strftime("%Y-%m-%d", stamp) + ".jsonl"
        )

    async def record(self, record: dict[str, Any]) -> None:
        async with self._write_lock:
            append_jsonl(self._raw_path(record["started_ts"]), record)
            self.results.append(record)
            self.rebuild_index(record["node"])

    async def save_cycle(self, cycle: dict[str, Any]) -> None:
        async with self._write_lock:
            self.cycles[cycle["cycle_id"]] = cycle
            atomic_json(self.lab / "cycles" / f"{cycle['cycle_id']}.json", cycle)

    def recover_interrupted(self, now: float) -> list[dict[str, Any]]:
        recovered = []
        for cycle in self.cycles.values():
            changed = False
            for slot in cycle["slots"]:
                if slot.get("status") != "running":
                    continue
                record = {
                    "attempt_id": slot.get("attempt_id") or str(uuid.uuid4()),
                    "cycle_id": cycle["cycle_id"], "node": slot["name"],
                    "region": slot["region"], "region_zh": slot["region_zh"],
                    "worker": slot.get("claimed_by"), "kind": "measure",
                    "started_ts": slot.get("claimed_ts") or now,
                    "ended_ts": now, "success": False, "error_code": "interrupted",
                    "error_type": "interrupted", "exception_type": "ControllerRestart",
                    "request_sent": None,
                    "error_phase": "controller_restart",
                    "error": "controller restarted before this probe completed",
                }
                append_jsonl(self._raw_path(record["started_ts"]), record)
                self.results.append(record)
                slot["status"] = "failed"
                recovered.append(record)
                changed = True
            if changed:
                atomic_json(self.lab / "cycles" / f"{cycle['cycle_id']}.json", cycle)
        return recovered

    def rebuild_index(self, node: str) -> None:
        groups: dict[int, list[dict[str, Any]]] = defaultdict(list)
        for record in self.results:
            if record.get("node") == node and record.get("kind") == "measure":
                groups[int(record["started_ts"] // 3600 * 3600)].append(record)
        indexes = []
        for hour, records in sorted(groups.items()):
            indexes.append({
                "start_ts": hour, "end_ts": hour + 3600,
                "ttft": metrics_for_samples(records),
                "generation": metrics_for_samples(records),
                "end_to_end": metrics_for_samples(records, generation=False),
                "errors": [
                    {key: record.get(key) for key in (
                        "started_ts", "ended_ts", "attempt_id", "error_code",
                        "error_type", "error_phase", "exception_type",
                        "upstream_status", "request_sent", "recovery_count",
                        "recovery_ms", "recoveries", "first_failure",
                        "elapsed_s", "error", "final_error",
                    )}
                    for record in records if not record.get("success")
                ][-20:],
            })
        atomic_json(self.lab / "indexes" / f"{uuid.uuid5(uuid.NAMESPACE_URL, node)}.json", {
            "node": node, "hours": indexes,
        })

    def cleanup(self, now: float) -> None:
        marker = self.lab / "last-cleanup-date"
        today = time.strftime("%Y-%m-%d", time.gmtime(now))
        if marker.exists() and marker.read_text() == today:
            return
        cutoff = time.strftime("%Y-%m-%d", time.gmtime(now - RAW_DAYS * 86400))
        removed = False
        for path in (self.lab / "results").glob("*/*.jsonl"):
            try:
                time.strptime(path.stem, "%Y-%m-%d")
            except ValueError:
                continue
            if path.stem < cutoff:
                path.unlink()
                removed = True
        if removed:
            self.results = [
                record for record in self.results
                if time.strftime("%Y-%m-%d", time.gmtime(record["started_ts"])) >= cutoff
            ]
            for node in {record["node"] for record in self.results}:
                self.rebuild_index(node)
        for path in (self.lab / "indexes").glob("*.json"):
            try:
                value = json.loads(path.read_text())
            except (OSError, ValueError):
                continue
            hours = [
                hour for hour in value.get("hours", [])
                if hour.get("end_ts", 0) >= now - INDEX_DAYS * 86400
            ]
            if hours:
                atomic_json(path, {**value, "hours": hours})
            else:
                path.unlink()
        marker.write_text(today)


class ProbeFailure(Exception):
    """Stable, non-secret diagnostic category for one unrecoverable attempt."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


def error_code_for(exc: Exception, phase: str) -> str:
    """Keep exception details separate from stable machine-readable categories."""
    if isinstance(exc, ProbeFailure):
        return exc.code
    if isinstance(exc, TokenUnavailable):
        return "captcha_unavailable"
    if isinstance(exc, UpstreamHTTPError):
        return "captcha_rejected" if exc.is_token_error() else "upstream_http_error"
    if isinstance(exc, UpstreamProtocolError):
        return "upstream_transport_error"
    if isinstance(exc, (UpstreamTimeout, httpx.TimeoutException)):
        return "egress_unreachable" if phase == "switch" else "upstream_timeout"
    if isinstance(exc, httpx.HTTPError):
        return "egress_unreachable" if phase == "switch" else "upstream_transport_error"
    return "browser_error" if phase in {"browser", "mint"} else "unexpected_error"


def worker_nebula_state(worker: Any) -> dict[str, Any]:
    state = getattr(worker, "nebula_state", None)
    if isinstance(state, dict):
        return state
    return {"status": "unverified", "reason": "Worker 尚未启动"}


def classify_worker_nebula(state: dict[str, Any] | None) -> dict[str, Any]:
    """Classify a Playground page's read-only Nebula controller evidence."""
    if not isinstance(state, dict):
        return {"status": "unverified", "reason": "控制器状态不可读"}
    if not state.get("installed"):
        if state.get("error"):
            return {"status": "unverified", "reason": str(state["error"])}
        return {"status": "missing", "reason": "控制器丢失或旧页面未安装"}
    if state.get("paused") is not True:
        return {"status": "resumed", "reason": "控制器意外恢复，Nebula 正在运行"}
    callbacks = state.get("nebulaCallbacks")
    if callbacks:
        return {"status": "callbacks", "reason": f"Nebula 回调为 {callbacks}"}
    if not state.get("nebulaRequests"):
        return {"status": "unverified", "reason": "尚未观测到精确 Nebula 请求"}
    return {"status": "ok", "reason": "Nebula 回调为 0"}


class ProbeWorker:
    def __init__(self, lane: int, processes: LabProcesses) -> None:
        self.lane = lane
        self.processes = processes
        self.broker: TokenBroker | None = None
        self.upstream: UpstreamClient | None = None
        self.cdp: CDPClient | None = None
        self.nebula_state: dict[str, Any] = {
            "status": "unverified",
            "reason": "Worker 尚未启动",
            "checked_ts": None,
            "verified_ts": None,
        }

    async def start(self) -> None:
        ws = await asyncio.to_thread(self.processes.start_chrome, self.lane)
        cdp = CDPClient(ws.read_text().strip(), timeout=30)
        self.cdp = cdp
        self.broker = TokenBroker(
            cdp, page_url_substr=Config.page_url_substr, page_url=Config.page_url,
            mint_timeout=60, page_ready_timeout=60, widget_timeout=60,
        )
        await self.refresh_nebula_state()

    async def refresh_nebula_state(self) -> dict[str, Any]:
        """Read the page controller without installing, resuming or waking it."""
        previous = dict(self.nebula_state)
        checked_ts = time.time()
        if self.cdp is None:
            result: dict[str, Any] = {
                "status": "unverified", "reason": "Worker 尚未连接浏览器",
            }
        else:
            session_id: str | None = None
            try:
                pages = await self.cdp.find_pages(Config.page_url_substr)
                page = pages[0] if pages else None
                if page is None:
                    result = {
                        "status": "unverified",
                        "reason": "未找到目标 Playground 页面",
                    }
                else:
                    session_id = await self.cdp.attach(str(page["targetId"]))
                    raw = await self.cdp.evaluate(
                        session_id, NEBULA_RAF_STATE_JS,
                        await_promise=False, timeout=5,
                    )
                    result = classify_worker_nebula(
                        raw if isinstance(raw, dict) else None,
                    )
                    if isinstance(raw, dict):
                        result.update({
                            "chunk": raw.get("chunkSource"),
                            "installed": raw.get("installed") is True,
                            "paused": raw.get("paused") is True,
                            "requests": raw.get("nebulaRequests"),
                            "callbacks": raw.get("nebulaCallbacks"),
                        })
            except Exception as exc:  # noqa: BLE001 - status must never break a probe
                result = {
                    "status": "unverified",
                    "reason": f"只读检测失败：{type(exc).__name__}",
                }
            finally:
                if session_id is not None:
                    with contextlib.suppress(Exception):
                        await self.cdp.send(
                            "Target.detachFromTarget",
                            {"sessionId": session_id},
                        )
        result["checked_ts"] = checked_ts
        result["verified_ts"] = (
            checked_ts if result["status"] == "ok"
            else previous.get("verified_ts")
        )
        self.nebula_state.clear()
        self.nebula_state.update(result)
        return dict(result)

    async def switch(self, name: str) -> str:
        await self.close_upstream()
        async with httpx.AsyncClient(trust_env=False, timeout=15) as client:
            response = await client.put(
                f"http://127.0.0.1:{API_PORT}/proxies/{GROUPS[self.lane]}",
                json={"name": name},
            )
            response.raise_for_status()
        await asyncio.sleep(1.5)

    async def close_upstream(self) -> None:
        if self.upstream is not None:
            await self.upstream.close()
            self.upstream = None

    async def renew_browser_egress(self) -> None:
        """Replace the page, not the shared browser-level CDP connection."""
        if self.broker is None or self.cdp is None:
            raise RuntimeError("lane browser is not started")
        pages = await self.cdp.find_pages(Config.page_url_substr)
        # Chrome exits when its last page closes. Create the replacement first,
        # otherwise the later IP-verification tab can become the last page and
        # closing it kills the persistent baseline browser. Match ph_chrome's
        # default path: install the Nebula pause hook before navigation.
        created = await self.cdp.send("Target.createTarget", {
            "url": "about:blank", "background": True,
        })
        target_id = str(created["targetId"])
        await navigate_with_nebula_control(
            self.cdp, target_id, Config.page_url, paused=True,
        )
        await self.refresh_nebula_state()
        for page in pages:
            await self.cdp.send("Target.closeTarget", {"targetId": page["targetId"]})
        self.broker = TokenBroker(
            self.cdp, page_url_substr=Config.page_url_substr, page_url=Config.page_url,
            mint_timeout=60, page_ready_timeout=60, widget_timeout=60,
        )

    async def browser_egress_ip(self, url: str) -> str:
        """Read only a valid IP, never a Chrome error page or other HTML."""
        if self.cdp is None:
            raise ProbeFailure("browser_unavailable", "lane browser is not started")
        target_id = await self.cdp.create_target(url)
        try:
            deadline = time.monotonic() + IP_CHECK_TIMEOUT
            while time.monotonic() < deadline:
                pages = await self.cdp.find_pages(url.split("/")[2])
                page = next(
                    (item for item in pages if item.get("targetId") == target_id), None,
                )
                if page is not None:
                    session_id = await self.cdp.attach(target_id)
                    value = await self.cdp.evaluate(
                        session_id, "document.body?.innerText?.trim() || ''",
                        await_promise=False, timeout=5,
                    )
                    if isinstance(value, str) and re.fullmatch(
                        r"[0-9A-Fa-f:.]{2,45}", value.strip(),
                    ):
                        return value.strip()
                await asyncio.sleep(0.25)
            raise ProbeFailure(
                "egress_verification_failed", "browser IP verification returned no valid IP",
            )
        finally:
            await self.cdp.send("Target.closeTarget", {"targetId": target_id})

    async def client_egress_ip(self, url: str) -> str:
        async with httpx.AsyncClient(
            trust_env=False, timeout=IP_CHECK_TIMEOUT,
            proxy=f"http://127.0.0.1:{PROXY_PORTS[self.lane]}",
        ) as client:
            response = await client.get(url)
            response.raise_for_status()
        value = response.text.strip()
        if not re.fullmatch(r"[0-9A-Fa-f:.]{2,45}", value):
            raise ProbeFailure(
                "egress_verification_failed", "BuildAPI listener returned no valid egress IP",
            )
        return value

    async def verify_egress(self, url: str) -> tuple[str, str]:
        browser_ip, client_ip = await asyncio.gather(
            self.browser_egress_ip(url), self.client_egress_ip(url),
        )
        if browser_ip != client_ip:
            raise ProbeFailure(
                "egress_ip_mismatch",
                "browser and BuildAPI listeners resolved different egress IPs",
            )
        return browser_ip, client_ip

    async def recover(
        self, kind: str, record: dict[str, Any], *, cause: Exception | None = None,
    ) -> None:
        """Repair only monitor infrastructure; never retry an upstream request."""
        recovery = {
            "type": kind, "started_ts": time.time(),
            "started_monotonic": time.monotonic(),
            "elapsed_s": None, "status": "started",
        }
        if cause is not None:
            recovery["cause"] = {
                "code": error_code_for(cause, "browser"),
                "exception_type": type(cause).__name__,
                "message": str(cause)[:500],
            }
        record["recoveries"].append(recovery)
        try:
            if kind in {"browser_tab_renew", "browser_verification_renew"}:
                await self.renew_browser_egress()
            else:
                raise ValueError(f"unknown recovery type: {kind}")
        except Exception as exc:
            recovery["status"] = "failed"
            recovery["error_type"] = error_code_for(exc, "browser")
            recovery["error"] = str(exc)[:500]
            raise
        finally:
            recovery["elapsed_s"] = round(time.monotonic() - recovery["started_monotonic"], 3)
            recovery.pop("started_monotonic", None)
            if recovery["status"] == "started":
                recovery["status"] = "completed"

    async def probe(self, slot: dict[str, Any]) -> dict[str, Any]:
        started = time.monotonic()
        started_ts = time.time()
        phase = "switch"
        partial: dict[str, Any] = {}
        record: dict[str, Any] = {
            "attempt_id": slot["attempt_id"], "cycle_id": slot["cycle_id"],
            "planned_ts": slot["planned_ts"], "node": slot["name"],
            "region": slot["region"], "region_zh": slot["region_zh"],
            "worker": self.lane, "kind": "measure", "started_ts": started_ts,
            "success": False, "max_tokens": MAX_TOKENS,
            "request_sent": False, "recoveries": [],
        }
        try:
            async with asyncio.timeout(PROBE_TIMEOUT):
                phase = "switch"
                await self.switch(slot["name"])
                verification_urls = (
                    IP_VERIFICATION_URL, IP_VERIFICATION_FALLBACK_URL,
                )
                verification_failure: Exception | None = None
                for index, url in enumerate(verification_urls):
                    if index:
                        await self.recover(
                            "browser_verification_renew", record, cause=verification_failure,
                        )
                    try:
                        record["egress_verification_url"] = url
                        record["browser_egress_ip"], record["egress_ip"] = (
                            await self.verify_egress(url)
                        )
                        break
                    except (ProbeFailure, httpx.HTTPError) as exc:
                        if isinstance(exc, ProbeFailure) and exc.code == "egress_ip_mismatch":
                            raise
                        if index + 1 == len(verification_urls):
                            raise
                        verification_failure = exc
                        record.setdefault("first_failure", {
                            "code": error_code_for(exc, phase), "phase": phase,
                            "exception_type": type(exc).__name__,
                            "message": str(exc)[:500],
                        })
                        record["recoveries"].append({
                            "type": "verification_fallback", "from_url": url,
                            "error_code": error_code_for(exc, phase),
                            "error": str(exc)[:500],
                            "elapsed_s": 0,
                        })
                await self.refresh_nebula_state()
                self.upstream = UpstreamClient(
                    Config.buildapi_url, function_id=Config.function_id,
                    connect_timeout=15, read_timeout=PROBE_TIMEOUT,
                    proxy=f"http://127.0.0.1:{PROXY_PORTS[self.lane]}",
                )
                phase = "mint"
                assert self.broker is not None
                mint_started = time.monotonic()
                record["mint_started_ts"] = time.time()
                for recovery_attempt in range(RECOVERY_ACTIONS + 1):
                    try:
                        lease = await self.broker.acquire()
                        break
                    except TokenUnavailable as exc:
                        if recovery_attempt == RECOVERY_ACTIONS:
                            raise
                        record.setdefault("first_failure", {
                            "code": "captcha_unavailable", "phase": phase,
                            "exception_type": type(exc).__name__,
                            "message": str(exc)[:500],
                        })
                        await self.recover("browser_tab_renew", record, cause=exc)
                mint_ms = round((time.monotonic() - mint_started) * 1000)
                phase = "stream"
                record["request_sent"] = True
                record["request_sent_ts"] = time.time()
                record.update(await probe_stream(
                    self.upstream, lease.value, mint_ms=mint_ms, partial=partial,
                ))
                if not record.get("success"):
                    record["error_code"] = "incomplete_stream"
        except TimeoutError:
            record.update(partial)
            record.update({
                "error_code": "deadline_exceeded",
                "error_type": "timeout",
                "exception_type": "TimeoutError",
                "error": f"probe exceeded {PROBE_TIMEOUT:g}s",
            })
        except asyncio.CancelledError:
            record.update(partial)
            record.update({
                "error_code": "cancelled", "error_type": "cancelled",
                "exception_type": "CancelledError",
                "error": "probe cancelled while the controller was stopping",
            })
        except Exception as exc:  # noqa: BLE001 - every failed probe is observable
            record.update({
                "error_code": error_code_for(exc, phase),
                "error": str(exc)[:500],
                "exception_type": type(exc).__name__,
            })
            if isinstance(exc, UpstreamHTTPError):
                record["upstream_status"] = exc.upstream_status
        finally:
            with contextlib.suppress(Exception, asyncio.CancelledError):
                await asyncio.wait_for(self.close_upstream(), 2)
        record.update({
            "error_phase": phase if not record.get("success") else None,
            "elapsed_s": round(time.monotonic() - started, 3),
            "ended_ts": time.time(),
            "recovery_count": len(record["recoveries"]),
            "recovery_ms": round(sum(
                float(item.get("elapsed_s") or 0) for item in record["recoveries"]
            ) * 1000),
        })
        if not record.get("success"):
            record.setdefault("error", "probe failed without an upstream response")
            record.setdefault("error_code", error_code_for(
                RuntimeError(record["error"]), phase,
            ))
            record.setdefault("exception_type", "IncompleteStream")
            record.setdefault("error_type", record["error_code"])
            record["final_error"] = {
                "code": record["error_code"], "phase": record["error_phase"],
                "elapsed_s": record["elapsed_s"],
                "request_sent": record["request_sent"],
                "exception_type": record.get("exception_type"),
                "upstream_status": record.get("upstream_status"),
                "message": record["error"],
            }
            for recovery in record["recoveries"]:
                if recovery.get("status") == "started":
                    recovery["status"] = "interrupted"
                    recovery["elapsed_s"] = round(
                        time.monotonic() - recovery.get("started_monotonic", started), 3,
                    )
                    recovery.pop("started_monotonic", None)
        else:
            record["error_type"] = None
        return record

    async def close(self) -> None:
        await self.close_upstream()
        if self.cdp is not None:
            await self.cdp.close()
        self.broker = None
        self.cdp = None
        await asyncio.to_thread(self.processes.stop_chrome, self.lane)


class ContinuousMonitor:
    def __init__(self, lab: Path = LAB) -> None:
        self.lab = lab
        self.nodes = json.loads((lab / "nodes.json").read_text())
        self.store = ContinuousStore(lab)
        self.processes = LabProcesses(lab)
        self.store.load()
        self.interrupted = self.store.recover_interrupted(time.time())
        for record in self.interrupted:
            self.store.rebuild_index(record["node"])
        self.stop_event = asyncio.Event()
        self.pause_event = asyncio.Event()
        self.pause_event.set()
        self.current: dict[str, Any] = {}
        self.cycle: dict[str, Any] | None = None
        self.cycle_number = 0
        self.events: list[dict[str, Any]] = []
        self.last_error: str | None = None
        self.status = "idle"
        self._last_state_write = 0.0

    def request_stop(self) -> None:
        self.stop_event.set()

    def pause(self) -> None:
        self.pause_event.clear()

    def resume(self) -> None:
        self.pause_event.set()

    def event(self, kind: str, **extra: Any) -> None:
        self.events.append({"ts": time.time(), "kind": kind, **extra})
        self.events = self.events[-100:]

    def load_cycle(self, start: float, *, now: float) -> tuple[dict[str, Any], bool]:
        cycle_id = cycle_id_for(start)
        existing = self.store.cycles.get(cycle_id)
        if existing is not None:
            return existing, False
        cycle = {
            "cycle_id": cycle_id, "cycle_start_ts": start,
            "partial": now > start + SLOT_SECONDS,
            "slots": schedule_nodes(self.nodes, start, int(start // CYCLE_SECONDS)),
        }
        return cycle, True

    def next_cycle(self, now: float | None = None) -> tuple[dict[str, Any], bool] | None:
        """Finish the oldest persisted cycle before opening a newer one."""
        now = time.time() if now is None else now
        unfinished = [
            cycle for cycle in self.store.cycles.values()
            if any(slot.get("status") == "pending" for slot in cycle["slots"])
        ]
        if unfinished:
            return min(unfinished, key=lambda cycle: cycle["cycle_start_ts"]), False
        start = now // CYCLE_SECONDS * CYCLE_SECONDS
        current = self.store.cycles.get(cycle_id_for(start))
        if current is not None and current.get("completed_ts") is not None:
            return None
        return self.load_cycle(start, now=now)

    def state(self, *, now: float | None = None) -> dict[str, Any]:
        now = now or time.time()
        cycle = self.cycle or {}
        slots = cycle.get("slots", [])
        return {
            "service": "continuous-ttft-monitor", "status": self.status,
            "running": not self.stop_event.is_set(), "paused": not self.pause_event.is_set(),
            "cycle_id": cycle.get("cycle_id"),
            "cycle_start_ts": cycle.get("cycle_start_ts"),
            "cycle_end_ts": (cycle.get("cycle_start_ts") or 0) + CYCLE_SECONDS or None,
            "partial": cycle.get("partial", False),
            "planned_node_count": len(self.nodes),
            "cycle_counts": {
                status: sum(slot.get("status") == status for slot in slots)
                for status in ("pending", "running", "success", "failed", "skipped")
            },
            "nodes": sort_nodes([node_latest(self.store.results, node, now) for node in self.nodes]),
            "workers": list(self.current.values()),
            "events": self.events[-30:],
            "interrupted": len(self.interrupted),
            "last_error": self.last_error,
            "retention": {"raw_days": RAW_DAYS, "index_days": INDEX_DAYS},
            "updated_ts": time.time(),
        }

    def publish_state(self) -> None:
        now = time.monotonic()
        if now - self._last_state_write < 0.5:
            return
        atomic_json(self.lab / "state.json", self.state())
        self._last_state_write = now

    async def run_worker(
        self, lane: int, worker: ProbeWorker, cycle: dict[str, Any],
    ) -> tuple[dict[str, Any], dict[str, Any]] | None:
        """Own a lane from startup through at most one atomic slot claim."""
        pending = sorted(
            (slot for slot in cycle["slots"] if slot["status"] == "pending"),
            key=lambda slot: slot["planned_ts"],
        )
        now = time.time()
        slot = pending[0] if pending else None
        if lane and (slot is None or slot["planned_ts"] > now):
            self.event("reserve_stop", worker=lane, reason="no overdue pending slot")
            return None
        self.current[lane] = {
            "worker": lane, "node": slot["name"], "started_ts": now,
            "planned_ts": slot["planned_ts"], "phase": "starting",
            "status": "starting", "reserve": lane > 0,
            "nebula": worker_nebula_state(worker),
        }
        self.event(
            "worker_start", worker=lane,
            reason="baseline" if lane == 0 else "overdue planned slot",
        )
        if worker.broker is None:
            await worker.start()
            self.current[lane]["nebula"] = worker_nebula_state(worker)
        pending = sorted(
            (item for item in cycle["slots"] if item["status"] == "pending"),
            key=lambda item: item["planned_ts"],
        )
        if not pending:
            self.event("reserve_stop", worker=lane, reason="cycle completed during startup")
            return None
        if lane:
            slot = next(
                (item for item in pending if item["planned_ts"] <= time.time()), None,
            )
            if slot is None:
                self.event("reserve_stop", worker=lane, reason="caught up during startup")
                return None
        else:
            slot = pending[0]
        slot.update({
            "status": "running", "claimed_by": lane,
            "claimed_ts": time.time(), "attempt_id": str(uuid.uuid4()),
        })
        await self.store.save_cycle(cycle)
        current = self.current[lane]
        current.update({
            "node": slot["name"], "started_ts": slot["claimed_ts"],
            "planned_ts": slot["planned_ts"], "phase": "probe",
            "status": "probing", "nebula": worker_nebula_state(worker),
        })
        if not self.pause_event.is_set():
            current["status"] = "paused"
        return slot, await worker.probe(slot)

    async def run(self) -> None:
        self.status = "starting"
        workers: dict[int, ProbeWorker] = {}
        try:
            self.processes.start_mihomo()
            self.status = "running"
            while not self.stop_event.is_set():
                selected = self.next_cycle()
                if selected is None:
                    self.status = "waiting_next_cycle"
                    self.cycle = self.store.cycles.get(cycle_id_for(time.time()))
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(self.stop_event.wait(), 5)
                    continue
                cycle, is_new = selected
                self.cycle = cycle
                if is_new:
                    now = time.time()
                    for slot in cycle["slots"]:
                        if slot["planned_ts"] < now and slot["status"] == "pending":
                            slot["status"] = "skipped"
                            slot["skip_reason"] = "planned slot expired before service start"
                await self.store.save_cycle(cycle)
                self.status = "running"
                self.event("cycle_start", cycle_id=cycle["cycle_id"], partial=cycle["partial"])
                tasks: dict[int, asyncio.Task[Any]] = {}
                try:
                    while not self.stop_event.is_set():
                        self.publish_state()
                        pending = [
                            slot for slot in cycle["slots"] if slot["status"] == "pending"
                        ]
                        if not pending and not tasks:
                            break
                        for lane, task in list(tasks.items()):
                            if not task.done():
                                continue
                            tasks.pop(lane)
                            worker = workers[lane]
                            try:
                                result = task.result()
                                if result is not None:
                                    slot, record = result
                                    slot["status"] = "success" if record["success"] else "failed"
                                    await self.store.record(record)
                                    if not record["success"]:
                                        self.last_error = f"{record['node']}: {record['error']}"
                            except Exception as exc:  # noqa: BLE001 - lane startup is observable
                                self.last_error = f"lane {lane} startup: {exc}"
                                self.event("worker_error", worker=lane, error=str(exc)[:500])
                            finally:
                                self.current.pop(lane, None)
                                if lane:
                                    await worker.close()
                                    workers.pop(lane)
                            await self.store.save_cycle(cycle)
                        if self.stop_event.is_set():
                            break
                        pending = sorted(
                            (slot for slot in cycle["slots"] if slot["status"] == "pending"),
                            key=lambda slot: slot["planned_ts"],
                        )
                        if not self.pause_event.is_set():
                            # Keep reaping finished probes while paused, but do
                            # not claim or start any new slot.
                            await asyncio.sleep(0.5)
                            continue
                        active = set(tasks)
                        now = time.time()
                        if pending and 0 not in active:
                            lane = 0
                        elif reserve_wanted(pending, now=now, active_workers=len(active)):
                            lane = next((index for index in (1, 2) if index not in active), -1)
                        else:
                            lane = -1
                        if lane >= 0:
                            worker = workers.get(lane) or ProbeWorker(lane, self.processes)
                            workers[lane] = worker
                            tasks[lane] = asyncio.create_task(
                                self.run_worker(lane, worker, cycle),
                            )
                        if tasks:
                            await asyncio.wait(
                                set(tasks.values()), timeout=0.5,
                                return_when=asyncio.FIRST_COMPLETED,
                            )
                        else:
                            with contextlib.suppress(TimeoutError):
                                await asyncio.wait_for(self.stop_event.wait(), 1)
                        self.publish_state()
                finally:
                    for task in tasks.values():
                        task.cancel()
                    if tasks:
                        results = await asyncio.gather(*tasks.values(), return_exceptions=True)
                        for lane, result in zip(list(tasks), results, strict=True):
                            if not isinstance(result, tuple):
                                continue
                            slot, record = result
                            slot["status"] = "success" if record["success"] else "failed"
                            await self.store.record(record)
                        await self.store.save_cycle(cycle)
                    for lane, worker in list(workers.items()):
                        if lane:
                            await worker.close()
                            workers.pop(lane)
                    self.current.clear()
                if not self.stop_event.is_set():
                    cycle["completed_ts"] = time.time()
                    await self.store.save_cycle(cycle)
                    self.store.cleanup(time.time())
        finally:
            for worker in workers.values():
                await worker.close()
            self.processes.close()
            self.status = "stopped"
            self.current = {}
            atomic_json(self.lab / "state.json", self.state())


def load_monitor_state(lab: Path = LAB) -> dict[str, Any]:
    try:
        state = json.loads((lab / "state.json").read_text())
    except (OSError, ValueError):
        state = {}
    nodes = json.loads((lab / "nodes.json").read_text())
    records = []
    for path in (lab / "results").glob("*/*.jsonl"):
        records.extend(read_jsonl(path))
    now = time.time()
    state["nodes"] = sort_nodes([node_latest(records, node, now) for node in nodes])
    for worker in state.get("workers", []):
        worker["elapsed_s"] = round(max(0, now - worker.get("started_ts", now)), 1)
    state["retention"] = {"raw_days": RAW_DAYS, "index_days": INDEX_DAYS}
    return state


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("prepare", "serve", "status", "pause", "resume", "stop"))
    args = parser.parse_args()
    if args.command == "prepare":
        nodes = configure()
        print(json.dumps({"nodes": len(nodes), "runtime": str(LAB), "dashboard_port": DASHBOARD_PORT}))
        return
    if not (LAB / "nodes.json").exists():
        configure()
    if args.command == "status":
        print(json.dumps(load_monitor_state(), ensure_ascii=False, indent=2))
        return
    if args.command != "serve":
        response = httpx.post(
            f"http://127.0.0.1:{DASHBOARD_PORT}/api/{args.command}", trust_env=False, timeout=10,
        )
        response.raise_for_status()
        print(response.text)
        return
    from ttft_monitor.dashboard import serve_monitor_dashboard

    monitor = ContinuousMonitor()
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    server = serve_monitor_dashboard(monitor, port=DASHBOARD_PORT, loop=loop)
    loop.add_signal_handler(signal.SIGTERM, monitor.request_stop)
    loop.add_signal_handler(signal.SIGINT, monitor.request_stop)
    try:
        loop.run_until_complete(monitor.run())
    finally:
        server.shutdown()
        server.server_close()
        loop.close()


if __name__ == "__main__":
    main()
