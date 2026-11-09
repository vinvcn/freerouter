#!/usr/bin/env python3
"""Interactive terminal view of the running NIM web dashboard.

Reads the aggregator's /api/stats once per second; never polls wrappers
directly. Keys: ↑/↓ or j/k select, Enter/d details, b/Esc back, q quit.
Run from the project root:

    scripts/nim_dashboard.py terminal

Set NIM_DASHBOARD_PORT to match the aggregator (default 8010).
"""

from __future__ import annotations

import curses
import json
import time
import urllib.error
import urllib.request

PORT = 8010


def fetch_stats(port: int = PORT) -> dict:
    with urllib.request.urlopen(
        f"http://127.0.0.1:{port}/api/stats", timeout=3.0
    ) as response:
        return json.loads(response.read().decode("utf-8"))


def _fmt(value: object, digits: int = 2) -> str:
    if value is None:
        return "–"
    if isinstance(value, bool):
        return str(value)
    if isinstance(value, (float, int)):
        return f"{value:.{digits}f}"
    return str(value)


def _duration(seconds: float | None) -> str:
    if seconds is None:
        return "–"
    seconds = int(max(0, seconds))
    hours, rem = divmod(seconds, 3600)
    minutes, seconds = divmod(rem, 60)
    if hours:
        return f"{hours}h {minutes:02d}m"
    if minutes:
        return f"{minutes}m {seconds:02d}s"
    return f"{seconds}s"


def _bar(values: list[float], width: int = 60) -> str:
    if not values:
        return "(no samples yet)"
    chars = "▁▂▃▄▅▆▇█"
    high = max(1.0, max(values))
    return "".join(
        "▁" if v <= 0 else chars[min(7, int(v / high * 8))]
        for v in values[-width:]
    )


def _shorten(text: object, width: int) -> str:
    text = "–" if text is None else str(text)
    if len(text) <= width:
        return text
    return text[: max(0, width - 1)] + "…"


def terminal_summary(data: dict, selected: int = 0) -> list[str]:
    instances = data.get("instances") or []
    totals = data.get("totals") or {}
    lines = [
        "NIM instances — live terminal dashboard",
        f"UP {totals.get('instances_up', 0)}/{totals.get('instances', 0)}"
        f"  total TPS 10s={_fmt(totals.get('tps_10s'), 2)}"
        f"  TPS 60s={_fmt(totals.get('tps_60s'), 2)}"
        f"  active={_fmt(totals.get('active_streams'), 0)}",
        "",
        "INSTANCE                  STATE  TPS 1s  TPS 10s  TPS 60s  ACTIVE  TOKENS IN/OUT",
        "─" * 94,
    ]
    if not instances:
        return lines + ["", "No instances discovered; waiting for env files."]
    selected = max(0, min(selected, len(instances) - 1))
    for index, inst in enumerate(instances):
        metrics = inst.get("metrics") or {}
        wins = metrics.get("windows") or {}
        marker = ">" if index == selected else " "
        lines.append(
            f"{marker} {inst['name']:<25} "
            f"{'UP' if inst.get('up') else 'DOWN':4} "
            f"{_fmt(wins.get('tps_1s')):>7} "
            f"{_fmt(wins.get('tps_10s')):>8} "
            f"{_fmt(wins.get('tps_60s')):>8} "
            f"{_fmt(metrics.get('active_streams'), 0):>6} "
            f"{_fmt(metrics.get('prompt_tokens_total'), 0)} / "
            f"{_fmt(metrics.get('completion_tokens_total'), 0)}"
        )
    lines.extend(["", "↑/↓ or j/k select · Enter/d details · q quit"])
    return lines


def terminal_detail(inst: dict, now: float | None = None) -> list[str]:
    """Render full details without exposing prompts or secret tokens."""
    cfg = inst.get("config") or {}
    metrics = inst.get("metrics") or {}
    health = inst.get("health") or {}
    wins = metrics.get("windows") or {}
    lines = [
        f"Instance details: {inst.get('name', '?')}"
        f"  [{'UP' if inst.get('up') else 'DOWN'}]",
        "=" * 88,
        "CONNECTION",
        f"  Node: {cfg.get('node', '–')}   Port: {cfg.get('port', '?')}"
        f"   Proxy: {cfg.get('proxy', '?')}",
        f"  Tab: {cfg.get('label', '–')}",
        f"  API: http://127.0.0.1:{cfg.get('port', '?')}/v1",
        "",
        "HEALTH / BROWSER",
        f"  Wrapper: {'UP' if inst.get('up') else 'DOWN'}"
        f" | Uptime: {_duration((metrics or {}).get('uptime_s'))}"
        f" | Last sample: {_fmt(inst.get('age_s'), 1)}s ago",
        f"  Backend/model: {health.get('backend', '–')} / {health.get('model', '–')}",
        f"  Playground: {'ready' if health.get('ok') else 'not ready'}"
        f"  hCaptcha: {_fmt((health.get('page') or {}).get('hcaptcha'))}"
        f"  widget: {health.get('widget_id', '–')}",
        f"  URL: {_shorten((health.get('page') or {}).get('url'), 100)}",
        f"  Target: {health.get('target_id', '–')}",
        f"  Last sample: {_fmt(inst.get('age_s'))}s ago"
        f" | Last successful: {_fmt(inst.get('last_success_age_s'))}s ago",
        "",
        "THROUGHPUT (tokens/second)",
        f"  TPS 1s={_fmt(wins.get('tps_1s'), 2)}"
        f"  TPS 10s={_fmt(wins.get('tps_10s'), 2)}"
        f"  TPS 60s={_fmt(wins.get('tps_60s'), 2)}",
        f"  req 60s={_fmt(wins.get('req_60s'), 0)}"
        f"  err 60s={_fmt(wins.get('err_60s'), 0)}"
        f"  tokens in/out={_fmt(metrics.get('prompt_tokens_total'), 0)} / "
        f"{_fmt(metrics.get('completion_tokens_total'), 0)}",
        "",
        f"  Last error: {_shorten(metrics.get('last_error') or inst.get('error'), 100)}",
        f"  Last error age: {_fmt(inst.get('last_success_age_s'))}s ago",
        "",
        "TPS 10s trend (last 3 min)",
        _bar(inst.get("history") or []),
        "",
        "Esc/b back · q quit",
    ]
    return lines


def run_terminal(port: int = PORT) -> None:
    """Connect to the running aggregator; don't poll wrappers again."""
    import curses

    def run(screen: curses.window) -> None:
        curses.curs_set(0)
        screen.timeout(200)
        selected = 0
        detail = False
        while True:
            screen.timeout(200)
            key = screen.getch()
            if key in (ord("q"), ord("Q")):
                return
            if key == curses.KEY_UP or key == ord("k"):
                selected = max(0, selected - 1)
            if key == curses.KEY_DOWN or key == ord("j"):
                selected += 1
            if key in (ord("d"), ord("D"), curses.KEY_ENTER, 10, 13):
                detail = True
            if key in (27, ord("b"), curses.KEY_BACKSPACE):
                detail = False
            screen.erase()
            height, width = screen.getmaxyx()
            try:
                stats = fetch_stats()
            except Exception as exc:
                screen.addstr(0, 0, f"dashboard unavailable: {exc}")
                screen.addstr(1, 0, "q quit")
                screen.refresh()
                time.sleep(1)
                continue
            instances = stats.get("instances", [])
            selected = max(0, min(selected, len(instances) - 1))
            if detail and instances:
                lines = terminal_detail(instances[selected], stats.get("now"))
            else:
                lines = terminal_summary(stats, selected)
            for row, line in enumerate(lines[:height - 2]):
                screen.addstr(row, 0, line[: max(0, width - 1)])
            screen.refresh()

    curses.wrapper(run)
