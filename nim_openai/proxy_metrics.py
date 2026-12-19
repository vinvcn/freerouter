"""Rolling proxy metrics. Store numerical time buckets, never request records."""

from __future__ import annotations

import asyncio
import logging
import sqlite3
import time
from collections import Counter, defaultdict
from contextlib import closing
from dataclasses import dataclass, field
from pathlib import Path

log = logging.getLogger(__name__)
WINDOWS = (1, 10, 60, 300, 600, 1800, 3600, 7200, 21600, 43200, 86400, 172800)
FIELDS = (
    "requests",
    "ok",
    "errors",
    "cancelled",
    "attempts",
    "retries",
    "switches",
    "trips",
    "retried",
    "retry_ok",
    "switched",
    "switch_ok",
    "primary_hits",
    "backup_hits",
    "recovered",
    "recovery_ms",
    "first_ms",
    "first_count",
    "input_tokens",
    "output_tokens",
    "inputs",
    "outputs",
    "cache_input",
    "cached",
    "delta_active",
)
COLUMNS = ", ".join(FIELDS)
UPSERT = (
    f"INSERT INTO buckets (resolution, ts, alias, target, {COLUMNS}) VALUES ("
    + ",".join("?" for _ in range(4 + len(FIELDS)))
    + ") ON CONFLICT DO UPDATE SET "
    + ", ".join(f"{k}={k}+excluded.{k}" for k in FIELDS)
)
Key = tuple[str, str]


def bucket_step(seconds):
    resolution = 1 if seconds <= 1800 else 60
    return ((seconds // resolution + 95) // 96) * resolution


def ratio(a, b):
    return a / b if b else None


def describe(c, seconds):
    return dict(
        requests_window=c["requests"],
        errors_window=c["errors"],
        cancelled=c["cancelled"],
        success_rate=ratio(c["ok"], c["ok"] + c["errors"]),
        tps_window=ratio(c["output_tokens"], seconds) if c["outputs"] else None,
        ttft_ms=ratio(c["first_ms"], c["first_count"]),
        cache_rate=ratio(c["cached"], c["cache_input"]),
        tokens_window={
            "input": c["input_tokens"] if c["inputs"] else None,
            "output": c["output_tokens"] if c["outputs"] else None,
        },
        retries=c["retries"],
        switches=c["switches"],
        trips=c["trips"],
        retry_rate=ratio(c["retry_ok"], c["retried"]),
        switch_rate=ratio(c["switch_ok"], c["switched"]),
        primary_rate=ratio(c["primary_hits"], c["ok"]),
        backup_rate=ratio(c["backup_hits"], c["ok"]),
        recovery_s=ratio(c["recovery_ms"], 1000 * c["recovered"]),
        attempts=c["attempts"],
        amplification=ratio(c["attempts"], c["requests"]),
        successes=c["ok"],
    )


def summarize(buckets, active, now, window, step):
    total = Counter()
    series = defaultdict(list)
    # Reconstruct end-of-bucket concurrency from changes, never sum gauges.
    current = active
    for ts in range(now // step * step, (now - window) // step * step, -step):
        series["active"].append([ts, current])
        current -= buckets.get(ts, {}).get("delta_active", 0)
    series["active"].reverse()
    for ts, c in sorted(buckets.items()):
        total.update(c)
        values = describe(c, step)
        for key in (
            "retries",
            "switches",
            "trips",
            "retry_rate",
            "switch_rate",
            "primary_rate",
            "backup_rate",
            "amplification",
            "recovery_s",
            "success_rate",
        ):
            value = values[key]
            if value is not None:
                series[key].append(
                    [ts, 100 * value if key.endswith("_rate") else value]
                )
        if c["outputs"]:
            series["tps"].append([ts, values["tps_window"]])
        if c["first_count"]:
            series["ttft"].append([ts, values["ttft_ms"], c["first_count"]])
        if c["cache_input"]:
            series["cache"].append([ts, values["cache_rate"] * 100])
        if c["inputs"] or c["outputs"]:
            series["tokens_hourly"].append(
                [
                    ts,
                    values["tokens_window"]["input"],
                    values["tokens_window"]["output"],
                ]
            )
        series["requests_hourly"].append([ts, c["ok"], c["errors"]])
    return dict(
        **describe(total, window),
        inflight=active,
        as_of=now,
        bucket_s=step,
        series=dict(series),
    )


@dataclass(eq=False)
class Sample:
    key: Key
    start: float = field(default_factory=lambda: time.time())
    counters: Counter = field(default_factory=Counter)
    first: float | None = None

    def token(self, elapsed):
        if self.first is None:
            self.first = self.start + elapsed
            self.counters.update(first_ms=elapsed * 1000, first_count=1)

    def usage(self, usage):
        def valid(n):
            return type(n) is int and 0 <= n < 2**53

        prompt = usage.get("prompt_tokens")
        output = usage.get("completion_tokens")
        details = usage.get("prompt_tokens_details")
        if valid(prompt):
            self.counters.update(inputs=1, input_tokens=prompt)
            cached = details.get("cached_tokens") if isinstance(details, dict) else None
            if valid(cached) and cached <= prompt:
                self.counters.update(cache_input=prompt, cached=cached)
        if valid(output):
            self.counters.update(outputs=1, output_tokens=output)


class ProxyHistory:
    def __init__(self, path: Path | None):
        self.path = Path(str(path) + ".history.sqlite3") if path else None
        self.active = set()
        self._db = None
        self.last_prune = 0

    def begin(self, alias, target=""):
        sample = Sample((alias, target))
        self.active.add(sample)
        return sample

    def _connect(self):
        if self._db is None:
            if self.path:
                self.path.parent.mkdir(parents=True, exist_ok=True)
            db = sqlite3.connect(self.path or ":memory:", timeout=0.1)
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("PRAGMA synchronous=NORMAL")
            db.execute(
                "CREATE TABLE IF NOT EXISTS buckets (resolution INTEGER, ts INTEGER, alias TEXT, target TEXT, "
                + ", ".join(k + " NUMERIC" for k in FIELDS)
                + ", PRIMARY KEY(resolution,ts,alias,target)) WITHOUT ROWID"
            )
            self._db = db
        return self._db

    def close(self):
        if self._db:
            self._db.close()
            self._db = None

    def finish(self, sample, outcome):
        self.active.remove(sample)
        sample.counters.update({"requests": 1, outcome: 1})
        self.record(sample)

    def record(self, sample):
        now = time.time()
        try:
            db = self._connect()
            with db:
                for resolution, retention in ((1, 1800), (60, 172800)):
                    start, end = (
                        int(sample.start) // resolution * resolution,
                        int(now) // resolution * resolution,
                    )
                    cells = defaultdict(Counter)
                    cells[end].update(sample.counters)
                    if start != end and sample.counters["requests"]:
                        cells[start]["delta_active"] += 1
                        cells[end]["delta_active"] -= 1
                    # Allocate output to generation time, matching the dashboard's
                    # provider throughput rather than spiking on the last frame.
                    first = sample.first
                    if first is not None and first < end and cells[end]["outputs"]:
                        count = cells[end]["output_tokens"]
                        cells[end]["output_tokens"] = 0
                        begin = max(
                            int(first) // resolution * resolution, end - retention
                        )
                        for ts in range(begin, end + 1, resolution):
                            length = min(now, ts + resolution) - max(first, ts)
                            cells[ts]["output_tokens"] += (
                                count * max(0, length) / (now - first)
                            )
                            cells[ts]["outputs"] = 1
                    db.executemany(
                        UPSERT,
                        (
                            (resolution, ts, *sample.key, *(c[k] for k in FIELDS))
                            for ts, c in cells.items()
                            if ts >= end - retention
                        ),
                    )
                    if now - self.last_prune >= 60:
                        db.execute(
                            "DELETE FROM buckets WHERE resolution=? AND ts<?",
                            (resolution, end - retention),
                        )
            if now - self.last_prune >= 60:
                self.last_prune = now
        except (OSError, sqlite3.Error):
            log.exception("Proxy window metrics could not be saved")

    async def window(self, seconds):
        if seconds not in WINDOWS:
            raise ValueError("不支持的时间窗口")
        now = int(time.time())
        active = [(x.key, int(x.start)) for x in self.active]
        db = self._connect()
        if not self.path:
            return self._query(db, now, seconds, active)

        # Pin a WAL snapshot before yielding so the live gauge and its deltas
        # represent the same instant even when a stream finishes during a read.
        conn = sqlite3.connect(self.path, check_same_thread=False)
        conn.execute("BEGIN")
        conn.execute("SELECT 1 FROM buckets LIMIT 1").fetchone()

        def read():
            with closing(conn):
                return self._query(conn, now, seconds, active)

        return await asyncio.to_thread(read)

    @staticmethod
    def _query(db, now, seconds, active):
        resolution = 1 if seconds <= 1800 else 60
        step = bucket_step(seconds)
        start = (now - seconds) // resolution * resolution
        grouped = defaultdict(lambda: defaultdict(Counter))
        gauges = Counter()
        # Aggregate only logical requests into the virtual provider.
        provider = ("", "")
        sums = ",".join(f"sum({k})" for k in FIELDS)
        rows = db.execute(
            f"SELECT alias,target,(ts/?)*? AS bucket,{sums} FROM buckets WHERE resolution=? AND ts>? AND ts<=? GROUP BY alias,target,bucket",
            (step, step, resolution, start, now),
        )
        for alias, target, ts, *values in rows:
            c = dict(zip(FIELDS, values))
            grouped[alias, target][ts].update(c)
            if not target:
                grouped[provider][ts].update(c)
        for key, ts in active:
            for scope in [key] if key[1] else [key, provider]:
                gauges[scope] += 1
                buckets = grouped[scope]
                if ts > start:
                    buckets[ts // step * step]["delta_active"] += 1
        return {
            key: summarize(buckets, gauges[key], now, seconds, step)
            for key, buckets in grouped.items()
        }


class ProxyRequest:
    """One client request and its attempts. Retries form a group per target."""

    def __init__(self, history, alias):
        self.history = history
        self.alias = alias.id
        self.primary = next((t.model for t in alias.targets if t.enabled), None)
        self.logical = history.begin(alias.id)
        self.outcome = "errors"
        self.attempt = None
        self.switched_to = False
        self.group = None

    def finish_group(self):
        # Put rate denominators in the same bucket as the final outcome,
        # even when retry backoff crosses a window boundary.
        if self.group and (
            self.group.counters["retried"] or self.group.counters["switched"]
        ):
            self.group.start = time.time()
            self.history.record(self.group)
        self.group = None

    def begin_attempt(self, model, retry):
        total = self.logical.counters
        self.attempt = self.history.begin(self.alias, model)
        self.attempt_outcome = "errors"
        current = self.attempt.counters
        current["attempts"] = 1
        if not retry:
            self.finish_group()
            self.group = Sample((self.alias, model))
            self.switched_to = total["attempts"] > 0
            if self.switched_to:
                total["switches"] += 1
                total["switched"] = 1
                current["switches"] = 1
                self.group.counters["switched"] = 1
        else:
            total["retries"] += 1
            total["retried"] = 1
            current["retries"] = 1
            self.group.counters["retried"] = 1
        total["attempts"] += 1

    def first(self, logical, attempt):
        self.logical.token(logical)
        self.attempt.token(attempt)

    def trip(self):
        for sample in (self.logical, self.attempt):
            sample.counters["trips"] += 1

    def success(self, retry, recovery):
        self.outcome = self.attempt_outcome = "ok"
        hit = "primary_hits" if self.attempt.key[1] == self.primary else "backup_hits"
        for sample in (self.logical, self.group):
            sample.counters["retry_ok"] = int(bool(retry))
            sample.counters["switch_ok"] = int(self.switched_to)
        for sample in (self.logical, self.attempt):
            sample.counters[hit] = 1
            if recovery is not None:
                sample.counters.update(recovered=1, recovery_ms=recovery * 1000)

    def end_attempt(self, usage):
        self.attempt.usage(usage)
        if self.attempt.first is not None:
            self.logical.usage(usage)
        self.history.finish(self.attempt, self.attempt_outcome)

    def end(self):
        self.finish_group()
        self.history.finish(self.logical, self.outcome)
