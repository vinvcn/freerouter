#!/usr/bin/env python3
"""Resumable live benchmark for automatic Playground request racing.

Only the isolated router is mutated. Existing wrappers and the production router
are read for interference/capacity context. Each completed wave is checkpointed
with exact counter deltas; partial waves are discarded on resume.
"""

from __future__ import annotations

import argparse
import asyncio
from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import signal
import time
from typing import Any

import httpx

from nim_openai.sse import SseTokenDetector, complete_sse_events, observe_sse_event

MODEL = "playground/moonshotai/kimi-k3.1-pro"
PROMPT = (
    "Benchmark request with fixed input. Explain the trade-offs between latency, "
    "reliability, and resource cost when redundant requests improve tail latency. "
    "Give a structured, technically precise answer with concrete examples."
)
RACE_COUNTERS = (
    "requests_total",
    "attempts_total",
    "winner_selected_total",
    "losers_cancelled_total",
    "all_failed_total",
    "client_cancelled_total",
    "headers_errors_total",
    "winner_ttft_ms_total",
    "winner_ttft_samples_total",
)
ROUTER_COUNTERS = (
    "requests_total",
    "errors_total",
    "prompt_tokens_total",
    "completion_tokens_total",
    "routes_total",
    "queue_waits_total",
    "queue_timeouts_total",
)
NODE_COUNTERS = (
    "attempts_total",
    "wins_total",
    "cancelled_total",
    "headers_errors_total",
)


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def finite_number(value: Any) -> float | int | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return value


def counter(mapping: Any, key: str) -> float | int:
    value = finite_number((mapping or {}).get(key))
    return value if value is not None else 0


def subtract(before: Mapping[str, Any], after: Mapping[str, Any], keys: tuple[str, ...]) -> dict[str, Any]:
    return {
        key: counter(after, key) - counter(before, key)
        for key in keys
    }


class JsonlStore:
    """Append-only request/snapshot log plus one atomic completed-wave index."""

    def __init__(self, root: Path, config: dict[str, Any]) -> None:
        self.root = root
        self.root.mkdir(parents=True, exist_ok=True)
        self.records_path = root / "requests.jsonl"
        self.snapshots_path = root / "snapshots.jsonl"
        self.costs_path = root / "costs.jsonl"
        self.events_path = root / "events.jsonl"
        self.checkpoint_path = root / "checkpoint.json"
        self._lock = asyncio.Lock()
        self.config = config
        self.corrupt_tail_files: list[str] = []
        for path in (self.records_path, self.snapshots_path, self.costs_path, self.events_path):
            self._quarantine_corrupt_tail(path)
        self.completed: set[str] = set()
        self.resumed_cells: list[str] = []
        self.committed_attempts: dict[str, str] = {}
        self.cost_cells = {
            str(record["cell_id"])
            for record in self._read_jsonl(self.costs_path)
            if record.get("record_type") == "cost" and record.get("cell_id") is not None
        }
        if self.checkpoint_path.exists():
            checkpoint = json.loads(self.checkpoint_path.read_text(encoding="utf-8"))
            previous = checkpoint.get("config_hash")
            if previous is not None and previous != self.config_hash(config):
                raise RuntimeError("checkpoint configuration differs; use a new output directory")
            self.completed = set(checkpoint.get("completed_cells") or [])
            self.resumed_cells = list(checkpoint.get("resumed_cells") or [])
            self.committed_attempts = {
                str(cell_id): str(attempt_id)
                for cell_id, attempt_id in (checkpoint.get("committed_attempts") or {}).items()
            }
            self._write_checkpoint()
        else:
            self._write_json(root / "run-config.json", {**config, "created_at": utc_now()})
            self._write_checkpoint()
        # Partial records may exist for an interrupted cell. The export step
        # filters them out; only cells committed here enter the analysis.

    @staticmethod
    def config_hash(config: Mapping[str, Any]) -> str:
        encoded = json.dumps(config, sort_keys=True, separators=(",", ":")).encode()
        return hashlib.sha256(encoded).hexdigest()

    @staticmethod
    def _read_jsonl(path: Path) -> list[dict[str, Any]]:
        if not path.exists():
            return []
        records = []
        with path.open("rb") as stream:
            lines = stream.readlines()
        for line_number, line in enumerate(lines, 1):
            if not line.strip():
                continue
            if not line.endswith(b"\n") and line_number == len(lines):
                break
            try:
                value = json.loads(line)
            except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                raise RuntimeError(f"corrupt JSONL record: {path}:{line_number}") from exc
            if isinstance(value, dict):
                records.append(value)
        return records

    def _quarantine_corrupt_tail(self, path: Path) -> None:
        if not path.exists():
            return
        raw = path.read_bytes()
        if not raw or raw.endswith(b"\n"):
            return
        valid, separator, tail = raw.rpartition(b"\n")
        if separator:
            path.write_bytes(valid + separator)
        else:
            path.write_bytes(b"")
        quarantine = path.with_suffix(path.suffix + f".corrupt-{utc_now()}")
        quarantine.write_bytes(tail)
        self.corrupt_tail_files.append(str(quarantine))

    @staticmethod
    def _write_json(path: Path, value: Any) -> None:
        temporary = path.with_suffix(path.suffix + ".tmp")
        temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        os.replace(temporary, path)

    @staticmethod
    def _validate_attempt(
        requests: Sequence[Mapping[str, Any]], costs: Sequence[Mapping[str, Any]],
    ) -> None:
        if len(costs) != 1:
            raise RuntimeError("committed attempt must have exactly one matching cost")
        if not requests:
            raise RuntimeError("committed attempt has no request records")
        fields = ("experiment", "concurrency", "lanes", "block", "rep")
        expected = tuple(costs[0].get(field) for field in fields)
        if any(tuple(record.get(field) for field in fields) != expected for record in requests):
            raise RuntimeError("committed attempt request/cost configuration differs")
        concurrency = costs[0].get("concurrency")
        size = costs[0].get("request_count", concurrency)
        if isinstance(size, bool) or not isinstance(size, int) or size <= 0:
            raise RuntimeError("committed attempt request count must be a positive integer")
        if isinstance(concurrency, bool) or not isinstance(concurrency, int) or concurrency <= 0:
            raise RuntimeError("committed attempt concurrency must be a positive integer")
        raw_sequences = [record.get("sequence") for record in requests]
        if (
            len(raw_sequences) != size
            or any(isinstance(value, bool) or not isinstance(value, int) for value in raw_sequences)
        ):
            raise RuntimeError(
                f"committed attempt request sequence must be exactly 0..{size - 1}"
            )
        sequences = [value for value in raw_sequences if isinstance(value, int) and not isinstance(value, bool)]
        if sorted(sequences) != list(range(size)):
            raise RuntimeError(
                f"committed attempt request sequence must be exactly 0..{size - 1}"
            )

    def _write_checkpoint(self) -> None:
        # A cost is recoverable only with its exact attempt's complete request set.
        requests_by_attempt: dict[tuple[str, str], list[dict[str, Any]]] = {}
        for record in self._read_jsonl(self.records_path):
            if record.get("record_type") == "request" and record.get("cell_id") is not None:
                key = (str(record["cell_id"]), str(record.get("attempt_id") or "legacy"))
                requests_by_attempt.setdefault(key, []).append(record)
        costs_by_attempt: dict[tuple[str, str], list[dict[str, Any]]] = {}
        for record in self._read_jsonl(self.costs_path):
            if record.get("record_type") == "cost" and record.get("cell_id") is not None:
                key = (str(record["cell_id"]), str(record.get("attempt_id") or "legacy"))
                costs_by_attempt.setdefault(key, []).append(record)
        recoverable_attempts: Counter[str] = Counter()
        for key, costs in costs_by_attempt.items():
            if costs and requests_by_attempt.get(key):
                recoverable_attempts[key[0]] += 1
        recovered: dict[str, str] = {}
        for key, costs in costs_by_attempt.items():
            requests = requests_by_attempt.get(key, [])
            if not requests:
                continue
            cell_id, attempt_id = key
            if cell_id in self.completed and self.committed_attempts.get(cell_id, "legacy") != attempt_id:
                continue
            if recoverable_attempts[cell_id] > 1:
                raise RuntimeError(f"ambiguous recoverable attempts for cell: {cell_id}")
            self._validate_attempt(requests, costs)
            recovered[cell_id] = attempt_id
        self.completed.update(recovered)
        self.committed_attempts.update(recovered)
        for cell_id in self.completed:
            attempt_id = self.committed_attempts.get(cell_id, "legacy")
            key = (cell_id, attempt_id)
            self._validate_attempt(
                requests_by_attempt.get(key, []), costs_by_attempt.get(key, [])
            )
        self._write_json(self.checkpoint_path, {
            "schema_version": 1,
            "config_hash": self.config_hash(self.config),
            "completed_cells": sorted(self.completed),
            "resumed_cells": sorted(set(self.resumed_cells)),
            "committed_attempts": self.committed_attempts,
            "corrupt_tail_files": self.corrupt_tail_files,
            "updated_at": utc_now(),
        })

    @staticmethod
    def _append(path: Path, records: list[dict[str, Any]]) -> None:
        if not records:
            return
        with path.open("a", encoding="utf-8") as stream:
            for record in records:
                stream.write(json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n")
            stream.flush()
            os.fsync(stream.fileno())

    async def append_requests(self, records: list[dict[str, Any]]) -> None:
        async with self._lock:
            await asyncio.to_thread(self._append, self.records_path, records)

    async def append_cost(self, record: dict[str, Any]) -> None:
        async with self._lock:
            cell_id = str(record["cell_id"])
            if cell_id in self.cost_cells or cell_id in self.completed:
                raise RuntimeError(f"cost already committed for cell: {cell_id}")
            await asyncio.to_thread(self._append, self.costs_path, [record])
            self.cost_cells.add(cell_id)

    async def append_snapshots(self, records: list[dict[str, Any]]) -> None:
        async with self._lock:
            await asyncio.to_thread(self._append, self.snapshots_path, records)

    async def event(self, event: str, **fields: Any) -> None:
        record = {"ts": utc_now(), "monotonic": time.monotonic(), "event": event, **fields}
        async with self._lock:
            await asyncio.to_thread(self._append, self.events_path, [record])
        print(json.dumps(record, ensure_ascii=False), flush=True)

    async def commit(self, cell: Mapping[str, Any], *, resumed: bool) -> None:
        async with self._lock:
            cell_id = str(cell["cell_id"])
            if cell_id in self.completed:
                raise RuntimeError(f"cell already committed: {cell_id}")
            if cell_id not in self.cost_cells:
                raise RuntimeError(f"cost must be durable before cell commit: {cell_id}")
            attempt_id = str(cell.get("attempt_id") or "legacy")
            requests = [
                record for record in self._read_jsonl(self.records_path)
                if record.get("record_type") == "request"
                and str(record.get("cell_id")) == cell_id
                and str(record.get("attempt_id") or "legacy") == attempt_id
            ]
            costs = [
                record for record in self._read_jsonl(self.costs_path)
                if record.get("record_type") == "cost"
                and str(record.get("cell_id")) == cell_id
                and str(record.get("attempt_id") or "legacy") == attempt_id
            ]
            self._validate_attempt(requests, costs)
            if resumed:
                self.resumed_cells.append(cell_id)
            self.completed.add(cell_id)
            self.committed_attempts[cell_id] = attempt_id
            await asyncio.to_thread(self._write_checkpoint)
        await self.event("cell_committed", **cell)


class MetricsReader:
    def __init__(self, isolated: httpx.AsyncClient, production: httpx.AsyncClient) -> None:
        self.isolated = isolated
        self.production = production

    @staticmethod
    def select(metrics: Mapping[str, Any]) -> dict[str, Any]:
        routing = metrics.get("routing") or {}
        return {
            "requests_total": counter(metrics, "requests_total"),
            "errors_total": counter(metrics, "errors_total"),
            "prompt_tokens_total": counter(metrics, "prompt_tokens_total"),
            "completion_tokens_total": counter(metrics, "completion_tokens_total"),
            "routes_total": counter(routing, "routes_total"),
            "queue_waits_total": counter(routing, "queue_waits_total"),
            "queue_timeouts_total": counter(routing, "queue_timeouts_total"),
            "queued_now": counter(routing, "queued_now"),
            "inflight": dict(routing.get("inflight") or {}),
            "race": (routing.get("playground_race") or {}),
        }

    async def read(self) -> dict[str, Any]:
        async def get(client: httpx.AsyncClient) -> dict[str, Any]:
            response = await client.get("/metrics")
            response.raise_for_status()
            return self.select(response.json())

        wrapper, production = await asyncio.gather(get(self.isolated), get(self.production))
        return {
            "monotonic": time.monotonic(),
            "wall_ts": time.time(),
            "wrapper": wrapper,
            "production": production,
        }

    @staticmethod
    def external_inflight(snapshot: Mapping[str, Any]) -> float | int:
        return sum(counter(snapshot["production"]["inflight"], key) for key in snapshot["production"]["inflight"])

    @classmethod
    def delta(cls, before: Mapping[str, Any], after: Mapping[str, Any]) -> dict[str, Any]:
        wrapper = subtract(before["wrapper"], after["wrapper"], ROUTER_COUNTERS)
        production = subtract(before["production"], after["production"], ROUTER_COUNTERS)
        br = before["wrapper"].get("race") or {}
        ar = after["wrapper"].get("race") or {}
        cost = subtract(br, ar, RACE_COUNTERS)
        cost["queue_waits_total"] = wrapper["queue_waits_total"]
        bm = ((br.get("models") or {}).get(MODEL) or {}).get("nodes") or {}
        am = ((ar.get("models") or {}).get(MODEL) or {}).get("nodes") or {}
        nodes = {}
        for name in sorted(bm.keys() | am.keys()):
            values = subtract(bm.get(name) or {}, am.get(name) or {}, NODE_COUNTERS)
            if any(values.values()):
                nodes[name] = values
        cost["nodes"] = nodes
        return {"cost_delta": cost, "wrapper_delta": wrapper, "production_delta": production}


class Monitor:
    def __init__(self, reader: MetricsReader, store: JsonlStore, cell: Mapping[str, Any], interval: float) -> None:
        self.reader = reader
        self.store = store
        self.context = dict(cell)
        self.interval = interval
        self.stop = asyncio.Event()
        self.latest: dict[str, Any] | None = None
        self.task: asyncio.Task[None] | None = None

    async def sample(self) -> dict[str, Any]:
        snapshot = await self.reader.read()
        snapshot.update(self.context)
        snapshot["external_inflight_total"] = self.reader.external_inflight(snapshot)
        snapshot["router_queued_now"] = counter(snapshot["wrapper"], "queued_now")
        snapshot["wrapper_queue_wait_total"] = counter(snapshot["wrapper"], "queue_waits_total")
        self.latest = snapshot
        await self.store.append_snapshots([snapshot])
        return snapshot

    async def run(self) -> None:
        while not self.stop.is_set():
            try:
                await self.sample()
            except (httpx.HTTPError, OSError, ValueError) as exc:
                await self.store.event("metrics_sample_error", error=f"{type(exc).__name__}: {exc}", **self.context)
            try:
                await asyncio.wait_for(self.stop.wait(), timeout=self.interval)
            except TimeoutError:
                pass

    async def __aenter__(self) -> "Monitor":
        await self.sample()
        self.task = asyncio.create_task(self.run(), name=f"race-metrics-{self.context['cell_id']}")
        return self

    async def __aexit__(self, *args: Any) -> None:
        self.stop.set()
        if self.task is not None:
            await self.task
        await self.sample()


async def stream_request(
    client: httpx.AsyncClient,
    cell: Mapping[str, Any],
    sequence: int,
    max_tokens: int,
    reader: MetricsReader,
    canary: bool = True,
) -> dict[str, Any]:
    body = {
        "model": MODEL,
        "messages": [{"role": "user", "content": PROMPT}],
        "stream": True,
        "stream_options": {"include_usage": True},
        "max_tokens": max_tokens,
        "temperature": 0,
        "seed": 0,
    }
    started = time.perf_counter()
    record: dict[str, Any] = {
        "record_type": "request",
        **cell,
        "sequence": sequence,
        "request_id": f"{cell['cell_id']}-{sequence}",
        "wall_started_ts": time.time(),
        "started_monotonic": started,
        "status": None,
        "done": False,
        "ttft_ms": None,
        "headers_ms": None,
        "total_ms": None,
        "usage": None,
        "finish_reasons": [],
        "sse_errors": [],
        "response_bytes": 0,
        "error": None,
        "canary": canary,
        "body_sha256": hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest(),
    }
    buffer = b""
    detector = SseTokenDetector()
    try:
        before = await reader.read()
        record["external_inflight_start"] = reader.external_inflight(before)
        record["queue_wait_start"] = counter(before["production"], "queue_waits_total")
        record["router_queue_wait_start"] = counter(before["wrapper"], "queue_waits_total")
        started = time.perf_counter()
        record["started_monotonic"] = started
        record["wall_started_ts"] = time.time()
        headers = {"x-nim-race-canary": "1"} if canary else {}
        async with client.stream("POST", "/v1/chat/completions", json=body, headers=headers) as response:
            record["status"] = response.status_code
            record["headers_ms"] = (time.perf_counter() - started) * 1000
            record["winner_headers"] = {
                key: value for key, value in response.headers.items()
                if key.lower().startswith("x-race")
            }
            if response.status_code != 200:
                raw = await response.aread()
                record["response_bytes"] = len(raw)
                record["error_body"] = raw[:2000].decode(errors="replace")
            else:
                async for chunk in response.aiter_bytes():
                    record["response_bytes"] += len(chunk)
                    buffer += chunk
                    if detector.observe(chunk):
                        if record["ttft_ms"] is None:
                            record["ttft_ms"] = (time.perf_counter() - started) * 1000
                    events, buffer = complete_sse_events(buffer)
                    for event in events:
                        error, usage = observe_sse_event(event)
                        if error:
                            record["sse_errors"].append(error)
                        if usage is not None:
                            record["usage"] = usage
                        for line in event.replace(b"\r\n", b"\n").split(b"\n"):
                            if line.startswith(b"data:") and line[5:].strip() == b"[DONE]":
                                record["done"] = True
                                continue
                            if not line.startswith(b"data:") or line[5:].strip() == b"[DONE]":
                                continue
                            try:
                                payload = json.loads(line[5:].strip())
                            except ValueError:
                                continue
                            for choice in payload.get("choices") or []:
                                if choice.get("finish_reason") is not None:
                                    record["finish_reasons"].append(choice["finish_reason"])
                if buffer:
                    if detector.finish() and record["ttft_ms"] is None:
                        record["ttft_ms"] = (time.perf_counter() - started) * 1000
                    error, usage = observe_sse_event(buffer)
                    if error:
                        record["sse_errors"].append(error)
                    if usage is not None:
                        record["usage"] = usage
                    for line in buffer.replace(b"\r\n", b"\n").split(b"\n"):
                        if line.startswith(b"data:") and line[5:].strip() == b"[DONE]":
                            record["done"] = True
    except Exception as exc:
        record["error"] = f"{type(exc).__name__}: {exc}"
    finally:
        record["ended_monotonic"] = time.perf_counter()
        record["total_ms"] = (record["ended_monotonic"] - started) * 1000
        try:
            after = await reader.read()
            record["external_inflight_end"] = reader.external_inflight(after)
            record["queue_wait_end"] = counter(after["production"], "queue_waits_total")
            record["router_queue_wait_end"] = counter(after["wrapper"], "queue_waits_total")
        except (httpx.HTTPError, OSError, ValueError) as exc:
            record["metrics_error"] = f"{type(exc).__name__}: {exc}"
    return record


class Benchmark:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.root = Path(args.output).resolve()
        self.config = {
            "schema_version": 2,
            "model": MODEL,
            "prompt": PROMPT,
            "max_tokens": args.max_tokens,
            "request_timeout_s": args.request_timeout,
            "scope": args.scope,
            "admission": "degraded",
            "canary": args.canary,
            "main_concurrency": 3,
            "main_requests_per_lane": 0 if args.pressure_only else args.main_requests,
            "pressure_only": args.pressure_only,
            "pressure_concurrencies": [1, 5, 10],
            "pressure_requests_per_lane": args.pressure_requests,
            "lanes": [1, 2, 3, 4, 5],
            "external_limit": args.external_limit,
            "queue_limit": args.queue_limit,
        }
        self.store = JsonlStore(self.root, self.config)
        self.stop = asyncio.Event()
        self.limits = httpx.Limits(max_connections=64, max_keepalive_connections=32)
        self.timeout = httpx.Timeout(args.request_timeout, connect=15.0)

    def install_signals(self) -> None:
        def stop() -> None:
            self.stop.set()
            for task in asyncio.all_tasks():
                if task is not asyncio.current_task():
                    task.cancel()
        try:
            loop = asyncio.get_running_loop()
            for sig in (signal.SIGINT, signal.SIGTERM):
                loop.add_signal_handler(sig, stop)
        except (NotImplementedError, RuntimeError):
            pass

    def check_stopped(self) -> None:
        if self.stop.is_set():
            raise asyncio.CancelledError()

    async def settings(self, client: httpx.AsyncClient, lanes: int) -> dict[str, Any]:
        desired = {
            "enabled": lanes > 1, "lanes": max(2, lanes),
            "admission": "degraded", "scope": self.args.scope,
        }
        response = await client.get("/control/playground-race/settings")
        response.raise_for_status()
        def routing(snapshot: Mapping[str, Any]) -> dict[str, Any]:
            current = (snapshot.get("models") or {}).get(MODEL) or {}
            return {key: current.get(key) for key in desired}

        before = response.json()
        if routing(before) != desired:
            response = await client.post("/control/playground-race/settings", json={
                "action": "set_model", "model": MODEL, **desired,
            })
            response.raise_for_status()
            after = response.json()
            if routing(after) != desired:
                raise RuntimeError(f"race settings readback failed for lanes={lanes}")
        await asyncio.sleep(0.05)
        verify = await client.get("/control/playground-race/settings")
        verify.raise_for_status()
        if routing(verify.json()) != desired:
            raise RuntimeError(f"race settings verification failed for lanes={lanes}")
        return desired

    async def guard(self, reader: MetricsReader, cell: Mapping[str, Any]) -> None:
        waited = 0.0
        while True:
            snapshot = await reader.read()
            external = reader.external_inflight(snapshot)
            queued = counter(snapshot["production"], "queued_now")
            if self.stop.is_set():
                raise asyncio.CancelledError()
            if external <= self.args.external_limit and queued <= self.args.queue_limit:
                if waited:
                    await self.store.event("safety_gate_released", waited_s=round(waited, 3), external_inflight=external, production_queued=queued, **cell)
                return
            await self.store.event("safety_gate_wait", external_inflight=external, production_queued=queued, external_limit=self.args.external_limit, queue_limit=self.args.queue_limit, **cell)
            await asyncio.sleep(self.args.guard_interval)
            self.check_stopped()
            waited += self.args.guard_interval
            if waited >= self.args.guard_timeout:
                raise TimeoutError(f"safety gate still busy after {waited}s: external={external}, queued={queued}")

    async def run_cell(
        self,
        client: httpx.AsyncClient,
        reader: MetricsReader,
        cell: Mapping[str, Any],
        concurrency: int,
    ) -> None:
        self.check_stopped()
        cell_id = str(cell["cell_id"])
        if cell_id in self.store.completed:
            return
        resumed = False
        attempt_id = f"{utc_now()}-{os.getpid()}"
        cell = {**cell, "attempt_id": attempt_id, "request_count": concurrency}
        if cell_id in self.store.cost_cells:
            raise RuntimeError(f"cost without committed request records: {cell_id}")
        if any(
            record.get("cell_id") == cell_id
            for record in self.store._read_jsonl(self.store.records_path)
        ):
            resumed = True
            await self.store.event("incomplete_cell_resumed", **cell)
        await self.store.event("cell_started", **cell)
        await self.settings(client, int(cell["lanes"]))
        # Disable only affects subsequent cells; in-flight requests are never cancelled by settings.
        await self.guard(reader, cell)
        before = await reader.read()
        async with Monitor(reader, self.store, cell, self.args.metrics_interval):
            tasks = [
                asyncio.create_task(stream_request(
                    client, cell, sequence, self.args.max_tokens, reader, canary=self.args.canary,
                ))
                for sequence in range(concurrency)
            ]
            try:
                records = await asyncio.gather(*tasks)
            except BaseException:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                raise
            await self.store.append_requests(records)
        after = await reader.read()
        deltas = reader.delta(before, after)
        await self.store.append_cost({"record_type": "cost", **cell, **deltas, "wall_ts": time.time()})
        await self.store.commit(cell, resumed=resumed)
        success = sum(
            item["status"] == 200 and item["done"] and item["ttft_ms"] is not None
            and not item.get("error") and not item.get("sse_errors")
            for item in records
        )
        await self.store.event("cell_finished", successes=success, requests=len(records), **deltas["cost_delta"], **cell)

    async def run_phase(
        self, client: httpx.AsyncClient, reader: MetricsReader, phase: str,
        concurrency: int, total: int,
    ) -> None:
        remaining = total
        while remaining:
            size = min(concurrency, remaining)
            rep = total - remaining + 1
            for lanes in (1, 2, 3, 4, 5):
                cell = {
                    "experiment": "benefit" if phase == "main" else "stability",
                    "concurrency": concurrency, "lanes": lanes,
                    "block": 1, "rep": rep,
                    "scope": self.args.scope, "admission": "degraded",
                    "canary": self.args.canary,
                    "cell_id": f"{phase}-c{concurrency}-n{lanes}-start{rep:04d}",
                }
                await self.run_cell(client, reader, cell, size)
            remaining -= size

    async def run(self) -> None:
        self.install_signals()
        async with httpx.AsyncClient(base_url=self.args.base_url, limits=self.limits, timeout=self.timeout) as client, httpx.AsyncClient(base_url=self.args.production_url, limits=self.limits, timeout=httpx.Timeout(10.0)) as production:
            reader = MetricsReader(client, production)
            response = await client.get("/health")
            response.raise_for_status()
            health = response.json()
            JsonlStore._write_json(self.root / "environment.json", {
                "captured_at": utc_now(), "base_url": self.args.base_url,
                "production_metrics_url": self.args.production_url,
                "health": health, "config": self.config,
            })
            try:
                if not self.args.pressure_only:
                    await self.run_phase(client, reader, "main", 3, self.args.main_requests)
                if self.args.pressure or self.args.pressure_only:
                    for concurrency in (1, 5, 10):
                        await self.run_phase(
                            client, reader, f"pressure-c{concurrency}", concurrency,
                            self.args.pressure_requests,
                        )
            finally:
                cleanup_error = None
                try:
                    await asyncio.shield(self.settings(client, 1))
                except (asyncio.CancelledError, httpx.HTTPError, OSError, RuntimeError) as exc:
                    cleanup_error = f"{type(exc).__name__}: {exc}"
                await asyncio.shield(self.store.event(
                    "benchmark_finished", stopped=self.stop.is_set(),
                    cleanup_error=cleanup_error, completed_cells=len(self.store.completed),
                ))
                if cleanup_error is not None:
                    raise RuntimeError(f"failed to disable isolated racing: {cleanup_error}")


def export_committed(root: Path) -> dict[str, Any]:
    """Export only completed cells; partial attempts remain in raw JSONL files."""
    checkpoint = json.loads((root / "checkpoint.json").read_text(encoding="utf-8"))
    completed = set(checkpoint.get("completed_cells") or [])
    committed_attempts = {
        str(cell_id): str(attempt_id)
        for cell_id, attempt_id in (checkpoint.get("committed_attempts") or {}).items()
    }
    records = []
    seen_cost_cells: set[str] = set()
    for name in ("requests.jsonl", "costs.jsonl"):
        for record in JsonlStore._read_jsonl(root / name):
            cell_id = str(record.get("cell_id"))
            if cell_id not in completed or str(record.get("attempt_id") or "legacy") != committed_attempts.get(cell_id, "legacy"):
                continue
            if record.get("record_type") == "cost":
                if cell_id in seen_cost_cells:
                    raise RuntimeError(f"duplicate committed cost record: {cell_id}")
                seen_cost_cells.add(str(cell_id))
            records.append(record)
    for cell_id in completed:
        attempt_id = committed_attempts.get(cell_id, "legacy")
        selected = [
            record for record in records
            if str(record.get("cell_id")) == cell_id
            and str(record.get("attempt_id") or "legacy") == attempt_id
        ]
        JsonlStore._validate_attempt(
            [record for record in selected if record.get("record_type") == "request"],
            [record for record in selected if record.get("record_type") == "cost"],
        )
    snapshots = [
        record for record in JsonlStore._read_jsonl(root / "snapshots.jsonl")
        if str(record.get("cell_id")) in completed
        and str(record.get("attempt_id") or "legacy") == committed_attempts.get(str(record.get("cell_id")), "legacy")
    ]
    JsonlStore._write_json(root / "committed-records.json", records)
    JsonlStore._write_json(root / "committed-snapshots.json", snapshots)
    return {
        "completed_cells": len(completed),
        "request_records": sum(record.get("record_type") == "request" for record in records),
        "cost_records": len(seen_cost_cells),
        "snapshots": len(snapshots),
        "checkpoint_updated_at": checkpoint.get("updated_at"),
        "committed_attempts": committed_attempts,
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--export-only", action="store_true")
    parser.add_argument("--base-url", default="http://127.0.0.1:18011")
    parser.add_argument("--production-url", default="http://127.0.0.1:8011")
    parser.add_argument("--output", required=True)
    parser.add_argument("--max-tokens", type=int, default=300)
    parser.add_argument("--request-timeout", type=float, default=600.0)
    parser.add_argument("--scope", choices=("canary", "all"), default="canary")
    parser.add_argument("--canary", action=argparse.BooleanOptionalAction, default=True)
    parser.add_argument("--main-requests", type=int, default=200)
    pressure_mode = parser.add_mutually_exclusive_group()
    pressure_mode.add_argument("--pressure", action="store_true", help="run pressure after the main matrix")
    pressure_mode.add_argument("--pressure-only", action="store_true", help="run pressure without repeating the main matrix")
    parser.add_argument("--pressure-requests", type=int, default=30)
    parser.add_argument("--external-limit", type=int, default=10)
    parser.add_argument("--queue-limit", type=int, default=0)
    parser.add_argument("--guard-interval", type=float, default=15.0)
    parser.add_argument("--guard-timeout", type=float, default=3600.0)
    parser.add_argument("--metrics-interval", type=float, default=5.0)
    args = parser.parse_args()
    if args.max_tokens != 300:
        parser.error("this acceptance run fixes max_tokens=300")
    pressure_requested = args.pressure or args.pressure_only
    if not args.pressure_only and args.main_requests < 200:
        parser.error("acceptance requires >=200 main requests per lane")
    if pressure_requested and args.pressure_requests < 30:
        parser.error("acceptance requires >=30 pressure requests per lane")
    return args


def main() -> None:
    args = parse_args()
    if args.export_only:
        print(json.dumps(export_committed(Path(args.output).resolve()), indent=2))
    else:
        asyncio.run(Benchmark(args).run())


if __name__ == "__main__":
    main()
