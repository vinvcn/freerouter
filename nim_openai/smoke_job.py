"""Background dashboard smoke runs with raw per-request evidence.

A smoke run sends one fixed streaming profile through the local router:
20 client requests, one prompt, temperature 0, 32 completion tokens,
concurrency 3 and no client retries. Playground runs record the race
settings observed at job start; they never toggle racing themselves.
"""

from __future__ import annotations

import http.client
import json
import os
import re
import socket
import threading
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from .request_metrics import percentile

SMOKE_TOTAL = 20
SMOKE_CONCURRENCY = 3
SMOKE_TIMEOUT_S = 600.0
SMOKE_MAX_TOKENS = 32
SMOKE_PROMPT = (
    "In one short sentence, explain why fixed, reproducible benchmarks "
    "are useful when comparing model serving latency."
)
KEEP_RUNS = 20
RUN_ID_RE = re.compile(r"^\d{8}T\d{12}-[0-9a-f]{6}$")
_SLUG_RE = re.compile(r"[^a-zA-Z0-9._-]+")


class SmokeJobError(RuntimeError):
    """A dashboard-visible smoke job refusal."""

    def __init__(
        self, message: str, status: int = 409, code: str = "smoke_conflict",
    ) -> None:
        super().__init__(message)
        self.status = status
        self.code = code


def model_slug(model: str) -> str:
    slug = _SLUG_RE.sub("-", model).strip(".-")
    return slug[:120] or "model"


def _utc_iso(ts: float | None) -> str | None:
    if ts is None:
        return None
    return datetime.fromtimestamp(ts, timezone.utc).isoformat()


def _http_json(url: str, timeout: float) -> dict[str, Any]:
    request = urllib.request.Request(url, headers={"accept": "application/json"})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        payload = json.loads(response.read().decode("utf-8"))
    if not isinstance(payload, dict):
        raise ValueError("response must be a JSON object")
    return payload


def _race_snapshot(payload: dict[str, Any], model: str) -> dict[str, Any] | None:
    routing = payload.get("routing")
    if not isinstance(routing, dict):
        return None
    race = routing.get("playground_race")
    if not isinstance(race, dict):
        return None
    models = race.get("models")
    if not isinstance(models, dict):
        return None
    raw = models.get(model)
    if not isinstance(raw, dict):
        raw = {}
    nodes = raw.get("nodes") if isinstance(raw.get("nodes"), dict) else {}
    snapshot = {
        "requests_total": int(raw.get("requests_total") or 0),
        "attempts_total": int(raw.get("attempts_total") or 0),
        "winner_selected_total": int(raw.get("winner_selected_total") or 0),
        "losers_cancelled_total": int(raw.get("losers_cancelled_total") or 0),
        "nodes": {
            str(name): {
                "attempts_total": int(entry.get("attempts_total") or 0),
                "wins_total": int(entry.get("wins_total") or 0),
            }
            for name, entry in nodes.items()
            if isinstance(entry, dict)
        },
    }
    snapshot["node_order"] = list(snapshot["nodes"])
    return snapshot


RACE_SETTING_KEYS = (
    "enabled", "lanes", "admission", "scope",
    "disabled_by_guard", "guard_disabled_reason",
)


def _settings_signature(settings: dict[str, Any] | None) -> dict[str, Any] | None:
    if settings is None:
        return None
    return {key: settings.get(key) for key in RACE_SETTING_KEYS}


def _diff_race(
    before: dict[str, Any] | None,
    after: dict[str, Any] | None,
    *,
    started: int,
    mode: str,
    settings: dict[str, Any] | None,
    settings_after: dict[str, Any] | None,
) -> dict[str, Any]:
    """Attribute router race counters to one run only when it is exclusive.

    A global before/after delta is not attributable when another Playground
    request raced the same model, or when settings changed mid-run. In those
    cases the smoke request/TTFT stats stay valid, but race attribution is
    reported as unavailable rather than guessed.
    """
    result: dict[str, Any] = {
        "mode": mode,
        "settings": settings,
        "settings_after": settings_after,
        "settings_changed": (
            _settings_signature(settings) != _settings_signature(settings_after)
        ),
        "available": False,
        "exclusive": False,
        "requests_delta": None,
        "winner_delta": None,
        "attempts": None,
        "winner_selected": None,
        "losers_cancelled": None,
        "attempts_per_request": None,
        "nodes": {},
        "reason": None,
    }
    if before is None or after is None:
        result["reason"] = "router race metrics unavailable"
        return result
    counters = (
        "requests_total", "attempts_total",
        "winner_selected_total", "losers_cancelled_total",
    )
    deltas = {key: after[key] - before[key] for key in counters}
    if any(value < 0 for value in deltas.values()):
        result["reason"] = "router race counters reset during run"
        return result
    result["requests_delta"] = deltas["requests_total"]
    result["winner_delta"] = deltas["winner_selected_total"]
    if mode != "race" or not settings or not settings.get("enabled") or (
        settings.get("disabled_by_guard")
    ):
        result["reason"] = "single-route baseline: racing disabled"
        return result
    if settings_after is None:
        result["reason"] = "cannot verify race settings unchanged during run"
        return result
    if result["settings_changed"]:
        result["reason"] = "race settings changed during run"
        return result
    if started <= 0:
        result["reason"] = "no smoke requests started"
        return result
    if deltas["requests_total"] != started:
        result["reason"] = (
            "concurrent Playground traffic during run "
            f"(per-model requests delta {deltas['requests_total']} != "
            f"started {started})"
        )
        return result
    if deltas["winner_selected_total"] != started:
        result["reason"] = (
            "winner selection delta does not match started requests "
            f"({deltas['winner_selected_total']} != {started})"
        )
        return result
    nodes: dict[str, dict[str, Any]] = {}
    winners = deltas["winner_selected_total"]
    for name in after.get("node_order") or after["nodes"]:
        old = before["nodes"].get(name) or {"attempts_total": 0, "wins_total": 0}
        new = after["nodes"].get(name) or {"attempts_total": 0, "wins_total": 0}
        attempts = new["attempts_total"] - old["attempts_total"]
        wins = new["wins_total"] - old["wins_total"]
        if attempts < 0 or wins < 0:
            result["reason"] = "router node race counters reset during run"
            return result
        if attempts or wins:
            nodes[name] = {
                "attempts": attempts,
                "wins": wins,
                "win_share": round(wins / winners, 4) if winners else None,
            }
    result.update({
        "available": True,
        "exclusive": True,
        "attempts": deltas["attempts_total"],
        "winner_selected": deltas["winner_selected_total"],
        "losers_cancelled": deltas["losers_cancelled_total"],
        "attempts_per_request": round(deltas["attempts_total"] / started, 3),
        "nodes": nodes,
    })
    return result


class SmokeJobManager:
    """One global background smoke job with bounded on-disk history."""

    def __init__(
        self,
        *,
        runs_dir: str | os.PathLike[str],
        chat_url: str,
        settings_url: str | None = None,
        metrics_url: str | None = None,
        total: int = SMOKE_TOTAL,
        concurrency: int = SMOKE_CONCURRENCY,
        timeout_s: float = SMOKE_TIMEOUT_S,
        keep_runs: int = KEEP_RUNS,
        json_fetch: Callable[[str, float], dict[str, Any]] = _http_json,
        now: Callable[[], float] = time.time,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self.root = Path(runs_dir).expanduser()
        self.chat_url = chat_url
        self.settings_url = settings_url
        self.metrics_url = metrics_url
        self.total = total
        self.concurrency = max(1, concurrency)
        self.timeout_s = timeout_s
        self.keep_runs = keep_runs
        self._fetch_json = json_fetch
        self._now = now
        self._monotonic = monotonic
        self._lock = threading.Lock()
        self._cancel = threading.Event()
        self._thread: threading.Thread | None = None
        self._responses: dict[int, Any] = {}
        self._jsonl = None
        self._rows: list[dict[str, Any]] = []
        self._job: dict[str, Any] | None = None
        self._latest: dict[str, dict[str, Any]] = {}
        self._run_dir: Path | None = None
        self._meta: dict[str, Any] = {}
        self._finishing = False

    # -- public API -------------------------------------------------------
    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            job = dict(self._job) if self._job else None
            if job is not None:
                job["elapsed_s"] = round(
                    (self._now() - job["started_at"])
                    if job["status"] == "running" else
                    max(0.0, (job.get("finished_at") or 0) - job["started_at"]),
                    2,
                )
            return {
                "ok": True,
                "running": bool(job and job["status"] == "running"),
                "job": job,
            }

    def dashboard_snapshot(self, models: list[str]) -> dict[str, Any]:
        snapshot = self.snapshot()
        latest: dict[str, Any] = {}
        for model in models:
            summary = self.latest_summary(model)
            if summary is not None:
                latest[model] = summary
        snapshot["latest"] = latest
        return snapshot

    def start(self, model: str, provider: str) -> dict[str, Any]:
        model = self._validate_model(model)
        if provider not in {"playground", "nim", "opencode-go"}:
            raise SmokeJobError(
                "model provider is not smoke-testable", 404, "model_not_found",
            )
        with self._lock:
            if self._finishing or (
                self._job is not None and self._job["status"] == "running"
            ):
                raise SmokeJobError(
                    "another smoke run is already active",
                    409, "smoke_already_running",
                )
            race_settings = None
            race_before = None
            mode = "single_route"
            baseline_reason = None
            if provider == "playground":
                race_settings = self._playground_settings(model)
                if race_settings is None:
                    raise SmokeJobError(
                        "cannot read Playground race settings; smoke run not started",
                        503, "race_settings_unavailable",
                    )
                if race_settings.get("disabled_by_guard"):
                    reason = race_settings.get("guard_disabled_reason")
                    baseline_reason = (
                        f"guard disabled racing: {reason}" if reason
                        else "guard disabled racing"
                    )
                elif not race_settings.get("enabled"):
                    baseline_reason = "racing disabled"
                else:
                    mode = "race"
                race_before = self._race_metrics(model)
            run_id = self._new_run_id()
            run_dir = self.root / model_slug(model) / run_id
            run_dir.mkdir(parents=True, exist_ok=False)
            self._run_dir = run_dir
            self._rows = []
            self._cancel = threading.Event()
            self._responses = {}
            started_at = self._now()
            self._meta = {
                "run_id": run_id,
                "model": model,
                "provider": provider,
                "started_at": started_at,
                "profile": self.profile(),
                "mode": mode,
                "baseline_reason": baseline_reason,
                "race_settings": race_settings,
                "race_metrics_before": race_before,
            }
            write = self._atomic_write
            write(run_dir / "run.json", self._meta)
            self._jsonl = open(run_dir / "requests.jsonl", "a", encoding="utf-8")
            self._job = {
                "run_id": run_id,
                "model": model,
                "provider": provider,
                "status": "running",
                "mode": mode,
                "baseline_reason": baseline_reason,
                "total": self.total,
                "completed": 0,
                "started": 0,
                "succeeded": 0,
                "failed": 0,
                "cancelled": 0,
                "started_at": started_at,
                "finished_at": None,
                "profile": self._meta["profile"],
                "race_settings": race_settings,
            }
            self._thread = threading.Thread(
                target=self._run, name=f"smoke-{run_id}", daemon=True,
            )
            self._thread.start()
        return self.snapshot()

    def cancel(self) -> dict[str, Any]:
        with self._lock:
            job = self._job
            if job is None or job["status"] != "running":
                raise SmokeJobError("no smoke run is active", 409, "smoke_not_running")
            self._cancel.set()
            self._job["cancel_requested"] = True
            responses = list(self._responses.values())
        for response in responses:
            try:
                response.close()
            except Exception:
                pass
        return self.snapshot()

    def wait(self, timeout: float | None = None) -> None:
        """Join the active job; tests use this instead of polling."""
        with self._lock:
            thread = self._thread
        if thread is not None:
            thread.join(timeout)

    def latest_summary(self, model: str) -> dict[str, Any] | None:
        cached = self._latest.get(model)
        if cached is not None:
            return cached
        runs = self.list_runs(model)
        if not runs:
            return None
        summary = self._read_summary(model, runs[0]["run_id"])
        if summary is not None:
            self._latest[model] = summary
        return summary

    def list_runs(self, model: str) -> list[dict[str, Any]]:
        directory = self.root / model_slug(model)
        try:
            names = sorted(
                (entry.name for entry in directory.iterdir()
                 if entry.is_dir() and RUN_ID_RE.match(entry.name)),
                reverse=True,
            )
        except OSError:
            return []
        runs = []
        for run_id in names[:self.keep_runs]:
            meta = self._read_json(directory / run_id / "run.json") or {}
            summary = self._read_json(directory / run_id / "summary.json") or {}
            runs.append({
                "run_id": run_id,
                "model": model,
                "status": summary.get("status") or meta.get("status") or "unknown",
                "started_at": summary.get("started_at") or meta.get("started_at"),
                "finished_at": summary.get("finished_at"),
                "mode": summary.get("mode") or meta.get("mode"),
                "requests": summary.get("requests"),
                "summary_available": bool(summary),
            })
        return runs

    def download_payload(self, model: str, run_id: str) -> dict[str, Any] | None:
        directory = self.run_directory(model, run_id)
        if directory is None:
            return None
        meta = self._read_json(directory / "run.json")
        summary = self._read_json(directory / "summary.json")
        rows = []
        try:
            with open(directory / "requests.jsonl", encoding="utf-8") as stream:
                for line in stream:
                    line = line.strip()
                    if line:
                        try:
                            rows.append(json.loads(line))
                        except ValueError:
                            rows.append({"raw": line[:2000]})
        except OSError:
            pass
        if meta is None and summary is None and not rows:
            return None
        return {"run": meta, "summary": summary, "requests": rows}

    def run_directory(self, model: str, run_id: str) -> Path | None:
        if not isinstance(run_id, str) or not RUN_ID_RE.match(run_id):
            return None
        directory = (self.root / model_slug(model) / run_id).resolve()
        try:
            directory.relative_to(self.root.resolve())
        except ValueError:
            return None
        return directory if directory.is_dir() else None

    def profile(self) -> dict[str, Any]:
        return {
            "requests": self.total,
            "concurrency": self.concurrency,
            "prompt": SMOKE_PROMPT,
            "stream": True,
            "temperature": 0,
            "max_tokens": SMOKE_MAX_TOKENS,
            "client_timeout_s": self.timeout_s,
            "client_retries": 0,
        }

    # -- job internals ----------------------------------------------------
    def _validate_model(self, model: Any) -> str:
        if not isinstance(model, str) or not model.strip():
            raise SmokeJobError("model must be a non-empty string", 400, "invalid_model")
        model = model.strip()
        if "@" in model or any(char.isspace() for char in model):
            raise SmokeJobError(
                "smoke runs require a base model id without an @alias",
                400, "invalid_model",
            )
        return model

    def _playground_settings(self, model: str) -> dict[str, Any] | None:
        if not self.settings_url:
            return None
        try:
            payload = self._fetch_json(self.settings_url, 5.0)
        except (urllib.error.URLError, OSError, ValueError, TimeoutError):
            return None
        models = payload.get("models")
        entry = models.get(model) if isinstance(models, dict) else None
        if not isinstance(entry, dict):
            raise SmokeJobError(
                "model is not a canonical Playground model", 404, "model_not_found",
            )
        return {
            "enabled": bool(entry.get("enabled")),
            "lanes": int(entry.get("lanes") or 2),
            "admission": entry.get("admission", "degraded"),
            "scope": entry.get("scope", "canary"),
            "disabled_by_guard": bool(entry.get("disabled_by_guard")),
            "guard_disabled_reason": entry.get("guard_disabled_reason"),
        }

    def _race_metrics(self, model: str) -> dict[str, Any] | None:
        if not self.metrics_url:
            return None
        try:
            return _race_snapshot(
                self._fetch_json(self.metrics_url, 5.0), model,
            )
        except (urllib.error.URLError, OSError, ValueError, TimeoutError):
            return None

    def _new_run_id(self) -> str:
        return (
            datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%f")
            + "-" + uuid.uuid4().hex[:6]
        )

    def _run(self) -> None:
        status = "completed"
        error = None
        try:
            workers = []
            for slot in range(min(self.concurrency, self.total)):
                worker = threading.Thread(
                    target=self._worker, args=(slot,), daemon=True,
                    name=f"smoke-worker-{slot}",
                )
                workers.append(worker)
                worker.start()
            for worker in workers:
                worker.join()
            if self._cancel.is_set():
                status = "cancelled"
        except BaseException as exc:  # keep the dashboard alive on bugs
            status = "failed"
            error = f"{type(exc).__name__}: {exc}"
        finally:
            self._finish(status, error)

    def _worker(self, slot: int) -> None:
        index = slot + 1
        while index <= self.total:
            if self._cancel.is_set():
                return
            try:
                row = self._request(index)
            except BaseException as exc:  # keep one bad request from losing the run
                row = {
                    "index": index,
                    "started_at": self._now(),
                    "http_status": None,
                    "status": "failed",
                    "error_category": "internal_error",
                    "error_message": f"{type(exc).__name__}: {exc}"[:500],
                    "ttft_ms": None,
                    "duration_ms": 0.0,
                    "completion_tokens": None,
                    "usage": None,
                    "stream_events": 0,
                    "saw_done": False,
                    "saw_finish": False,
                }
            with self._lock:
                self._rows.append(row)
                self._job["started"] += 1
                if row["status"] == "success":
                    self._job["succeeded"] += 1
                    self._job["completed"] += 1
                elif row["status"] == "failed":
                    self._job["failed"] += 1
                    self._job["completed"] += 1
                else:
                    self._job["cancelled"] += 1
                self._append_row(row)
            index += self.concurrency

    def _request(self, index: int) -> dict[str, Any]:
        started_at = self._now()
        mono = self._monotonic()
        row: dict[str, Any] = {
            "index": index,
            "started_at": started_at,
            "http_status": None,
            "status": "failed",
            "error_category": None,
            "error_message": None,
            "ttft_ms": None,
            "duration_ms": None,
            "completion_tokens": None,
            "usage": None,
            "stream_events": 0,
            "saw_done": False,
            "saw_finish": False,
        }
        if self._cancel.is_set():
            row.update(status="cancelled", error_category="cancelled")
            row["duration_ms"] = 0.0
            return row
        body = json.dumps({
            "model": self._meta["model"],
            "messages": [{"role": "user", "content": SMOKE_PROMPT}],
            "stream": True,
            "stream_options": {"include_usage": True},
            "temperature": 0,
            "max_tokens": SMOKE_MAX_TOKENS,
        }).encode("utf-8")
        headers = {
            "content-type": "application/json",
            "accept": "text/event-stream",
        }
        if self._meta.get("mode") == "race" and (
            self._meta.get("race_settings") or {}
        ).get("enabled"):
            headers["x-nim-race-canary"] = "1"
        request = urllib.request.Request(
            self.chat_url, data=body, headers=headers, method="POST",
        )
        first_token: float | None = None
        try:
            response = urllib.request.urlopen(request, timeout=self.timeout_s)
        except urllib.error.HTTPError as exc:
            row["http_status"] = exc.code
            row["error_category"] = f"http_{exc.code}"
            row["error_message"] = _read_error(exc)
        except (TimeoutError, socket.timeout):
            row["error_category"] = "timeout"
        except (urllib.error.URLError, OSError) as exc:
            row["error_category"] = (
                "cancelled" if self._cancel.is_set() else "network"
            )
            if row["error_category"] != "cancelled":
                row["error_message"] = str(exc)[:500]
        else:
            with self._lock:
                self._responses[index] = response
            try:
                row["http_status"] = response.status
                content_type = response.headers.get("content-type", "")
                if "event-stream" in content_type:
                    first_token = self._stream_events(response, row)
                else:
                    self._plain_response(response, row)
                if row["http_status"] and 200 <= row["http_status"] < 300:
                    if row["error_category"] is None and not (
                        row["saw_done"] or row["saw_finish"]
                    ):
                        row["error_category"] = "stream_truncated"
                    if row["error_category"] is None:
                        row["status"] = "success"
                else:
                    row["error_category"] = row["error_category"] or (
                        f"http_{row['http_status']}"
                    )
            except (TimeoutError, socket.timeout):
                row["error_category"] = "timeout"
            except (
                OSError, ValueError, urllib.error.URLError,
                http.client.HTTPException,
            ) as exc:
                if self._cancel.is_set():
                    row["error_category"] = "cancelled"
                else:
                    row["error_category"] = (
                        "parse" if isinstance(exc, ValueError) else "network"
                    )
                row["error_message"] = str(exc)[:500]
            finally:
                try:
                    response.close()
                except Exception:
                    pass
                with self._lock:
                    self._responses.pop(index, None)
            if row["error_category"] is not None:
                row["status"] = (
                    "cancelled" if row["error_category"] == "cancelled"
                    else "failed"
                )
        if self._cancel.is_set() and row["status"] == "failed":
            row["status"] = "cancelled"
            row["error_category"] = row["error_category"] or "cancelled"
        duration_ms = (self._monotonic() - mono) * 1000.0
        row["duration_ms"] = round(max(0.0, duration_ms), 3)
        if first_token is not None:
            row["ttft_ms"] = round(max(0.0, (first_token - mono) * 1000.0), 3)
        return row

    def _stream_events(self, response: Any, row: dict[str, Any]) -> float | None:
        first_token: float | None = None
        for raw in response:
            if self._cancel.is_set():
                raise OSError("smoke run cancelled")
            line = raw.decode("utf-8", "replace").strip()
            if not line or not line.startswith("data:"):
                continue
            data = line[5:].strip()
            if data == "[DONE]":
                row["saw_done"] = True
                break
            try:
                event = json.loads(data)
            except ValueError:
                row["error_category"] = row["error_category"] or "parse"
                continue
            if not isinstance(event, dict):
                continue
            row["stream_events"] += 1
            if isinstance(event.get("error"), dict):
                error = event["error"]
                row["error_category"] = "upstream_error"
                row["error_message"] = str(
                    error.get("message") or error
                )[:500]
                continue
            usage = event.get("usage")
            if isinstance(usage, dict):
                row["usage"] = usage
                tokens = usage.get("completion_tokens")
                if isinstance(tokens, int) and not isinstance(tokens, bool):
                    row["completion_tokens"] = tokens
            choices = event.get("choices")
            if isinstance(choices, list):
                for choice in choices:
                    if not isinstance(choice, dict):
                        continue
                    if choice.get("finish_reason") is not None:
                        row["saw_finish"] = True
                    delta = choice.get("delta")
                    if not isinstance(delta, dict):
                        continue
                    has_token = bool(
                        delta.get("content") or delta.get("reasoning_content")
                    )
                    if has_token and first_token is None:
                        first_token = self._monotonic()
        return first_token

    def _plain_response(self, response: Any, row: dict[str, Any]) -> None:
        body = response.read()
        try:
            payload = json.loads(body.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            row["error_category"] = row["error_category"] or "parse"
            return
        if not isinstance(payload, dict):
            row["error_category"] = row["error_category"] or "parse"
            return
        if isinstance(payload.get("error"), dict):
            error = payload["error"]
            row["error_category"] = "upstream_error"
            row["error_message"] = str(error.get("message") or error)[:500]
            return
        usage = payload.get("usage")
        if isinstance(usage, dict):
            row["usage"] = usage
            tokens = usage.get("completion_tokens")
            if isinstance(tokens, int) and not isinstance(tokens, bool):
                row["completion_tokens"] = tokens
        row["saw_done"] = True

    def _append_row(self, row: dict[str, Any]) -> None:
        if self._jsonl is None:
            return
        try:
            self._jsonl.write(json.dumps(row, ensure_ascii=False) + "\n")
            self._jsonl.flush()
        except OSError:
            pass

    def _finish(self, status: str, error: str | None) -> None:
        with self._lock:
            job = self._job
            if job is None:
                return
            self._finishing = True
            if self._jsonl is not None:
                try:
                    self._jsonl.close()
                except OSError:
                    pass
                self._jsonl = None
            rows = list(self._rows)
            meta = dict(self._meta)
            finished_at = self._now()
            job["status"] = status
            job["finished_at"] = finished_at
            if error:
                job["error"] = error
            race_after = None
            settings_after = None
            run_dir = self._run_dir
        try:
            if meta.get("provider") == "playground":
                race_after = self._race_metrics(meta["model"])
                try:
                    settings_after = self._playground_settings(meta["model"])
                except SmokeJobError:
                    settings_after = None
            summary = self._summarize(
                meta, rows, job, status, error, finished_at,
                race_after, settings_after,
            )
            with self._lock:
                if self._job is job:
                    self._job["summary"] = summary
                if run_dir is not None:
                    try:
                        self._atomic_write(run_dir / "summary.json", summary)
                    except OSError:
                        pass
                self._latest.pop(meta["model"], None)
        finally:
            with self._lock:
                self._finishing = False
        self._prune(meta["model"])

    def _summarize(
        self,
        meta: dict[str, Any],
        rows: list[dict[str, Any]],
        job: dict[str, Any],
        status: str,
        error: str | None,
        finished_at: float,
        race_after: dict[str, Any] | None,
        settings_after: dict[str, Any] | None,
    ) -> dict[str, Any]:
        completed = [row for row in rows if row["status"] in {"success", "failed"}]
        successes = [row for row in rows if row["status"] == "success"]
        durations = [
            row["duration_ms"] / 1000.0 for row in successes
            if row.get("duration_ms") is not None
        ]
        ttfts = [
            row["ttft_ms"] for row in successes
            if row.get("ttft_ms") is not None
        ]
        usage_rows = [
            row for row in successes if isinstance(row.get("usage"), dict)
        ]
        tokens = [
            row["completion_tokens"] for row in successes
            if isinstance(row.get("completion_tokens"), int)
            and not isinstance(row.get("completion_tokens"), bool)
        ]
        completion_tokens = sum(tokens) if tokens else None
        # Rates use only requests that reported both usage and a duration so a
        # partially missing usage field cannot lower the rate with extra time.
        usage_successes = [
            row for row in successes
            if isinstance(row.get("completion_tokens"), int)
            and not isinstance(row.get("completion_tokens"), bool)
            and row.get("duration_ms") is not None
        ]
        duration_total = sum(
            (row.get("duration_ms") or 0) / 1000.0 for row in usage_successes
        )
        tps_tokens = sum(
            row["completion_tokens"] for row in usage_successes
        )
        # GTPS uses one numerator/denominator set: only requests that reported
        # usage, a duration, a TTFT and a positive generation interval.
        gtps_rows = []
        for row in usage_successes:
            duration = (row.get("duration_ms") or 0) / 1000.0
            ttft = row.get("ttft_ms")
            if ttft is None:
                continue
            generation = duration - (ttft / 1000.0)
            if generation > 0:
                gtps_rows.append((row["completion_tokens"], generation))
        gtps_tokens = sum(tokens for tokens, _ in gtps_rows)
        generation_total = sum(generation for _, generation in gtps_rows)
        status_counts: dict[str, int] = {}
        error_counts: dict[str, int] = {}
        for row in rows:
            http_status = row.get("http_status")
            if http_status is not None:
                key = str(http_status)
                status_counts[key] = status_counts.get(key, 0) + 1
            category = row.get("error_category")
            if category:
                error_counts[category] = error_counts.get(category, 0) + 1
        race = None
        if meta.get("provider") == "playground":
            race = _diff_race(
                meta.get("race_metrics_before"), race_after,
                started=len(rows),
                mode=str(meta.get("mode") or "single_route"),
                settings=meta.get("race_settings"),
                settings_after=settings_after,
            )
        return {
            "run_id": meta["run_id"],
            "model": meta["model"],
            "provider": meta["provider"],
            "status": status,
            "mode": meta.get("mode"),
            "baseline_reason": meta.get("baseline_reason"),
            "started_at": meta.get("started_at"),
            "finished_at": finished_at,
            "wall_s": round(max(0.0, finished_at - meta["started_at"]), 3),
            "profile": meta.get("profile"),
            "error": error,
            "requests": {
                "started": len(rows),
                "completed": len(completed),
                "succeeded": len(successes),
                "failed": len(rows) - len(successes) - sum(
                    1 for row in rows if row["status"] == "cancelled"
                ),
                "cancelled": sum(1 for row in rows if row["status"] == "cancelled"),
                "target": job["total"],
            },
            "http_status_counts": status_counts,
            "error_categories": error_counts,
            "ttft_ms": {
                "p50": percentile(ttfts, 0.5),
                "p95": percentile(ttfts, 0.95),
                "samples": len(ttfts),
            },
            "duration_ms": {
                "p50": percentile(
                    [row["duration_ms"] for row in successes
                     if row.get("duration_ms") is not None], 0.5,
                ),
                "p95": percentile(
                    [row["duration_ms"] for row in successes
                     if row.get("duration_ms") is not None], 0.95,
                ),
                "samples": len(durations),
            },
            "completion_tokens": completion_tokens,
            "usage_samples": len(usage_rows),
            "tps": (
                round(tps_tokens / duration_total, 3)
                if usage_successes and duration_total > 0 else None
            ),
            "gtps": (
                round(gtps_tokens / generation_total, 3)
                if gtps_rows and generation_total > 0 else None
            ),
            "gtps_samples": len(gtps_rows),
            "race": race,
        }

    def _prune(self, model: str) -> None:
        directory = self.root / model_slug(model)
        try:
            names = sorted(
                (entry.name for entry in directory.iterdir()
                 if entry.is_dir() and RUN_ID_RE.match(entry.name)),
                reverse=True,
            )
        except OSError:
            return
        for name in names[self.keep_runs:]:
            path = directory / name
            try:
                for child in path.iterdir():
                    child.unlink()
                path.rmdir()
            except OSError:
                pass

    # -- file helpers -----------------------------------------------------
    def _atomic_write(self, path: Path, payload: dict[str, Any]) -> None:
        temporary = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
        encoded = (json.dumps(
            payload, ensure_ascii=False, indent=2, sort_keys=True,
        ) + "\n").encode("utf-8")
        with open(temporary, "wb") as stream:
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)

    def _read_json(self, path: Path) -> dict[str, Any] | None:
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None
        return payload if isinstance(payload, dict) else None

    def _read_summary(self, model: str, run_id: str) -> dict[str, Any] | None:
        directory = self.run_directory(model, run_id)
        if directory is None:
            return None
        return self._read_json(directory / "summary.json")


def _read_error(exc: urllib.error.HTTPError) -> str:
    try:
        body = exc.read(2000)
    except OSError:
        return str(exc)
    try:
        text = body.decode("utf-8", "replace")
    except ValueError:
        return str(exc)
    try:
        payload = json.loads(text)
    except ValueError:
        return text[:500]
    if isinstance(payload, dict):
        error = payload.get("error")
        if isinstance(error, dict):
            return str(error.get("message") or error)[:500]
        if isinstance(error, str):
            return error[:500]
        return text[:500]
    return text[:500]
