"""Low-frequency, provider-owned process-tree resource sampling."""

from __future__ import annotations

import logging
import os
import threading
import time
from collections import deque
from typing import Any

import psutil


TOTAL_KEYS = ("cpu_percent", "rss_mb", "pss_mb", "uss_mb", "processes")


class ResourceMonitor:
    """Sample owned processes off the HTTP path and serve immutable snapshots."""

    def __init__(
        self, chrome_profile: str | list[str], *, interval_s: float = 5.0
    ) -> None:
        self.chrome_profiles = (
            [chrome_profile] if isinstance(chrome_profile, str) else chrome_profile
        )
        self.interval_s = interval_s
        self.provider_pid = os.getpid()
        self.last_sample = 0.0
        self.previous: dict[int, float] = {}
        self.latest = {
            "cpu_percent": None,
            "rss_mb": None,
            "pss_mb": None,
            "uss_mb": None,
            "processes": 0,
        }
        self.history: deque[dict[str, Any]] = deque(maxlen=900)
        self.peak_cpu = 0.0
        self.peak_rss = 0.0
        self.peak_pss = 0.0
        self.peak_uss = 0.0
        self._component_peaks = {
            label: {key: 0.0 for key in ("rss_mb", "pss_mb", "uss_mb")}
            for label in ("provider", "chrome")
        }
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._provider: dict[str, Any] = {}
        self._chrome: dict[str, Any] = {}
        self._errors: dict[str, str] = {"sampling": "pending"}
        self._sampling_error: str | None = None
        self._enumeration_errors: dict[str, str] = {}

    def _processes(self) -> list[psutil.Process]:
        owned: dict[int, psutil.Process] = {}
        matched_profiles: set[str] = set()
        self._enumeration_errors = {}
        for proc in psutil.process_iter(("pid", "cmdline")):
            profiles: set[str] = set()
            try:
                if proc.pid == self.provider_pid:
                    owned[proc.pid] = proc
                    continue
                cmd = proc.cmdline()
                profiles = {
                    profile
                    for profile in self.chrome_profiles
                    if f"--user-data-dir={profile}" in cmd
                }
                if profiles and not any(arg.startswith("--type=") for arg in cmd):
                    matched_profiles.update(profiles)
                    owned[proc.pid] = proc
                    for child in proc.children(recursive=True):
                        owned[child.pid] = child
            except psutil.NoSuchProcess:
                if profiles:
                    self._enumeration_errors["chrome"] = "process_tree_read_failed"
            except psutil.AccessDenied:
                if profiles:
                    self._enumeration_errors["chrome"] = "process_tree_read_failed"
        if any(profile not in matched_profiles for profile in self.chrome_profiles):
            self._enumeration_errors["chrome"] = "process_tree_missing"
        return list(owned.values())

    def sample(self, *, force: bool = False) -> dict[str, Any]:
        now = time.monotonic()
        if not force and now - self.last_sample < self.interval_s:
            return self.snapshot()
        elapsed = max(0.001, now - self.last_sample) if self.last_sample else 0
        groups: dict[str, dict[str, float]] = {
            label: {"used": 0.0, "rss_mb": 0.0, "pss_mb": 0.0, "uss_mb": 0.0,
                    "processes": 0}
            for label in ("provider", "chrome")
        }
        current: dict[int, float] = {}
        processes = self._processes()
        errors = dict(self._enumeration_errors)
        for proc in processes:
            try:
                ticks = sum(proc.cpu_times()[:2])
                memory = proc.memory_full_info()
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                label = "provider" if proc.pid == self.provider_pid else "chrome"
                errors[label] = "process_read_failed"
                continue
            current[proc.pid] = ticks
            label = "provider" if proc.pid == self.provider_pid else "chrome"
            group = groups[label]
            group["processes"] += 1
            if self.last_sample:
                group["used"] += max(0.0, ticks - self.previous.get(proc.pid, ticks))
            for key in ("rss", "pss", "uss"):
                group[f"{key}_mb"] += getattr(memory, key) / 1048576

        if groups["provider"]["processes"] == 0:
            errors.setdefault("provider", "process_missing")
        if self.chrome_profiles and groups["chrome"]["processes"] == 0:
            errors.setdefault("chrome", "process_tree_missing")
        established = bool(self.previous)
        self.previous = current
        self.last_sample = now
        for group in groups.values():
            used = group.pop("used")
            group["cpu_percent"] = used / elapsed * 100 if elapsed else 0.0
        total = {
            key: round(sum(group[key] for group in groups.values()), 2)
            for key in TOTAL_KEYS
        }
        latest = {"ts": time.time(), **total}
        with self._lock:
            if established and not errors:
                self.history.append(latest)
                self.peak_cpu = max(self.peak_cpu, total["cpu_percent"])
                for label, peaks in self._component_peaks.items():
                    for key in peaks:
                        peaks[key] = max(peaks[key], groups[label][key])
                self.peak_rss = sum(
                    peaks["rss_mb"] for peaks in self._component_peaks.values()
                )
                self.peak_pss = sum(
                    peaks["pss_mb"] for peaks in self._component_peaks.values()
                )
                self.peak_uss = sum(
                    peaks["uss_mb"] for peaks in self._component_peaks.values()
                )
            self.latest = latest
            self._errors = errors
            self._sampling_error = None
            self._provider = self._rounded(groups["provider"])
            self._chrome = self._rounded(groups["chrome"])
            return self._snapshot()

    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(
            target=self._poll, name="image-resources", daemon=True
        )
        self._thread.start()

    def _poll(self) -> None:
        while not self._stop.is_set():
            try:
                self.sample(force=True)
            except Exception as exc:
                with self._lock:
                    self._sampling_error = type(exc).__name__
                logging.getLogger(__name__).debug("resource sampling failed: %s", exc)
            self._stop.wait(self.interval_s)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return self._snapshot()

    def _snapshot(self) -> dict[str, Any]:
        stale = (
            self._sampling_error is not None
            and time.monotonic() - self.last_sample > self.interval_s * 2
        )
        errors = dict(self._errors)
        if stale:
            errors["sampling"] = self._sampling_error or "stale"
        current = dict(self.latest)
        if errors:
            current.update(dict.fromkeys(TOTAL_KEYS))
        return {
            **current,
            "complete": not errors,
            "errors": errors,
            "peak_cpu_percent": round(self.peak_cpu, 2),
            "peak_rss_mb": round(self.peak_rss, 1),
            "peak_pss_mb": round(self.peak_pss, 1),
            "peak_uss_mb": round(self.peak_uss, 1),
            "scope": (
                "PSS (shared pages apportioned), USS (private), and RSS for "
                "this provider process + its owned Chrome process tree(s)"
            ),
            "provider": {
                **self._provider,
                **{
                    f"peak_{key}": round(value, 1)
                    for key, value in self._component_peaks["provider"].items()
                },
            },
            "chrome": {
                **self._chrome,
                **{
                    f"peak_{key}": round(value, 1)
                    for key, value in self._component_peaks["chrome"].items()
                },
            },
            "history": list(self.history)[-120:],
        }

    def close(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=self.interval_s + 1)

    @staticmethod
    def _rounded(group: dict[str, float]) -> dict[str, float]:
        return {key: round(value, 2) for key, value in group.items()}
