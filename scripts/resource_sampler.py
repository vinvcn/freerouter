#!/usr/bin/env python3
"""Resource sampler for the concurrency bottleneck lab.

Samples CPU, memory (PSS/RSS), FD count, and connection count for lab Chrome,
lab mihomo, and wrapper processes at a fixed interval. Writes JSONL.

Usage:
    python3 scripts/resource_sampler.py \
        --lab-dir ~/.local/share/nim-openai-lab/concurrency-lab \
        --out $LAB/results/resources.jsonl \
        --interval 2 \
        --duration 600
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import time
from pathlib import Path


def get_chrome_pids(profile_dir: str) -> list[int]:
    """Find Chrome PIDs matching the given profile directory."""
    result = subprocess.run(
        ["pgrep", "-f", f"--user-data-dir={profile_dir}"],
        capture_output=True, text=True,
    )
    pids = []
    for line in result.stdout.strip().splitlines():
        if line.strip().isdigit():
            pids.append(int(line.strip()))
    return pids


def get_mihomo_pids(config_path: str) -> list[int]:
    """Find mihomo PIDs matching the given config path."""
    result = subprocess.run(
        ["pgrep", "-f", config_path],
        capture_output=True, text=True,
    )
    pids = []
    for line in result.stdout.strip().splitlines():
        if line.strip().isdigit():
            pids.append(int(line.strip()))
    return pids


def read_proc_stat(pid: int) -> dict | None:
    """Read /proc/[pid]/stat for CPU ticks."""
    try:
        with open(f"/proc/{pid}/stat") as f:
            fields = f.read().split()
        return {
            "utime": int(fields[13]),
            "stime": int(fields[14]),
        }
    except (FileNotFoundError, IndexError, ValueError):
        return None


def read_proc_status(pid: int) -> dict | None:
    """Read /proc/[pid]/status for memory info."""
    try:
        info = {}
        with open(f"/proc/{pid}/status") as f:
            for line in f:
                if line.startswith(("VmRSS:", "VmSize:", "Threads:")):
                    key, _, rest = line.partition(":")
                    info[key.strip()] = rest.strip()
        return info
    except FileNotFoundError:
        return None


def read_proc_smaps_rollup(pid: int) -> dict | None:
    """Read /proc/[pid]/smaps_rollup for PSS."""
    try:
        info = {}
        with open(f"/proc/{pid}/smaps_rollup") as f:
            for line in f:
                if line.startswith(("Pss:", "Rss:", "Private_Clean:", "Private_Dirty:")):
                    key, _, rest = line.partition(":")
                    info[key.strip()] = rest.strip()
        return info
    except (FileNotFoundError, PermissionError):
        return None


def count_fds(pid: int) -> int | None:
    """Count open file descriptors."""
    try:
        return len(os.listdir(f"/proc/{pid}/fd"))
    except (FileNotFoundError, PermissionError):
        return None


def sample_pids(pids: list[int], label: str) -> dict:
    """Sample resource usage for a group of PIDs."""
    total_rss_kb = 0
    total_pss_kb = 0
    total_fds = 0
    total_utime = 0
    total_stime = 0
    thread_count = 0
    alive = 0

    for pid in pids:
        stat = read_proc_stat(pid)
        if stat:
            total_utime += stat["utime"]
            total_stime += stat["stime"]
            alive += 1

        status = read_proc_status(pid)
        if status:
            rss = status.get("VmRSS", "0 kB")
            total_rss_kb += int(rss.replace(" kB", "").strip() or 0)
            threads = status.get("Threads", "0")
            thread_count += int(threads)

        smaps = read_proc_smaps_rollup(pid)
        if smaps:
            pss = smaps.get("Pss", "0 kB")
            total_pss_kb += int(pss.replace(" kB", "").strip() or 0)

        fds = count_fds(pid)
        if fds is not None:
            total_fds += fds

    return {
        "label": label,
        "alive_pids": alive,
        "total_pids": len(pids),
        "rss_mb": round(total_rss_kb / 1024, 1),
        "pss_mb": round(total_pss_kb / 1024, 1),
        "fd_count": total_fds,
        "threads": thread_count,
        "cpu_ticks": total_utime + total_stime,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lab-dir", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--interval", type=float, default=2.0)
    parser.add_argument("--duration", type=float, default=600.0)
    args = parser.parse_args()

    profile_dir = str(args.lab_dir / "instances/lab-kimi/chrome-profile")
    mihomo_config = str(args.lab_dir / "mihomo.yaml")

    args.out.parent.mkdir(parents=True, exist_ok=True)
    start = time.monotonic()
    end = start + args.duration

    print(f"Sampling every {args.interval}s for {args.duration}s -> {args.out}")

    while time.monotonic() < end:
        ts = time.time()
        elapsed = round(time.monotonic() - start, 1)

        chrome_pids = get_chrome_pids(profile_dir)
        mihomo_pids = get_mihomo_pids(mihomo_config)

        chrome_sample = sample_pids(chrome_pids, "chrome")
        mihomo_sample = sample_pids(mihomo_pids, "mihomo")

        # System-wide quick stats.
        with open("/proc/loadavg") as f:
            loadavg = f.read().strip().split()[:3]

        record = {
            "ts": ts,
            "elapsed_s": elapsed,
            "chrome": chrome_sample,
            "mihomo": mihomo_sample,
            "loadavg": loadavg,
        }

        with args.out.open("a") as f:
            f.write(json.dumps(record, ensure_ascii=False) + "\n")

        print(f"  [{elapsed:6.1f}s] chrome_rss={chrome_sample['rss_mb']}MB "
              f"chrome_pss={chrome_sample['pss_mb']}MB "
              f"chrome_fds={chrome_sample['fd_count']} "
              f"load={loadavg[0]}", flush=True)

        time.sleep(args.interval)

    print("Done.")


if __name__ == "__main__":
    main()
