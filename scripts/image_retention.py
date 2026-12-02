#!/usr/bin/env python3
"""Delete expired generated images with a safe, explicit, dry-run default.

Only complete .jpg/.png files directly inside the configured output directory
are eligible. Symlinks, non-regular files, and temporary writes are never
removed. The output directory itself is never deleted or chmod-ed here.
"""

from __future__ import annotations

import argparse
import json
import os
import stat
import time
from pathlib import Path

ELIGIBLE_SUFFIXES = {".jpg", ".png"}


def eligible_files(root: Path, *, now: float, retention_s: float) -> list[dict]:
    """Return expired image metadata without modifying anything."""
    info = root.lstat()
    if not stat.S_ISDIR(info.st_mode):
        raise RuntimeError(f"output directory must be a real directory: {root}")
    if info.st_uid != os.geteuid():
        raise RuntimeError(f"output directory must be owned by the service user: {root}")
    expired = []
    for entry in sorted(root.iterdir()):
        entry_info = entry.lstat()
        if not stat.S_ISREG(entry_info.st_mode) or entry.is_symlink():
            continue
        if entry.suffix not in ELIGIBLE_SUFFIXES:
            continue
        if entry_info.st_uid != os.geteuid():
            continue
        age_s = now - entry_info.st_mtime
        if age_s < retention_s:
            continue
        expired.append({
            "name": entry.name,
            "bytes": entry_info.st_size,
            "age_s": round(age_s, 1),
        })
    return expired


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--retention-hours", type=float, default=24.0)
    parser.add_argument(
        "--execute",
        action="store_true",
        help="actually delete; without this flag the run is a dry-run",
    )
    args = parser.parse_args()
    if args.retention_hours <= 0:
        parser.error("--retention-hours must be positive")

    now = time.time()
    retention_s = args.retention_hours * 3600
    expired = eligible_files(args.output_dir, now=now, retention_s=retention_s)
    deleted = 0
    errors = []
    for item in expired:
        path = args.output_dir / item["name"]
        if not args.execute:
            continue
        try:
            # Re-check at unlink time: a file swapped for a symlink between the
            # scan and this call must not be followed or deleted indirectly.
            info = path.lstat()
            if not stat.S_ISREG(info.st_mode) or path.is_symlink():
                continue
            if info.st_uid != os.geteuid():
                continue
            if info.st_mtime != now - item["age_s"]:
                # mtime changed since the scan (active write); skip it.
                if now - info.st_mtime < retention_s:
                    continue
            path.unlink()
            deleted += 1
        except OSError as exc:
            errors.append({"name": item["name"], "error": str(exc)})

    result = {
        "mode": "execute" if args.execute else "dry-run",
        "output_dir": str(args.output_dir),
        "retention_hours": args.retention_hours,
        "expired": len(expired),
        "deleted": deleted,
        "errors": errors,
    }
    print(json.dumps(result, indent=2))
    if errors:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
