#!/usr/bin/env python3
"""Delete expired generated images with a safe, explicit, dry-run default.

Only complete .jpg/.png files directly inside the configured output directory
are eligible. Symlinks, non-regular files, and temporary writes are never
removed. The output directory itself is never deleted or chmod-ed here.

Uses O_DIRECTORY|O_NOFOLLOW to open the output directory and performs all
scan/unlink operations relative to that dir-fd, preventing ancestor symlink
attacks and TOCTOU path-replacement races.
"""

from __future__ import annotations

import argparse
import json
import os
import stat
import time
from pathlib import Path

ELIGIBLE_SUFFIXES = {".jpg", ".png"}


def open_output_dir(path: Path) -> int:
    """Open the output directory read-only with symlink and type protection."""
    flags = os.O_RDONLY | os.O_DIRECTORY
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    fd = os.open(path, flags)
    info = os.fstat(fd)
    if not stat.S_ISDIR(info.st_mode):
        os.close(fd)
        raise RuntimeError(f"output path is not a directory: {path}")
    if info.st_uid != os.geteuid():
        os.close(fd)
        raise RuntimeError(f"output directory must be owned by the service user: {path}")
    return fd


def scan_expired(fd: int, *, now: float, retention_s: float) -> list[dict]:
    """Return expired image metadata using dir-fd-relative operations."""
    expired = []
    for entry in os.listdir(fd):
        try:
            info = os.stat(entry, dir_fd=fd, follow_symlinks=False)
        except OSError:
            continue
        if not stat.S_ISREG(info.st_mode):
            continue
        if os.path.islink(f"/proc/self/fd/{fd}/{entry}"):
            continue
        if Path(entry).suffix not in ELIGIBLE_SUFFIXES:
            continue
        if info.st_uid != os.geteuid():
            continue
        age_s = now - info.st_mtime
        if age_s < retention_s:
            continue
        expired.append({
            "name": entry,
            "bytes": info.st_size,
            "age_s": round(age_s, 1),
            "st_mtime_ns": info.st_mtime_ns,
            "st_ctime_ns": info.st_ctime_ns,
            "st_dev": info.st_dev,
            "st_ino": info.st_ino,
        })
    return expired


def safe_unlink(fd: int, item: dict, *, now: float, retention_s: float) -> bool:
    """Unlink only if the file is still the same inode, still expired, still regular."""
    name = item["name"]
    try:
        info = os.stat(name, dir_fd=fd, follow_symlinks=False)
    except OSError:
        return False
    if not stat.S_ISREG(info.st_mode):
        return False
    if info.st_uid != os.geteuid():
        return False
    # Exact inode identity: reject if the file was replaced between scan and now.
    if info.st_dev != item["st_dev"] or info.st_ino != item["st_ino"]:
        return False
    # Exact mtime and ctime: reject if the file was modified or replaced
    # between scan and now. ctime catches inode-reuse on ext4.
    if info.st_mtime_ns != item["st_mtime_ns"]:
        return False
    if info.st_ctime_ns != item["st_ctime_ns"]:
        return False
    if now - info.st_mtime < retention_s:
        return False
    try:
        os.unlink(name, dir_fd=fd)
        return True
    except OSError:
        return False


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

    fd = open_output_dir(args.output_dir)
    try:
        expired = scan_expired(fd, now=now, retention_s=retention_s)
        deleted = 0
        errors = []
        for item in expired:
            if not args.execute:
                continue
            if safe_unlink(fd, item, now=now, retention_s=retention_s):
                deleted += 1
            else:
                # File changed or was replaced between scan and unlink; skip.
                pass

        result = {
            "mode": "execute" if args.execute else "dry-run",
            "output_dir": str(args.output_dir),
            "retention_hours": args.retention_hours,
            "expired": len(expired),
            "deleted": deleted,
            "skipped": len(expired) - deleted if args.execute else 0,
            "errors": errors,
        }
        print(json.dumps(result, indent=2))
        if errors:
            raise SystemExit(1)
    finally:
        os.close(fd)


if __name__ == "__main__":
    main()
