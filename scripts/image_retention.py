#!/usr/bin/env python3
"""Delete expired generated images with a safe, explicit, dry-run default.

Only complete .jpg/.png files directly inside the configured output directory
are eligible. Symlinks, non-regular files, and temporary writes are never
removed. The output directory itself is never deleted or chmod-ed here.

Every path component is opened with O_NOFOLLOW. Before unlinking, a candidate
is atomically renamed to a private random name and checked against its scan
snapshot. A replacement created under the original name is never unlinked.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import secrets
import stat
import time
from pathlib import Path, PurePath

ELIGIBLE_SUFFIXES = {".jpg", ".png"}
STALE_QUARANTINE_AGE_S = 3600
QUARANTINE_NAME = re.compile(r"\.image-retention-[0-9a-f]{32}")


def _open_directory(name: str, *, dir_fd: int | None = None) -> int:
    flags = os.O_RDONLY | os.O_DIRECTORY
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    return os.open(name, flags, dir_fd=dir_fd)


def open_output_dir(path: Path) -> int:
    """Open a real, owned directory without following any symlink component."""
    pure = PurePath(path)
    if not pure.parts or any(part in {"", ".", ".."} for part in pure.parts):
        raise RuntimeError(f"output directory must be normalized: {path}")
    fd = (
        _open_directory(pure.anchor)
        if pure.is_absolute()
        else _open_directory(".")
    )
    try:
        for part in pure.parts[1:] if pure.is_absolute() else pure.parts:
            next_fd = _open_directory(part, dir_fd=fd)
            os.close(fd)
            fd = next_fd
        info = os.fstat(fd)
        if info.st_uid != os.geteuid():
            raise RuntimeError(f"output directory must be owned by the service user: {path}")
        return fd
    except Exception:
        os.close(fd)
        raise


def _identity(info: os.stat_result) -> dict:
    return {
        "bytes": info.st_size,
        "st_mtime_ns": info.st_mtime_ns,
        "st_ctime_ns": info.st_ctime_ns,
        "st_dev": info.st_dev,
        "st_ino": info.st_ino,
    }


def _eligible(info: os.stat_result, name: str, *, now: float, retention_s: float) -> bool:
    return (
        stat.S_ISREG(info.st_mode)
        and Path(name).suffix in ELIGIBLE_SUFFIXES
        and info.st_uid == os.geteuid()
        and now - info.st_mtime >= retention_s
    )


def _same_file(info: os.stat_result, item: dict) -> bool:
    return info.st_dev == item["st_dev"] and all(
        getattr(info, key) == item[key]
        for key in ("st_ino", "st_mtime_ns", "st_ctime_ns")
    )


def _quarantine_item(info: os.stat_result, name: str, *, now: float) -> dict:
    return {
        "name": name,
        "bytes": info.st_size,
        "age_s": round(now - info.st_mtime, 1),
        "st_mtime_ns": info.st_mtime_ns,
        "st_ctime_ns": info.st_ctime_ns,
        "st_dev": info.st_dev,
        "st_ino": info.st_ino,
        "quarantined": True,
    }


def scan_expired(fd: int, *, now: float, retention_s: float) -> list[dict]:
    """Return expired images and previously quarantined files using a dir-fd."""
    expired = []
    for name in sorted(os.listdir(fd)):
        try:
            info = os.stat(name, dir_fd=fd, follow_symlinks=False)
        except OSError:
            continue
        if QUARANTINE_NAME.fullmatch(name):
            if (
                stat.S_ISREG(info.st_mode)
                and info.st_uid == os.geteuid()
                and info.st_nlink == 1
                and now - info.st_ctime >= STALE_QUARANTINE_AGE_S
            ):
                expired.append(_quarantine_item(info, name, now=now))
            continue
        if not _eligible(info, name, now=now, retention_s=retention_s):
            continue
        expired.append({
            "name": name,
            "age_s": round(now - info.st_mtime, 1),
            **_identity(info),
        })
    return expired


def _restore_quarantine(fd: int, quarantine: str, original: str) -> None:
    """Restore only while the original name is vacant; never replace a file."""
    try:
        os.stat(original, dir_fd=fd, follow_symlinks=False)
        return
    except FileNotFoundError:
        pass
    try:
        os.link(quarantine, original, src_dir_fd=fd, dst_dir_fd=fd,
                follow_symlinks=False)
        os.unlink(quarantine, dir_fd=fd)
    except OSError:
        # A concurrent link/unlink may leave the file isolated. Never remove
        # the last link while trying to recover from a failed retention pass.
        pass


def safe_unlink(fd: int, item: dict, *, now: float, retention_s: float) -> bool:
    """Isolate and unlink a matching old file without deleting its replacement."""
    name = item["name"]
    if item.get("quarantined") and not QUARANTINE_NAME.fullmatch(name):
        return False
    quarantine = None
    try:
        if not item.get("quarantined"):
            info = os.stat(name, dir_fd=fd, follow_symlinks=False)
            if not _eligible(info, name, now=now, retention_s=retention_s):
                return False
            if not _same_file(info, item) or info.st_nlink != 1:
                return False
            quarantine = f".image-retention-{secrets.token_hex(16)}"
            os.rename(name, quarantine, src_dir_fd=fd, dst_dir_fd=fd)
            # ctime legitimately changes on rename; all other identity fields
            # must still match the scan snapshot.
            info = os.stat(quarantine, dir_fd=fd, follow_symlinks=False)
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_uid != os.geteuid()
                or info.st_nlink != 1
                or info.st_dev != item["st_dev"]
                or info.st_ino != item["st_ino"]
                or info.st_size != item["bytes"]
                or info.st_mtime_ns != item["st_mtime_ns"]
                or now - info.st_mtime < retention_s
            ):
                _restore_quarantine(fd, quarantine, name)
                quarantine = None
                return False
            name = quarantine
            quarantine = None
        else:
            info = os.stat(name, dir_fd=fd, follow_symlinks=False)
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_uid != os.geteuid()
                or info.st_nlink != 1
                or now - info.st_ctime < STALE_QUARANTINE_AGE_S
                or not _same_file(info, item)
            ):
                return False
        os.unlink(name, dir_fd=fd)
        return True
    except OSError:
        if quarantine is not None:
            try:
                os.stat(quarantine, dir_fd=fd, follow_symlinks=False)
            except OSError:
                pass
            else:
                _restore_quarantine(fd, quarantine, name)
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
        for item in expired:
            if args.execute and safe_unlink(
                fd, item, now=now, retention_s=retention_s
            ):
                deleted += 1
        result = {
            "mode": "execute" if args.execute else "dry-run",
            "output_dir": str(args.output_dir),
            "retention_hours": args.retention_hours,
            "expired": len(expired),
            "deleted": deleted,
            "skipped": len(expired) - deleted if args.execute else 0,
            "errors": [],
        }
        print(json.dumps(result, indent=2))
    finally:
        os.close(fd)


if __name__ == "__main__":
    main()
