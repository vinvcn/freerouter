from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path

from scripts.image_retention import open_output_dir, safe_unlink, scan_expired

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts/image_retention.py"
NOW = time.time()


def make_image(root: Path, name: str, *, age_hours: float) -> Path:
    path = root / name
    path.write_bytes(b"\xff\xd8\xff\xd9")
    mtime = NOW - age_hours * 3600
    os.utime(path, (mtime, mtime))
    return path


def test_dry_run_lists_expired_without_deleting(tmp_path: Path):
    make_image(tmp_path, "old.jpg", age_hours=25)
    make_image(tmp_path, "fresh.jpg", age_hours=1)
    result = subprocess.run(
        [sys.executable, str(SCRIPT), "--output-dir", str(tmp_path)],
        capture_output=True, text=True, check=True,
    )
    report = json.loads(result.stdout)
    assert report["mode"] == "dry-run"
    assert report["expired"] == 1 and report["deleted"] == 0
    assert (tmp_path / "old.jpg").exists() and (tmp_path / "fresh.jpg").exists()


def test_execute_deletes_only_expired_eligible_images(tmp_path: Path):
    make_image(tmp_path, "old.jpg", age_hours=25)
    make_image(tmp_path, "old.png", age_hours=30)
    make_image(tmp_path, "fresh.jpg", age_hours=2)
    make_image(tmp_path, "notes.txt", age_hours=100)
    make_image(tmp_path, "partial.jpg.tmp", age_hours=100)
    result = subprocess.run(
        [sys.executable, str(SCRIPT), "--output-dir", str(tmp_path), "--execute"],
        capture_output=True, text=True, check=True,
    )
    report = json.loads(result.stdout)
    assert report["deleted"] == 2
    assert not (tmp_path / "old.jpg").exists()
    assert not (tmp_path / "old.png").exists()
    assert (tmp_path / "fresh.jpg").exists()
    assert (tmp_path / "notes.txt").exists()
    assert (tmp_path / "partial.jpg.tmp").exists()


def test_symlink_images_are_never_followed_or_deleted(tmp_path: Path):
    outside = tmp_path / "outside"
    outside.mkdir()
    target = make_image(outside, "secret.jpg", age_hours=100)
    root = tmp_path / "output"
    root.mkdir()
    (root / "link.jpg").symlink_to(target)
    result = subprocess.run(
        [sys.executable, str(SCRIPT), "--output-dir", str(root), "--execute"],
        capture_output=True, text=True, check=True,
    )
    assert json.loads(result.stdout)["deleted"] == 0
    assert target.exists() and (root / "link.jpg").exists()


def test_output_dir_symlink_is_rejected(tmp_path: Path):
    outside = tmp_path / "outside"
    outside.mkdir()
    link = tmp_path / "output-link"
    link.symlink_to(outside, target_is_directory=True)
    result = subprocess.run(
        [sys.executable, str(SCRIPT), "--output-dir", str(link), "--execute"],
        capture_output=True, text=True,
    )
    assert result.returncode != 0


def test_safe_unlink_rejects_inode_replacement(tmp_path: Path):
    """File replaced between scan and unlink must not be deleted."""
    make_image(tmp_path, "old.jpg", age_hours=25)
    fd = open_output_dir(tmp_path)
    try:
        expired = scan_expired(fd, now=NOW, retention_s=24 * 3600)
        assert len(expired) == 1
        # Replace the file with a different inode (same name, still expired).
        (tmp_path / "old.jpg").unlink()
        make_image(tmp_path, "old.jpg", age_hours=25)
        assert safe_unlink(fd, expired[0], now=NOW, retention_s=24 * 3600) is False
        assert (tmp_path / "old.jpg").exists()
    finally:
        os.close(fd)


def test_safe_unlink_rejects_mtime_change(tmp_path: Path):
    """File touched between scan and unlink must not be deleted."""
    make_image(tmp_path, "old.jpg", age_hours=25)
    fd = open_output_dir(tmp_path)
    try:
        expired = scan_expired(fd, now=NOW, retention_s=24 * 3600)
        assert len(expired) == 1
        # Touch the file to change mtime.
        (tmp_path / "old.jpg").touch()
        assert safe_unlink(fd, expired[0], now=NOW, retention_s=24 * 3600) is False
        assert (tmp_path / "old.jpg").exists()
    finally:
        os.close(fd)


def test_scan_expired_filters_correctly(tmp_path: Path):
    make_image(tmp_path, "fresh.jpg", age_hours=1)
    make_image(tmp_path, "old.jpg", age_hours=48)
    fd = open_output_dir(tmp_path)
    try:
        expired = scan_expired(fd, now=NOW, retention_s=24 * 3600)
        assert [item["name"] for item in expired] == ["old.jpg"]
        assert expired[0]["st_mtime_ns"] > 0
    finally:
        os.close(fd)
