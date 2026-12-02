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


def test_ancestor_symlink_is_rejected_without_touching_target(tmp_path: Path):
    outside = tmp_path / "outside"
    outside.mkdir()
    make_image(outside, "secret.jpg", age_hours=100)
    parent = tmp_path / "parent"
    parent.symlink_to(tmp_path, target_is_directory=True)
    result = subprocess.run(
        [
            sys.executable,
            str(SCRIPT),
            "--output-dir",
            str(parent / "outside"),
            "--execute",
        ],
        capture_output=True,
        text=True,
    )
    assert result.returncode != 0
    assert (outside / "secret.jpg").exists()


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


def test_post_validation_replacement_is_preserved(
    tmp_path: Path, monkeypatch
):
    """A new file taking the old name after validation must survive unlink."""
    import scripts.image_retention as retention

    make_image(tmp_path, "old.jpg", age_hours=25)
    fd = open_output_dir(tmp_path)
    try:
        expired = scan_expired(fd, now=NOW, retention_s=24 * 3600)
        original_rename = retention.os.rename
        replaced = False

        def replace_after_quarantine(src, dst, **kwargs):
            nonlocal replaced
            original_rename(src, dst, **kwargs)
            if not replaced:
                make_image(tmp_path, "old.jpg", age_hours=0)
                replaced = True

        monkeypatch.setattr(retention.os, "rename", replace_after_quarantine)
        assert safe_unlink(fd, expired[0], now=NOW, retention_s=24 * 3600)
        assert (tmp_path / "old.jpg").read_bytes() == b"\xff\xd8\xff\xd9"
        assert (tmp_path / "old.jpg").stat().st_mtime >= NOW - 60
    finally:
        os.close(fd)


def test_failed_validation_restore_does_not_replace_new_output(
    tmp_path: Path, monkeypatch
):
    import scripts.image_retention as retention

    make_image(tmp_path, "old.jpg", age_hours=25)
    fd = open_output_dir(tmp_path)
    try:
        expired = scan_expired(fd, now=NOW, retention_s=24 * 3600)
        original_stat = retention.os.stat
        quarantine = None
        replacement = None

        def stat_with_replacement(name, **kwargs):
            nonlocal quarantine, replacement
            if str(name).startswith(".image-retention-"):
                quarantine = str(name)
                replacement = make_image(tmp_path, "old.jpg", age_hours=0)
                os.link(tmp_path / quarantine, tmp_path / "hardlink")
            return original_stat(name, **kwargs)

        monkeypatch.setattr(retention.os, "stat", stat_with_replacement)
        assert not safe_unlink(fd, expired[0], now=NOW, retention_s=24 * 3600)
        assert replacement is not None and replacement.exists()
        assert (tmp_path / "old.jpg").stat().st_ino == replacement.stat().st_ino
        assert quarantine is not None and (tmp_path / quarantine).exists()
        (tmp_path / "hardlink").unlink()
        (tmp_path / quarantine).unlink()
    finally:
        os.close(fd)


def test_normal_hidden_image_is_not_treated_as_quarantine(tmp_path: Path):
    make_image(tmp_path, ".image-retention-keep.png", age_hours=25)
    fd = open_output_dir(tmp_path)
    try:
        expired = scan_expired(fd, now=NOW + 2 * 3600, retention_s=48 * 3600)
        assert expired == []
        assert not safe_unlink(
            fd,
            {
                "name": ".image-retention-keep.png",
                "quarantined": True,
            },
            now=NOW + 2 * 3600,
            retention_s=48 * 3600,
        )
        assert (tmp_path / ".image-retention-keep.png").exists()
    finally:
        os.close(fd)


def test_stale_quarantine_is_removed_only_when_unchanged(tmp_path: Path):
    name = ".image-retention-" + "a" * 32
    make_image(tmp_path, name, age_hours=25)
    fd = open_output_dir(tmp_path)
    try:
        # Advance the injected clock so the recent ctime becomes stale too.
        later = NOW + 2 * 3600
        expired = scan_expired(fd, now=later, retention_s=24 * 3600)
        assert len(expired) == 1 and expired[0]["quarantined"]
        assert safe_unlink(fd, expired[0], now=later, retention_s=24 * 3600)
        assert not (tmp_path / name).exists()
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
