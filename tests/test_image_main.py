from __future__ import annotations

import stat
from argparse import Namespace
from pathlib import Path

import pytest

from nim_openai.image_main import resolve_local_api_key
from nim_openai.image_provider import ImageConfig, ImageProvider


def test_local_api_key_file_preserves_key_without_exposing_it(tmp_path: Path) -> None:
    path = tmp_path / "image-api-key"
    path.write_text("  file-secret\n", encoding="utf-8")
    path.chmod(0o600)
    args = Namespace(local_api_key=None, local_api_key_file=path)
    assert resolve_local_api_key(args) == "file-secret"


def test_local_api_key_file_rejects_an_environment_or_cli_key(tmp_path: Path) -> None:
    args = Namespace(local_api_key="other-secret", local_api_key_file=tmp_path / "key")
    with pytest.raises(ValueError, match="only one local API key source"):
        resolve_local_api_key(args)


def test_local_api_key_file_must_be_nonempty(tmp_path: Path) -> None:
    path = tmp_path / "image-api-key"
    path.write_text(" \n", encoding="utf-8")
    path.chmod(0o600)
    args = Namespace(local_api_key=None, local_api_key_file=path)
    with pytest.raises(ValueError, match="file is empty"):
        resolve_local_api_key(args)


def test_local_api_key_file_rejects_group_access_and_symlinks(tmp_path: Path) -> None:
    path = tmp_path / "image-api-key"
    path.write_text("file-secret\n", encoding="utf-8")
    path.chmod(0o640)
    args = Namespace(local_api_key=None, local_api_key_file=path)
    with pytest.raises(ValueError, match="mode 0600"):
        resolve_local_api_key(args)
    path.chmod(0o600)
    link = tmp_path / "key-link"
    link.symlink_to(path)
    args.local_api_key_file = link
    with pytest.raises(ValueError, match="cannot read local API key file"):
        resolve_local_api_key(args)


def test_missing_local_api_key_file_fails_closed(tmp_path: Path) -> None:
    args = Namespace(local_api_key=None, local_api_key_file=tmp_path / "missing")
    with pytest.raises(ValueError, match="cannot read local API key file"):
        resolve_local_api_key(args)


def test_local_api_key_file_remains_optional() -> None:
    assert resolve_local_api_key(
        Namespace(local_api_key="legacy-secret", local_api_key_file=None)
    ) == "legacy-secret"


def test_systemd_workers_do_not_share_desired_state_or_metrics(tmp_path: Path) -> None:
    output = tmp_path / "output"
    state_dir = tmp_path / "state"
    frontend = ImageProvider(
        ImageConfig(
            cdp_ws="ws://unused",
            output_dir=output,
            worker_urls=("http://worker-1", "http://worker-2"),
            state_dir=state_dir / "frontend",
        )
    )
    worker = ImageProvider(
        ImageConfig(
            cdp_ws="ws://owned",
            output_dir=output,
            node_label="Hongkong-02-worker-1",
            state_dir=state_dir / "worker-1",
        )
    )
    assert stat.S_IMODE((state_dir / "frontend").stat().st_mode) == 0o700
    assert stat.S_IMODE((state_dir / "worker-1").stat().st_mode) == 0o700
    assert frontend._state_path.parent != worker._state_path.parent
    assert frontend._metrics_path.parent != worker._metrics_path.parent
    assert worker._state_dir / "Hongkong-02-worker-1-pages.json" != (
        tmp_path / "Hongkong-02-worker-1-pages.json"
    )
