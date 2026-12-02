from __future__ import annotations

import os
import socket
import subprocess
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts/image-xvfb-prestart.sh"


def run_prestart(tmp_path: Path, display: str, xvfb_dir: Path | None = None):
    return subprocess.run(
        ["bash", str(SCRIPT)],
        cwd=ROOT,
        env={
            **os.environ,
            "NIM_DISPLAY": display,
            "NIM_IMAGE_DISPLAY": ":13",
            "NIM_IMAGE_XVFB_DIR": str(xvfb_dir or tmp_path / "xvfb"),
        },
        capture_output=True,
        text=True,
    )


def free_display() -> tuple[str, Path, Path]:
    for number in range(147, 180):
        socket_path = Path(f"/tmp/.X11-unix/X{number}")
        lock = Path(f"/tmp/.X{number}-lock")
        if not socket_path.exists() and not lock.exists():
            return f":{number}", socket_path, lock
    pytest.skip("no isolated Xvfb test display is available")


def test_prestart_recovers_real_xvfb_stale_socket_and_lock(tmp_path: Path):
    display, socket_path, lock = free_display()
    stale = subprocess.Popen(
        ["/usr/bin/Xvfb", display, "-nolisten", "tcp"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    restarted = None
    try:
        for _ in range(50):
            if socket_path.exists() and lock.exists():
                break
            if stale.poll() is not None:
                pytest.fail("test Xvfb did not start")
            time.sleep(0.1)
        else:
            pytest.fail("test Xvfb socket did not appear")
        stale.kill()
        stale.wait(timeout=2)
        with socket.socket(socket.AF_UNIX) as client:
            with pytest.raises(ConnectionRefusedError):
                client.connect(str(socket_path))
        result = run_prestart(tmp_path, display)
        assert result.returncode == 0, result.stderr
        assert not socket_path.exists() and not lock.exists()
        assert (tmp_path / "xvfb/Xauthority").stat().st_mode & 0o777 == 0o600

        # Prove the prepared private display can start, then clean it up.
        env = {
            **os.environ,
            "NIM_DISPLAY": display,
            "NIM_IMAGE_DISPLAY": ":13",
            "NIM_IMAGE_XVFB_DIR": str(tmp_path / "xvfb"),
        }
        restarted = subprocess.Popen(
            ["bash", "-c", f'bash "{SCRIPT}" && exec /usr/bin/Xvfb {display} -nolisten tcp'],
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        for _ in range(50):
            if socket_path.exists():
                break
            if restarted.poll() is not None:
                pytest.fail("prepared test Xvfb did not restart")
            time.sleep(0.1)
        else:
            pytest.fail("prepared test Xvfb socket did not appear")
    finally:
        if stale.poll() is None:
            stale.kill()
            stale.wait()
        if restarted is not None and restarted.poll() is None:
            restarted.terminate()
            restarted.wait(timeout=5)


def test_prestart_rejects_symlink_xvfb_directory_and_authority(tmp_path: Path):
    outside = tmp_path / "outside"
    outside.mkdir()
    directory_link = tmp_path / "directory-link"
    directory_link.symlink_to(outside, target_is_directory=True)
    result = run_prestart(tmp_path, ":13", directory_link)
    assert result.returncode == 1
    assert "real directory" in result.stderr
    assert not (outside / "Xauthority").exists()

    xvfb = tmp_path / "xvfb"
    xvfb.mkdir()
    target = outside / "Xauthority"
    target.write_text("preserve")
    (xvfb / "Xauthority").symlink_to(target)
    result = run_prestart(tmp_path, ":13")
    assert result.returncode == 1
    assert "must not be a symlink" in result.stderr
    assert target.read_text() == "preserve"


def test_prestart_refuses_a_live_socket(tmp_path: Path):
    display, socket_path, lock = free_display()
    lock.write_text(f"{os.getpid()}\n")
    server = socket.socket(socket.AF_UNIX)
    server.bind(str(socket_path))
    server.listen()
    try:
        result = run_prestart(tmp_path, display)
        assert result.returncode == 1
        assert "already in use" in result.stderr
        assert socket_path.exists() and lock.exists()
    finally:
        server.close()
        socket_path.unlink(missing_ok=True)
        lock.unlink(missing_ok=True)
