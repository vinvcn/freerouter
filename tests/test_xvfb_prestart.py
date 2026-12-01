from __future__ import annotations

import os
import socket
import subprocess
import threading
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts/xvfb-prestart.sh"


def run_prestart(tmp_path: Path, display: str):
    return subprocess.run(
        ["bash", str(SCRIPT)],
        cwd=ROOT,
        env={**os.environ, "NIM_DISPLAY": display, "NIM_XVFB_DIR": str(tmp_path / "xvfb")},
        capture_output=True,
        text=True,
    )


def require_free_display(number: int) -> None:
    if Path(f"/tmp/.X11-unix/X{number}").exists() or Path(f"/tmp/.X{number}-lock").exists():
        pytest.skip(f"test display :{number} is already occupied")


def test_prestart_recovers_real_xvfb_stale_socket_and_lock(tmp_path: Path):
    require_free_display(147)
    socket_path = Path("/tmp/.X11-unix/X147")
    lock = Path("/tmp/.X147-lock")
    stale = subprocess.Popen(
        ["/usr/bin/Xvfb", ":147", "-nolisten", "tcp"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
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
        result = run_prestart(tmp_path, ":147")
        assert result.returncode == 0, result.stderr
        assert not socket_path.exists() and not lock.exists()
        assert (tmp_path / "xvfb/Xauthority").stat().st_mode & 0o777 == 0o600
    finally:
        if stale.poll() is None:
            stale.kill()
            stale.wait()


def test_prestart_refuses_a_live_socket(tmp_path: Path):
    require_free_display(148)
    socket_path = Path("/tmp/.X11-unix/X148")
    lock = Path("/tmp/.X148-lock")
    lock.write_text(f"{os.getpid()}\n")
    server = socket.socket(socket.AF_UNIX)
    server.bind(str(socket_path))
    server.listen()
    thread = threading.Thread(target=server.accept, daemon=True)
    thread.start()
    try:
        result = run_prestart(tmp_path, ":148")
    finally:
        server.close()
        thread.join(timeout=2)
        socket_path.unlink(missing_ok=True)
        lock.unlink(missing_ok=True)
    assert result.returncode == 1
    assert "already in use" in result.stderr
