from __future__ import annotations

import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "nim-systemd.sh"


@pytest.fixture
def fake_env(tmp_path: Path) -> tuple[Path, Path, Path]:
    home = tmp_path / "home"
    unit_dir = home / ".config" / "systemd" / "user"
    instances = tmp_path / "root" / "runtime" / "text" / "instances"
    unit_dir.mkdir(parents=True)
    instances.mkdir(parents=True)
    (instances / "kimi-k3.1-pro-ph01").mkdir()
    (instances / "kimi-k3.1-pro-ph01" / "env").write_text(
        "NIM_PORT=8000\nNIM_INSTANCE=kimi-k3.1-pro-ph01\n"
    )
    step = instances / "ph01__step-5-preview"
    step.mkdir()
    (step / "env").write_text(
        "NIM_CHROME_INSTANCE=kimi-k3.1-pro-ph01\nNIM_PORT=7911\n"
    )
    glm = instances / "ph01__glm-5-3-flash"
    glm.mkdir()
    (glm / "env").write_text(
        "NIM_CHROME_INSTANCE=kimi-k3.1-pro-ph01\nNIM_PORT=7901\n"
    )

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    systemctl = bin_dir / "systemctl"
    systemctl.write_text(
        "#!/usr/bin/env bash\n"
        "printf '%s\\n' \"$*\" >>\"$SYSTEMCTL_LOG\"\n"
        "exit 0\n"
    )
    systemctl.chmod(0o755)
    escape = bin_dir / "systemd-escape"
    escape.write_text(
        "#!/usr/bin/env python3\n"
        "import sys\n"
        "print(sys.argv[-1].encode().decode('unicode_escape'))\n"
    )
    escape.chmod(0o755)
    return home, unit_dir, bin_dir


def run_script(
    args: list[str], home: Path, bin_dir: Path, tmp_path: Path,
) -> tuple[subprocess.CompletedProcess[str], str]:
    log = tmp_path / "systemctl.log"
    env = {
        **os.environ,
        "HOME": str(home),
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "PYTHON_BIN": sys.executable,
        "FREEROUTER_ROOT": str(tmp_path / "root"),
        "FREEROUTER_RELEASE": str(tmp_path / "root" / "current" / "text"),
        "FREEROUTER_COMPONENT": "text",
        "FREEROUTER_UNIT_DIR": str(home / ".config" / "systemd" / "user"),
        "TTFT_MONITOR_UNIT_DIR": str(home / ".config" / "systemd" / "user"),
        "NIM_IMAGE_UNIT_DIR": str(tmp_path / "root" / "units" / "images" / "test"),
        "SYSTEMCTL_LOG": str(log),
    }
    result = subprocess.run(
        ["bash", str(SCRIPT), *args],
        cwd=ROOT,
        env=env,
        text=True,
        capture_output=True,
        check=False,
    )
    return result, log.read_text() if log.exists() else ""


def test_playground_units_enable_idle_freeze_and_keeper_by_default() -> None:
    for name in (
        "nim-openai.service",
        "nim-openai@.service",
        "nim-playground@.service",
    ):
        text = (ROOT / "systemd" / name).read_text(encoding="utf-8")
        assert '--freeze-idle --idle-freeze-after-s ${NIM_IDLE_FREEZE_AFTER_S:-300}' in text
        assert '${NIM_FREEZE_IDLE:-1}' in text
        assert "--no-freeze-idle" in text
        assert ".pyenv" not in text
        assert "WorkingDirectory=__RELEASE__" in text
    assert "WantedBy=graphical-session.target" in (
        ROOT / "systemd/nim-ph-chrome@.service"
    ).read_text()


def test_render_only_uses_release_layout_without_systemctl_or_probe_keys(
    fake_env: tuple[Path, Path, Path], tmp_path: Path,
) -> None:
    home, _, bin_dir = fake_env
    units = tmp_path / "staged/text/release-1"
    env = {
        **os.environ,
        "HOME": str(home),
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "PYTHON_BIN": sys.executable,
        "FREEROUTER_ROOT": str(tmp_path / "root"),
        "FREEROUTER_RELEASE": str(tmp_path / "root/current/text"),
        "FREEROUTER_PYTHON": str(tmp_path / "root/current/text/.venv/bin/python"),
        "FREEROUTER_COMPONENT": "text",
        "FREEROUTER_UNIT_DIR": str(units),
        "TTFT_MONITOR_UNIT_DIR": str(tmp_path / "old-monitor-units"),
        "NIM_IMAGE_UNIT_DIR": str(tmp_path / "old-image-units"),
        "SYSTEMCTL_LOG": str(tmp_path / "systemctl.log"),
    }
    result = subprocess.run(
        ["bash", str(SCRIPT), "--render-only"],
        cwd=ROOT, env=env, text=True, capture_output=True, check=False,
    )
    assert result.returncode == 0, result.stderr
    assert not (tmp_path / "systemctl.log").exists()
    for path in units.glob("*.service"):
        content = path.read_text()
        assert ".pyenv" not in content
        assert "__ROOT__" not in content and "__PYTHON__" not in content
        if path.name != "nim-playground@.service":
            assert "__CHROME_INSTANCE__" not in content
            assert "__INSTANCE_DIR__" not in content
            assert "WorkingDirectory=" in content
    assert "WorkingDirectory=" + str(tmp_path / "root/current/text") in (
        units / "nim-router.service"
    ).read_text()
    router = (units / "nim-router.service").read_text()
    assert "--port 8011" in router
    assert "NIM_ROUTER_INSTANCES_DIR=" + str(tmp_path / "root/runtime/text/instances") in router
    dashboard = (units / "nim-dashboard.service").read_text()
    assert "NIM_IMAGE_URL=http://127.0.0.1:8300" in dashboard
    assert "NIM_EGRESS_MONITOR_URL=http://127.0.0.1:8400" in dashboard
    assert "NIM_MONITOR_PROBE_KEY" not in (
        tmp_path / "root/runtime/text/instances/kimi-k3.1-pro-ph01/env"
    ).read_text()


def test_render_only_requires_isolated_unit_dir(
    fake_env: tuple[Path, Path, Path], tmp_path: Path,
) -> None:
    home, unit_dir, bin_dir = fake_env
    result, log = run_script(
        ["--render-only"], home, bin_dir, tmp_path,
    )
    assert result.returncode != 0
    assert "refuses to write the real user unit directory" in result.stderr
    assert log == ""


@pytest.mark.skipif(shutil.which("bash") is None, reason="bash unavailable")
def test_install_prunes_and_skips_disabled_models(
    fake_env: tuple[Path, Path, Path], tmp_path: Path,
) -> None:
    home, unit_dir, bin_dir = fake_env
    step_unit = unit_dir / r"nim-playground@ph01__step\x2d5\x2dpreview.service"
    glm_unit = unit_dir / r"nim-playground@ph01__glm\x2d5\x2d3\x2dflash.service"
    kimi_unit = unit_dir / r"nim-playground@ph01__kimi\x2dk3.1\x2dpro.service"
    for unit in (step_unit, glm_unit, kimi_unit):
        unit.write_text("[Unit]\nDescription=test\n")

    result, log = run_script([], home, bin_dir, tmp_path)

    assert result.returncode == 0, result.stderr
    assert "skipping disabled model instance: ph01__step-5-preview" in result.stdout
    assert "skipping disabled model instance: ph01__glm-5-3-flash" in result.stdout
    assert not step_unit.exists() and not glm_unit.exists()
    assert kimi_unit.exists()
    assert "disable --now nim-playground@ph01__step" in log
    assert "disable --now nim-playground@ph01__glm" in log
    assert "enable nim-playground@ph01__step" not in log
    assert "restart nim-playground@ph01__step" not in log


@pytest.mark.skipif(shutil.which("bash") is None, reason="bash unavailable")
def test_disabled_instance_cannot_be_selected(
    fake_env: tuple[Path, Path, Path], tmp_path: Path,
) -> None:
    home, unit_dir, bin_dir = fake_env
    step_unit = unit_dir / r"nim-playground@ph01__step\x2d5\x2dpreview.service"
    step_unit.write_text("[Unit]\nDescription=test\n")

    result, log = run_script(
        ["ph01__step-5-preview"], home, bin_dir, tmp_path,
    )

    assert result.returncode != 0
    assert "belongs to a disabled model" in result.stderr
    assert not step_unit.exists()
    assert "disable --now nim-playground@ph01__step" in log
    assert "enable nim-playground@ph01__step" not in log
    assert "restart nim-playground@ph01__step" not in log


@pytest.mark.skipif(shutil.which("bash") is None, reason="bash unavailable")
def test_prune_disabled_only_removes_units_without_restarting_stack(
    fake_env: tuple[Path, Path, Path], tmp_path: Path,
) -> None:
    home, unit_dir, bin_dir = fake_env
    step_unit = unit_dir / r"nim-playground@ph01__step\x2d5\x2dpreview.service"
    kimi_unit = unit_dir / r"nim-playground@ph01__kimi\x2dk3.1\x2dpro.service"
    step_unit.write_text("[Unit]\nDescription=test\n")
    kimi_unit.write_text("[Unit]\nDescription=test\n")

    result, log = run_script(["--prune-disabled"], home, bin_dir, tmp_path)

    assert result.returncode == 0, result.stderr
    assert "removed disabled model unit:" in result.stdout
    assert not step_unit.exists() and kimi_unit.exists()
    assert "disable --now nim-playground@ph01__step" in log
    assert "daemon-reload" in log
    assert "restart nim-" not in log
    assert "start nim-" not in log


@pytest.mark.skipif(shutil.which("bash") is None, reason="bash unavailable")
def test_prune_keeps_lifecycle_managed_units(
    fake_env: tuple[Path, Path, Path], tmp_path: Path,
) -> None:
    home, unit_dir, bin_dir = fake_env
    step_env = (
        tmp_path / "root/runtime/text/instances/ph01__step-5-preview/env"
    )
    step_env.write_text(
        step_env.read_text(encoding="utf-8")
        + "NIM_LIFECYCLE_MANAGED=1\n",
        encoding="utf-8",
    )
    step_unit = unit_dir / r"nim-playground@ph01__step\x2d5\x2dpreview.service"
    step_unit.write_text("[Unit]\nDescription=test\n")

    result, log = run_script(["--prune-disabled"], home, bin_dir, tmp_path)

    assert result.returncode == 0, result.stderr
    assert step_unit.exists()
    assert "removed disabled model unit:" not in result.stdout
    assert "disable --now nim-playground@ph01__step" not in log
