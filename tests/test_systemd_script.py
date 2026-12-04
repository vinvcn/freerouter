from __future__ import annotations

import json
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


def test_migration_preserves_provider_settings_for_router_restart(tmp_path: Path) -> None:
    if shutil.which("rsync") is None:
        pytest.skip("rsync is required by the production migration script")
    home = tmp_path / "home"
    root = tmp_path / "freerouter"
    legacy = tmp_path / "legacy-text"
    legacy_images = tmp_path / "legacy-images"
    legacy_monitor = tmp_path / "legacy-monitor"
    (legacy / "lifecycle").mkdir(parents=True)
    legacy_images.mkdir()
    legacy_monitor.mkdir()
    migration_env = {
        **os.environ,
        "HOME": str(home),
        "FREEROUTER_ROOT": str(root),
        "FREEROUTER_LEGACY_TEXT": str(legacy),
        "FREEROUTER_LEGACY_IMAGES": str(legacy_images),
        "FREEROUTER_LEGACY_MONITOR": str(legacy_monitor),
        "FREEROUTER_RELEASE": str(ROOT),
        "FREEROUTER_CONFIG_PYTHON": sys.executable,
    }
    migration_env["PYTHONPATH"] = os.pathsep.join(sys.path) + (
        os.pathsep + migration_env["PYTHONPATH"] if migration_env.get("PYTHONPATH") else ""
    )
    lifecycle_payload = json.loads(
        (ROOT / "config/lifecycle.example.json").read_text(encoding="utf-8")
    )
    (legacy / "lifecycle.json").write_text(json.dumps(lifecycle_payload), encoding="utf-8")
    payload = {
        "version": 1,
        "keys": ["fixture-only-key"],
        "models": ["nim/fixture/model"],
        "catalog": ["nim/fixture/model"],
        "labels": {},
        "listed": {"nim/fixture/model": True},
        "catalog_synced_ts": None,
    }
    (legacy / "nim-provider-settings.json").write_text(json.dumps(payload), encoding="utf-8")
    (legacy / "opencode-go-settings.json").write_text("{}\n", encoding="utf-8")
    (legacy / "router.env").write_text("NIM_API_KEYS=fixture-only-key\n", encoding="utf-8")
    image_key = legacy_images / "image-api-key"
    image_key.write_text("fixture-image-key\n", encoding="utf-8")
    image_key.chmod(0o600)
    script = ROOT / "scripts/migrate-production-data.sh"
    dry_run = subprocess.run(
        ["bash", str(script)], cwd=ROOT, env=migration_env,
        text=True, capture_output=True, check=False,
    )
    assert dry_run.returncode == 0
    assert not root.exists()
    completed = subprocess.run(
        ["bash", str(script), "--apply"], cwd=ROOT, env=migration_env,
        text=True, capture_output=True, check=False,
    )
    assert completed.returncode == 0, completed.stderr
    destination = root / "config/nim-provider-settings.json"
    assert destination.stat().st_mode & 0o777 == 0o600
    assert json.loads(destination.read_text(encoding="utf-8")) == payload
    assert json.loads((legacy / "nim-provider-settings.json").read_text()) == payload
    assert list((root / "backups").glob("config-before-migration-*/nim-provider-settings.json"))
    assert (root / "config/router.env").read_bytes() == (legacy / "router.env").read_bytes()
    assert (root / "config/image-api-key").read_bytes() == image_key.read_bytes()
    assert (root / "config/image-api-key").stat().st_mode & 0o777 == 0o600
    from freerouter_release.config import DeploymentConfig
    deployment = DeploymentConfig.load(root)
    assert deployment.root == root
    assert deployment.data["components"]["images"]["port_base"] == 8300
    # Check with the same executable/dependency closure used by the migration.
    lifecycle_check = subprocess.run(
        [sys.executable, "-c",
         "import json,sys; from nim_openai.lifecycle_runtime import load_config; "
         "c=load_config(sys.argv[1]); print(json.dumps({"
         "'data':str(c.data_root),'runtime':str(c.runtime_root),'repo':str(c.repo_root),"
         "'release':str(c.unit_release_root),'python':str(c.unit_python),'control':c.control_port}))",
         str(root / "config/lifecycle.json")],
        cwd=ROOT, env=migration_env, text=True, capture_output=True, check=True,
    )
    lifecycle = json.loads(lifecycle_check.stdout)
    assert lifecycle["data"] == str(root / "state/text")
    assert lifecycle["runtime"] == str(root / "runtime/text")
    assert lifecycle["repo"] == str(root / "current/text")
    assert lifecycle["release"] == str(root / "current/text")
    assert lifecycle["python"] == str(root / "current/text/.venv/bin/python")
    assert lifecycle["control"] == deployment.data["components"]["text"]["ports"]["lifecycle"]
    for name in ("deployment.json", "lifecycle.json"):
        assert (root / "config" / name).stat().st_mode & 0o777 == 0o600
    assert (legacy / "lifecycle.json").is_file()
    # Upstream's loader is optional before rebasing; when present, a fresh
    # instance must read this migrated file instead of router.env seed keys.
    try:
        from nim_openai.nim_provider_settings import NimProviderSettings
    except ImportError:
        return
    restored = NimProviderSettings(str(destination), seed_keys=[])
    assert restored.keys == payload["keys"]
    assert restored.models == payload["models"]
    assert (ROOT / "systemd/nim-router.service").read_text().count(
        "Environment=NIM_PROVIDER_SETTINGS_FILE=__CONFIG__/nim-provider-settings.json"
    ) == 1


def test_migration_has_no_implicit_filesystem_target(tmp_path: Path) -> None:
    script = ROOT / "scripts/migrate-production-data.sh"
    variable_names = (
        "FREEROUTER_ROOT", "FREEROUTER_LEGACY_TEXT",
        "FREEROUTER_LEGACY_IMAGES", "FREEROUTER_LEGACY_MONITOR", "FREEROUTER_RELEASE",
    )
    env = {key: value for key, value in os.environ.items() if key not in variable_names}
    for apply_args in ([], ["--apply"], ["--apply", "--live-systemd"]):
        completed = subprocess.run(
            ["bash", str(script), *apply_args], cwd=ROOT, env=env,
            text=True, capture_output=True, check=False,
        )
        assert completed.returncode == 2
        assert "missing required FREEROUTER_ROOT" in completed.stderr
        assert "no built-in filesystem target exists" in completed.stderr
    assert not Path("/home/pc/services/freerouter").exists()


def test_migration_production_interlock_remains_fail_closed(tmp_path: Path) -> None:
    script = ROOT / "scripts/migrate-production-data.sh"
    env = {
        **os.environ,
        "FREEROUTER_ROOT": "/home/pc/services/freerouter",
        "FREEROUTER_LEGACY_TEXT": str(tmp_path / "text"),
        "FREEROUTER_LEGACY_IMAGES": str(tmp_path / "images"),
        "FREEROUTER_LEGACY_MONITOR": str(tmp_path / "monitor"),
        "FREEROUTER_RELEASE": str(ROOT),
    }
    completed = subprocess.run(
        ["bash", str(script), "--apply"], cwd=ROOT, env=env,
        text=True, capture_output=True, check=False,
    )
    assert completed.returncode != 0
    assert "refusing production filesystem writes" in completed.stderr
    assert not Path("/home/pc/services/freerouter").exists()


def test_real_systemd_mangle_has_single_service_suffix() -> None:
    if shutil.which("systemd-escape") is None:
        pytest.skip("systemd-escape is required")
    for raw in ("kimi-k3.1-pro-ph01", "ph01__step-5-preview"):
        escaped = subprocess.check_output(
            ["systemd-escape", "--mangle", raw], text=True
        ).strip()
        assert escaped.endswith(".service")
        assert not escaped.endswith(".service.service")
        assert "\\x2d" not in escaped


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
    assert (
        "NIM_PROVIDER_SETTINGS_FILE="
        + str(tmp_path / "root/config/nim-provider-settings.json")
    ) in router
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
