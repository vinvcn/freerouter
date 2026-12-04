from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from pathlib import Path

from scripts.image_monitor import _load_alert_state, apply_alert_policy
from scripts.image_operations import render_operations

ROOT = Path(__file__).resolve().parents[1]


def report(severity: str, findings: list[str]) -> dict:
    return {
        "severity": severity,
        "healthy": severity == "ok",
        "findings": findings,
    }


def test_alert_requires_three_identical_consecutive_failures():
    state = {}
    for expected_count in (1, 2):
        state, event = apply_alert_policy(
            report("degraded", ["listener_down:worker-1-api"]), state
        )
        assert event["event"] == "observation"
        assert event["notify"] is False
        assert state["consecutive_failures"] == expected_count
    state, event = apply_alert_policy(
        report("degraded", ["listener_down:worker-1-api"]), state
    )
    assert event["event"] == "alert"
    assert event["notify"] is True
    assert state["alerting"] is True
    _, event = apply_alert_policy(
        report("degraded", ["listener_down:worker-1-api"]), state
    )
    assert event["notify"] is False


def test_recovery_resets_failure_suppression_and_notifies_once():
    state, _ = apply_alert_policy(report("critical", ["api_unreachable"]), {})
    state["alerting"] = True
    state, event = apply_alert_policy(report("ok", []), state)
    assert event["event"] == "recovered" and event["notify"] is True
    assert state["alerting"] is False and state["consecutive_failures"] == 0
    _, event = apply_alert_policy(report("ok", []), state)
    assert event["event"] == "observation" and event["notify"] is False


def test_changed_failure_does_not_inherit_old_consecutive_count():
    state = {"fingerprint": "different", "consecutive_failures": 2}
    state, event = apply_alert_policy(report("critical", ["new_failure"]), state)
    assert state["consecutive_failures"] == 1
    assert event["notify"] is False


def test_release_requirements_include_runtime_dependencies():
    requirements = (ROOT / "requirements.txt").read_text(encoding="utf-8")
    assert re.search(r"^psutil>=", requirements, re.MULTILINE)
    assert re.search(r"^PyYAML>=", requirements, re.MULTILINE)
    assert re.search(r"^websocket-client>=", requirements, re.MULTILINE)
    import nim_openai.image_resources
    import scripts.image_node
    import scripts.nim_dashboard
    assert nim_openai.image_resources.psutil is not None
    assert scripts.image_node.yaml is not None
    assert scripts.nim_dashboard.websocket is not None


def test_operations_render_is_passive_and_retention_is_dry_run(tmp_path: Path):
    runtime = tmp_path / "runtime"
    units = render_operations(ROOT, runtime, Path(sys.executable))
    assert set(units) == {
        "nim-image-monitor.service",
        "nim-image-monitor.timer",
        "nim-image-retention.service",
        "nim-image-retention.timer",
    }
    monitor = units["nim-image-monitor.service"]
    assert "--state-file" in monitor and "--required-failures 3" in monitor
    assert "--local-api-key-file" not in monitor
    assert "--execute" not in units["nim-image-retention.service"]
    assert "OnUnitActiveSec=30s" in units["nim-image-monitor.timer"]
    assert "OnCalendar=hourly" in units["nim-image-retention.timer"]
    for name, content in units.items():
        assert "NIM_IMAGE_API_KEY=" not in content
        assert "Restart=" not in content
        assert "/health" not in content


def test_explicit_retention_execute_is_opt_in(tmp_path: Path):
    units = render_operations(
        ROOT, tmp_path / "runtime", Path(sys.executable), retention_execute=True
    )
    assert "--execute" in units["nim-image-retention.service"]


def test_render_only_writes_staging_and_preserves_key(tmp_path: Path):
    runtime = tmp_path / "runtime"
    units = tmp_path / "units"
    runtime.mkdir()
    key = runtime / "image-api-key"
    key.write_text("fixture-not-a-production-secret\n", encoding="utf-8")
    key.chmod(0o600)
    result = subprocess.run(
        [
            sys.executable,
            "scripts/image_operations.py",
            "--root", str(ROOT),
            "--runtime", str(runtime),
            "--unit-dir", str(units),
            "--python", sys.executable,
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    )
    assert len(list(units.iterdir())) == 4
    assert key.read_text(encoding="utf-8") == "fixture-not-a-production-secret\n"
    assert key.stat().st_mode & 0o777 == 0o600
    assert "rendered" in result.stdout


def test_operations_shell_respects_explicit_release_python(tmp_path: Path):
    runtime = tmp_path / "runtime"
    runtime.mkdir()
    key = runtime / "image-api-key"
    key.write_text("fixture-not-a-production-secret\n", encoding="utf-8")
    key.chmod(0o600)
    units = tmp_path / "units"
    python = tmp_path / "release-python"
    python.symlink_to(sys.executable)
    subprocess.run(
        ["bash", "scripts/image-operations.sh", "--render-only"],
        cwd=ROOT,
        env={
            **os.environ,
            "NIM_IMAGE_RUNTIME_DIR": str(runtime),
            "NIM_IMAGE_UNIT_DIR": str(units),
            "NIM_IMAGE_PYTHON": str(python),
        },
        check=True,
        capture_output=True,
        text=True,
    )
    for name in ("nim-image-monitor.service", "nim-image-retention.service"):
        assert f"ExecStart={python} " in (units / name).read_text()


def test_systemd_shell_respects_explicit_release_python(tmp_path: Path):
    runtime = tmp_path / "runtime"
    runtime.mkdir()
    key = runtime / "image-api-key"
    key.write_text("fixture-not-a-production-secret\n", encoding="utf-8")
    key.chmod(0o600)
    units = tmp_path / "units"
    source = tmp_path / "subscription.yaml"
    source.write_text(
        "proxies:\n  - {name: '🇭🇰 Hong Kong丨02', server: hk.example}\n",
        encoding="utf-8",
    )
    python = tmp_path / "release-python"
    python.symlink_to(sys.executable)
    subprocess.run(
        ["bash", "scripts/image-systemd.sh", "--render-only"],
        cwd=ROOT,
        env={
            **os.environ,
            "NIM_IMAGE_RUNTIME_DIR": str(runtime),
            "NIM_IMAGE_UNIT_DIR": str(units),
            "NIM_IMAGE_PYTHON": str(python),
            "NIM_IMAGE_EGRESS_SOURCE": str(source),
        },
        check=True,
        capture_output=True,
        text=True,
    )
    for path in units.iterdir():
        assert f"{python} " in path.read_text()


def test_monitor_state_cli_is_private_and_does_not_require_a_stack(tmp_path: Path):
    key = tmp_path / "key"
    key.write_text("fixture-not-a-production-secret\n", encoding="utf-8")
    key.chmod(0o600)
    state_file = tmp_path / "state/monitor.json"
    for expected_count in (1, 2):
        result = subprocess.run(
            [
                sys.executable, "scripts/image_monitor.py",
                "--base-url", "http://127.0.0.1:1",
                "--key-file", str(key),
                "--state-file", str(state_file),
            ],
            cwd=ROOT,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert result.returncode == 2
        event = json.loads(result.stdout)["alert"]
        assert event["consecutive_failures"] == expected_count
        assert event["notify"] is False
    assert state_file.stat().st_mode & 0o777 == 0o600
    assert "fixture-not-a-production-secret" not in result.stdout + result.stderr


def test_alert_state_symlink_is_rejected(tmp_path: Path):
    target = tmp_path / "target.json"
    target.write_text("{}\n", encoding="utf-8")
    target.chmod(0o600)
    link = tmp_path / "monitor.json"
    link.symlink_to(target)
    try:
        _load_alert_state(link)
    except OSError:
        pass
    else:
        raise AssertionError("state symlink must be rejected")
    assert target.read_text(encoding="utf-8") == "{}\n"


def test_operations_reject_symlink_runtime_before_resolving(tmp_path: Path):
    real_runtime = tmp_path / "real-runtime"
    real_runtime.mkdir()
    key = real_runtime / "image-api-key"
    key.write_text("fixture-not-a-production-secret\n", encoding="utf-8")
    key.chmod(0o600)
    link = tmp_path / "runtime-link"
    link.symlink_to(real_runtime, target_is_directory=True)
    result = subprocess.run(
        [
            sys.executable, "scripts/image_operations.py",
            "--root", str(ROOT), "--runtime", str(link),
            "--unit-dir", str(tmp_path / "units"), "--python", sys.executable,
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    assert result.returncode != 0
    assert not (tmp_path / "units").exists()
