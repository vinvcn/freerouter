"""G1: e2e-run is physically separate from production and live systemd."""

from __future__ import annotations

import argparse
import inspect
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from freerouter_release import e2e
from freerouter_release.cli import main, parser
from freerouter_release.config import COMPONENTS, DeploymentConfig
from freerouter_release.operations import ReleaseManager
from freerouter_release.runner import SystemRunner

ROOT = Path(__file__).resolve().parents[1]
DANGEROUS = (
    "FREEROUTER_LIVE_SYSTEMD",
    "FREEROUTER_UNIT_INSTALL_DIR",
    "FREEROUTER_IMAGE_API_KEY_FILE",
)


def clean_environment() -> dict[str, str]:
    environment = os.environ.copy()
    for name in e2e.CLEARED_ENVIRONMENT:
        environment.pop(name, None)
    for name in ("PYTHONSTARTUP", "PYTHONINSPECT", "PYTHONBREAKPOINT"):
        environment.pop(name, None)
    environment["PYTHONDONTWRITEBYTECODE"] = "1"
    return environment


def invoke_cli(
    arguments: list[str], environment: dict[str, str]
) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-m", "freerouter_release.cli", *arguments],
        cwd=ROOT,
        env=environment,
        text=True,
        capture_output=True,
        timeout=120,
        check=False,
    )


def test_e2e_parser_has_only_ref_keep_and_confined_output(capsys):
    e2e_parser = next(
        action
        for action in parser()._actions
        if isinstance(action, argparse._SubParsersAction)
    ).choices["e2e-run"]
    options = {
        option for action in e2e_parser._actions for option in action.option_strings
    }
    assert options == {"-h", "--help", "--ref", "--keep", "--output"}
    forbidden = {
        "--root",
        "--live-systemd",
        "--apply",
        "--install-units",
        "--port",
        "--ports",
        "--port-base",
        "--components",
        "--repository",
    }
    assert options.isdisjoint(forbidden)
    with pytest.raises(SystemExit) as caught:
        main(["e2e-run", "--help"])
    assert caught.value.code == 0
    help_text = " ".join(capsys.readouterr().out.split())
    assert (
        "There are no root, apply, unit-install, port or live-systemd options"
        in help_text
    )


@pytest.mark.parametrize(
    "argument",
    ["--root", "--live-systemd", "--apply", "--install-units", "--port", "--port-base"],
)
def test_e2e_rejects_production_and_unknown_arguments(argument, tmp_path, capsys):
    value = [argument]
    if argument in {"--root", "--port", "--port-base"}:
        value.append(str(tmp_path) if argument == "--root" else "21720")
    with pytest.raises(SystemExit) as caught:
        main(["e2e-run", *value])
    assert caught.value.code == 2
    assert "unrecognized arguments" in capsys.readouterr().err


@pytest.mark.parametrize("name", DANGEROUS)
def test_dangerous_environment_fails_closed_before_build(
    name, monkeypatch, tmp_path, capsys
):
    monkeypatch.setenv(
        name, "0" if name == "FREEROUTER_LIVE_SYSTEMD" else str(tmp_path)
    )
    for other in DANGEROUS:
        if other != name:
            monkeypatch.delenv(other, raising=False)
    built = []
    monkeypatch.setattr(
        e2e.ReleaseBuilder, "build", lambda *args, **kwargs: built.append(args)
    )
    assert main(["e2e-run"]) == 1
    assert "fails closed" in capsys.readouterr().err
    assert built == []


def test_dangerous_environment_fails_closed_in_subprocess(tmp_path):
    environment = clean_environment()
    environment["FREEROUTER_LIVE_SYSTEMD"] = "0"
    environment["FREEROUTER_UNIT_INSTALL_DIR"] = str(tmp_path / "production-units")
    output = Path("/tmp/opencode/freerouter-g1-dangerous-must-not-exist.json")
    output.unlink(missing_ok=True)
    result = invoke_cli(["e2e-run", "--output", str(output)], environment)
    assert result.returncode == 1
    assert "fails closed" in result.stderr
    assert not output.exists()
    assert not (tmp_path / "production-units").exists()


@pytest.mark.parametrize(
    "output",
    [
        "/tmp/forbidden-e2e.json",
        "/tmp/opencode/../forbidden-e2e.json",
        "/home/pc/forbidden-e2e.json",
        "/tmp/opencode/not-json.txt",
    ],
)
def test_output_cannot_escape_opencode_tmp(output, capsys):
    assert main(["e2e-run", "--output", output]) == 1
    assert "--output" in capsys.readouterr().err


def test_output_rejects_symlink_even_below_opencode_tmp(tmp_path, capsys):
    link = Path("/tmp/opencode/freerouter-g1-output-link.json")
    external = tmp_path / "must-not-write.json"
    link.unlink(missing_ok=True)
    link.symlink_to(external)
    try:
        assert main(["e2e-run", "--output", str(link)]) == 1
        assert "symlink" in capsys.readouterr().err
        assert not external.exists()
    finally:
        link.unlink(missing_ok=True)


def test_e2e_cannot_gain_live_flags_or_production_parameters_statically():
    cli_source = (ROOT / "freerouter_release/cli.py").read_text(encoding="utf-8")
    e2e_source = (ROOT / "freerouter_release/e2e.py").read_text(encoding="utf-8")
    cli_block = cli_source.split('subparsers.add_parser(\n        "e2e-run",', 1)[
        1
    ].split('subparsers.add_parser("lock"', 1)[0]
    assert "_root(" not in cli_block
    assert "_apply(" not in cli_block
    assert "_install(" not in cli_block
    assert "--live-systemd" not in cli_block
    assert "--root" not in cli_block
    assert "--apply" not in cli_block
    assert "--install-units" not in cli_block
    assert "live_systemd=True" not in e2e_source
    assert "live_systemd=None" not in e2e_source
    assert e2e_source.count("live_systemd=False") == 2
    signature = inspect.signature(e2e.run_e2e)
    assert set(signature.parameters) == {"ref", "keep", "output"}
    assert set(e2e.DANGEROUS_ENVIRONMENT) == set(DANGEROUS)
    assert "FREEROUTER_ROOT" in e2e.CLEARED_ENVIRONMENT
    assert "NIM_IMAGE_DISPLAY" in e2e.CLEARED_ENVIRONMENT
    assert "Observer(" not in e2e_source
    assert "http_get(" not in e2e_source
    assert "port_open(" not in e2e_source
    assert "create_connection(" not in e2e_source
    assert ".bind(" not in e2e_source
    assert ".listen(" not in e2e_source


def test_subprocess_zero_systemd_and_zero_service_calls_with_path_sentinel(tmp_path):
    """A real exec PATH sentinel, not FakeRunner, proves no service invocation."""
    forbidden = (
        "systemctl",
        "chrome",
        "google-chrome",
        "chromium",
        "mihomo",
        "verge-mihomo",
        "Xvfb",
        "curl",
        "wget",
        "pip",
        "pip3",
        "uv",
    )
    sentinel_bin = tmp_path / "sentinel-bin"
    sentinel_bin.mkdir()
    calls = tmp_path / "forbidden-calls.jsonl"
    audit = tmp_path / "exec-audit.jsonl"
    for name in forbidden:
        path = sentinel_bin / name
        path.write_text(
            "#!/usr/bin/python3\n"
            "import json, os, sys\n"
            f"with open({str(calls)!r}, 'a') as f:\n"
            "    f.write(json.dumps(sys.argv) + '\\n')\n"
            "raise SystemExit(99)\n",
            encoding="utf-8",
        )
        path.chmod(0o755)

    watcher = tmp_path / "exec_watcher.py"
    watcher.write_text(
        """import json
import os
import sys
import sysconfig

AUDIT = os.environ['E2E_EXEC_AUDIT']
FORBIDDEN = set(os.environ['E2E_FORBIDDEN'].split(','))
original = os.execvpe

def audited_execvpe(file, args, env):
    executable = os.path.basename(str(file))
    if executable in FORBIDDEN:
        with open(AUDIT, 'a') as handle:
            handle.write(json.dumps({'file': file, 'args': args}) + '\\n')
        raise RuntimeError('forbidden sandbox exec: ' + executable)
    return original(file, args, env)

os.execvpe = audited_execvpe
sys.path.insert(0, os.environ['E2E_SOURCE_ROOT'])
from freerouter_release.cli import main
raise SystemExit(main(sys.argv[1:]))
""",
        encoding="utf-8",
    )
    environment = clean_environment()
    environment.update(
        {
            "PATH": f"{sentinel_bin}{os.pathsep}{environment['PATH']}",
            "E2E_EXEC_AUDIT": str(audit),
            "E2E_FORBIDDEN": ",".join(forbidden),
            "E2E_SOURCE_ROOT": str(ROOT),
            "PYTHONNOUSERSITE": "1",
            # Disable network-based installer discovery as a second guard.
            "PIP_NO_INDEX": "1",
            "UV_OFFLINE": "1",
        }
    )
    command = [
        sys.executable,
        str(watcher),
        "e2e-run",
        "--output",
        "/tmp/opencode/freerouter-g1-pytest-sentinel.json",
    ]
    result = subprocess.run(
        command,
        cwd=ROOT,
        env=environment,
        text=True,
        capture_output=True,
        timeout=120,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    report = json.loads(result.stdout)
    assert report["ok"] is True
    assert report["mode"] == "sandbox-e2e"
    assert report["zero_systemd"] is True
    assert report["zero_listeners"] is True
    assert report["assertions"]["status"] == "passed"
    assert report["deploy"]["unit_actions"] == "skipped-sandbox"
    assert report["rollback"]["unit_actions"] == "skipped-sandbox"
    assert report["cleanup"] == {
        "status": "cleaned",
        "root_removed": True,
    }
    assert not Path(report["sandbox_root"]).exists()
    assert not calls.exists(), calls.read_text() if calls.exists() else ""
    assert not audit.exists(), audit.read_text() if audit.exists() else ""
    assert all(21720 <= port <= 21749 for port in report["ports"].values())
    assert all(not 8000 <= port <= 8999 for port in report["ports"].values())


def test_subprocess_unsafe_path_tools_cannot_be_executed(tmp_path):
    """Permission policy independently blocks the dangerous executables."""
    bin_dir = tmp_path / "no-exec-bin"
    bin_dir.mkdir()
    for name in ("systemctl", "chrome", "mihomo", "Xvfb"):
        (bin_dir / name).write_text("#!/bin/sh\nexit 99\n")
        (bin_dir / name).chmod(0o644)
    environment = clean_environment()
    environment["PATH"] = f"{bin_dir}:/usr/bin:/bin"
    environment["PYTHONPATH"] = str(ROOT)
    # Absolute real bash/Python remain available to the renderer. The
    # non-executable systemctl at the front of PATH proves no real fallback.
    result = subprocess.run(
        [
            "/usr/bin/python3",
            str(watcher_source(tmp_path)),
            "e2e-run",
            "--output",
            "/tmp/opencode/freerouter-g1-pytest-noexec.json",
        ],
        cwd=ROOT,
        env=environment,
        text=True,
        capture_output=True,
        timeout=120,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    report = json.loads(result.stdout)
    assert report["ok"] is True
    assert report["zero_systemd"] is True


def watcher_source(tmp_path: Path) -> Path:
    """A minimal exec audit that still allows bash/git/python by absolute path."""
    path = tmp_path / "permission-watcher.py"
    path.write_text(
        """import json
import os
import sys
original = os.execvpe
allowed = {'python', 'python3', 'bash', 'git', 'sh', 'sed', 'chmod', 'mkdir'}
def audit(file, args, env):
    name = os.path.basename(str(file))
    if name not in allowed and name != 'python':
        raise RuntimeError('exec denied by test policy: ' + name)
    return original(file, args, env)
os.execvpe = audit
sys.path.insert(0, os.environ['PYTHONPATH'])
from freerouter_release.cli import main
raise SystemExit(main(sys.argv[1:]))
""",
        encoding="utf-8",
    )
    return path


def test_real_lifecycle_keep_does_not_touch_external_roots(
    tmp_path, monkeypatch, capsys
):
    output = Path("/tmp/opencode/freerouter-g1-pytest-keep.json")
    output.unlink(missing_ok=True)
    external = tmp_path / "would-be-production"
    external.mkdir()
    live = tmp_path / "would-be-live-units"
    live.mkdir()
    marker = live / "keep.service"
    marker.write_text("unchanged\n")
    monkeypatch.setattr("freerouter_release.e2e.live_unit_dir", lambda: live)
    monkeypatch.setenv("FREEROUTER_ROOT", str(external))
    monkeypatch.setenv(
        "FREEROUTER_DEPLOYMENT_CONFIG", str(external / "deployment.json")
    )
    monkeypatch.setenv("NIM_IMAGE_DISPLAY", ":666")
    for name in DANGEROUS:
        monkeypatch.delenv(name, raising=False)
    commands = []
    original_run = SystemRunner.run

    def record_run(self, args, **kwargs):
        commands.append(list(args))
        return original_run(self, args, **kwargs)

    monkeypatch.setattr(SystemRunner, "run", record_run)
    result = e2e.run_e2e(keep=True, output=output)
    assert not capsys.readouterr().err
    try:
        sandbox = Path(result["sandbox_root"])
        assert result["ok"] is True
        assert result["cleanup"]["status"] == "kept"
        assert sandbox.is_dir()
        assert sandbox.parent == Path("/tmp/opencode")
        assert list(external.iterdir()) == []
        assert marker.read_text() == "unchanged\n"
        assert list(live.iterdir()) == [marker]
        assert set(os.environ) & set(DANGEROUS) == set()
        assert os.environ["FREEROUTER_ROOT"] == str(external)
        config = DeploymentConfig.load(sandbox)
        previous = config.release(result["rollback_release_id"])
        for component in COMPONENTS:
            assert config.current(component).resolve() == previous
            assert str(config.current(component)).startswith(str(sandbox))
        transactions = [
            json.loads(path.read_text())
            for path in (sandbox / "state/transactions").glob("*.json")
        ]
        assert {item["operation"] for item in transactions} == {"deploy", "rollback"}
        assert all(item["unit_actions"] == "skipped-sandbox" for item in transactions)
        assert json.loads(output.read_text())["ok"] is True
        assert not any(args[0] == "systemctl" for args in commands)
        assert not any(
            args[0] in {"chrome", "google-chrome", "mihomo", "Xvfb"}
            for args in commands
        )
        assert all(args[0] in {"git", "bash"} for args in commands)
    finally:
        import shutil

        shutil.rmtree(result["sandbox_root"])


def test_run_e2e_preserves_pytest_environment_contract(tmp_path, monkeypatch):
    """Regression: clearing os.environ broke later Image renderer tests."""
    output = Path("/tmp/opencode/freerouter-e2e-environment-contract.json")
    monkeypatch.setenv("FREEROUTER_ROOT", str(tmp_path / "caller-root"))
    for name in DANGEROUS:
        monkeypatch.delenv(name, raising=False)
    result = e2e.run_e2e(output=output)
    assert result["ok"] is True
    assert os.environ["FREEROUTER_ROOT"] == str(tmp_path / "caller-root")
    monkeypatch.undo()
    assert "FREEROUTER_ROOT" not in os.environ


def test_real_subprocess_denies_socket_and_urlopen_without_opening_listeners(tmp_path):
    policy = tmp_path / "no-network.py"
    policy.write_text(
        """import json
import os
import socket
import sys
import urllib.request

class NetworkForbidden(RuntimeError):
    pass

def deny(*args, **kwargs):
    raise NetworkForbidden('e2e attempted a network/listener operation')

socket.create_connection = deny
socket.socket.bind = deny
socket.socket.listen = deny
urllib.request.urlopen = deny
sys.path.insert(0, os.environ['E2E_SOURCE_ROOT'])
from freerouter_release.cli import main
raise SystemExit(main(sys.argv[1:]))
""",
        encoding="utf-8",
    )
    environment = clean_environment()
    environment["E2E_SOURCE_ROOT"] = str(ROOT)
    result = subprocess.run(
        [
            sys.executable,
            str(policy),
            "e2e-run",
            "--output",
            "/tmp/opencode/freerouter-g1-pytest-nonetwork.json",
        ],
        cwd=ROOT,
        env=environment,
        text=True,
        capture_output=True,
        timeout=120,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    report = json.loads(result.stdout)
    assert report["ok"] is True
    assert report["zero_listeners"] is True


def test_manager_failure_recovers_pointer_and_installed_units(tmp_path, monkeypatch):
    """Inject one copy error, retaining real rendering and real file recovery."""
    sandbox = Path("/tmp/opencode/freerouter-g1-failure-fixture")
    import shutil

    shutil.rmtree(sandbox, ignore_errors=True)
    sandbox.mkdir()
    for name in DANGEROUS:
        monkeypatch.delenv(name, raising=False)
    config, _ = e2e._sandbox_config(sandbox)
    built = e2e.ReleaseBuilder(ROOT).build("HEAD", output_root=sandbox, skip_venv=True)
    release_id = built["release_id"]
    previous_id = "20000101T000000Z-" + built["commit"]
    release = config.release(release_id)
    previous = config.release(previous_id)
    e2e._make_runtime_python(release, sandbox)
    e2e._write_json(release / "config/deployment.example.json", config.data)
    for scripts in e2e.RENDER_SCRIPTS.values():
        for name in scripts:
            (release / name).write_bytes((ROOT / name).read_bytes())
    e2e._refresh_release_integrity(release, release_id)
    e2e._clone_release(release, previous, previous_id, sandbox)
    e2e._prepare_old_state(config, previous_id)

    installed = sandbox / "installed-units/nim-router.service"
    installed.write_text("original sandbox unit\n")
    installed.chmod(0o600)
    manager = ReleaseManager(
        config,
        unit_install_dir=sandbox / "installed-units",
        live_systemd=False,
    )
    original_copy = SystemRunner.copy_file
    attempted = []

    def fail_after_pointer(self, source, destination):
        attempted.append((Path(source), Path(destination)))
        if Path(source) == config.unit_dir("text", release_id) / "nim-router.service":
            raise RuntimeError("injected e2e copy failure")
        return original_copy(self, source, destination)

    monkeypatch.setattr(SystemRunner, "copy_file", fail_after_pointer)
    with pytest.raises(RuntimeError, match="injected e2e copy failure"):
        manager.deploy(release_id, ("text",), apply=True, install_units=True)
    assert attempted
    assert config.current("text").resolve() == previous
    assert installed.read_text() == "original sandbox unit\n"
    assert installed.stat().st_mode & 0o777 == 0o600
    transaction = json.loads(
        next((sandbox / "state/transactions").glob("*.json")).read_text()
    )
    assert transaction["status"] == "rolled_back"
    assert transaction["changed"] == ["text"]
    assert transaction["rolled_back"] == ["text"]
    assert transaction["unit_actions"] == "skipped-sandbox"
    assert transaction["errors"] == ["RuntimeError: injected e2e copy failure"]
    shutil.rmtree(sandbox)


def test_e2e_real_assertion_failure_cannot_report_success(monkeypatch):
    monkeypatch.setattr(
        e2e,
        "_assert_transaction",
        lambda *args: (_ for _ in ()).throw(AssertionError("real assertion failed")),
    )
    output = Path("/tmp/opencode/freerouter-g1-assertion-failure.json")
    output.unlink(missing_ok=True)
    with pytest.raises(AssertionError, match="real assertion failed"):
        e2e.run_e2e(output=output)
    report = json.loads(output.read_text())
    assert report["ok"] is False
    assert report["assertions"]["status"] == "failed"
    assert "real assertion failed" in report["error"]
    assert not Path(report["sandbox_root"]).exists()
    output.unlink()
