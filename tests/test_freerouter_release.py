"""Release mechanics tested entirely against temporary roots and fake effects."""

from __future__ import annotations

from contextlib import contextmanager
from copy import deepcopy
from datetime import datetime, timezone
import io
import json
import os
from pathlib import Path
import subprocess
import tarfile

import pytest

from freerouter_release.build import ReleaseBuilder, verify_release_integrity
from freerouter_release.cli import main
from freerouter_release.config import DeploymentConfig, parse_components
from freerouter_release.locking import write_lock
from freerouter_release.observe import Observer
from freerouter_release.operations import ReleaseManager
from freerouter_release.runner import HTTPResult, SystemRunner
from freerouter_release.units import UnitRenderer
from freerouter_release.util import release_files, sha256, validate_port_policy
from freerouter_release.verify import Verifier

COMMIT = "a" * 40
OTHER_COMMIT = "b" * 40
RELEASE_ID = f"20261203T010203Z-{COMMIT}"
OTHER_ID = f"20261202T010203Z-{OTHER_COMMIT}"
ROOT = Path(__file__).resolve().parents[1]


def config_at(root: Path) -> DeploymentConfig:
    data = json.loads((ROOT / "config/deployment.example.json").read_text())
    data["root"] = str(root)
    path = root / "config/deployment.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data))
    return DeploymentConfig.load(root)


def completed(args, stdout="", stderr="", returncode=0):
    return subprocess.CompletedProcess(args, returncode, stdout, stderr)


class FakeRunner(SystemRunner):
    """Only git and renderer commands are scripted; files stay under tmp_path."""

    def __init__(self, archive: bytes = b"", commit: str = COMMIT):
        self.archive = archive
        self.commit = commit
        self.commands = []
        self.render_calls = []
        self.fail_component = None
        self.unit_states = {}
        self.lock_depth = 0
        self.lock_calls = 0

    def run(self, args, **kwargs):
        args = list(args)
        self.commands.append((args, kwargs))
        if args[:3] == ["git", "-C", str(ROOT)] or (len(args) > 1 and args[0] == "git"):
            if "rev-parse" in args:
                return completed(args, stdout=self.commit + "\n")
            if "ls-tree" in args:
                return completed(
                    args,
                    stdout=(
                        "requirements.lock\0config/deployment.example.json\0"
                        "reports/private.txt\0tracked.txt\0app.py\0"
                        "reports/router/nim-settings.html\0"
                        "reports/router/opencode-go-settings.html\0"
                        "reports/router/how-to-connect.html\0"
                    ),
                )
            if "archive" in args:
                self.archive_args = args
                return completed(args, stdout=self.archive, stderr=b"")
            if "remote.origin.url" in args:
                return completed(args, stdout="https://user:token@example.test/repo.git\n")
        if args[:1] == ["bash"]:
            component = kwargs["env"]["FREEROUTER_COMPONENT"]
            self.render_calls.append((component, args, kwargs["env"]))
            if component == self.fail_component:
                return completed(args, returncode=1, stderr="injected render failure")
            config = DeploymentConfig.load(Path(kwargs["env"]["FREEROUTER_ROOT"]))
            destination = Path(kwargs["env"]["FREEROUTER_UNIT_DIR"])
            names = list(config.expected_units(component))
            if component == "text" and (config.root / "runtime/text/instances").is_dir():
                for env in (config.root / "runtime/text/instances").glob("*/env"):
                    values = dict(line.split("=", 1) for line in env.read_text().splitlines() if "=" in line)
                    name = env.parent.name
                    if "__" in name and values.get("NIM_CHROME_INSTANCE"):
                        names.append(f"nim-playground@{name}.service")
                    elif "__" not in name:
                        instance = values.get("NIM_INSTANCE") or name
                        names.extend((f"nim-ph-chrome@{instance}.service", f"nim-openai@{instance}.service"))
            for name in names:
                path = destination / name
                if not path.exists():
                    self.write_text(path, f"[Unit]\nDescription={component}:{name}\n")
            return completed(args)
        if args[:2] == ["systemctl", "--user"]:
            action, unit = args[2], args[-1]
            if action in {"is-active", "is-enabled"}:
                state = self.unit_states.get(
                    (action, unit),
                    "disabled" if action == "is-enabled" else "inactive",
                )
                return completed(args, stdout=state + "\n", returncode=int(state == "inactive"))
            return completed(args)
        return completed(args)

    def http_get(self, url, *, timeout=1, headers=None):
        return HTTPResult(None, error="fake-unavailable")

    def port_open(self, host, port, *, timeout=0.25):
        return None

    @contextmanager
    def exclusive_lock(self, path):
        self.lock_calls += 1
        self.lock_depth += 1
        assert self.lock_depth == 1
        try:
            yield
        finally:
            self.lock_depth -= 1


def archive_for(files: dict[str, str]) -> bytes:
    result = io.BytesIO()
    with tarfile.open(fileobj=result, mode="w") as archive:
        for name, content in files.items():
            info = tarfile.TarInfo(name)
            encoded = content.encode()
            info.size = len(encoded)
            archive.addfile(info, io.BytesIO(encoded))
    return result.getvalue()


def make_release(config: DeploymentConfig, release_id: str = RELEASE_ID) -> Path:
    release = config.release(release_id)
    release.mkdir(parents=True)
    for component in ("text", "images", "monitor"):
        for script in {
            "text": ["nim-systemd.sh"],
            "images": ["image-systemd.sh", "image-operations.sh"],
            "monitor": ["ttft-monitor-systemd.sh"],
        }[component]:
            path = release / "scripts" / script
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("#!/bin/sh\n")
    (release / "requirements.lock").write_text("demo==1.0\n")
    (release / "source.txt").write_text("source\n")
    (release / "release.json").write_text(json.dumps({
        "release_id": release_id,
        "dependencies": {
            "file": "requirements.lock",
            "sha256": sha256(release / "requirements.lock"),
        },
    }))
    (release / "SHA256SUMS").write_text("".join(
        f"{sha256(release / name)}  {name}\n" for name in release_files(release)
    ))
    return release


def test_build_uses_commit_archive_and_excludes_secrets_and_reports(tmp_path):
    files = {
        "requirements.lock": "demo==1.0\n",
        "tracked.txt": "from commit\n",
        "config/deployment.example.json": (ROOT / "config/deployment.example.json").read_text(),
        # Deliberately present in a fake archive: the post-extraction scan must reject.
        "reports/private.txt": "report\n",
    }
    runner = FakeRunner(archive_for(files))
    fixed = datetime(2026, 12, 3, 1, 2, 3, tzinfo=timezone.utc)
    builder = ReleaseBuilder(ROOT, runner=runner, now=lambda: fixed)
    root = tmp_path / "production"
    config_at(root)
    with pytest.raises(RuntimeError, match="forbidden content"):
        builder.build("HEAD", output_root=root, skip_venv=True)
    assert not list((root / "releases").iterdir())
    assert not any("status" in args for args, _ in runner.commands)
    assert "reports/private.txt" not in runner.archive_args
    assert "reports/router/nim-settings.html" in runner.archive_args


def test_build_preserves_only_runtime_report_pages(tmp_path):
    files = {
        "requirements.lock": "demo==1.0\n",
        "reports/router/nim-settings.html": "<main>provider settings</main>\n",
        "reports/router/opencode-go-settings.html": "<main>provider settings</main>\n",
        "reports/router/how-to-connect.html": "<main>connection guide</main>\n",
    }
    runner = FakeRunner(archive_for(files))
    fixed = datetime(2026, 12, 3, 1, 2, 3, tzinfo=timezone.utc)
    root = tmp_path / "production"
    result = ReleaseBuilder(ROOT, runner=runner, now=lambda: fixed).build(
        "HEAD", output_root=root, skip_venv=True
    )
    release = root / "releases" / result["release_id"]
    for name in (
        "nim-settings.html", "opencode-go-settings.html", "how-to-connect.html"
    ):
        assert (release / "reports/router" / name).is_file()
    assert not (release / "reports/private.txt").exists()
    assert "reports/private.txt" not in runner.archive_args
    verify_release_integrity(release)


def test_real_commit_archive_keeps_runtime_pages_and_drops_other_reports(tmp_path):
    repository = tmp_path / "repository"
    repository.mkdir()
    subprocess.run(["git", "init", "-q", str(repository)], check=True)
    subprocess.run(["git", "-C", str(repository), "config", "user.email", "test@example.invalid"], check=True)
    subprocess.run(["git", "-C", str(repository), "config", "user.name", "test"], check=True)
    files = {
        "requirements.lock": "demo==1.0\n",
        "reports/router/nim-settings.html": "<main>provider settings</main>\n",
        "reports/router/opencode-go-settings.html": "<main>provider settings</main>\n",
        "reports/router/how-to-connect.html": "<main>connection guide</main>\n",
        "reports/router/dashboard.png": "not-a-real-screenshot\n",
        "reports/experiment/raw.json": "{}\n",
    }
    for name, content in files.items():
        path = repository / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
    subprocess.run(["git", "-C", str(repository), "add", "."], check=True)
    subprocess.run(["git", "-C", str(repository), "commit", "-qm", "fixture"], check=True)
    root = tmp_path / "deployment"
    config_at(root)
    result = ReleaseBuilder(repository, now=lambda: datetime(
        2026, 12, 3, 1, 2, 3, tzinfo=timezone.utc
    )).build("HEAD", output_root=root, skip_venv=True)
    release = root / "releases" / result["release_id"]
    for name in ("nim-settings.html", "opencode-go-settings.html", "how-to-connect.html"):
        assert (release / "reports/router" / name).is_file()
    assert not (release / "reports/router/dashboard.png").exists()
    assert not (release / "reports/experiment/raw.json").exists()
    verify_release_integrity(release)


def test_build_writes_metadata_and_manifest_and_detects_tampering(tmp_path):
    runner = FakeRunner(archive_for({"requirements.lock": "demo==1.0\n", "app.py": "pass\n"}))
    fixed = datetime(2026, 12, 3, 1, 2, 3, tzinfo=timezone.utc)
    root = tmp_path / "production"
    config_at(root)
    result = ReleaseBuilder(ROOT, runner=runner, now=lambda: fixed).build(
        "HEAD", output_root=root, skip_venv=True
    )
    release = root / "releases" / RELEASE_ID
    assert result["commit"] == COMMIT
    assert result["source_repository"] == "https://example.test/repo.git"
    assert not (release / ".venv").exists()
    assert set((release / "SHA256SUMS").read_text().splitlines()) == set(
        (release / "SHA256SUMS").read_text().splitlines()
    )
    assert verify_release_integrity(release)["files"] == 3
    (release / "app.py").write_text("tampered\n")
    with pytest.raises(RuntimeError, match="checksum mismatch"):
        verify_release_integrity(release)


def test_symlink_switch_is_relative_and_atomic(tmp_path):
    runner = SystemRunner()
    first = tmp_path / "releases/one"
    second = tmp_path / "releases/two"
    first.mkdir(parents=True)
    second.mkdir()
    current = tmp_path / "current/text"
    runner.switch_symlink(current, "../releases/one")
    runner.switch_symlink(current, "../releases/two")
    assert current.is_symlink()
    assert os.readlink(current) == "../releases/two"
    assert current.resolve() == second
    assert not list(current.parent.glob(".text.tmp-*"))


def test_deploy_is_dry_run_by_default_and_lock_is_shared(tmp_path):
    config = config_at(tmp_path)
    make_release(config)
    runner = FakeRunner()
    manager = ReleaseManager(config, runner=runner)
    plan = manager.deploy(RELEASE_ID, ("text", "images"))
    assert plan["mode"] == "plan"
    assert runner.lock_calls == 0 and runner.render_calls == []
    assert not config.current("text").exists()
    with SystemRunner().exclusive_lock(config.root / config.policy["deploy_lock"]):
        with pytest.raises(RuntimeError, match="already locked"):
            with SystemRunner().exclusive_lock(config.root / config.policy["deploy_lock"]):
                pass


def test_failed_deploy_only_rolls_back_changed_components_and_preserves_data(tmp_path):
    config = config_at(tmp_path)
    old_release = make_release(config, OTHER_ID)
    make_release(config)
    runner = FakeRunner()
    runner.switch_symlink(config.current("text"), f"../releases/{OTHER_ID}")
    runner.switch_symlink(config.current("images"), f"../releases/{OTHER_ID}")
    runner.switch_symlink(config.current("monitor"), f"../releases/{OTHER_ID}")
    runner.fail_component = "images"
    data = config.root / "state/text/history.json"
    runner.write_text(data, '{"keep": true}\n')
    with pytest.raises(RuntimeError, match="injected render failure"):
        ReleaseManager(config, runner=runner).deploy(
            RELEASE_ID, ("text", "images"), apply=True
        )
    assert config.current("text").resolve() == old_release
    assert config.current("images").resolve() == old_release
    assert config.current("monitor").resolve() == old_release
    assert json.loads(data.read_text()) == {"keep": True}
    transaction = json.loads(next((config.root / "state/transactions").iterdir()).read_text())
    assert transaction["status"] == "rolled_back"
    assert transaction["changed"] == ["text"]
    assert transaction["rolled_back"] == ["text"]


def test_render_invokes_contract_scripts_and_never_real_user_units(tmp_path):
    config = config_at(tmp_path)
    make_release(config)
    runner = FakeRunner()
    result = UnitRenderer(config, runner=runner, install_dir=tmp_path / "installed").render(
        RELEASE_ID, ("text", "images", "monitor")
    )
    assert [call[0] for call in runner.render_calls] == [
        "text", "images", "images", "monitor"
    ]
    for component, args, environment in runner.render_calls:
        assert args[-1] == "--render-only"
        assert environment["FREEROUTER_RELEASE"] == str(config.release(RELEASE_ID))
        assert Path(environment["FREEROUTER_UNIT_DIR"]) == config.unit_dir(component, RELEASE_ID)
        assert Path.home() not in Path(environment["FREEROUTER_UNIT_DIR"]).parents
    assert len(result["images"]) == 12


def test_install_units_is_explicit_and_monitor_is_never_enabled(tmp_path):
    config = config_at(tmp_path)
    make_release(config)
    runner = FakeRunner()
    runner.unit_states[("is-enabled", "ttft-egress-monitor.service")] = "disabled"
    runner.unit_states[("is-active", "ttft-egress-monitor.service")] = "inactive"
    with pytest.raises(ValueError, match="requires --apply"):
        ReleaseManager(config, runner=runner).deploy(
            RELEASE_ID, ("monitor",), install_units=True
        )
    ReleaseManager(
        config,
        runner=runner,
        unit_install_dir=tmp_path / "units-installed",
        live_systemd=True,
    ).deploy(
        RELEASE_ID, ("monitor",), apply=True, install_units=True
    )
    systemctl = [args for args, _ in runner.commands if args[:1] == ["systemctl"]]
    assert all(args[2] != "enable" for args in systemctl)
    assert all(args[2] not in {"start", "restart"} for args in systemctl)
    assert ["systemctl", "--user", "disable", "ttft-egress-monitor.service"] in systemctl


def test_rollback_restores_pointer_and_units_without_deleting_data(tmp_path):
    config = config_at(tmp_path)
    make_release(config)
    make_release(config, OTHER_ID)
    runner = FakeRunner()
    manager = ReleaseManager(config, runner=runner, unit_install_dir=tmp_path / "installed")
    manager.deploy(RELEASE_ID, ("text",), apply=True, install_units=True)
    # Render old backups, as a prior deployment would have done.
    UnitRenderer(config, runner=runner).render(OTHER_ID, ("text",))
    installed = tmp_path / "installed/nim-router.service"
    installed.write_text("new unit\n")
    data = config.root / "state/text/output.txt"
    runner.write_text(data, "retain me\n")
    manager.rollback(OTHER_ID, ("text",), apply=True, install_units=True)
    assert config.current("text").resolve() == config.release(OTHER_ID)
    assert installed.read_text() == "[Unit]\nDescription=text:nim-router.service\n"
    assert data.read_text() == "retain me\n"


def test_port_policy_rejects_reserved_forbidden_range_and_duplicates(tmp_path):
    config = config_at(tmp_path)
    data = deepcopy(config.data)
    assert validate_port_policy(data, ("text", "images", "monitor")) == []
    data["components"]["text"]["ports"]["dashboard"] = 8020
    data["components"]["images"]["port_base"] = 21000
    data["components"]["images"]["ports"]["frontend"] = 21000
    data["components"]["monitor"]["ports"]["api"] = 9000
    data["components"]["text"]["ports"]["router"] = 8020
    errors = validate_port_policy(data, ("text", "images", "monitor"))
    assert any("reserved out of band" in error for error in errors)
    assert any("worktree pool" in error for error in errors)
    assert any("outside 8000-8999" in error for error in errors)
    assert any("duplicates" in error for error in errors)


def test_status_and_verify_unknowns_are_explicit(tmp_path, monkeypatch):
    config = config_at(tmp_path)
    release = make_release(config)
    runner = FakeRunner()
    runner.write_text(release / "release.json", json.dumps({
        "dependencies": {"sha256": __import__("hashlib").sha256(
            (release / "requirements.lock").read_bytes()
        ).hexdigest()}
    }))
    runner.write_text(release / "SHA256SUMS", "".join(
        f"{sha256(release / name)}  {name}\n" for name in release_files(release)
    ))
    status = Observer(config, runner=runner).status()
    assert status["components"]["text"]["current"]["actual"] == "absent"
    assert status["components"]["monitor"]["ports"][0]["actual"] == "unknown"
    assert status["components"]["monitor"]["units"]["ttft-egress-monitor.service"]["policy"] == "disabled"
    monkeypatch.setenv("FREEROUTER_UNIT_INSTALL_DIR", str(tmp_path / "absent"))
    report = Verifier(config, runner=runner).verify(RELEASE_ID)
    assert report["integrity"]["ok"]
    assert report["ports"][0]["actual"] == "unknown"


def test_lock_command_uses_direct_inputs_and_pip_freeze(tmp_path):
    repository = tmp_path / "repo"
    repository.mkdir()
    (repository / "requirements.txt").write_text("starlette>=1.0\nmcp>=2.0\n")
    (repository / "requirements-context7-mcp.txt").write_text("mcp==2.0.0\n")

    class FreezeRunner(FakeRunner):
        def run(self, args, **kwargs):
            if "freeze" in args:
                assert args[0].endswith("venv/bin/python")
                assert "--requirement" not in args
                return completed(
                    args,
                    stdout="starlette==1.4.1\nmcp==2.0.0\nanyio==4.14.2\npip==26.0\n",
                )
            return super().run(args, **kwargs)

    output = tmp_path / "requirements.lock"
    result = write_lock(repository, output, runner=FreezeRunner())
    assert "starlette==1.4.1" in output.read_text()
    assert "mcp==2.0.0" in output.read_text()
    assert len(result["requirements"]) == 3


def test_unit_install_failure_restores_current_component_and_old_files(tmp_path):
    config = config_at(tmp_path)
    old_release = make_release(config, OTHER_ID)
    make_release(config)
    runner = FakeRunner()
    runner.switch_symlink(config.current("text"), f"../releases/{OTHER_ID}")
    UnitRenderer(config, runner=runner).render(OTHER_ID, ("text",))
    installed = tmp_path / "installed"
    router = installed / "nim-router.service"
    runner.write_text(router, "old production unit\n")
    manager = ReleaseManager(config, runner=runner, unit_install_dir=installed)
    original_copy = runner.copy_file

    def fail_new_unit(source, destination):
        if source.parent == config.unit_dir("text", RELEASE_ID) and source.name == "nim-router.service":
            raise RuntimeError("injected installation failure")
        original_copy(source, destination)

    runner.copy_file = fail_new_unit
    with pytest.raises(RuntimeError, match="injected installation failure"):
        manager.deploy(RELEASE_ID, ("text",), apply=True, install_units=True)
    assert config.current("text").resolve() == old_release
    assert router.read_text() == "old production unit\n"
    transaction = json.loads(next((config.root / "state/transactions").iterdir()).read_text())
    assert transaction["rolled_back"] == ["text"]


def test_retention_keeps_two_new_releases_and_current_targets(tmp_path):
    config = config_at(tmp_path)
    runner = FakeRunner()
    ids = [RELEASE_ID, OTHER_ID, f"20261201T010203Z-{'c' * 40}", f"20261130T010203Z-{'d' * 40}"]
    for release_id in ids:
        make_release(config, release_id)
    # Keep an explicitly referenced third release; never delete it under retention.
    runner.switch_symlink(config.current("monitor"), f"../releases/{ids[2]}")
    ReleaseManager(config, runner=runner).deploy(ids[0], ("text",), apply=True)
    assert config.release(ids[0]).exists() and config.release(ids[1]).exists()
    assert config.release(ids[2]).exists()
    assert not config.release(ids[3]).exists()
    assert config.current("text").resolve() == config.release(ids[0])


def test_verify_accepts_expected_listeners_but_rejects_unselected_ports(tmp_path):
    config = config_at(tmp_path)
    make_release(config)
    runner = FakeRunner()
    runner.port_open = lambda host, port, timeout=0.25: True
    report = Verifier(config, runner=runner).verify(RELEASE_ID)
    assert report["ports"]
    assert all(item["listening"] is True for item in report["ports"])
    assert report["port_conflicts"] == []
    assert report["unexpected_monitor_listeners"]
    assert report["ok"] is False
    runner.port_open = lambda host, port, timeout=0.25: port < 8400
    report = Verifier(config, runner=runner).verify(RELEASE_ID)
    assert report["missing_listeners"] == []
    assert report["unexpected_monitor_listeners"] == []


def test_verify_fails_closed_for_unknown_monitor_and_wrong_process(tmp_path, monkeypatch):
    config = config_at(tmp_path)
    make_release(config)
    runner = FakeRunner()
    runner.unit_states[("is-enabled", "ttft-egress-monitor.service")] = "disabled"
    runner.unit_states[("is-active", "ttft-egress-monitor.service")] = "inactive"
    runner.port_open = lambda host, port, timeout=0.25: port < 8400
    runner.http_get = lambda url, **kwargs: HTTPResult(200, body=b'{"status":"ok","data":[{"id":"m"}],"stats":true}')
    runner.switch_symlink(config.current("text"), f"../releases/{RELEASE_ID}")
    runner.switch_symlink(config.current("monitor"), f"../releases/{RELEASE_ID}")
    UnitRenderer(config, runner=runner).render(RELEASE_ID, ("text", "monitor"))
    UnitRenderer(config, runner=runner)._install_files(RELEASE_ID, "text")
    UnitRenderer(config, runner=runner)._install_files(RELEASE_ID, "monitor")
    runner.unit_states[("is-active", "nim-router.service")] = "active"
    verifier = Verifier(config, runner=runner)
    monkeypatch.setattr(verifier.observer, "unit_processes", lambda units: {
        "nim-router.service": {"pid": 42, "cwd": "/old/release", "exe": "/old/release/.venv/bin/python"}
    })
    report = verifier.verify(RELEASE_ID)
    assert report["ok"] is False
    assert report["ownership_errors"]
    monkeypatch.setattr(verifier.observer, "unit_processes", lambda units: {})
    assert verifier.verify(RELEASE_ID)["ownership_errors"]
    runner.unit_states[("is-active", "nim-router.service")] = "inactive"
    runner.unit_states[("is-active", "nim-xvfb.service")] = "active"
    monkeypatch.setattr(verifier.observer, "unit_processes", lambda units: {
        "nim-xvfb.service": {"pid": 43, "cwd": "/home/pc", "exe": "/usr/bin/Xvfb"}
    })
    report = verifier.verify(RELEASE_ID)
    assert report["ownership_errors"] == []
    runner.unit_states[("is-active", "nim-xvfb.service")] = "inactive"
    runner.unit_states[("is-active", "ttft-egress-monitor.service")] = "unknown"
    report = verifier.verify(RELEASE_ID)
    assert report["ok"] is False
    assert any("explicitly disabled/inactive" in error for error in report["port_policy_errors"])


def test_live_deploy_checks_port_collisions_before_writes(tmp_path):
    config = config_at(tmp_path)
    make_release(config)
    runner = FakeRunner()
    runner.port_open = lambda host, port, timeout=0.25: True
    installed = tmp_path / "installed"
    with pytest.raises(RuntimeError, match="no release files or units changed"):
        ReleaseManager(
            config, runner=runner, unit_install_dir=installed, live_systemd=True
        ).deploy(RELEASE_ID, ("text",), apply=True, install_units=True)
    assert not config.current("text").exists()
    assert not (config.root / "units").exists()
    assert not installed.exists()


def test_lock_command_real_freeze_in_temp_venv(tmp_path):
    repository = tmp_path / "repo"
    repository.mkdir()
    (repository / "requirements.txt").write_text("pip>=20\n")
    (repository / "requirements-context7-mcp.txt").write_text("pip==25.0\n")
    output = tmp_path / "requirements.lock"
    result = write_lock(repository, output)
    content = output.read_text()
    assert content.count("pip==") == 1
    assert result["requirements"]
    assert all(line.startswith(("pip==", "#")) for line in content.splitlines() if line.startswith(("pip", "#")))


def test_cli_help_and_dry_run(tmp_path, capsys):
    config = config_at(tmp_path)
    make_release(config)
    assert main(["deploy", RELEASE_ID, "--components", "text,images", "--root", str(tmp_path)]) == 0
    assert json.loads(capsys.readouterr().out)["mode"] == "plan"
    with pytest.raises(ValueError):
        parse_components("text,text")
    with pytest.raises(SystemExit):
        main(["--help"])


def _transaction(config):
    return json.loads(
        next((config.root / "state/transactions").iterdir()).read_text()
    )


def _systemctl_calls(runner):
    return [args for args, _ in runner.commands if args[:1] == ["systemctl"]]


def test_text_instances_are_rendered_snapshotted_and_restored(tmp_path):
    config = config_at(tmp_path)
    make_release(config)
    make_release(config, OTHER_ID)
    instances = config.root / "runtime/text/instances"
    retained = instances / "kimi-k3.1-pro-ph01"
    retained.mkdir(parents=True)
    (retained / "env").write_text("NIM_INSTANCE=kimi-k3.1-pro-ph01\nNIM_PORT=8000\n")
    additional = instances / "ph01__step-5-preview"
    additional.mkdir()
    (additional / "env").write_text(
        "NIM_CHROME_INSTANCE=kimi-k3.1-pro-ph01\nNIM_PORT=8201\n"
    )
    expected = (
        *config.expected_units("text"),
        "nim-ph-chrome@kimi-k3.1-pro-ph01.service",
        "nim-openai@kimi-k3.1-pro-ph01.service",
        "nim-playground@ph01__step-5-preview.service",
    )
    assert "nim-ph-chrome@kimi-k3.1-pro-ph01.service" in expected
    assert "nim-openai@kimi-k3.1-pro-ph01.service" in expected
    assert "nim-playground@ph01__step-5-preview.service" in expected
    runner = FakeRunner()
    installed = tmp_path / "installed"
    UnitRenderer(config, runner=runner).render(OTHER_ID, ("text",))
    manager = ReleaseManager(config, runner=runner, unit_install_dir=installed)
    manager.deploy(RELEASE_ID, ("text",), apply=True, install_units=True)
    for name in expected:
        assert (installed / name).is_file(), name
    states = manager.renderer.snapshot(("text",))["components"]["text"]
    assert set(states) == set(expected)
    manager.rollback(OTHER_ID, ("text",), apply=True, install_units=True)
    assert config.current("text").resolve() == config.release(OTHER_ID)


def test_sandbox_deploy_never_touches_systemctl(tmp_path, monkeypatch):
    monkeypatch.delenv("FREEROUTER_LIVE_SYSTEMD", raising=False)
    config = config_at(tmp_path)
    make_release(config)
    runner = FakeRunner()
    installed = tmp_path / "installed"
    result = ReleaseManager(
        config, runner=runner, unit_install_dir=installed
    ).deploy(RELEASE_ID, ("text", "images"), apply=True, install_units=True)
    assert _systemctl_calls(runner) == []
    assert result["unit_actions"] == "skipped-sandbox"
    assert (installed / "nim-router.service").is_file()
    assert _transaction(config)["unit_actions"] == "skipped-sandbox"


def test_sandbox_rollback_never_touches_systemctl(tmp_path, monkeypatch):
    monkeypatch.delenv("FREEROUTER_LIVE_SYSTEMD", raising=False)
    config = config_at(tmp_path)
    make_release(config)
    make_release(config, OTHER_ID)
    runner = FakeRunner()
    manager = ReleaseManager(config, runner=runner, unit_install_dir=tmp_path / "installed")
    manager.deploy(RELEASE_ID, ("text",), apply=True, install_units=True)
    # Render old backups, as a prior deployment would have done.
    UnitRenderer(config, runner=runner).render(OTHER_ID, ("text",))
    runner.commands.clear()
    manager.rollback(OTHER_ID, ("text",), apply=True, install_units=True)
    assert _systemctl_calls(runner) == []
    assert config.current("text").resolve() == config.release(OTHER_ID)


def test_sandbox_refuses_to_overwrite_live_unit_dir(tmp_path, monkeypatch):
    live = tmp_path / "live-units"
    live.mkdir()
    monkeypatch.setattr("freerouter_release.config.live_unit_dir", lambda: live)
    monkeypatch.delenv("FREEROUTER_LIVE_SYSTEMD", raising=False)
    config = config_at(tmp_path)
    make_release(config)
    runner = FakeRunner()
    with pytest.raises(RuntimeError, match="live user units"):
        ReleaseManager(
            config, runner=runner, unit_install_dir=live
        ).deploy(RELEASE_ID, ("text",), apply=True, install_units=True)
    assert _systemctl_calls(runner) == []


def test_live_requires_explicit_opt_in(tmp_path, monkeypatch):
    live = tmp_path / "live-units"
    live.mkdir()
    monkeypatch.setattr("freerouter_release.config.live_unit_dir", lambda: live)
    monkeypatch.delenv("FREEROUTER_LIVE_SYSTEMD", raising=False)
    config = config_at(tmp_path)
    make_release(config)
    runner = FakeRunner()
    with pytest.raises(RuntimeError, match="live user units"):
        ReleaseManager(config, runner=runner, unit_install_dir=live).deploy(
            RELEASE_ID, ("text",), apply=True, install_units=True
        )
    assert _systemctl_calls(runner) == []
    # Only the explicit in-process interlock enables the live path. An
    # environment variable must never be treated as human authorization.
    monkeypatch.setenv("FREEROUTER_LIVE_SYSTEMD", "1")
    with pytest.raises(RuntimeError, match="live user units"):
        ReleaseManager(config, runner=runner, unit_install_dir=live).deploy(
            RELEASE_ID, ("text",), apply=True, install_units=True
        )
    ReleaseManager(
        config, runner=runner, unit_install_dir=live, live_systemd=True
    ).deploy(RELEASE_ID, ("text",), apply=True, install_units=True)
    assert _systemctl_calls(runner) != []


def test_live_rollout_still_works_with_flag(tmp_path, monkeypatch):
    monkeypatch.delenv("FREEROUTER_LIVE_SYSTEMD", raising=False)
    config = config_at(tmp_path)
    make_release(config)
    runner = FakeRunner()
    result = ReleaseManager(
        config,
        runner=runner,
        unit_install_dir=tmp_path / "installed",
        live_systemd=True,
    ).deploy(RELEASE_ID, ("text",), apply=True, install_units=True)
    assert result["unit_actions"] == "live"
    assert ["systemctl", "--user", "daemon-reload"] in _systemctl_calls(runner)
    assert _transaction(config)["unit_actions"] == "live"


def test_apply_without_install_units_never_calls_systemctl(tmp_path, monkeypatch):
    monkeypatch.setenv("FREEROUTER_LIVE_SYSTEMD", "1")
    config = config_at(tmp_path)
    make_release(config)
    runner = FakeRunner()
    result = ReleaseManager(config, runner=runner).deploy(
        RELEASE_ID, ("text",), apply=True
    )
    assert _systemctl_calls(runner) == []
    assert result["unit_actions"] == "not-requested"


def test_forgeable_live_environment_variable_does_not_enable_live(tmp_path, monkeypatch):
    monkeypatch.setenv("FREEROUTER_LIVE_SYSTEMD", "1")
    config = config_at(tmp_path)
    make_release(config)
    runner = FakeRunner()
    installed = tmp_path / "installed"
    result = ReleaseManager(
        config, runner=runner, unit_install_dir=installed
    ).deploy(RELEASE_ID, ("text",), apply=True, install_units=True)
    assert result["unit_actions"] == "skipped-sandbox"
    assert _systemctl_calls(runner) == []


def test_sandbox_apply_cannot_write_production_root_without_units(tmp_path, monkeypatch):
    production = config_at(tmp_path / "production")
    make_release(production)
    monkeypatch.setattr(
        "freerouter_release.config.PROTECTED_ROOTS", (production.root,)
    )
    runner = FakeRunner()
    with pytest.raises(RuntimeError, match="production filesystem writes"):
        ReleaseManager(production, runner=runner).deploy(
            RELEASE_ID, ("text",), apply=True
        )
    assert not production.current("text").exists()
    assert not (production.root / "state/transactions").exists()


def test_sandbox_rollback_cannot_write_production_root(tmp_path, monkeypatch):
    production = config_at(tmp_path / "production")
    make_release(production)
    monkeypatch.setattr(
        "freerouter_release.config.PROTECTED_ROOTS", (production.root,)
    )
    with pytest.raises(RuntimeError, match="production filesystem writes"):
        ReleaseManager(production, runner=FakeRunner()).rollback(
            RELEASE_ID, ("text",), apply=True
        )
    assert not production.current("text").exists()


def test_lock_cannot_write_production_root_without_live_interlock(
    tmp_path, monkeypatch
):
    production = tmp_path / "production"
    monkeypatch.setattr("freerouter_release.config.PROTECTED_ROOTS", (production,))
    repository = tmp_path / "repo"
    repository.mkdir()
    (repository / "requirements.txt").write_text("demo>=1\n")
    with pytest.raises(RuntimeError, match="production filesystem writes"):
        write_lock(
            repository,
            production / "requirements.lock",
            runner=FakeRunner(),
            input_paths=[repository / "requirements.txt"],
        )
    assert not production.exists()


def test_render_cannot_write_production_root_without_live_interlock(
    tmp_path, monkeypatch
):
    production = config_at(tmp_path / "production")
    make_release(production)
    monkeypatch.setattr("freerouter_release.config.PROTECTED_ROOTS", (production.root,))
    with pytest.raises(RuntimeError, match="production filesystem writes"):
        UnitRenderer(production, runner=FakeRunner()).render(RELEASE_ID, ("text",))
    assert not (production.root / "units").exists()


def test_build_cannot_create_production_root_without_live_interlock(
    tmp_path, monkeypatch
):
    production = config_at(tmp_path / "production")
    monkeypatch.setattr("freerouter_release.config.PROTECTED_ROOTS", (production.root,))
    runner = FakeRunner(archive_for({"requirements.lock": "demo==1.0\n"}))
    with pytest.raises(RuntimeError, match="production filesystem writes"):
        ReleaseBuilder(ROOT, runner=runner).build(
            "HEAD", output_root=production.root, skip_venv=True
        )
    assert not (production.root / "releases").exists()


def test_plan_output_reports_unit_actions(tmp_path, monkeypatch):
    monkeypatch.delenv("FREEROUTER_LIVE_SYSTEMD", raising=False)
    config = config_at(tmp_path)
    make_release(config)
    runner = FakeRunner()
    plan = ReleaseManager(config, runner=runner).plan(RELEASE_ID, ("text",), True)
    assert plan["unit_actions"] == "skipped-sandbox"
    live_plan = ReleaseManager(config, runner=runner, live_systemd=True).plan(
        RELEASE_ID, ("text",), True
    )
    assert live_plan["unit_actions"] == "live"
