"""Offline, file-only release lifecycle rehearsal in a disposable sandbox.

This module deliberately has no production path or live-systemd inputs.  The
real builders, renderers and release manager are used; only the deployment
layout, runtime fixture and rollback copy are synthetic.
"""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sys
import tempfile

from freerouter_release.build import ReleaseBuilder, verify_release_integrity
from freerouter_release.config import COMPONENTS, DeploymentConfig, live_unit_dir
from freerouter_release.operations import ReleaseManager
from freerouter_release.units import RENDER_SCRIPTS
from freerouter_release.util import configured_ports, release_files

SANDBOX_PARENT = Path("/tmp/opencode")
SANDBOX_PORTS = (21720, 21749)
DANGEROUS_ENVIRONMENT = (
    "FREEROUTER_LIVE_SYSTEMD",
    "FREEROUTER_UNIT_INSTALL_DIR",
    "FREEROUTER_IMAGE_API_KEY_FILE",
)
CLEARED_ENVIRONMENT = DANGEROUS_ENVIRONMENT + (
    "NIM_IMAGE_DISPLAY",
    "FREEROUTER_ROOT",
    "FREEROUTER_RELEASE",
    "FREEROUTER_CURRENT",
    "FREEROUTER_COMPONENT",
    "FREEROUTER_CONFIG_DIR",
    "FREEROUTER_DEPLOYMENT_CONFIG",
    "FREEROUTER_LOGS_DIR",
    "FREEROUTER_STATE_DIR",
    "FREEROUTER_RUNTIME_DIR",
    "FREEROUTER_TEXT_RUNTIME_DIR",
    "FREEROUTER_UNIT_DIR",
    "FREEROUTER_IMAGE_PORT_BASE",
    "NIM_IMAGE_RELEASE_DIR",
    "NIM_IMAGE_RUNTIME_DIR",
    "NIM_IMAGE_UNIT_DIR",
    "NIM_IMAGE_SYSTEMD_PYTHON",
    "NIM_IMAGE_OPERATIONS_PYTHON",
    "NIM_IMAGE_PYTHON",
    "NIM_IMAGE_EGRESS_SOURCE",
    "NIM_IMAGE_PORT_BASE",
    "NIM_PORT_BASE",
    "NIM_API_KEYS",
    "NIM_MONITOR_PROBE_KEY",
    "TTFT_MONITOR_UNIT_DIR",
    "UNIT_DIR",
)


class SandboxAssertionError(RuntimeError):
    """A real filesystem or transaction assertion failed."""


def require(condition: bool, message: str) -> None:
    if not condition:
        raise SandboxAssertionError(message)


def _inside(path: Path, parent: Path) -> bool:
    return path == parent or parent in path.parents


def _contained(path: Path, sandbox: Path) -> Path:
    resolved = path.resolve()
    require(
        _inside(resolved, sandbox),
        f"sandbox escape: {path} resolves outside {sandbox}",
    )
    return resolved


def _validate_output(output: Path | None) -> Path | None:
    if output is None:
        return None
    selected = output.expanduser().absolute()
    require(
        _inside(selected, SANDBOX_PARENT) and selected != SANDBOX_PARENT,
        "--output must name a file strictly below /tmp/opencode",
    )
    require(selected.suffix == ".json", "--output must be a .json file")
    resolved_parent = selected.parent.resolve()
    require(
        _inside(resolved_parent, SANDBOX_PARENT),
        "--output parent resolves outside /tmp/opencode",
    )
    require(not selected.is_symlink(), "--output must not be a symlink")
    require(not selected.is_dir(), "--output must not be a directory")
    return selected


def _sandbox_environment() -> tuple[dict[str, str], list[str]]:
    present = [name for name in DANGEROUS_ENVIRONMENT if name in os.environ]
    if present:
        raise RuntimeError(
            "e2e-run fails closed when production/unlock environment is present: "
            + ", ".join(present)
            + "; unset these variables before running the sandbox"
        )
    environment = os.environ.copy()
    cleared = [name for name in CLEARED_ENVIRONMENT if name in environment]
    for name in CLEARED_ENVIRONMENT:
        environment.pop(name, None)
    # Prevent inherited debug/profiling hooks from enabling external effects.
    for name in ("PYTHONSTARTUP", "PYTHONINSPECT", "PYTHONBREAKPOINT"):
        if name in environment:
            cleared.append(name)
        environment.pop(name, None)
    # Local imports must never select the editable worktree over the archive.
    if "PYTHONPATH" in environment:
        cleared.append("PYTHONPATH")
    environment.pop("PYTHONPATH", None)
    environment["PYTHONDONTWRITEBYTECODE"] = "1"
    environment["PYTHONNOUSERSITE"] = "1"
    return environment, cleared


def _write_json(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    # Preserve component order: DeploymentConfig requires text, images, monitor.
    path.write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")


def _sandbox_config(sandbox: Path) -> tuple[DeploymentConfig, dict[str, int]]:
    source = Path(__file__).resolve().parents[1] / "config/deployment.example.json"
    data = json.loads(source.read_text(encoding="utf-8"))
    data["root"] = str(sandbox)
    data["release_retention"] = 10
    data["policy"]["production_port_range"] = list(SANDBOX_PORTS)
    data["policy"]["forbidden_worktree_pool"] = [1, 1]
    data["policy"]["reserved_out_of_band"] = []

    # One model/node and one monitor proxy/CDP keep every generated port in
    # this worktree's claimed range; no port is bound or probed.
    text = data["components"]["text"]
    text["ports"] = {
        "dashboard": 21728,
        "router": 21729,
        "lifecycle": 21730,
        "cdp": {"sandbox01": 21731},
        "proxy": {"sandbox01": 21732},
        "wrappers": {"playground/moonshotai/kimi-k3.1-pro": {"sandbox01": 21733}},
    }
    images = data["components"]["images"]
    images["port_base"] = 21720
    images["ports"] = {
        "frontend": 21720,
        "worker1_api": 21724,
        "worker2_api": 21725,
        "worker1_proxy": 21722,
        "worker1_proxy_control": 21723,
        "worker2_proxy": 21726,
        "worker2_proxy_control": 21727,
        "worker1_cdp": 21749,
        "worker2_cdp": 21747,
    }
    images["retention_execute"] = False
    data["components"]["monitor"]["ports"] = {
        "dashboard": 21734,
        "api": 21735,
        "proxy": [21736],
        "cdp": [21737],
    }
    config_path = sandbox / "config/deployment.json"
    _write_json(config_path, data)
    config = DeploymentConfig.load(sandbox)
    ports = {
        f"{component}.{item['name']}": item["port"]
        for component, items in configured_ports(config.data, COMPONENTS).items()
        for item in items
    }
    require(len(ports) == 19, "unexpected synthetic port count")
    require(
        all(SANDBOX_PORTS[0] <= port <= SANDBOX_PORTS[1] for port in ports.values()),
        "synthetic port escapes the claimed 21720-21749 range",
    )
    return config, ports


def _make_runtime_python(release: Path, sandbox: Path) -> None:
    """Create an offline interpreter for render-only scripts, not a pip venv."""
    python_dir = release / ".venv/bin"
    python_dir.mkdir(parents=True, exist_ok=True)
    source = f"""#!{sys.executable}
import os
import runpy
import sys
sys.dont_write_bytecode = True
sys.path.insert(0, {str(release)!r})
try:
    import yaml
except ImportError:
    import json

    class _OfflineYAML:
        @staticmethod
        def safe_load(stream):
            return json.loads(stream)

        @staticmethod
        def safe_dump(value, allow_unicode=False, sort_keys=False):
            return json.dumps(value, ensure_ascii=not allow_unicode, indent=2)

    yaml = _OfflineYAML()
    sys.modules['yaml'] = yaml
if sys.argv[1:2] == ['-m']:
    runpy.run_module(sys.argv[1], run_name='__main__', alter_sys=True)
elif sys.argv[1:2] == ['-c']:
    sys.argv = sys.argv[2:]
    exec(sys.argv[0], {{'__name__': '__main__'}})
elif sys.argv[1:2] == ['-']:
    sys.argv = sys.argv[1:]
    exec(sys.stdin.read(), {{'__name__': '__main__'}})
elif len(sys.argv) > 1:
    script = os.path.abspath(sys.argv[1])
    sys.path.insert(0, os.path.dirname(script))
    sys.argv = sys.argv[1:]
    runpy.run_path(script, run_name='__main__')
else:
    raise SystemExit('sandbox render Python requires -m, -c, or a script')
"""
    python = python_dir / "python"
    python.write_text(source, encoding="utf-8")
    python.chmod(0o700)
    python_dir.joinpath("python3").symlink_to("python")
    _contained(python, sandbox)


def _refresh_release_integrity(release: Path, release_id: str) -> None:
    metadata_path = release / "release.json"
    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    metadata["release_id"] = release_id
    metadata["sandbox_fixture"] = "synthetic-deployment-config"
    metadata_path.write_text(json.dumps(metadata, indent=2, sort_keys=True) + "\n")
    files = release_files(release)
    manifest = "".join(
        f"{hashlib.sha256((release / name).read_bytes()).hexdigest()}  {name}\n"
        for name in files
    )
    (release / "SHA256SUMS").write_text(manifest, encoding="utf-8")
    verify_release_integrity(release)


def _clone_release(
    source: Path, destination: Path, release_id: str, sandbox: Path
) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    shutil.copytree(source, destination, symlinks=True)
    _contained(destination, sandbox)
    for path in destination.rglob("*"):
        if path.is_symlink():
            require(
                ".venv" in path.relative_to(destination).parts,
                f"unexpected rollback fixture symlink: {path}",
            )
        elif path.is_file() and ".venv" not in path.relative_to(destination).parts:
            path.chmod(0o644)
    _refresh_release_integrity(destination, release_id)


def _prepare_old_state(config: DeploymentConfig, previous_id: str) -> None:
    instances = config.root / "runtime/text/instances"
    retained = instances / "kimi-k3.1-pro-sandbox01"
    retained.mkdir(parents=True, exist_ok=True)
    (retained / "env").write_text(
        "NIM_INSTANCE=kimi-k3.1-pro-sandbox01\nNIM_PORT=21733\n", encoding="utf-8"
    )
    additional = instances / "sandbox01__step-5-preview"
    additional.mkdir(parents=True, exist_ok=True)
    (additional / "env").write_text(
        "NIM_CHROME_INSTANCE=kimi-k3.1-pro-sandbox01\nNIM_PORT=21738\n",
        encoding="utf-8",
    )
    manager = ReleaseManager(
        config,
        unit_install_dir=config.root / "installed-units",
        live_systemd=False,
    )
    for component in COMPONENTS:
        manager.renderer.render(previous_id, (component,))
        previous = manager.renderer.snapshot((component,))["components"][component]
        manager.renderer.install(previous_id, component, previous)
        manager.runner.switch_symlink(
            config.current(component), f"../releases/{previous_id}"
        )


def _rendered_names(config: DeploymentConfig, release_id: str, component: str) -> tuple[str, ...]:
    directory = config.unit_dir(component, release_id)
    return tuple(sorted(path.name for path in directory.iterdir() if path.is_file()))


def _assert_rendered_units(config: DeploymentConfig, previous_id: str) -> None:
    # Match listener/URL/flag values, not hexadecimal-looking temporary path
    # segments such as freerouter-e2e-26599c1l.
    port_pattern = re.compile(
        r"(?:--port(?:-base)?\s+|=|:)(?:http://[^\s/]+:)?"
        r"(?P<port>8[0-9]{3}|2[0-9]{4})(?![0-9A-Za-z])"
    )
    unit_count = 0
    for component in COMPONENTS:
        for name in _rendered_names(config, previous_id, component):
            unit = config.unit_dir(component, previous_id) / name
            require(
                unit.is_file() and not unit.is_symlink(),
                f"missing rendered unit: {unit}",
            )
            _contained(unit, config.root)
            text = unit.read_text(encoding="utf-8")
            for line in text.splitlines():
                if line.startswith("WorkingDirectory="):
                    require(
                        str(config.root) in line,
                        f"unit path does not reference sandbox root: {unit}",
                    )
                if line.startswith(("ExecStart=", "ExecStartPre=")):
                    require(
                        "systemctl" not in line,
                        f"rendered primary command may invoke systemctl: {unit}",
                    )
                    require(
                        not any(token in line for token in ("--start", "--install")),
                        f"rendered primary command may start a service: {unit}",
                    )
                if line.startswith(
                    ("ExecStart=", "ExecStartPre=", "ExecStartPost=", "ExecStop=")
                ):
                    for match in port_pattern.finditer(line):
                        require(
                            SANDBOX_PORTS[0] <= int(match["port"]) <= SANDBOX_PORTS[1],
                            f"production/out-of-claim port in {unit}: {match['port']}",
                        )
            unit_count += 1
    expected_count = sum(len(_rendered_names(config, previous_id, component)) for component in COMPONENTS)
    require(unit_count == expected_count, f"unexpected rendered unit count: {unit_count}")


def _assert_transaction(transaction: dict, operation: str, release_id: str) -> None:
    require(transaction["operation"] == operation, f"wrong {operation} transaction")
    require(transaction["status"] == "committed", f"{operation} did not commit")
    require(transaction["release_id"] == release_id, f"wrong {operation} release")
    require(
        transaction["unit_actions"] == "skipped-sandbox", f"unsafe {operation} units"
    )
    require(list(transaction["components"]) == list(COMPONENTS), f"partial {operation}")
    require(list(transaction["changed"]) == list(COMPONENTS), f"incomplete {operation}")


def _assert_installs(config: DeploymentConfig, release_id: str) -> int:
    installed = config.root / "installed-units"
    _contained(installed, config.root)
    count = 0
    for component in COMPONENTS:
        for name in _rendered_names(config, release_id, component):
            source = config.unit_dir(component, release_id) / name
            target = installed / name
            require(
                target.is_file() and not target.is_symlink(),
                f"missing installed unit: {target}",
            )
            _contained(target, config.root)
            require(
                source.read_bytes() == target.read_bytes(),
                f"stale installed unit: {target}",
            )
            count += 1
    expected_count = sum(len(_rendered_names(config, release_id, component)) for component in COMPONENTS)
    require(count == expected_count, f"unexpected installed unit count: {count}")
    return count


def _exercise_failure_recovery(
    config: DeploymentConfig, release_id: str, previous_id: str
) -> dict:
    """Inject one real file-copy failure after the pointer has changed."""
    manager = ReleaseManager(
        config,
        unit_install_dir=config.root / "installed-units",
        live_systemd=False,
    )
    original_copy = manager.runner.copy_file
    attempted = []

    def fail_after_pointer(source, destination):
        attempted.append(str(destination))
        if Path(source) == config.unit_dir("text", release_id) / "nim-router.service":
            raise RuntimeError("injected e2e copy failure")
        return original_copy(source, destination)

    manager.runner.copy_file = fail_after_pointer
    try:
        manager.deploy(release_id, ("text",), apply=True, install_units=True)
    except RuntimeError as exc:
        require("injected e2e copy failure" in str(exc), "unexpected recovery failure")
    else:
        raise SandboxAssertionError("failure injection did not fail the deployment")
    require(attempted, "injected failure never reached unit installation")
    require(
        config.current("text").resolve() == config.release(previous_id),
        "failed deploy did not restore the previous pointer",
    )
    require(
        _rendered_names(config, previous_id, "text"),
        "managed instance fixture missing during failure recovery",
    )
    for name in manager.renderer.rendered_units(previous_id, "text"):
        expected = config.unit_dir("text", previous_id) / name
        installed = config.root / "installed-units" / name
        require(installed.read_bytes() == expected.read_bytes(), f"recovery drift: {name}")
    transactions = [
        json.loads(path.read_text(encoding="utf-8"))
        for path in (config.root / "state/transactions").glob("*.json")
    ]
    recovered = [
        item for item in transactions
        if item["status"] == "rolled_back" and item["operation"] == "deploy"
    ]
    require(recovered, "no rolled_back transaction was persisted")
    return {
        "status": "rolled_back",
        "pointer_restored": True,
        "installed_units_restored": True,
        "zero_systemd": True,
        "injected_failure": "unit copy after pointer switch",
    }


def run_e2e(
    ref: str = "HEAD",
    *,
    keep: bool = False,
    output: Path | None = None,
) -> dict:
    """Run real deploy/rollback file transactions without service or network effects."""
    output_path = _validate_output(output)
    environment, cleared = _sandbox_environment()
    sandbox = Path(
        tempfile.mkdtemp(prefix="freerouter-e2e-", dir=SANDBOX_PARENT)
    ).resolve()
    cleanup_error: OSError | None = None
    deploy: dict | None = None
    rollback: dict | None = None
    report: dict = {
        "ok": False,
        "mode": "sandbox-e2e",
        "zero_systemd": True,
        "zero_listeners": True,
        "zero_network_dependencies": True,
        "sandbox_root": str(sandbox),
        "cleanup": {"status": "pending", "root_removed": False},
        "dangerous_environment_rejected": list(DANGEROUS_ENVIRONMENT),
        "cleared_environment": cleared,
    }
    previous_environ = os.environ.copy()
    try:
        # Do not clear/replace the whole mapping: pytest monkeypatch and embedders
        # keep their own snapshots of it. Mutate only our scoped variables so a
        # later monkeypatch.undo() restores the caller's environment correctly.
        scoped_environment = (
            *CLEARED_ENVIRONMENT,
            "PYTHONSTARTUP",
            "PYTHONINSPECT",
            "PYTHONBREAKPOINT",
            "PYTHONPATH",
        )
        for name in scoped_environment:
            os.environ.pop(name, None)
        os.environ["PYTHONDONTWRITEBYTECODE"] = "1"
        os.environ["PYTHONNOUSERSITE"] = "1"
        config, ports = _sandbox_config(sandbox)
        os.environ["FREEROUTER_ROOT"] = str(sandbox)
        environment["FREEROUTER_ROOT"] = str(sandbox)
        built = ReleaseBuilder(Path.cwd()).build(
            ref, output_root=sandbox, skip_venv=True
        )
        release_id = built["release_id"]
        previous_id = "20000101T000000Z-" + built["commit"]
        release = config.release(release_id)
        previous = config.release(previous_id)
        _make_runtime_python(release, sandbox)
        # The archive's default config is also sandbox-only: shell launchers
        # query it before honoring the manager's explicit root override.
        _write_json(release / "config/deployment.example.json", config.data)
        # The immutable application comes from the requested commit, while the
        # outer rehearsal may exercise its current renderer safety fixes. Keep
        # this explicit and hashed in the report; exact-commit final acceptance
        # runs with a clean tree, so these copies equal that commit's scripts.
        source_root = Path(__file__).resolve().parents[1]
        rehearsal_scripts = {}
        for scripts in RENDER_SCRIPTS.values():
            for name in scripts:
                source = source_root / name
                target = release / name
                target.write_bytes(source.read_bytes())
                rehearsal_scripts[name] = hashlib.sha256(source.read_bytes()).hexdigest()
        _refresh_release_integrity(release, release_id)
        _clone_release(release, previous, previous_id, sandbox)
        _prepare_old_state(config, previous_id)
        _assert_rendered_units(config, previous_id)
        require(
            all(
                config.current(component).resolve() == previous
                for component in COMPONENTS
            ),
            "old sandbox pointers were not prepared",
        )

        manager = ReleaseManager(
            config,
            unit_install_dir=config.root / "installed-units",
            live_systemd=False,
        )
        require(
            manager.live is False, "sandbox manager unexpectedly enabled live systemd"
        )
        require(
            manager.install_dir.resolve() == (sandbox / "installed-units"),
            "manager did not use its private unit install directory",
        )
        deploy = manager.deploy(release_id, COMPONENTS, apply=True, install_units=True)
        _assert_transaction(deploy, "deploy", release_id)
        require(
            all(
                config.current(component).resolve() == release
                for component in COMPONENTS
            ),
            "deploy pointers do not select the new release",
        )
        _assert_installs(config, release_id)

        rollback = manager.rollback(
            previous_id, COMPONENTS, apply=True, install_units=True
        )
        _assert_transaction(rollback, "rollback", previous_id)
        require(
            all(
                config.current(component).resolve() == previous
                for component in COMPONENTS
            ),
            "rollback pointers do not select the previous release",
        )
        installed_count = _assert_installs(config, previous_id)
        failure_recovery = _exercise_failure_recovery(config, release_id, previous_id)
        real_units = live_unit_dir().resolve()
        install_dir = manager.install_dir.resolve()
        require(
            not _inside(real_units, sandbox) and not _inside(install_dir, real_units),
            "sandbox unit installation directory overlaps the real user units",
        )
        for component in COMPONENTS:
            current = config.current(component)
            require(
                current.is_symlink(), f"current pointer is not a symlink: {current}"
            )
            require(
                _contained(current, sandbox) == previous,
                f"current pointer escapes sandbox: {current}",
            )
        for path in (sandbox / "units").rglob("*"):
            if path.is_file():
                _contained(path, sandbox)
        for path in (sandbox / "installed-units").rglob("*"):
            if path.is_file():
                _contained(path, sandbox)
        report.update(
            {
                "ok": True,
                "ref": ref,
                "commit": built["commit"],
                "rehearsal_renderer_scripts": rehearsal_scripts,
                "release_id": release_id,
                "rollback_release_id": previous_id,
                "unit_install_dir": str(manager.install_dir),
                "ports": ports,
                "deploy": deploy,
                "rollback": rollback,
                "failure_recovery": failure_recovery,
                "assertions": {
                    "status": "passed",
                    "build_from_commit": True,
                    "skip_venv_render_python_offline": True,
                    "components": list(COMPONENTS),
                    "rendered_units": sum(
                        len(_rendered_names(config, previous_id, component)) for component in COMPONENTS
                    ),
                    "installed_units": installed_count,
                    "deploy_pointers_verified": True,
                    "rollback_pointers_verified": True,
                    "failure_recovery_verified": True,
                    "sandbox_install_content_verified": True,
                    "claimed_port_range": list(SANDBOX_PORTS),
                    "configured_port_count": len(ports),
                    "production_ports": [],
                    "release_integrity_verified": True,
                },
            }
        )
        return report
    except BaseException as exc:
        report["error"] = f"{type(exc).__name__}: {exc}"
        report["deploy"] = deploy
        report["rollback"] = rollback
        report["assertions"] = {"status": "failed"}
        # Every failure follows the requested cleanup policy; a report below
        # /tmp/opencode preserves evidence without keeping release secrets.
        report["cleanup"]["reason"] = "failure"
        raise
    finally:
        for name in (*scoped_environment, "FREEROUTER_ROOT"):
            os.environ.pop(name, None)
        for name in (*scoped_environment, "FREEROUTER_ROOT"):
            if name in previous_environ:
                os.environ[name] = previous_environ[name]
        retained = keep
        if not retained:
            try:
                shutil.rmtree(sandbox)
            except OSError as exc:
                cleanup_error = exc
                report["ok"] = False
                report["cleanup"].update(
                    {"status": "failed", "root_removed": False, "error": str(exc)}
                )
                report["error"] = f"sandbox cleanup failed: {exc}"
            else:
                removed = not sandbox.exists()
                report["cleanup"].update(
                    {
                        "status": "cleaned" if removed else "failed",
                        "root_removed": removed,
                    }
                )
                if not removed:
                    report["ok"] = False
                    cleanup_error = OSError("sandbox root survived automatic cleanup")
                    report["error"] = str(cleanup_error)
        else:
            report["cleanup"].update(
                {
                    "status": "kept",
                    "root_removed": False,
                    "reason": report["cleanup"].get("reason", "--keep"),
                }
            )
        report["sandbox_retained"] = retained
        if output_path is not None:
            _write_json(output_path, report)
        if cleanup_error is not None:
            raise RuntimeError(report["error"]) from cleanup_error
