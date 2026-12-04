"""Render-only script adapters and separately authorized unit installation."""

from __future__ import annotations

import base64
import os
from pathlib import Path

from freerouter_release.config import (
    DeploymentConfig,
    default_unit_install_dir,
    is_live_install_dir,
    live_systemd_enabled,
    require_production_opt_in,
)
from freerouter_release.observe import Observer
from freerouter_release.runner import SystemRunner

RENDER_SCRIPTS = {
    "text": ("scripts/nim-systemd.sh",),
    "images": ("scripts/image-systemd.sh", "scripts/image-operations.sh"),
    "monitor": ("scripts/ttft-monitor-systemd.sh",),
}


class UnitRenderer:
    def __init__(
        self,
        config: DeploymentConfig,
        *,
        runner: SystemRunner | None = None,
        install_dir: Path | None = None,
        live_systemd: bool | None = None,
    ) -> None:
        self.config = config
        self.runner = runner or SystemRunner()
        self.install_dir = install_dir or default_unit_install_dir()
        self.live = live_systemd_enabled(live_systemd)
        self.observer = Observer(config, runner=self.runner)

    def _require_unit_files_may_touch_live_dir(self) -> None:
        if not self.live and is_live_install_dir(self.install_dir):
            raise RuntimeError(
                "refusing to overwrite live user units in sandbox mode "
                "(unit install dir resolves to the live user unit directory); "
                "the explicit --live-systemd interlock is required; run production "
                "changes only from a separate human-operated session"
            )

    def render(self, release_id: str, components: tuple[str, ...]) -> dict[str, list[str]]:
        require_production_opt_in(self.config.root, self.live, "render")
        release = self.config.release(release_id)
        if not release.is_dir():
            raise FileNotFoundError(f"release not found: {release}")
        real_user_units = (Path.home() / ".config/systemd/user").resolve()
        results = {}
        for component in components:
            destination = self.config.unit_dir(component, release_id)
            resolved = destination.resolve()
            if resolved == real_user_units or real_user_units in resolved.parents:
                raise RuntimeError("render-only refuses the real user unit directory")
            for script in RENDER_SCRIPTS[component]:
                path = release / script
                if not path.is_file():
                    raise FileNotFoundError(f"renderer is missing: {path}")
                environment = self._environment(component, release, destination)
                result = self.runner.run(
                    ["bash", str(path), "--render-only"],
                    cwd=release,
                    env=environment,
                    check=False,
                )
                if result.returncode:
                    raise RuntimeError(
                        f"{component} renderer failed: "
                        f"{result.stderr.strip() or result.stdout.strip()}"
                    )
            results[component] = [
                str(destination / name)
                for name in self.rendered_units(release_id, component)
            ]
        return results

    def rendered_units(self, release_id: str, component: str) -> tuple[str, ...]:
        directory = self.config.unit_dir(component, release_id)
        required = set(self.config.expected_units(component))
        actual = {
            path.name for path in directory.iterdir()
            if path.is_file() and not path.is_symlink()
        } if directory.is_dir() else set()
        missing = required - actual
        if missing:
            raise RuntimeError(
                f"{component} render incomplete: missing {', '.join(sorted(missing))}"
            )
        # The renderer owns systemd escaping. Do not duplicate it in Python or
        # pick up unrelated live unit names from a broad glob.
        return tuple(sorted(actual))

    def _environment(self, component: str, release: Path, destination: Path) -> dict[str, str]:
        spec = self.config.data["components"][component]
        runtime = self.config.root / spec.get(
            "runtime_root", spec.get("runtime_dir", f"runtime/{component}")
        )
        environment = os.environ.copy()
        environment.update(
            {
                "FREEROUTER_ROOT": str(self.config.root),
                "FREEROUTER_RELEASE": str(release),
                "FREEROUTER_COMPONENT": component,
                "FREEROUTER_UNIT_DIR": str(destination),
                "FREEROUTER_RUNTIME_DIR": str(runtime),
                "FREEROUTER_PYTHON": str(release / ".venv/bin/python"),
                # Compatibility until every renderer uses the FREEROUTER_* contract.
                "NIM_IMAGE_UNIT_DIR": str(destination),
                "NIM_IMAGE_RUNTIME_DIR": str(runtime),
                "TTFT_MONITOR_UNIT_DIR": str(destination),
                "UNIT_DIR": str(destination),
                "NIM_IMAGE_SYSTEMD_PYTHON": str(release / ".venv/bin/python"),
                "NIM_IMAGE_OPERATIONS_PYTHON": str(release / ".venv/bin/python"),
            }
        )
        if component == "images":
            environment["NIM_IMAGE_DISPLAY"] = spec["display"]
            environment["NIM_IMAGE_PORT_BASE"] = str(spec["port_base"])
            environment["NIM_IMAGE_RETENTION_EXECUTE"] = (
                "1" if spec.get("retention_execute") else "0"
            )
        return environment

    def snapshot(self, components: tuple[str, ...]) -> dict:
        snapshot = {"unit_install_dir": str(self.install_dir), "components": {}}
        observer = self.observer
        for component in components:
            units = {}
            names = set(self.config.expected_units(component))
            # Only installed managed-family files are observable before the new
            # renderer runs. After rendering, _reconcile_names narrows this set
            # to the renderer's actual product list; no Python escaping model.
            if component == "text" and self.install_dir.is_dir():
                names.update(
                    path.name for path in self.install_dir.iterdir()
                    if path.is_file() and not path.is_symlink()
                    and path.name.startswith(
                        ("nim-openai@", "nim-playground@", "nim-ph-chrome@")
                    )
                )
            for unit in sorted(names):
                path = self.install_dir / unit
                regular = path.is_file() and not path.is_symlink()
                if self.live:
                    state = observer.unit_state(component, unit)
                else:
                    state = {"active": "unknown-sandbox", "enabled": "unknown-sandbox"}
                units[unit] = {
                    "content": base64.b64encode(path.read_bytes()).decode("ascii")
                    if regular
                    else None,
                    "mode": path.stat().st_mode & 0o777 if regular else None,
                    "state": state,
                }
            snapshot["components"][component] = units
        return snapshot

    def install(self, release_id: str, component: str, previous: dict) -> list[str]:
        """Install staged files and restore the prior service state.

        On any failure, the caller marks this component changed and ``restore``
        rolls back its units and services together with its current pointer.
        """
        self._require_unit_files_may_touch_live_dir()
        rendered = set(self.rendered_units(release_id, component))
        if component == "text" and self.live:
            self._reconcile_rendered_instances(previous, rendered)
            previous = {
                name: old for name, old in previous.items()
                if name in rendered or name in self.config.expected_units("text")
            }
        self._install_files(release_id, component)
        if not self.live:
            return list(previous)
        self._systemctl("daemon-reload")
        if component == "monitor":
            self._disable(previous)
        else:
            self._restore_states(previous)
        return list(previous)

    def restore(self, component: str, previous: dict) -> None:
        self._require_unit_files_may_touch_live_dir()
        self.runner.mkdir(self.install_dir)
        for unit, old in previous.items():
            path = self.install_dir / unit
            if old["content"] is None:
                if path.exists() or path.is_symlink():
                    path.unlink()
            else:
                self.runner.write_bytes(
                    path, base64.b64decode(old["content"]), mode=old["mode"]
                )
        if not self.live:
            return
        self._systemctl("daemon-reload")
        if component == "monitor":
            self._disable(previous)
        else:
            self._restore_states(previous)

    def _reconcile_rendered_instances(self, previous: dict, rendered: set[str]) -> None:
        """Fail before writes if live text units disagree with renderer output."""
        unexpected_active = sorted(
            name for name, old in previous.items()
            if name not in rendered and old["state"].get("active") == "active"
        )
        if unexpected_active:
            raise RuntimeError(
                "managed live text units are absent from the selected release render; "
                "refusing to leave them on an old release: " + ", ".join(unexpected_active)
            )
        # Inactive historical files may be retained for recovery, but the live
        # state transition is scoped to exactly what this renderer produced plus
        # the fixed component units declared in deployment.json.

    def _install_files(self, release_id: str, component: str) -> None:
        if not self.install_dir.is_absolute():
            raise RuntimeError("unit installation directory must be absolute")
        self.runner.mkdir(self.install_dir)
        for unit in self.rendered_units(release_id, component):
            source = self.config.unit_dir(component, release_id) / unit
            if not source.is_file() or source.is_symlink():
                raise RuntimeError(f"refusing to install an invalid rendered unit: {source}")
            self.runner.copy_file(source, self.install_dir / unit)

    def _disable(self, units: dict) -> None:
        for unit in units:
            self._systemctl("disable", unit)
            if units[unit]["state"].get("active") == "active":
                self._systemctl("stop", unit)

    def _restore_states(self, units: dict) -> None:
        for unit, old in units.items():
            state = old["state"]
            if state.get("enabled") == "enabled":
                self._systemctl("enable", unit)
            elif state.get("enabled") == "disabled":
                self._systemctl("disable", unit)
            if state.get("active") == "active":
                self._systemctl("restart", unit)
            elif state.get("active") in {"inactive", "failed"}:
                self._systemctl("stop", unit)

    def _systemctl(self, *args: str) -> None:
        if not self.live:
            raise RuntimeError(
                "sandbox mode: refusing to run "
                f"'systemctl --user {' '.join(args)}' "
                "(the explicit --live-systemd interlock is required; production "
                "changes belong in a separate human-operated session)"
            )
        result = self.runner.run(["systemctl", "--user", *args], check=False)
        if result.returncode:
            raise RuntimeError(f"systemctl {' '.join(args)} failed: {result.stderr.strip()}")
