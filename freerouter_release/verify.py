"""Post-build integrity and read-only deployment verification."""

from __future__ import annotations

from freerouter_release.build import verify_release_integrity
from freerouter_release.config import COMPONENTS, DeploymentConfig
from freerouter_release.observe import Observer
from freerouter_release.runner import SystemRunner
from freerouter_release.util import (
    configured_ports,
    read_current,
    sha256,
    validate_port_policy,
    validate_release_id,
)


class Verifier:
    def __init__(self, config: DeploymentConfig, *, runner: SystemRunner | None = None):
        self.config = config
        self.runner = runner or SystemRunner()
        self.observer = Observer(config, runner=self.runner)

    def verify(self, release_id: str) -> dict:
        validate_release_id(release_id)
        integrity = verify_release_integrity(self.config.release(release_id))
        errors = validate_port_policy(self.config.data, COMPONENTS)
        ports = []
        for component, values in configured_ports(self.config.data, COMPONENTS).items():
            for item in values:
                observation = self.observer.listener(item["port"])
                ports.append({"component": component, **item, **observation})
        current_components = [
            component for component in COMPONENTS
            if read_current(self.config.current(component))["release_id"] == release_id
        ]
        from freerouter_release.units import UnitRenderer

        renderer = UnitRenderer(self.config, runner=self.runner)
        unit_drift = []
        for component in current_components:
            for name in self.config.expected_units(component):
                expected = self.config.unit_dir(component, release_id) / name
                installed = renderer.install_dir / name
                if not expected.is_file():
                    unit_drift.append({"unit": name, "actual": "unknown", "error": "not rendered"})
                elif not installed.is_file() or installed.is_symlink():
                    unit_drift.append({"unit": name, "actual": "unknown", "error": "not installed"})
                elif sha256(expected) != sha256(installed):
                    unit_drift.append({"unit": name, "actual": "drift", "error": "checksum mismatch"})
        health = {
            component: self.observer.component_health(component)
            for component in current_components
        }
        units = {
            component: {
                name: self.observer.unit_state(component, name)
                for name in self.config.expected_units(component)
            }
            for component in current_components
        }
        for name, state in units.get("monitor", {}).items():
            if state["enabled"] == "enabled" or state["active"] == "active":
                errors.append(f"monitor must remain disabled and stopped: {name}")
        port_conflicts = [item for item in ports if item["listening"] is True]
        unhealthy = [
            {"component": component, **check}
            for component, checks in health.items()
            for check in checks
            if check["actual"] != "ok"
        ]
        return {
            "release_id": release_id,
            "integrity": integrity,
            "port_policy_errors": errors,
            "ports": ports,
            "port_conflicts": port_conflicts,
            "unit_drift": unit_drift,
            "health": health,
            "unhealthy": unhealthy,
            "ok": not errors and not unit_drift and not port_conflicts and not unhealthy,
            "units": units,
            "current_components": current_components,
        }
