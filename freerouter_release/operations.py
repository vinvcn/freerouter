"""Recorded per-component changes with best-effort compensation, not ACID transactions."""

from __future__ import annotations

from pathlib import Path
import uuid

from freerouter_release.build import verify_release_integrity
from freerouter_release.config import (
    COMPONENTS,
    DeploymentConfig,
    default_unit_install_dir,
    is_live_install_dir,
    live_systemd_enabled,
    require_production_opt_in,
)
from freerouter_release.observe import Observer
from freerouter_release.runner import SystemRunner
from freerouter_release.units import UnitRenderer
from freerouter_release.util import (
    read_current,
    configured_ports,
    utc_now,
    validate_port_policy,
    validate_release_id,
)


class ReleaseManager:
    def __init__(
        self,
        config: DeploymentConfig,
        *,
        runner: SystemRunner | None = None,
        unit_install_dir: Path | None = None,
        live_systemd: bool | None = None,
    ) -> None:
        self.config = config
        self.runner = runner or SystemRunner()
        self.live = live_systemd_enabled(live_systemd)
        self.install_dir = unit_install_dir or default_unit_install_dir()
        self.renderer = UnitRenderer(
            config, runner=self.runner, install_dir=unit_install_dir, live_systemd=self.live
        )

    def _unit_actions(self, install_units: bool) -> str:
        if not install_units:
            return "not-requested"
        return "live" if self.live else "skipped-sandbox"

    def _check_install_mode(self, install_units: bool) -> None:
        if (
            install_units
            and not self.live
            and is_live_install_dir(self.install_dir)
        ):
            raise RuntimeError(
                "refusing to overwrite live user units in sandbox mode "
                "(unit install dir resolves to the live user unit directory); "
                "the explicit --live-systemd interlock is required; run production "
                "changes only from a separate human-operated session"
            )

    def _require_release(self, release_id: str) -> None:
        validate_release_id(release_id)
        if not self.config.release(release_id).is_dir():
            raise FileNotFoundError(f"release not found: {release_id}")
        errors = validate_port_policy(self.config.data, COMPONENTS)
        if errors:
            raise RuntimeError("invalid port policy: " + "; ".join(errors))

    def _check_port_collisions(self, release_id: str, components: tuple[str, ...]) -> None:
        if not self.live:
            return
        current = {
            component: read_current(self.config.current(component)).get("release_id")
            for component in components
        }
        # Reapplying the selected release may restart its own listeners. A
        # different release needs free target ports before the first write.
        candidates = {
            component for component in components
            if current[component] != release_id and component != "monitor"
        }
        observer = Observer(self.config, runner=self.runner)
        conflicts = [
            item
            for component in candidates
            for item in configured_ports(self.config.data, (component,))[component]
            if observer.listener(item["port"])["listening"] is True
        ]
        if conflicts:
            raise RuntimeError(
                "target ports are already occupied; no release files or units changed: "
                + ", ".join(str(item["port"]) for item in conflicts)
            )

    def _pointer_snapshot(self, component: str) -> dict:
        link = self.config.current(component)
        return {
            "exists": link.is_symlink(),
            "target": link.readlink().as_posix() if link.is_symlink() else None,
        }

    def plan(self, release_id: str, components: tuple[str, ...], install_units: bool) -> dict:
        self._require_release(release_id)
        return {
            "mode": "plan",
            "release_id": release_id,
            "unit_actions": self._unit_actions(install_units),
            "unit_install_dir": str(self.install_dir),
            "components": {
                component: {
                    "current": read_current(self.config.current(component)),
                    "new_target": f"../releases/{release_id}",
                    "unit_dir": str(self.config.unit_dir(component, release_id)),
                    "install_units": install_units,
                    "service_policy": "disabled" if component == "monitor" else "preserve-active-enabled",
                }
                for component in components
            },
        }

    def deploy(
        self,
        release_id: str,
        components: tuple[str, ...],
        *,
        apply: bool = False,
        install_units: bool = False,
    ) -> dict:
        if install_units and not apply:
            raise ValueError("--install-units requires --apply")
        if apply:
            require_production_opt_in(self.config.root, self.live, "deploy")
        self._check_install_mode(install_units)
        plan = self.plan(release_id, components, install_units)
        if not apply:
            return plan
        verify_release_integrity(self.config.release(release_id))
        self._check_port_collisions(release_id, components)
        lock = self.config.root / self.config.policy["deploy_lock"]
        with self.runner.exclusive_lock(lock):
            transaction = self._begin("deploy", release_id, components, install_units)
            try:
                for component in components:
                    before = transaction["before"][component]
                    if install_units:
                        before["units"] = self.renderer.snapshot((component,))["components"][component]
                    self.renderer.render(release_id, (component,))
                    self.runner.switch_symlink(
                        self.config.current(component), f"../releases/{release_id}"
                    )
                    transaction["changed"].append(component)
                    self._save(transaction)
                    if install_units:
                        self.renderer.install(release_id, component, before["units"])
                self._finish(transaction, "committed")
            except BaseException as exc:
                self._recover(transaction, exc)
                raise
            self._retain_releases()
            return self._public_transaction(transaction)

    def rollback(
        self,
        release_id: str,
        components: tuple[str, ...],
        *,
        apply: bool = False,
        install_units: bool = False,
    ) -> dict:
        if install_units and not apply:
            raise ValueError("--install-units requires --apply")
        if apply:
            require_production_opt_in(self.config.root, self.live, "rollback")
        self._check_install_mode(install_units)
        self._require_release(release_id)
        if not apply:
            return {
                "mode": "plan",
                "operation": "rollback",
                "release_id": release_id,
                "components": list(components),
                "data_deleted": False,
                "install_units": install_units,
                "unit_actions": self._unit_actions(install_units),
            }
        verify_release_integrity(self.config.release(release_id))
        self._check_port_collisions(release_id, components)
        lock = self.config.root / self.config.policy["deploy_lock"]
        with self.runner.exclusive_lock(lock):
            transaction = self._begin("rollback", release_id, components, install_units)
            try:
                for component in components:
                    before = transaction["before"][component]
                    if install_units:
                        before["units"] = self.renderer.snapshot((component,))["components"][component]
                    self.runner.switch_symlink(
                        self.config.current(component), f"../releases/{release_id}"
                    )
                    transaction["changed"].append(component)
                    self._save(transaction)
                    if install_units:
                        backup = self.config.unit_dir(component, release_id)
                        if not backup.is_dir():
                            raise FileNotFoundError(f"unit backup not found: {backup}")
                        self.renderer.install(release_id, component, before["units"])
                self._finish(transaction, "committed")
            except BaseException as exc:
                self._recover(transaction, exc)
                raise
            return self._public_transaction(transaction)

    def _begin(
        self, operation: str, release_id: str, components: tuple[str, ...], install_units: bool
    ) -> dict:
        transaction = {
            "id": uuid.uuid4().hex,
            "operation": operation,
            "release_id": release_id,
            "started_at": utc_now(),
            "status": "in_progress",
            "install_units": install_units,
            "unit_actions": self._unit_actions(install_units),
            "components": list(components),
            "before": {component: self._pointer_snapshot(component) for component in components},
            "changed": [],
            "rolled_back": [],
            "errors": [],
        }
        self._save(transaction)
        return transaction

    def _recover(self, transaction: dict, error: BaseException) -> None:
        transaction["status"] = "rolling_back"
        transaction["errors"].append(f"{type(error).__name__}: {error}")
        self._save(transaction)
        recovery_errors = []
        for component in reversed(transaction["changed"]):
            before = transaction["before"][component]
            try:
                if before["exists"]:
                    self.runner.switch_symlink(
                        self.config.current(component), before["target"]
                    )
                else:
                    self.runner.remove_symlink(self.config.current(component))
                if transaction["install_units"]:
                    self.renderer.restore(component, before["units"])
                transaction["rolled_back"].append(component)
            except BaseException as recovery_error:  # preserve every recovery failure
                recovery_errors.append(f"{component}: {recovery_error}")
        transaction["errors"].extend(recovery_errors)
        transaction["status"] = "rolled_back" if not recovery_errors else "recovery_failed"
        self._finish(transaction, transaction["status"])

    def _save(self, transaction: dict) -> None:
        path = self.config.root / "state/transactions" / f"{transaction['id']}.json"
        self.runner.write_json(path, transaction)

    def _finish(self, transaction: dict, status: str) -> None:
        transaction["status"] = status
        transaction["finished_at"] = utc_now()
        self._save(transaction)

    def _public_transaction(self, transaction: dict) -> dict:
        return {
            "id": transaction["id"],
            "operation": transaction["operation"],
            "status": transaction["status"],
            "release_id": transaction["release_id"],
            "components": transaction["components"],
            "changed": transaction["changed"],
            "rolled_back": transaction["rolled_back"],
            "unit_actions": transaction.get("unit_actions"),
        }

    def _retain_releases(self) -> None:
        """Prune unreferenced old releases, never the newly selected or current ones."""
        releases = sorted(
            (path for path in (self.config.root / "releases").iterdir() if path.is_dir()),
            key=lambda path: path.name,
            reverse=True,
        )
        keep = set(path.name for path in releases[: self.config.retention])
        for component in self.config.data["components"]:
            current = read_current(self.config.current(component))
            if current["release_id"]:
                keep.add(current["release_id"])
        for release in releases[self.config.retention :]:
            if release.name not in keep:
                self.runner.remove_tree(release)
        state = {
            "retention": self.config.retention,
            "releases": [path.name for path in releases if path.name in keep],
            "updated_at": utc_now(),
        }
        self.runner.write_json(self.config.root / "state/releases.json", state)
