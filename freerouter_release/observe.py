"""Read-only systemd, HTTP and port observations."""

from __future__ import annotations

from pathlib import Path

from freerouter_release.config import COMPONENTS, DeploymentConfig
from freerouter_release.runner import SystemRunner
from freerouter_release.util import configured_ports, read_current


class Observer:
    def __init__(self, config: DeploymentConfig, *, runner: SystemRunner | None = None):
        self.config = config
        self.runner = runner or SystemRunner()

    def unit_state(self, component: str, unit: str) -> dict:
        state = {"active": "unknown", "enabled": "unknown"}
        for field, flag in (("active", "is-active"), ("enabled", "is-enabled")):
            try:
                result = self.runner.run(
                    ["systemctl", "--user", flag, unit], check=False, timeout=2
                )
            except (OSError, TimeoutError) as exc:
                state[f"{field}_error"] = type(exc).__name__
                continue
            output = result.stdout.strip()
            valid = (
                {"active", "inactive", "failed", "activating"}
                if field == "active"
                else {"enabled", "disabled", "static", "indirect", "masked"}
            )
            if output in valid:
                state[field] = output
        if component == "monitor":
            state["policy"] = "disabled"
        return state

    def health(self, url: str, *, headers: dict[str, str] | None = None) -> dict:
        try:
            result = self.runner.http_get(url, timeout=1, headers=headers)
        except (OSError, ValueError) as exc:
            return {"url": url, "actual": "unknown", "error": type(exc).__name__}
        semantic_ok = False
        if result.status == 200:
            import json
            try:
                body = json.loads(result.body.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                body = None
            if "/health" in url:
                semantic_ok = isinstance(body, dict) and (
                    body.get("status") == "ok" or body.get("ok") is True
                )
            elif "/api/models" in url:
                models = body.get("data") if isinstance(body, dict) else None
                semantic_ok = isinstance(models, list) and bool(models)
            elif "/api/stats" in url or "/api/state" in url:
                semantic_ok = isinstance(body, dict) and bool(body)
        return {
            "url": url,
            "status": result.status,
            "actual": "ok" if semantic_ok else "unknown",
            "error": result.error if semantic_ok else result.error or "invalid health payload",
        }

    def component_health(self, component: str) -> list[dict]:
        headers = self.config.health_headers(component)
        return [
            self.health(url, headers=headers)
            for _, url in self.config.health_endpoints(component)
        ]

    def unit_processes(self, units: dict[str, dict]) -> dict:
        """Resolve active MainPIDs and their exe/cwd for ownership verification."""
        pids = {}
        for unit, state in units.items():
            if state.get("active") != "active":
                continue
            result = self.runner.run(
                ["systemctl", "--user", "show", unit, "-p", "MainPID"],
                check=False, timeout=2,
            )
            try:
                pid = int(result.stdout.strip().removeprefix("MainPID="))
            except ValueError:
                continue
            if result.returncode or pid <= 0:
                continue
            record = {"pid": pid}
            try:
                record["exe"] = str(Path(f"/proc/{pid}/exe").resolve())
                record["cwd"] = str(Path(f"/proc/{pid}/cwd").resolve())
            except OSError as exc:
                record["error"] = type(exc).__name__
            pids[unit] = record
        return pids

    def listener(self, port: int) -> dict:
        try:
            opened = self.runner.port_open("127.0.0.1", port, timeout=0.25)
        except OSError:
            opened = None
        return {
            "host": "127.0.0.1",
            "port": port,
            "listening": opened,
            "actual": "unknown" if opened is None else "ok",
        }

    def status(self) -> dict:
        components = {}
        for component in COMPONENTS:
            current = read_current(self.config.current(component))
            unit_states = {
                name: self.unit_state(component, name)
                for name in self.config.expected_units(component)
            }
            ports = configured_ports(self.config.data, [component])[component]
            components[component] = {
                "current": current,
                "units": unit_states,
                "health": self.component_health(component),
                "ports": [self.listener(port) for port in sorted({item["port"] for item in ports})],
            }
        return {"root": str(self.config.root), "components": components}
