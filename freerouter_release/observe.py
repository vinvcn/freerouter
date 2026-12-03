"""Read-only systemd, HTTP and port observations."""

from __future__ import annotations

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
        return {
            "url": url,
            "status": result.status,
            "actual": "ok" if result.status == 200 else "unknown",
            "error": result.error,
        }

    def component_health(self, component: str) -> list[dict]:
        headers = self.config.health_headers(component)
        return [
            self.health(url, headers=headers)
            for _, url in self.config.health_endpoints(component)
        ]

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
