"""The frozen deployment configuration is the sole production layout authority."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

COMPONENTS = ("text", "images", "monitor")
DEFAULT_CONFIG = Path(__file__).resolve().parents[1] / "config/deployment.example.json"
DEFAULT_PRODUCTION_ROOT = Path(
    json.loads(DEFAULT_CONFIG.read_text(encoding="utf-8"))["root"]
)
PROTECTED_ROOTS = (
    DEFAULT_PRODUCTION_ROOT,
    Path("/home/pc/services/nim-images"),
)


@dataclass(frozen=True)
class DeploymentConfig:
    root: Path
    data: dict
    path: Path

    @classmethod
    def load(cls, root: Path | None = None, path: Path | None = None) -> "DeploymentConfig":
        selected = path
        if selected is None:
            deployed = root / "config/deployment.json" if root else None
            selected = deployed if deployed and deployed.is_file() else DEFAULT_CONFIG
        data = json.loads(selected.read_text(encoding="utf-8"))
        selected_root = Path(root) if root else Path(data["root"])
        if data.get("version") != 1 or data.get("name") != "freerouter":
            raise ValueError("unsupported deployment configuration")
        if tuple(data["components"]) != COMPONENTS:
            raise ValueError("deployment must define text, images and monitor")
        if data["components"]["monitor"].get("enabled") is not False:
            raise ValueError("monitor must remain disabled")
        return cls(selected_root.absolute(), data, selected)

    @property
    def policy(self) -> dict:
        return self.data["policy"]

    @property
    def retention(self) -> int:
        return int(self.data.get("release_retention", 2))

    def release(self, release_id: str) -> Path:
        return self.root / "releases" / release_id

    def current(self, component: str) -> Path:
        return self.root / self.data["components"][component]["current_link"]

    def unit_dir(self, component: str, release_id: str) -> Path:
        return self.root / "units" / component / release_id

    def expected_units(self, component: str) -> tuple[str, ...]:
        spec = self.data["components"][component]
        units = list(spec.get("units", []))
        units.extend(spec.get("operations_units", []))
        if spec.get("unit"):
            units.append(spec["unit"])
        return tuple(units)

    def managed_text_instances(self) -> tuple[str, ...]:
        """Return only runtime instances rendered by nim-systemd.sh.

        Additional model instances deliberately require NIM_CHROME_INSTANCE;
        unrelated historical directories and arbitrary live unit globs are not
        part of a release transaction.
        """
        if "text" not in self.data["components"]:
            return ()
        runtime = self.root / self.data["components"]["text"].get(
            "runtime_root", "runtime/text"
        )
        instances = runtime / "instances"
        if not instances.is_dir():
            return ()
        retained = []
        additional = []
        for env in sorted(instances.glob("*/env")):
            if not env.is_file() or env.is_symlink():
                continue
            name = env.parent.name
            values = dict(
                line.split("=", 1)
                for line in env.read_text(encoding="utf-8").splitlines()
                if "=" in line and not line.startswith("#")
            )
            if "__" in name:
                if values.get("NIM_CHROME_INSTANCE"):
                    additional.append(name)
            else:
                retained.append(values.get("NIM_INSTANCE") or name)
        return tuple(retained + additional)

    @staticmethod
    def systemd_escape(value: str) -> str:
        """Escape instance names exactly as systemd-escape's path subset does."""
        escaped = ""
        for index, character in enumerate(value):
            if (
                character.isalnum() and character.isascii()
                or character in ":_.\\"
                and not (index == 0 and character == ".")
            ):
                escaped += character
            else:
                escaped += "".join(f"\\x{byte:02x}" for byte in character.encode())
        return escaped.replace("/", "-")

    def managed_units(self, component: str) -> tuple[str, ...]:
        units = list(self.expected_units(component))
        if component == "text":
            for name in self.managed_text_instances():
                escaped = self.systemd_escape(name)
                if "__" in name:
                    units.append(f"nim-playground@{escaped}.service")
                else:
                    units.extend(
                        (f"nim-ph-chrome@{escaped}.service", f"nim-openai@{escaped}.service")
                    )
        return tuple(dict.fromkeys(units))

    def health_endpoints(self, component: str) -> tuple[tuple[str, str], ...]:
        ports = self.data["components"][component]["ports"]
        if component == "text":
            return (
                ("dashboard", f"http://127.0.0.1:{ports['dashboard']}/api/stats"),
                ("router", f"http://127.0.0.1:{ports['router']}/health"),
                ("lifecycle", f"http://127.0.0.1:{ports['lifecycle']}/api/models"),
            )
        if component == "images":
            # Passive topology/resource endpoint; requires the private API key.
            return (("frontend", f"http://127.0.0.1:{ports['frontend']}/api/state"),)
        # Monitor is loopback-only and exposes its state at /api/state.
        return (("dashboard", f"http://127.0.0.1:{ports['dashboard']}/api/state"),)

    def health_headers(self, component: str) -> dict[str, str]:
        """Read the Images key at call time; never store it in reports or state."""
        if component != "images":
            return {}
        override = os.environ.get("FREEROUTER_IMAGE_API_KEY_FILE")
        candidates = [
            Path(override) if override else None,
            self.root / "config/image-api-key",
            Path("/home/pc/services/nim-images/runtime/image-api-key"),
        ]
        for candidate in candidates:
            if candidate is not None and candidate.is_file():
                key = candidate.read_text(encoding="utf-8").strip()
                if key:
                    return {"Authorization": f"Bearer {key}"}
        return {}


def parse_components(value: str | Iterable[str]) -> tuple[str, ...]:
    values = value.split(",") if isinstance(value, str) else list(value)
    components = tuple(item.strip() for item in values if item.strip())
    if not components or len(set(components)) != len(components):
        raise ValueError("components must be a non-empty, unique comma-separated list")
    unknown = set(components) - set(COMPONENTS)
    if unknown:
        raise ValueError(f"unknown components: {', '.join(sorted(unknown))}")
    return components


def load_json(path: Path, default: object = None) -> object:
    if not path.exists():
        return default
    return json.loads(path.read_text(encoding="utf-8"))


def default_unit_install_dir() -> Path:
    override = os.environ.get("FREEROUTER_UNIT_INSTALL_DIR")
    return Path(override) if override else live_unit_dir()


def live_unit_dir() -> Path:
    """The only directory whose units the live user manager actually reads."""
    return Path.home() / ".config/systemd/user"


def is_live_install_dir(path: Path) -> bool:
    try:
        return Path(path).resolve() == live_unit_dir().resolve()
    except OSError:
        return False


def live_systemd_enabled(flag: bool | None = None) -> bool:
    """Return the tool's anti-footgun switch, never a human authorization.

    Only an explicit boolean enables the live path. The old environment switch
    was agent-forgeable and is deliberately no longer accepted.
    """
    return flag is True


def is_protected_root(path: Path) -> bool:
    """Whether *path* is, or is contained by, a production service root."""
    try:
        resolved = Path(path).resolve()
        return any(resolved == root or root in resolved.parents for root in PROTECTED_ROOTS)
    except OSError:
        return False


def require_production_opt_in(root: Path, live: bool, operation: str) -> None:
    """Fail closed before any filesystem write beneath a production root.

    This flag is only a second interlock. Human authorization must happen in a
    separate, non-agent session; a CLI flag or environment variable is not proof
    of such authorization.
    """
    if is_protected_root(root) and not live:
        raise RuntimeError(
            f"sandbox mode: refusing production filesystem writes for {operation}: "
            f"{root}; use a temporary --root for rehearsal. Production changes "
            "require both the explicit live interlock and a separate human-run session"
        )
