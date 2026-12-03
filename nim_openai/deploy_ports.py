"""Single source of truth for FreeRouter deployment paths and ports.

The frozen deployment JSON is data; this module is the only code that reads it.
It deliberately uses only the standard library so shell launchers can query it
before the Python application environment is activated.
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterable
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CONFIG_PATH = ROOT / "config" / "deployment.example.json"
CONFIG_ENV = "FREEROUTER_DEPLOYMENT_CONFIG"
DEFAULT_NODE = "ph01"
DEFAULT_MODEL = "playground/moonshotai/kimi-k3.1-pro"


def config_path() -> Path:
    """Return the explicit deployment config, or the frozen repository default."""
    configured = os.environ.get(CONFIG_ENV)
    return Path(configured).expanduser() if configured else DEFAULT_CONFIG_PATH


def load_deployment(path: str | Path | None = None) -> dict[str, Any]:
    """Load and minimally validate one deployment JSON document."""
    source = Path(path).expanduser() if path is not None else config_path()
    with source.open(encoding="utf-8") as handle:
        document = json.load(handle)
    if not isinstance(document, dict):
        raise RuntimeError(f"deployment config must be a JSON object: {source}")
    components = document.get("components")
    if not isinstance(components, dict):
        raise RuntimeError(f"deployment config has no components object: {source}")
    return document


def _component(name: str, deployment: dict[str, Any] | None = None) -> dict[str, Any]:
    document = deployment if deployment is not None else load_deployment()
    component = document["components"].get(name)
    if not isinstance(component, dict):
        raise RuntimeError(f"deployment config has no {name!r} component")
    return component


def _ports(name: str, deployment: dict[str, Any] | None = None) -> dict[str, Any]:
    ports = _component(name, deployment).get("ports")
    if not isinstance(ports, dict):
        raise RuntimeError(f"deployment component {name!r} has no ports object")
    return ports


def _node_port(
    mapping: dict[str, Any], node: str, *, description: str
) -> int:
    port = mapping.get(node)
    if not isinstance(port, int) or isinstance(port, bool):
        raise RuntimeError(f"deployment has no integer {description} for {node!r}")
    return port


def text_ports(deployment: dict[str, Any] | None = None) -> dict[str, Any]:
    """Return the complete text component port mapping."""
    return _ports("text", deployment)


def text_port(name: str, deployment: dict[str, Any] | None = None) -> int:
    """Return a scalar text port such as dashboard, router, or lifecycle."""
    port = text_ports(deployment).get(name)
    if not isinstance(port, int) or isinstance(port, bool):
        raise RuntimeError(f"deployment text port {name!r} is not an integer")
    return port


def text_cdp_ports(deployment: dict[str, Any] | None = None) -> dict[str, int]:
    """Return node -> Chrome DevTools port for text Playground nodes."""
    mapping = text_ports(deployment).get("cdp")
    if not isinstance(mapping, dict):
        raise RuntimeError("deployment text cdp mapping is missing")
    return {str(node): int(port) for node, port in mapping.items()}


def text_proxy_ports(deployment: dict[str, Any] | None = None) -> dict[str, int]:
    """Return node -> dedicated egress proxy port for text Playground nodes."""
    mapping = text_ports(deployment).get("proxy")
    if not isinstance(mapping, dict):
        raise RuntimeError("deployment text proxy mapping is missing")
    return {str(node): int(port) for node, port in mapping.items()}


def text_cdp_port(
    node: str = DEFAULT_NODE, deployment: dict[str, Any] | None = None
) -> int:
    return _node_port(text_cdp_ports(deployment), node, description="CDP port")


def text_proxy_port(
    node: str = DEFAULT_NODE, deployment: dict[str, Any] | None = None
) -> int:
    return _node_port(text_proxy_ports(deployment), node, description="proxy port")


def text_proxy_url(
    node: str = DEFAULT_NODE, deployment: dict[str, Any] | None = None
) -> str:
    return f"http://127.0.0.1:{text_proxy_port(node, deployment)}"


def text_wrapper_ports(
    model: str = DEFAULT_MODEL, deployment: dict[str, Any] | None = None
) -> dict[str, int]:
    """Return node -> wrapper port for one public Playground model."""
    wrappers = text_ports(deployment).get("wrappers")
    if not isinstance(wrappers, dict) or not isinstance(wrappers.get(model), dict):
        raise RuntimeError(f"deployment has no wrapper mapping for {model!r}")
    return {str(node): int(port) for node, port in wrappers[model].items()}


def text_wrapper_port(
    node: str = DEFAULT_NODE,
    model: str = DEFAULT_MODEL,
    deployment: dict[str, Any] | None = None,
) -> int:
    return _node_port(
        text_wrapper_ports(model, deployment), node, description="wrapper port"
    )


def image_port_base(deployment: dict[str, Any] | None = None) -> int:
    """Return the Images frontend/base port (8300 in production)."""
    base = _component("images", deployment).get("port_base")
    if not isinstance(base, int) or isinstance(base, bool):
        raise RuntimeError("deployment images port_base is not an integer")
    return base


def image_ports(deployment: dict[str, Any] | None = None) -> dict[str, int]:
    """Return all explicitly allocated Images ports."""
    return {str(name): int(port) for name, port in _ports("images", deployment).items()}


def monitor_ports(deployment: dict[str, Any] | None = None) -> dict[str, Any]:
    """Return the disabled monitor's reserved dashboard/API/proxy/CDP ports."""
    return _ports("monitor", deployment)


def monitor_dashboard_url(deployment: dict[str, Any] | None = None) -> str:
    return f"http://127.0.0.1:{monitor_ports(deployment)['dashboard']}"


def _policy(deployment: dict[str, Any] | None = None) -> dict[str, Any]:
    document = deployment if deployment is not None else load_deployment()
    policy = document.get("policy")
    if not isinstance(policy, dict):
        raise RuntimeError("deployment config has no port policy")
    return policy


def validate_production_port(
    port: int,
    *,
    allow_nonproduction: bool = False,
    deployment: dict[str, Any] | None = None,
) -> int:
    """Validate one production allocation and return it unchanged.

    Worktree/rehearsal ports are rejected by default. They require the explicit
    ``allow_nonproduction=True`` escape hatch, which is intended for tests and
    isolated rehearsals only. Basic TCP range validation applies in both modes.
    """
    if not isinstance(port, int) or isinstance(port, bool) or not 1 <= port <= 65535:
        raise ValueError(f"port must be an integer between 1 and 65535: {port!r}")
    if allow_nonproduction:
        return port
    policy = _policy(deployment)
    low, high = policy["production_port_range"]
    worktree_low, worktree_high = policy["forbidden_worktree_pool"]
    reserved = set(policy["reserved_out_of_band"])
    if not low <= port <= high:
        raise ValueError(
            f"production port {port} is outside the allowed range {low}-{high}"
        )
    if worktree_low <= port <= worktree_high:
        raise ValueError(f"worktree pool port {port} cannot be used in production")
    if port in reserved:
        raise ValueError(f"out-of-band occupied port {port} cannot be allocated")
    return port


def validate_production_ports(
    ports: Iterable[int],
    *,
    allow_nonproduction: bool = False,
    deployment: dict[str, Any] | None = None,
) -> tuple[int, ...]:
    """Validate an allocation, rejecting duplicate listeners as well."""
    validated = tuple(
        validate_production_port(
            port,
            allow_nonproduction=allow_nonproduction,
            deployment=deployment,
        )
        for port in ports
    )
    if len(set(validated)) != len(validated):
        raise ValueError("production port allocation contains duplicates")
    return validated


def validate_image_port_base(
    base: int,
    *,
    allow_nonproduction: bool = False,
    deployment: dict[str, Any] | None = None,
) -> int:
    """Validate every listener derived by Images' fixed base-relative layout."""
    if not isinstance(base, int) or isinstance(base, bool) or not 1 <= base <= 65506:
        raise ValueError("NIM_IMAGE_PORT_BASE must be between 1 and 65506")
    offsets = (0, 2, 3, 4, 5, 6, 7, 27, 29)
    validate_production_ports(
        (base + offset for offset in offsets),
        allow_nonproduction=allow_nonproduction,
        deployment=deployment,
    )
    return base
