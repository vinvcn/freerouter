#!/usr/bin/env python3
"""Derive the two unified runtime configs without duplicating their validation.

Called by migrate-production-data.sh. Only explicit absolute paths are accepted;
existing destinations are never overwritten. The shell owns all data copying.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

from freerouter_release.config import DeploymentConfig
from freerouter_release.util import validate_port_policy
from nim_openai.lifecycle_runtime import load_config


def read_json(path: Path) -> dict:
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise ValueError(f"configuration must be a JSON object: {path}")
    return value


def write_private_new(path: Path, value: dict) -> None:
    if path.exists() or path.is_symlink():
        raise FileExistsError(f"refusing to overwrite existing configuration: {path}")
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    # Exclusive creation prevents an accidental second migration from replacing
    # an operator's configuration. No secret content is printed.
    with path.open("x", encoding="utf-8") as handle:
        os.chmod(path, 0o600)
        json.dump(value, handle, indent=2, ensure_ascii=False)
        handle.write("\n")


def prepare(root: Path, legacy_text: Path, release: Path, destination: Path) -> dict:
    for path in (root, legacy_text, release, destination):
        if not path.is_absolute():
            raise ValueError(f"configuration paths must be absolute: {path}")
    if destination.is_symlink():
        raise FileExistsError(f"refusing to use a symlink config directory: {destination}")

    deployment = read_json(release / "config/deployment.example.json")
    deployment["root"] = str(root)
    deployment_path = destination / "deployment.json"
    # Materialize once with exclusive creation, then use the release authority
    # itself as the final structural acceptance gate.
    write_private_new(deployment_path, deployment)
    DeploymentConfig.load(root, deployment_path)
    validate_port_policy(deployment, ("text", "images", "monitor"))

    lifecycle_source = legacy_text / "lifecycle.json"
    source = lifecycle_source if lifecycle_source.is_file() else release / "config/lifecycle.example.json"
    lifecycle = read_json(source)
    current = root / "current/text"
    lifecycle.update({
        "runtime": "systemd",
        "data_root": str(root / "state/text"),
        "runtime_root": str(root / "runtime/text"),
        "repo_root": str(current),
        "unit_release_root": str(current),
        "unit_logs_root": str(root / "logs"),
        "unit_python": str(current / ".venv/bin/python"),
        "router_url": f"http://127.0.0.1:{deployment['components']['text']['ports']['router']}",
        "control_host": "127.0.0.1",
        "control_port": deployment["components"]["text"]["ports"]["lifecycle"],
    })
    text_ports = deployment["components"]["text"]["ports"]
    by_node = {node["id"]: node for node in lifecycle.get("nodes") or []}
    if set(by_node) != set(text_ports["cdp"]) or set(by_node) != set(text_ports["proxy"]):
        raise ValueError("lifecycle nodes do not match the frozen deployment port matrix")
    for node_id, node in by_node.items():
        node["cdp_port"] = text_ports["cdp"][node_id]
        node["proxy"] = f"http://127.0.0.1:{text_ports['proxy'][node_id]}"
    models = {model["public_id"]: model for model in lifecycle.get("models") or []}
    if set(models) != set(text_ports["wrappers"]):
        raise ValueError("lifecycle models do not match the frozen deployment port matrix")
    for public_id, model in models.items():
        if set(model.get("ports") or {}) != set(by_node):
            raise ValueError(f"lifecycle model node coverage differs from deployment: {public_id}")
        model["ports"] = dict(text_ports["wrappers"][public_id])
    lifecycle_path = destination / "lifecycle.json"
    write_private_new(lifecycle_path, lifecycle)
    parsed = load_config(lifecycle_path)
    if parsed.data_root != root / "state/text" or parsed.runtime_root != root / "runtime/text":
        raise RuntimeError("migrated lifecycle roots failed validation")
    return {
        "deployment": str(deployment_path),
        "lifecycle": str(lifecycle_path),
        "lifecycle_source": "legacy" if lifecycle_source.is_file() else "frozen-example",
        "nodes": len(by_node),
        "models": len(models),
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--legacy-text", type=Path, required=True)
    parser.add_argument("--release", type=Path, required=True)
    parser.add_argument("--destination", type=Path, required=True)
    args = parser.parse_args()
    result = prepare(args.root, args.legacy_text, args.release, args.destination)
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
