"""Shared validation and read-only inspection helpers."""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path, PurePosixPath
import re
from typing import Iterable
from urllib.parse import urlsplit, urlunsplit

RELEASE_ID = re.compile(r"[0-9]{8}T[0-9]{6}Z-[0-9a-f]{40}\Z")


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def validate_release_id(release_id: str) -> str:
    if not RELEASE_ID.fullmatch(release_id):
        raise ValueError("release id must be <UTC timestamp>-<full lowercase commit>")
    return release_id


def safe_relative(path: str) -> PurePosixPath:
    result = PurePosixPath(path)
    if result.is_absolute() or ".." in result.parts or not result.parts:
        raise ValueError(f"unsafe relative path: {path}")
    return result


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def read_manifest(path: Path) -> dict[str, str]:
    result: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line:
            continue
        digest, separator, name = line.partition("  ")
        if not separator or not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise ValueError(f"invalid SHA256SUMS line: {line!r}")
        safe_relative(name)
        if name in result:
            raise ValueError(f"duplicate manifest path: {name}")
        result[name] = digest
    return result


def release_files(release: Path) -> list[str]:
    result = []
    for path in release.rglob("*"):
        relative = path.relative_to(release).as_posix()
        if relative == ".venv" or relative.startswith(".venv/"):
            # Rebuilt per release and excluded from the manifest; its internal
            # relative symlinks (bin/python, lib64) are expected.
            continue
        if "__pycache__" in relative.split("/") or relative.endswith((".pyc", ".pyo")):
            # Interpreters may write bytecode caches while rendering units;
            # they are generated artifacts, not release source content.
            continue
        if path.is_symlink():
            raise ValueError(f"release contains an unexpected symlink: {path}")
        if not path.is_file():
            continue
        if relative == "SHA256SUMS":
            continue
        result.append(relative)
    return sorted(result)


def read_current(link: Path) -> dict:
    if link.is_symlink():
        target = link.readlink().as_posix()
        release_id = link.resolve().name if link.exists() else None
        return {
            "target": target,
            "release_id": release_id,
            "actual": "ok" if release_id else "unknown",
        }
    return {
        "target": None,
        "release_id": None,
        "actual": "unknown" if link.exists() else "absent",
    }


def flatten_ports(value: object, prefix: str = "") -> list[tuple[str, int]]:
    result: list[tuple[str, int]] = []
    if isinstance(value, dict):
        for name, child in value.items():
            result.extend(flatten_ports(child, f"{prefix}.{name}" if prefix else name))
    elif isinstance(value, list):
        for index, child in enumerate(value):
            result.extend(flatten_ports(child, f"{prefix}[{index}]"))
    else:
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(f"port {prefix} must be an integer")
        result.append((prefix, value))
    return result


def configured_ports(config: dict, components: Iterable[str]) -> dict[str, list[dict]]:
    result = {}
    for component in components:
        result[component] = [
            {"name": name, "port": port}
            for name, port in flatten_ports(config["components"][component]["ports"])
        ]
    return result


def validate_port_policy(config: dict, components: Iterable[str]) -> list[str]:
    errors: list[str] = []
    lower, upper = config["policy"]["production_port_range"]
    pool_lower, pool_upper = config["policy"]["forbidden_worktree_pool"]
    reserved = set(config["policy"]["reserved_out_of_band"])
    seen: dict[int, str] = {}
    for component, ports in configured_ports(config, components).items():
        for item in ports:
            name = f"{component}.{item['name']}"
            port = item["port"]
            if not lower <= port <= upper:
                errors.append(f"{name}: port {port} outside {lower}-{upper}")
            if pool_lower <= port <= pool_upper:
                errors.append(f"{name}: port {port} belongs to the worktree pool")
            if port in reserved:
                errors.append(f"{name}: port {port} is reserved out of band")
            if port in seen:
                errors.append(f"{name}: port {port} duplicates {seen[port]}")
            else:
                seen[port] = name
    return errors


def sanitize_repository(url: str) -> str:
    """Avoid persisting credentials accidentally embedded in a git remote URL."""
    if "://" not in url:
        return url
    parts = urlsplit(url)
    hostname = parts.hostname or ""
    if ":" in hostname and not hostname.startswith("["):
        hostname = f"[{hostname}]"
    if parts.port:
        hostname = f"{hostname}:{parts.port}"
    return urlunsplit((parts.scheme, hostname, parts.path, "", ""))


def atomic_json_snapshot(value: object) -> str:
    return json.dumps(value, indent=2, sort_keys=True)
