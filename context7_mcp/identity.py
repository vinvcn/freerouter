from __future__ import annotations

import hashlib
import hmac
import json
import os
import secrets
from collections.abc import Mapping
from pathlib import Path
from typing import Any

CACHE_GENERATION = "context7-mcp-result-v1"
CACHEABLE_TOOLS = frozenset({"resolve-library-id", "query-docs"})


def canonical_json(value: Any) -> str:
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    )


def cache_key(
    secret: bytes,
    *,
    endpoint: str,
    principal: str,
    tool_name: str,
    arguments: Mapping[str, Any],
) -> str:
    identity = {
        "generation": CACHE_GENERATION,
        "endpoint": endpoint,
        "principal": principal,
        "tool_name": tool_name,
        "arguments": arguments,
    }
    return hmac.new(secret, canonical_json(identity).encode(), hashlib.sha256).hexdigest()


def principal_id(secret: bytes, credential: str | None) -> str:
    # A keyed hash avoids turning anonymous/low-entropy identifiers into dictionary
    # targets. Credential rotation intentionally creates a new cache namespace.
    return hmac.new(
        secret, (credential or "anonymous").encode(), hashlib.sha256
    ).hexdigest()


def content_hash(result: Mapping[str, Any]) -> str:
    # Only model-visible result data participates. Transport/session metadata,
    # tasks and proxy-generated stale notices must not create false revisions.
    content = {
        key: result[key]
        for key in ("content", "structuredContent", "isError")
        if key in result
    }
    digest = hashlib.sha256(canonical_json(content).encode()).hexdigest()
    return f"sha256:{digest}"


def load_or_create_secret(path: Path) -> bytes:
    path = path.expanduser()
    try:
        path.parent.mkdir(mode=0o700, parents=True)
    except FileExistsError:
        pass
    else:
        path.parent.chmod(0o700)
    try:
        value = path.read_text(encoding="ascii").strip()
    except FileNotFoundError:
        value = secrets.token_hex(32)
        temporary = path.with_name(f".{path.name}.{os.getpid()}.{secrets.token_hex(6)}.tmp")
        try:
            descriptor = os.open(
                temporary,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL,
                0o600,
            )
            with os.fdopen(descriptor, "w", encoding="ascii") as handle:
                handle.write(value + "\n")
                handle.flush()
                os.fsync(handle.fileno())
            try:
                os.link(temporary, path)
            except FileExistsError:
                value = path.read_text(encoding="ascii").strip()
        finally:
            try:
                temporary.unlink()
            except FileNotFoundError:
                pass
    path.chmod(0o600)
    if len(value) != 64:
        raise ValueError(f"invalid cache HMAC secret in {path}")
    try:
        return bytes.fromhex(value)
    except ValueError as exc:
        raise ValueError(f"invalid cache HMAC secret in {path}") from exc
