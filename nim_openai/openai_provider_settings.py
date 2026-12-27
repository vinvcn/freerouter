"""Dashboard-managed settings for the OpenAI ChatGPT OAuth provider.

Catalog entries, per-model enablement, aliases and the provider's independent
resource limits live in one JSON file written with mode 0600. Credentials are
stored separately and never appear in snapshots.
"""

from __future__ import annotations

import json
import os
import tempfile
import time
from pathlib import Path
from typing import Any

from .errors import OpenAIError

OPENAI_PREFIX = "openai/"
CAPABILITIES = (
    "streaming",
    "multi_turn",
    "images",
    "tools",
    "structured_output",
    "reasoning",
)
# Unknown models are treated conservatively: only streamed multi-turn text is
# assumed until the catalog carries explicit capability metadata.
DEFAULT_CAPABILITIES = {
    name: name in {"streaming", "multi_turn"} for name in CAPABILITIES
}
DEFAULT_LIMITS: dict[str, Any] = {
    "max_concurrency": 2,
    "queue_max": 64,
    "queue_wait_s": 300.0,
    "rpm": 60,
    "tpm": 0,
    "connect_timeout_s": 15.0,
    "read_timeout_s": 300.0,
    "total_timeout_s": 600.0,
    "refresh_timeout_s": 15.0,
    "auto_sync_interval_s": 21600,
    "proxy_url": "http://127.0.0.1:7897",
}

_INT_LIMITS = {
    "max_concurrency": (1, 100),
    "queue_max": (0, 1000),
    "rpm": (0, 100000),
    "tpm": (0, 100000000),
    "auto_sync_interval_s": (0, 604800),
}
_FLOAT_LIMITS = {
    "queue_wait_s": (0.0, 3600.0),
    "connect_timeout_s": (1.0, 120.0),
    "read_timeout_s": (1.0, 3600.0),
    "total_timeout_s": (1.0, 7200.0),
    "refresh_timeout_s": (1.0, 120.0),
}


def _error(
    message: str, status: int = 400, code: str = "invalid_settings",
) -> OpenAIError:
    return OpenAIError(
        message,
        status_code=status,
        error_type="invalid_request_error" if status < 500 else "server_error",
        code=code,
    )


def _sync_error(message: str, status: int = 502) -> OpenAIError:
    return _error(message, status, "catalog_sync_failed")


def public_model(model_id: str) -> str:
    return f"{OPENAI_PREFIX}{model_id}"


def normalize_model_id(value: Any) -> str:
    if not isinstance(value, str):
        raise _error("model must be a string")
    model_id = value.strip()
    if model_id.startswith(OPENAI_PREFIX):
        model_id = model_id[len(OPENAI_PREFIX):]
    if (
        not model_id or len(model_id) > 200 or "@" in model_id
        or any(char.isspace() or ord(char) < 33 or ord(char) == 127 for char in model_id)
    ):
        raise _error("invalid model id")
    return model_id


def _parse_alias(value: Any) -> str:
    if not isinstance(value, str):
        raise _error("alias must be a string")
    alias = value.strip()
    if alias.startswith(OPENAI_PREFIX):
        alias = alias[len(OPENAI_PREFIX):]
    if (
        not alias or len(alias) > 200 or "@" in alias
        or any(char.isspace() or ord(char) < 33 or ord(char) == 127 for char in alias)
    ):
        raise _error("invalid alias")
    return alias


def _parse_capabilities(value: Any) -> dict[str, bool]:
    caps = dict(DEFAULT_CAPABILITIES)
    if value is None:
        return caps
    if not isinstance(value, dict):
        raise ValueError("capabilities must be an object")
    for name in CAPABILITIES:
        if name in value:
            flag = value[name]
            if not isinstance(flag, bool):
                raise ValueError(f"capability {name} must be a boolean")
            caps[name] = flag
    return caps


def _parse_limit_value(field: str, value: Any) -> Any:
    if field == "proxy_url":
        if not isinstance(value, str):
            raise _error("proxy_url must be a string")
        url = value.strip()
        if not url or len(url) > 300 or any(char.isspace() for char in url):
            raise _error("proxy_url must be a non-empty URL")
        if not (url.startswith("http://") or url.startswith("https://")):
            raise _error("proxy_url must start with http:// or https://")
        if "@" in url:
            raise _error("proxy_url must not contain credentials")
        return url
    if field in _INT_LIMITS:
        low, high = _INT_LIMITS[field]
        if isinstance(value, bool) or not isinstance(value, int):
            raise _error(f"{field} must be an integer")
        if not low <= value <= high:
            raise _error(f"{field} must be between {low} and {high}")
        return value
    if field in _FLOAT_LIMITS:
        low, high = _FLOAT_LIMITS[field]
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise _error(f"{field} must be a number")
        number = float(value)
        if not low <= number <= high:
            raise _error(f"{field} must be between {low} and {high}")
        return number
    raise _error(f"unknown limit: {field}")


def catalog_from_entries(value: Any) -> dict[str, dict[str, Any]]:
    """Validate a catalog array and return id -> metadata."""
    if not isinstance(value, list) or not value:
        raise ValueError("catalog must be a non-empty list")
    catalog: dict[str, dict[str, Any]] = {}
    for entry in value:
        if not isinstance(entry, dict):
            raise ValueError("catalog entries must be objects")
        model_id = normalize_model_id(entry.get("id"))
        if model_id in catalog:
            raise ValueError("catalog contains duplicate model ids")
        name = entry.get("name") or model_id
        if not isinstance(name, str) or not name.strip() or len(name) > 200:
            raise ValueError("catalog model name is invalid")
        context = entry.get("context")
        output = entry.get("output")
        for field, limit in (("context", context), ("output", output)):
            if limit is not None and (
                isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0
            ):
                raise ValueError(f"{field} must be a positive integer or null")
        capabilities = _parse_capabilities(entry.get("capabilities"))
        catalog[model_id] = {
            "id": model_id,
            "name": name.strip(),
            "context": context,
            "output": output,
            "capabilities": capabilities,
        }
    return catalog


def catalog_from_upstream(payload: Any) -> dict[str, dict[str, Any]]:
    """Parse a model catalog returned by the authenticated ChatGPT backend."""
    if not isinstance(payload, dict):
        raise _sync_error("OpenAI returned an invalid model catalog")
    raw = payload.get("data")
    if not isinstance(raw, list):
        raw = payload.get("models")
    if not isinstance(raw, list):
        raise _sync_error("OpenAI returned an invalid model catalog")
    entries: list[dict[str, Any]] = []
    for item in raw:
        if not isinstance(item, dict):
            continue
        raw_id = item.get("id") or item.get("slug") or item.get("model")
        try:
            model_id = normalize_model_id(raw_id)
        except OpenAIError:
            continue
        limit = item.get("limit") if isinstance(item.get("limit"), dict) else {}
        context = item.get(
            "context",
            item.get("context_window", limit.get("context", item.get("max_context_window"))),
        )
        output = item.get("output", item.get("max_output_tokens", limit.get("output")))
        entry: dict[str, Any] = {
            "id": model_id,
            "name": item.get("display_name") or item.get("name") or model_id,
            "context": context if isinstance(context, int) and not isinstance(context, bool) else None,
            "output": output if isinstance(output, int) and not isinstance(output, bool) else None,
        }
        capabilities: dict[str, bool] = {}
        explicit = item.get("capabilities")
        if isinstance(explicit, dict):
            for name in CAPABILITIES:
                if isinstance(explicit.get(name), bool):
                    capabilities[name] = explicit[name]
        # The ChatGPT Codex model catalog exposes capability facts in its own
        # fields (input modalities, tool mode, reasoning levels). Only derive
        # what those fields state explicitly; anything unmentioned stays on
        # the conservative default (streaming + multi_turn only).
        modalities = item.get("input_modalities")
        if isinstance(modalities, list):
            capabilities.setdefault("images", "image" in modalities)
        if "tool_mode" in item or "supports_parallel_tool_calls" in item:
            capabilities.setdefault(
                "tools",
                bool(item.get("tool_mode")) or item.get("supports_parallel_tool_calls") is True,
            )
        levels = item.get("supported_reasoning_levels")
        if isinstance(levels, list) or isinstance(item.get("default_reasoning_level"), str):
            capabilities.setdefault(
                "reasoning",
                bool(levels) or isinstance(item.get("default_reasoning_level"), str),
            )
        if capabilities:
            entry["capabilities"] = capabilities
        entries.append(entry)
    if not entries:
        raise _sync_error("OpenAI returned an empty model catalog")
    try:
        return catalog_from_entries(entries)
    except (ValueError, OpenAIError, TypeError) as exc:
        raise _sync_error(f"OpenAI returned an unusable model catalog: {exc}") from exc


def atomic_write_json(path: Path, payload: Any, *, mode: int = 0o600) -> None:
    """Atomically replace *path* with mode 0600 JSON, never leaving a partial file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    encoded = (json.dumps(payload, ensure_ascii=False, indent=2) + "\n").encode()
    fd, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        os.fchmod(fd, mode)
        with os.fdopen(fd, "wb") as stream:
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        os.chmod(path, mode)
    finally:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass


class OpenAIProviderSettings:
    """Dashboard-owned OpenAI provider settings; never contains credentials."""

    def __init__(self, path: str) -> None:
        self.path = Path(path).expanduser() if path else None
        self.enabled = True
        self.catalog: dict[str, dict[str, Any]] = {}
        self.model_enabled: dict[str, bool] = {}
        self.aliases: dict[str, dict[str, Any]] = {}
        self.limits: dict[str, Any] = dict(DEFAULT_LIMITS)
        self.last_sync: dict[str, Any] | None = None
        self._load()

    def _load(self) -> None:
        if self.path is None or not self.path.exists():
            return
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
            if not isinstance(raw, dict):
                raise ValueError("configuration must be an object")
            if "enabled" in raw and not isinstance(raw["enabled"], bool):
                raise ValueError("enabled must be a boolean")
            catalog: dict[str, dict[str, Any]] = {}
            if "catalog" in raw:
                stored_catalog = raw["catalog"]
                if not isinstance(stored_catalog, list):
                    raise ValueError("catalog must be a list")
                # An empty catalog is valid before the first successful sync.
                if stored_catalog:
                    catalog = catalog_from_entries(stored_catalog)
            model_enabled: dict[str, bool] = {}
            stored_enabled = raw.get("model_enabled", {})
            if not isinstance(stored_enabled, dict):
                raise ValueError("model_enabled must be an object")
            for model_id, flag in stored_enabled.items():
                normalized = normalize_model_id(model_id)
                if not isinstance(flag, bool):
                    raise ValueError("model enable flags must be booleans")
                model_enabled[normalized] = flag
            aliases: dict[str, dict[str, Any]] = {}
            stored_aliases = raw.get("aliases", {})
            if not isinstance(stored_aliases, dict):
                raise ValueError("aliases must be an object")
            for raw_alias, value in stored_aliases.items():
                alias = _parse_alias(raw_alias)
                if not isinstance(value, dict) or not isinstance(value.get("enabled"), bool):
                    raise ValueError("alias entries must contain enabled")
                target = normalize_model_id(value.get("target"))
                if alias in catalog:
                    raise ValueError("alias conflicts with a model id")
                aliases[alias] = {"target": target, "enabled": value["enabled"]}
            limits = dict(DEFAULT_LIMITS)
            stored_limits = raw.get("limits", {})
            if not isinstance(stored_limits, dict):
                raise ValueError("limits must be an object")
            for field, value in stored_limits.items():
                if field not in DEFAULT_LIMITS:
                    raise ValueError(f"unknown limit: {field}")
                limits[field] = _parse_limit_value(field, value)
            last_sync = raw.get("last_sync")
            if last_sync is not None and not isinstance(last_sync, dict):
                raise ValueError("last_sync must be an object or null")
            self.enabled = raw.get("enabled", True)
            self.catalog = catalog
            self.model_enabled = {
                model_id: model_enabled.get(model_id, True)
                for model_id in catalog
            }
            self.aliases = aliases
            self.limits = limits
            self.last_sync = last_sync
        except (OSError, ValueError, TypeError, OpenAIError) as exc:
            raise RuntimeError(
                f"cannot load OpenAI provider settings from {self.path}; "
                "fix or remove the dashboard configuration file"
            ) from exc

    def model_is_enabled(self, model_id: str) -> bool:
        return bool(self.model_enabled.get(model_id, False))

    def enabled_models(self) -> list[tuple[str, str]]:
        """Return (public_id, upstream_model_id) for all currently enabled routes."""
        if not self.enabled:
            return []
        result = [
            (public_model(model_id), model_id)
            for model_id in sorted(self.catalog)
            if self.model_is_enabled(model_id)
        ]
        for alias in sorted(self.aliases):
            entry = self.aliases[alias]
            target = entry["target"]
            if (
                entry["enabled"]
                and target in self.catalog
                and self.model_is_enabled(target)
            ):
                result.append((public_model(alias), target))
        return result

    def resolve(self, model: str) -> str:
        """Resolve a public model or alias to its upstream model id."""
        if not isinstance(model, str) or not model.startswith(OPENAI_PREFIX):
            raise _error(
                f"The model `{model}` does not exist.", 404, "model_not_found",
            )
        if not self.enabled or "@" in model:
            raise _error(
                f"The model `{model}` does not exist.", 404, "model_not_found",
            )
        key = model[len(OPENAI_PREFIX):]
        if not key:
            raise _error(
                f"The model `{model}` does not exist.", 404, "model_not_found",
            )
        if key in self.catalog:
            if not self.model_is_enabled(key):
                raise _error(
                    f"The model `{model}` does not exist.", 404, "model_not_found",
                )
            return key
        if key in self.aliases:
            entry = self.aliases[key]
            if not entry["enabled"]:
                raise _error(
                    f"The model `{model}` does not exist.", 404, "model_not_found",
                )
            target = entry["target"]
            if target not in self.catalog or not self.model_is_enabled(target):
                raise _error(
                    f"Alias `{model}` target model is unavailable.",
                    503,
                    "alias_target_unavailable",
                )
            return target
        raise _error(
            f"The model `{model}` does not exist.", 404, "model_not_found",
        )

    def snapshot(self) -> dict[str, Any]:
        return {
            "enabled": self.enabled,
            "models": [
                {
                    **dict(self.catalog[model_id]),
                    "public_id": public_model(model_id),
                    "enabled": self.model_is_enabled(model_id),
                }
                for model_id in sorted(self.catalog)
            ],
            "aliases": [
                {
                    "alias": alias,
                    "public_id": public_model(alias),
                    "target": entry["target"],
                    "target_public_id": public_model(entry["target"]),
                    "enabled": entry["enabled"],
                    "target_available": (
                        entry["target"] in self.catalog
                        and self.model_is_enabled(entry["target"])
                    ),
                    "error": (
                        None
                        if entry["target"] in self.catalog
                        and self.model_is_enabled(entry["target"])
                        else "target model is unavailable"
                    ),
                }
                for alias, entry in sorted(self.aliases.items())
            ],
            "limits": dict(self.limits),
            "last_sync": dict(self.last_sync) if self.last_sync else None,
            "persistent": self.path is not None,
        }

    def _state(self) -> tuple[Any, ...]:
        return (
            self.enabled,
            {key: dict(value) for key, value in self.catalog.items()},
            dict(self.model_enabled),
            {key: dict(value) for key, value in self.aliases.items()},
            dict(self.limits),
            dict(self.last_sync) if self.last_sync else None,
        )

    def _restore(self, state: tuple[Any, ...]) -> None:
        (
            self.enabled, self.catalog, self.model_enabled,
            self.aliases, self.limits, self.last_sync,
        ) = state

    def save(self) -> None:
        if self.path is None:
            return
        payload = {
            "version": 1,
            "enabled": self.enabled,
            "catalog": [
                {
                    "id": meta["id"],
                    "name": meta["name"],
                    "context": meta["context"],
                    "output": meta["output"],
                    "capabilities": dict(meta["capabilities"]),
                }
                for meta in self.catalog.values()
            ],
            "model_enabled": dict(self.model_enabled),
            "aliases": {
                alias: {"target": entry["target"], "enabled": entry["enabled"]}
                for alias, entry in self.aliases.items()
            },
            "limits": dict(self.limits),
            "last_sync": self.last_sync,
        }
        atomic_write_json(self.path, payload)

    def update(self, payload: dict[str, Any]) -> None:
        action = payload.get("action")
        before = self._state()
        try:
            if action == "set_enabled":
                enabled = payload.get("enabled")
                if not isinstance(enabled, bool):
                    raise _error("enabled must be a boolean")
                self.enabled = enabled
            elif action == "set_model_enabled":
                model_id = normalize_model_id(payload.get("model"))
                if model_id not in self.catalog:
                    raise _error(
                        f"The model `{public_model(model_id)}` does not exist.",
                        404,
                        "model_not_found",
                    )
                enabled = payload.get("enabled")
                if not isinstance(enabled, bool):
                    raise _error("enabled must be a boolean")
                self.model_enabled[model_id] = enabled
            elif action == "add_alias":
                alias = _parse_alias(payload.get("alias"))
                target = normalize_model_id(payload.get("target"))
                if alias in self.catalog:
                    raise _error(
                        "alias conflicts with an existing model id",
                        409,
                        "alias_conflict",
                    )
                if alias in self.aliases:
                    raise _error("alias already exists", 409, "alias_exists")
                if target not in self.catalog:
                    raise _error(
                        f"The model `{public_model(target)}` does not exist.",
                        404,
                        "model_not_found",
                    )
                self.aliases[alias] = {"target": target, "enabled": True}
            elif action == "delete_alias":
                alias = _parse_alias(payload.get("alias"))
                if alias not in self.aliases:
                    raise _error("alias does not exist", 404, "alias_not_found")
                del self.aliases[alias]
            elif action == "set_alias_enabled":
                alias = _parse_alias(payload.get("alias"))
                if alias not in self.aliases:
                    raise _error("alias does not exist", 404, "alias_not_found")
                enabled = payload.get("enabled")
                if not isinstance(enabled, bool):
                    raise _error("enabled must be a boolean")
                self.aliases[alias]["enabled"] = enabled
            elif action == "update_limits":
                limits = payload.get("limits")
                if not isinstance(limits, dict) or not limits:
                    raise _error("limits must be a non-empty object")
                updated = dict(self.limits)
                for field, value in limits.items():
                    if field not in DEFAULT_LIMITS:
                        raise _error(f"unknown limit: {field}")
                    updated[field] = _parse_limit_value(field, value)
                self.limits = updated
            elif action == "set_model_capabilities":
                model_id = normalize_model_id(payload.get("model"))
                if model_id not in self.catalog:
                    raise _error(
                        f"The model `{public_model(model_id)}` does not exist.",
                        404,
                        "model_not_found",
                    )
                capabilities = payload.get("capabilities")
                if not isinstance(capabilities, dict) or not capabilities:
                    raise _error("capabilities must be a non-empty object")
                updated_caps = dict(self.catalog[model_id]["capabilities"])
                for name, value in capabilities.items():
                    if name not in CAPABILITIES:
                        raise _error(f"unknown capability: {name}")
                    if not isinstance(value, bool):
                        raise _error(f"capability {name} must be a boolean")
                    updated_caps[name] = value
                self.catalog[model_id] = {
                    **self.catalog[model_id], "capabilities": updated_caps,
                }
            else:
                raise _error("unknown settings action")
            self.save()
        except Exception:
            self._restore(before)
            raise

    def sync_catalog(self, catalog: dict[str, dict[str, Any]]) -> list[str]:
        """Persist a refreshed catalog, retaining enablement for known ids."""
        if not catalog:
            raise _sync_error("refusing to replace the catalog with an empty list")
        before = self._state()
        removed = [model_id for model_id in self.catalog if model_id not in catalog]
        try:
            self.catalog = {key: dict(value) for key, value in catalog.items()}
            self.model_enabled = {
                model_id: self.model_enabled.get(model_id, True)
                for model_id in self.catalog
            }
            self.last_sync = {
                "ts": time.time(),
                "ok": True,
                "error": None,
                "catalog_count": len(self.catalog),
            }
            self.save()
        except Exception:
            self._restore(before)
            raise
        return removed

    def record_sync_error(self, message: str) -> None:
        """Keep the previous catalog and persist the latest sync failure."""
        before = self._state()
        try:
            self.last_sync = {
                "ts": time.time(),
                "ok": False,
                "error": message[:500],
                "catalog_count": len(self.catalog),
            }
            self.save()
        except Exception:
            self._restore(before)
            raise
