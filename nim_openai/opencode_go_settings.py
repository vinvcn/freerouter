"""Dashboard-owned OpenCode Go configuration and compatible model catalog."""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path
from typing import Any

import httpx

from .errors import OpenAIError

OPENCODE_GO_CATALOG_URL = "https://opencode.ai/inference/go/v1/models"

# Bundled fallback entries supporting OpenAI-compatible Chat Completions.
# The dashboard can refresh and persist this catalog from OPENCODE_GO_CATALOG_URL.
OPENCODE_GO_MODEL_CATALOG: dict[str, tuple[str, int, int]] = {
    "deepseek-v4.1-flash": ("DeepSeek V4.1 Flash 1017", 1000000, 384000),
    "deepseek-v4-pro": ("DeepSeek V4 Pro", 1000000, 384000),
    "glm-5.3": ("GLM-5.3", 1000000, 131072),
    "glm-5.3-flash": ("GLM-5.3-Flash", 1000000, 131072),
    "hy3": ("Hy3", 256000, 128000),
    "hy4-preview": ("Hy4 preview", 1024000, 64000),
    "kimi-k2.7-code": ("Kimi K2.7 Code", 262144, 262144),
    "kimi-k3": ("Kimi K3", 1048576, 1048576),
    "mimo-v2.6-flash": ("MiMo-V2.6-Flash", 1048576, 131072),
    "mimo-v2.6-pro": ("MiMo-V2.6-Pro", 1048576, 131072),
    "minimax-m3.1-flash": ("MiniMax M3.1 Flash", 1000000, 512000),
    "step-5-preview": ("Step 5 Preview", 1000000, 65536),
    "beam-free": ("Beam Free", 1048576, 131072),
    "kimi-k3.1-pro": ("Kimi K3.1 Pro", 1048576, 1048576),
    "iceman-contributor-free": ("Iceman Contributor Free", 262144, 131072),
    "hy4": ("Hy4", 1048576, 65536),
    "hy4-flash-free": ("Hy4 flash Free", 1048576, 65536),
    "longcat-2.5": ("LongCat-2.5", 1000000, 262144),
    "hungerg-free": ("HungerG Free", 1000000, 65536),
}
OPENCODE_GO_MODEL_LABELS = {
    f"opencode-go/{model_id}": label
    for model_id, (label, _context, _output) in OPENCODE_GO_MODEL_CATALOG.items()
}


def public_model(model_id: str) -> str:
    return f"opencode-go/{model_id}"


def _catalog(
    catalog: dict[str, tuple[str, int, int]] | None,
) -> dict[str, tuple[str, int, int]]:
    return OPENCODE_GO_MODEL_CATALOG if catalog is None else catalog


def model_metadata(
    model_id: str, catalog: dict[str, tuple[str, int, int]] | None = None,
) -> dict[str, Any]:
    label, context, output = _catalog(catalog)[model_id]
    return {
        "id": model_id,
        "public_id": public_model(model_id),
        "name": label,
        "context": context,
        "output": output,
        "api": "chat-completions",
    }


def catalog_entries(
    catalog: dict[str, tuple[str, int, int]] | None = None,
) -> list[dict[str, Any]]:
    return [
        model_metadata(model_id, catalog)
        for model_id in _catalog(catalog)
    ]


def _error(
    message: str, status: int = 400, code: str = "invalid_settings",
) -> OpenAIError:
    return OpenAIError(
        message,
        status_code=status,
        error_type="invalid_request_error" if status < 500 else "server_error",
        code=code,
    )


def _sync_error(message: str) -> OpenAIError:
    return _error(message, 502, "catalog_sync_failed")


def _parse_model_id(value: Any) -> str:
    if not isinstance(value, str):
        raise ValueError("model id must be a string")
    model_id = value.strip().removeprefix("opencode-go/")
    if (
        not model_id or len(model_id) > 200
        or "@" in model_id or any(char.isspace() for char in model_id)
        or any(ord(char) < 33 or ord(char) == 127 for char in model_id)
    ):
        raise ValueError("invalid model id")
    return model_id


def _parse_limit(value: Any, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f"{field} must be a positive integer")
    return value


def catalog_from_entries(value: Any) -> dict[str, tuple[str, int, int]]:
    """Validate a persisted catalog array without trusting its metadata."""
    if not isinstance(value, list) or not value:
        raise ValueError("catalog must be a non-empty list")
    catalog: dict[str, tuple[str, int, int]] = {}
    for entry in value:
        if not isinstance(entry, dict):
            raise ValueError("catalog entries must be objects")
        model_id = _parse_model_id(entry.get("id"))
        name = entry.get("name")
        if not isinstance(name, str) or not name.strip() or len(name) > 200:
            raise ValueError("catalog model name is invalid")
        if model_id in catalog:
            raise ValueError("catalog contains duplicate model ids")
        catalog[model_id] = (
            name.strip(),
            _parse_limit(entry.get("context"), "context"),
            _parse_limit(entry.get("output"), "output"),
        )
    return catalog


def catalog_from_upstream(payload: Any) -> dict[str, tuple[str, int, int]]:
    """Keep Go text models; Go translates them through Chat Completions."""
    if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
        raise _sync_error("OpenCode Go returned an invalid model catalog")
    entries = []
    for entry in payload["data"]:
        if not isinstance(entry, dict) or entry.get("type") != "chat":
            continue
        limit = entry.get("limit")
        if not isinstance(limit, dict):
            continue
        model_id = entry.get("id")
        name = entry.get("name")
        try:
            entries.append({
                "id": _parse_model_id(model_id),
                "name": name,
                "context": limit.get("context"),
                "output": limit.get("output"),
            })
        except ValueError:
            continue
    try:
        return catalog_from_entries(entries)
    except ValueError as exc:
        raise _sync_error(
            f"OpenCode Go returned an unusable model catalog: {exc}"
        ) from exc


async def fetch_catalog(
    client: Any, api_key: str | None,
) -> dict[str, tuple[str, int, int]]:
    """Fetch the subscription-specific catalog without exposing its key."""
    if not api_key:
        raise _error(
            "save an API Key before syncing the OpenCode Go catalog",
            409, "api_key_required",
        )
    try:
        response = await client.get(
            OPENCODE_GO_CATALOG_URL,
            headers={"authorization": f"Bearer {api_key}"},
            timeout=20,
        )
    except (httpx.HTTPError, OSError, TimeoutError) as exc:
        raise _sync_error("cannot reach the OpenCode Go model catalog") from exc
    if response.status_code != 200:
        raise _sync_error(
            f"OpenCode Go model catalog returned HTTP {response.status_code}"
        )
    try:
        payload = response.json()
    except ValueError as exc:
        raise _sync_error("OpenCode Go returned invalid model JSON") from exc
    return catalog_from_upstream(payload)


def validate_api_key(value: Any) -> str:
    if not isinstance(value, str):
        raise _error("api_key must be a string")
    if not value or len(value) > 4096 or any(char.isspace() for char in value):
        raise _error(
            "API Key must be non-empty, at most 4096 characters, "
            "and contain no whitespace"
        )
    if any(ord(char) < 33 or ord(char) == 127 for char in value):
        raise _error("API Key contains unsupported control characters")
    return value


def normalize_model_id(
    value: Any, catalog: dict[str, tuple[str, int, int]] | None = None,
) -> str:
    if not isinstance(value, str):
        raise _error("model must be a string")
    model_id = value.removeprefix("opencode-go/")
    if model_id not in _catalog(catalog):
        raise _error(
            "model is not in the Chat Completions catalog", 404, "model_not_found"
        )
    return model_id


class OpenCodeGoSettings:
    """One persisted dashboard configuration; the API key never leaves snapshots."""

    def __init__(self, path: str) -> None:
        self.path = Path(path).expanduser() if path else None
        self.api_key: str | None = None
        self.enabled = False
        self.models: list[str] = []
        self.catalog = dict(OPENCODE_GO_MODEL_CATALOG)
        self._load()

    def _load(self) -> None:
        if self.path is None or not self.path.exists():
            return
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
            if not isinstance(raw, dict):
                raise ValueError("configuration must be an object")
            key = raw.get("api_key")
            if key is not None:
                validate_api_key(key)
            if "catalog" in raw:
                self.catalog = catalog_from_entries(raw["catalog"])
            models = raw.get("models", [])
            if not isinstance(models, list):
                raise ValueError("models must be a list")
            self.models = list(dict.fromkeys(
                normalize_model_id(item, self.catalog) for item in models
            ))
            self.api_key = key
            self.enabled = bool(raw.get("enabled", False)) and bool(key and self.models)
        except (OSError, ValueError, TypeError, OpenAIError) as exc:
            raise RuntimeError(
                f"cannot load OpenCode Go settings from {self.path}; "
                "fix or remove the dashboard configuration file"
            ) from exc

    @property
    def configured(self) -> bool:
        return bool(self.api_key and self.enabled and self.models)

    def snapshot(self) -> dict[str, Any]:
        return {
            "key_configured": bool(self.api_key),
            "enabled": self.enabled,
            "active": self.configured,
            "models": [
                model_metadata(model_id, self.catalog)
                for model_id in self.models
            ],
            "catalog": catalog_entries(self.catalog),
            "persistent": self.path is not None,
        }

    def save(self) -> None:
        if self.path is None:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "version": 2,
            "api_key": self.api_key,
            "enabled": self.enabled,
            "models": self.models,
            "catalog": [
                {
                    "id": model_id,
                    "name": label,
                    "context": context,
                    "output": output,
                }
                for model_id, (label, context, output) in self.catalog.items()
            ],
        }
        encoded = (json.dumps(payload, ensure_ascii=False, indent=2) + "\n").encode()
        fd, temporary = tempfile.mkstemp(
            prefix=f".{self.path.name}.", dir=self.path.parent,
        )
        try:
            os.fchmod(fd, 0o600)
            with os.fdopen(fd, "wb") as stream:
                stream.write(encoded)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, self.path)
            os.chmod(self.path, 0o600)
        finally:
            try:
                os.unlink(temporary)
            except FileNotFoundError:
                pass

    def state_snapshot(self) -> dict[str, Any]:
        """Capture the full mutable state for one router-owned transaction."""
        return {
            "api_key": self.api_key,
            "enabled": self.enabled,
            "models": list(self.models),
            "catalog": dict(self.catalog),
        }

    def sync_catalog(
        self, catalog: dict[str, tuple[str, int, int]],
    ) -> list[str]:
        """Persist a refreshed catalog and drop models no longer available."""
        if not catalog:
            raise _sync_error("refusing to replace the catalog with an empty list")
        old_catalog = self.catalog
        old_models = list(self.models)
        old_enabled = self.enabled
        removed = [model for model in self.models if model not in catalog]
        try:
            self.catalog = dict(catalog)
            self.models = [model for model in self.models if model in catalog]
            if not self.models:
                self.enabled = False
            self.save()
        except Exception:
            self.catalog = old_catalog
            self.models = old_models
            self.enabled = old_enabled
            raise
        return removed

    def update(self, payload: dict[str, Any]) -> None:
        action = payload.get("action")
        old = (self.api_key, self.enabled, list(self.models))
        try:
            if action == "save_key":
                self.api_key = validate_api_key(payload.get("api_key"))
            elif action == "clear_key":
                self.api_key = None
                self.enabled = False
            elif action == "set_enabled":
                enabled = payload.get("enabled")
                if not isinstance(enabled, bool):
                    raise _error("enabled must be a boolean")
                if enabled and not (self.api_key and self.models):
                    raise _error("save an API Key and add at least one model before enabling")
                self.enabled = enabled
            elif action in {"add_model", "delete_model"}:
                model_id = normalize_model_id(payload.get("model"), self.catalog)
                if action == "add_model":
                    if model_id in self.models:
                        raise _error("model is already added", 409, "model_exists")
                    self.models.append(model_id)
                else:
                    if model_id not in self.models:
                        raise _error("model is not added", 404, "model_not_found")
                    self.models.remove(model_id)
                    if not self.models:
                        self.enabled = False
            else:
                raise _error("unknown settings action")
            if not (self.api_key and self.models):
                self.enabled = False
            self.save()
        except Exception:
            self.api_key, self.enabled, self.models = old
            raise
