"""Dashboard-owned OpenCode Go configuration and compatible model catalog."""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path
from typing import Any

from .errors import OpenAIError

# Official catalog entries supporting OpenAI-compatible Chat Completions.
# Keep this in sync with the catalog embedded in the reviewed settings page.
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


def model_metadata(model_id: str) -> dict[str, Any]:
    label, context, output = OPENCODE_GO_MODEL_CATALOG[model_id]
    return {
        "id": model_id,
        "public_id": public_model(model_id),
        "name": label,
        "context": context,
        "output": output,
        "api": "chat-completions",
    }


def catalog_entries() -> list[dict[str, Any]]:
    return [model_metadata(model_id) for model_id in OPENCODE_GO_MODEL_CATALOG]


def _error(
    message: str, status: int = 400, code: str = "invalid_settings",
) -> OpenAIError:
    return OpenAIError(
        message,
        status_code=status,
        error_type="invalid_request_error" if status < 500 else "server_error",
        code=code,
    )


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


def normalize_model_id(value: Any) -> str:
    if not isinstance(value, str):
        raise _error("model must be a string")
    model_id = value.removeprefix("opencode-go/")
    if model_id not in OPENCODE_GO_MODEL_CATALOG:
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
            models = raw.get("models", [])
            if not isinstance(models, list):
                raise ValueError("models must be a list")
            self.models = list(dict.fromkeys(
                normalize_model_id(item) for item in models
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
            "models": [model_metadata(model_id) for model_id in self.models],
            "catalog": catalog_entries(),
            "persistent": self.path is not None,
        }

    def save(self) -> None:
        if self.path is None:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "version": 1,
            "api_key": self.api_key,
            "enabled": self.enabled,
            "models": self.models,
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
                model_id = normalize_model_id(payload.get("model"))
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
