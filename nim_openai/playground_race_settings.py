"""Persist per-model automatic Playground request-racing settings."""

from __future__ import annotations

import copy
import json
import os
import tempfile
from pathlib import Path
from typing import Any

from .errors import OpenAIError
from .models import PLAYGROUND_MODELS, model_by_public_id


def _error(message: str, status: int = 400, code: str = "invalid_settings") -> OpenAIError:
    return OpenAIError(message, status_code=status, code=code)


def _validate_model(value: Any) -> str:
    if not isinstance(value, str) or model_by_public_id(value) is None:
        raise _error("model must be a canonical public Playground model id", 404, "model_not_found")
    return value


def _validate_lanes(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not 2 <= value <= 5:
        raise _error("lanes must be an integer from 2 through 5")
    return value


class PlaygroundRaceSettings:
    """Mutable per-model race configuration with atomic persistence."""

    def __init__(self, path: str) -> None:
        self.path = Path(path).expanduser() if path else None
        self.models = {
            model.public_id: {"enabled": False, "lanes": 2}
            for model in PLAYGROUND_MODELS
        }
        self._load()

    def _load(self) -> None:
        if self.path is None or not self.path.exists():
            return
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
            if not isinstance(raw, dict) or raw.get("version") != 1:
                raise ValueError("version must be 1")
            raw_models = raw.get("models")
            if not isinstance(raw_models, dict):
                raise ValueError("models must be an object")
            for model, entry in raw_models.items():
                if model_by_public_id(model) is None:
                    raise ValueError(f"unknown Playground model: {model}")
                if not isinstance(entry, dict) or set(entry) != {"enabled", "lanes"}:
                    raise ValueError(f"settings for {model} must contain enabled and lanes")
                if not isinstance(entry["enabled"], bool):
                    raise ValueError(f"enabled for {model} must be a boolean")
                lanes = entry["lanes"]
                if isinstance(lanes, bool) or not isinstance(lanes, int) or not 2 <= lanes <= 5:
                    raise ValueError(f"lanes for {model} must be an integer from 2 through 5")
            for model, entry in raw_models.items():
                self.models[model] = dict(entry)
        except (OSError, ValueError, TypeError, json.JSONDecodeError) as exc:
            raise RuntimeError(
                f"cannot load Playground race settings from {self.path}; "
                "fix or remove the configuration file before starting the router"
            ) from exc

    def snapshot(self) -> dict[str, Any]:
        return {
            "version": 1,
            "persistent": self.path is not None,
            "models": copy.deepcopy(self.models),
        }

    def lanes_for(self, model: str) -> int:
        entry = self.models.get(model)
        if entry is None or not entry["enabled"]:
            return 1
        return entry["lanes"]

    def state_snapshot(self) -> dict[str, Any]:
        return {"models": copy.deepcopy(self.models)}

    def restore(self, state: dict[str, Any]) -> None:
        self.models = copy.deepcopy(state["models"])

    def update(self, payload: dict[str, Any]) -> None:
        if not isinstance(payload, dict) or set(payload) != {"action", "model", "enabled", "lanes"}:
            raise _error("settings payload must contain exactly action, model, enabled and lanes")
        if payload["action"] != "set_model":
            raise _error("action must be set_model")
        model = _validate_model(payload["model"])
        if not isinstance(payload["enabled"], bool):
            raise _error("enabled must be a boolean")
        lanes = _validate_lanes(payload["lanes"])
        self.models[model] = {"enabled": payload["enabled"], "lanes": lanes}
        self.save()

    def save(self) -> None:
        if self.path is None:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload = {"version": 1, "models": self.models}
        encoded = (json.dumps(payload, ensure_ascii=False, indent=2) + "\n").encode()
        fd, temporary = tempfile.mkstemp(prefix=f".{self.path.name}.", dir=self.path.parent)
        try:
            os.fchmod(fd, 0o600)
            with os.fdopen(fd, "wb") as stream:
                stream.write(encoded)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, self.path)
        finally:
            try:
                os.unlink(temporary)
            except FileNotFoundError:
                pass
