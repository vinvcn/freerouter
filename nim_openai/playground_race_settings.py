"""Persist per-model automatic Playground request-racing settings."""

from __future__ import annotations

import copy
import json
import os
import tempfile
import time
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


def _validate_admission(value: Any) -> str:
    if value not in {"degraded", "strict"}:
        raise _error("admission must be degraded or strict")
    return value


def _validate_scope(value: Any) -> str:
    if value not in {"canary", "all"}:
        raise _error("scope must be canary or all")
    return value


GUARD_DEFAULTS = {
    "disabled_by_guard": False,
    "guard_disabled_reason": None,
    "guard_disabled_at": None,
}


class PlaygroundRaceSettings:
    """Mutable per-model race configuration with atomic persistence."""

    def __init__(self, path: str) -> None:
        self.path = Path(path).expanduser() if path else None
        self.models = {
            model.public_id: {
                "enabled": False, "lanes": 2,
                "admission": "degraded", "scope": "canary", **GUARD_DEFAULTS,
            }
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
                if (
                    not isinstance(entry, dict)
                    or not {"enabled", "lanes"} <= set(entry) <= {
                        "enabled", "lanes", "admission", "scope", *GUARD_DEFAULTS,
                    }
                ):
                    raise ValueError(f"settings for {model} must contain enabled and lanes")
                if not isinstance(entry["enabled"], bool):
                    raise ValueError(f"enabled for {model} must be a boolean")
                lanes = entry["lanes"]
                if isinstance(lanes, bool) or not isinstance(lanes, int) or not 2 <= lanes <= 5:
                    raise ValueError(f"lanes for {model} must be an integer from 2 through 5")
                if entry.get("admission", "degraded") not in {"degraded", "strict"}:
                    raise ValueError(f"admission for {model} must be degraded or strict")
                if entry.get("scope", "canary") not in {"canary", "all"}:
                    raise ValueError(f"scope for {model} must be canary or all")
                disabled_by_guard = entry.get("disabled_by_guard", False)
                reason = entry.get("guard_disabled_reason")
                disabled_at = entry.get("guard_disabled_at")
                if not isinstance(disabled_by_guard, bool):
                    raise ValueError(f"disabled_by_guard for {model} must be a boolean")
                if disabled_by_guard:
                    if entry["enabled"] or not isinstance(reason, str) or not reason.strip():
                        raise ValueError(f"guard disable for {model} requires disabled state and reason")
                    if isinstance(disabled_at, bool) or not isinstance(disabled_at, (int, float)):
                        raise ValueError(f"guard_disabled_at for {model} must be a timestamp")
                elif reason is not None or disabled_at is not None:
                    raise ValueError(f"cleared guard status for {model} requires null reason and time")
            for model, entry in raw_models.items():
                self.models[model] = {
                    **entry,
                    "admission": entry.get("admission", "degraded"),
                    "scope": entry.get("scope", "canary"),
                    **{key: entry.get(key, default) for key, default in GUARD_DEFAULTS.items()},
                }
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

    def admission_for(self, model: str) -> tuple[int, str, str]:
        entry = self.models.get(model)
        if entry is None:
            return 1, "degraded", "canary"
        if not entry["enabled"]:
            return 1, entry["admission"], entry["scope"]
        return entry["lanes"], entry["admission"], entry["scope"]

    def state_snapshot(self) -> dict[str, Any]:
        return {"models": copy.deepcopy(self.models)}

    def restore(self, state: dict[str, Any]) -> None:
        self.models = copy.deepcopy(state["models"])

    def update(self, payload: dict[str, Any]) -> None:
        if isinstance(payload, dict) and payload.get("action") == "guard_disable":
            if set(payload) != {"action", "model", "reason"}:
                raise _error("guard_disable requires action, model and reason")
            model = _validate_model(payload["model"])
            reason = payload["reason"]
            if not isinstance(reason, str) or not reason.strip() or len(reason.strip()) > 500:
                raise _error("guard disable reason must be a nonempty string of at most 500 characters")
            self.models[model].update({
                "enabled": False, "disabled_by_guard": True,
                "guard_disabled_reason": reason.strip(),
                "guard_disabled_at": time.time(),
            })
            self.save()
            return
        required = {"action", "model", "enabled", "lanes"}
        if (
            not isinstance(payload, dict)
            or not required <= set(payload) <= required | {"admission", "scope"}
        ):
            raise _error(
                "settings payload must contain action, model, enabled and lanes; "
                "admission and scope are optional"
            )
        if payload["action"] != "set_model":
            raise _error("action must be set_model")
        model = _validate_model(payload["model"])
        if not isinstance(payload["enabled"], bool):
            raise _error("enabled must be a boolean")
        lanes = _validate_lanes(payload["lanes"])
        admission = _validate_admission(payload.get("admission", "degraded"))
        scope = _validate_scope(payload.get("scope", "canary"))
        guard = (
            dict(GUARD_DEFAULTS) if payload["enabled"] else {
                key: self.models[model][key] for key in GUARD_DEFAULTS
            }
        )
        self.models[model] = {
            "enabled": payload["enabled"], "lanes": lanes,
            "admission": admission, "scope": scope, **guard,
        }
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
