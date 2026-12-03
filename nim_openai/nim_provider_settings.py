"""Persist one dashboard-managed NIM account pool and shared model registry."""

from __future__ import annotations

import json
import os
import tempfile
import time
from pathlib import Path
from typing import Any

from .errors import OpenAIError

from .nim_pool import (
    NIM_MODEL_LABELS, NIM_MODELS, account_labels, load_api_keys, parse_api_keys,
)


DEFAULT_SETTINGS_FILE = "~/.local/share/nim-openai/nim-provider-settings.json"
NIM_MODELS_URL = "https://integrate.api.nvidia.com/v1/models"


def _error(message: str, status: int = 400, code: str = "invalid_settings"):
    return OpenAIError(
        message, status_code=status,
        error_type="invalid_request_error" if status < 500 else "server_error",
        code=code,
    )


def validate_key(value: Any) -> str:
    if not isinstance(value, str):
        raise _error("key must be a string")
    if (
        not value or len(value) > 4096 or any(char.isspace() for char in value)
        or any(ord(char) < 33 or ord(char) == 127 for char in value)
    ):
        raise _error(
            "API Key must be non-empty, at most 4096 characters, "
            "and contain no whitespace or control characters"
        )
    return value


def normalize_model_id(value: Any) -> str:
    if not isinstance(value, str):
        raise _error("model must be a string")
    model = value.strip()
    if model.startswith("nim/"):
        model = model[4:]
    parts = model.split("/")
    if (
        len(model) > 300 or len(parts) != 2 or not all(parts)
        or any(char.isspace() for char in model)
        or any(ord(char) < 33 or ord(char) == 127 for char in model)
        or any(char in '@?#"' for char in model)
    ):
        raise _error("model must be a valid NIM publisher/model id")
    return "nim/" + model


def _model_name(public_id: str, labels: dict[str, str]) -> str:
    return labels.get(public_id, public_id.removeprefix("nim/"))


def key_hint(key: str) -> str:
    return "…" + key[-4:] if len(key) >= 4 else "…" + key


class NimProviderSettings:
    """Mutable configuration with atomic, secret-safe public snapshots."""

    def __init__(
        self, path: str = "", *, keys_file: str = "",
        seed_keys: list[str] | None = None,
        seed_models: list[str] | tuple[str, ...] = NIM_MODELS,
        seed_labels: dict[str, str] = NIM_MODEL_LABELS,
    ) -> None:
        self.path = Path(path).expanduser() if path else None
        self.keys = list(seed_keys) if seed_keys is not None else self._seed_keys(keys_file)
        self.models = list(seed_models)
        self.catalog = list(seed_models)
        self.labels = dict(seed_labels)
        self.listed = {model: True for model in self.catalog}
        self.catalog_synced_ts: float | None = None
        self.managed = False
        self._load()

    @staticmethod
    def _seed_keys(path: str) -> list[str]:
        if path:
            keys = load_api_keys(path)
            if keys:
                return keys
        return parse_api_keys(os.environ.get("NIM_API_KEYS", ""))

    def _load(self) -> None:
        if self.path is None or not self.path.exists():
            return
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
            if not isinstance(raw, dict) or raw.get("version") != 1:
                raise ValueError("unsupported configuration format")
            raw_keys = raw.get("keys")
            raw_models = raw.get("models")
            raw_catalog = raw.get("catalog")
            if not all(isinstance(value, list) for value in (
                raw_keys, raw_models, raw_catalog,
            )):
                raise ValueError("keys, models and catalog must be lists")
            keys = [validate_key(key) for key in raw_keys]
            if len(set(keys)) != len(keys):
                raise ValueError("keys must be unique")
            models = [normalize_model_id(model) for model in raw_models]
            catalog = [normalize_model_id(model) for model in raw_catalog]
            if len(set(models)) != len(models) or len(set(catalog)) != len(catalog):
                raise ValueError("model ids must be unique")
            if not set(models).issubset(catalog):
                raise ValueError("configured models must be present in the catalog")
            labels = raw.get("labels", {})
            listed = raw.get("listed", {})
            if not isinstance(labels, dict) or not isinstance(listed, dict):
                raise ValueError("labels and listed must be objects")
            for model in catalog:
                label = labels.get(model, _model_name(model, self.labels))
                if not isinstance(label, str) or not label.strip() or len(label) > 200:
                    raise ValueError("model label is invalid")
                self.labels[model] = label.strip()
                value = listed.get(model, True)
                if not isinstance(value, bool):
                    raise ValueError("model listed flag must be boolean")
                self.listed[model] = value
            synced = raw.get("catalog_synced_ts")
            if synced is not None and (
                isinstance(synced, bool) or not isinstance(synced, (int, float))
            ):
                raise ValueError("catalog_synced_ts must be numeric or null")
            self.keys = keys
            self.models = models
            self.catalog = catalog
            self.catalog_synced_ts = synced
            self.managed = True
        except (OSError, ValueError, TypeError, OpenAIError) as exc:
            raise RuntimeError(
                f"cannot load NIM provider settings from {self.path}; "
                "fix the configuration file before starting the router"
            ) from exc

    def state_snapshot(self) -> dict[str, Any]:
        return {
            "keys": list(self.keys), "models": list(self.models),
            "catalog": list(self.catalog), "labels": dict(self.labels),
            "listed": dict(self.listed),
            "catalog_synced_ts": self.catalog_synced_ts,
            "managed": self.managed,
        }

    def restore(self, state: dict[str, Any]) -> None:
        for name, value in state.items():
            setattr(self, name, value)

    def _model_entry(self, model: str, *, listed: bool | None = None):
        entry = {
            "id": model.removeprefix("nim/"),
            "public_id": model,
            "name": _model_name(model, self.labels),
        }
        if listed is not None:
            entry.update({"listed": listed, "available": listed})
        return entry

    def snapshot(self) -> dict[str, Any]:
        return {
            "managed": self.managed,
            "persistent": self.path is not None,
            "active": bool(self.keys and self.models),
            "configured": bool(self.keys),
            "keys": [
                {"label": label, "hint": key_hint(key)}
                for label, key in zip(account_labels(len(self.keys)), self.keys)
            ],
            "models": [
                self._model_entry(model, listed=self.listed.get(model, False))
                for model in self.models
            ],
            "catalog": [self._model_entry(model) for model in self.catalog],
            "catalog_synced_ts": self.catalog_synced_ts,
        }

    def save(self) -> None:
        if self.path is None:
            self.managed = True
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            "version": 1, "keys": self.keys, "models": self.models,
            "catalog": self.catalog, "labels": self.labels,
            "listed": self.listed, "catalog_synced_ts": self.catalog_synced_ts,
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
        self.managed = True

    def update(self, payload: dict[str, Any]) -> None:
        before = self.state_snapshot()
        try:
            self._update_without_save(payload)
            self.save()
        except BaseException:
            self.restore(before)
            raise

    def _update_without_save(self, payload: dict[str, Any]) -> None:
        action = payload.get("action")
        if action == "add_key":
            key = validate_key(payload.get("key", payload.get("api_key")))
            if key in self.keys:
                raise _error("API Key is already configured", 409, "key_exists")
            self.keys.append(key)
        elif action == "delete_key":
            label = payload.get("label")
            if not isinstance(label, str) or label not in account_labels(len(self.keys)):
                raise _error("unknown account label", 404, "account_not_found")
            self.keys.pop(account_labels(len(self.keys)).index(label))
        elif action == "clear_keys":
            self.keys = []
        elif action == "add_model":
            model = normalize_model_id(payload.get("model", payload.get("id")))
            if model in self.models:
                raise _error("model is already added", 409, "model_exists")
            if model not in self.catalog:
                self.catalog.append(model)
                self.listed[model] = False
            self.models.append(model)
        elif action == "delete_model":
            model = normalize_model_id(payload.get("model", payload.get("id")))
            if model not in self.models:
                raise _error("model is not added", 404, "model_not_found")
            self.models.remove(model)
        elif action == "sync_models":
            raise AssertionError("catalog synchronization is router-owned")
        else:
            raise _error("unknown settings action")

    def sync_catalog(self, entries: list[dict[str, Any]]) -> list[str]:
        if not entries:
            raise _error(
                "NIM returned an empty model catalog", 502, "catalog_sync_failed"
            )
        incoming: dict[str, str] = {}
        for entry in entries:
            try:
                model = normalize_model_id(entry.get("id"))
            except OpenAIError:
                continue
            incoming[model] = _model_name(model, self.labels)
        if not incoming:
            raise _error(
                "NIM returned no usable model ids", 502, "catalog_sync_failed"
            )
        # Keep manually added and upstream-delisted models. Only their listed
        # flag changes; routing configuration is never deleted by a sync.
        before = self.state_snapshot()
        try:
            self.catalog = list(dict.fromkeys([*self.catalog, *incoming]))
            self.listed = {
                model: model in incoming for model in self.catalog
            }
            self.catalog_synced_ts = time.time()
            self.save()
        except BaseException:
            self.restore(before)
            raise
        return [model for model in self.models if model not in incoming]


def catalog_from_upstream(payload: Any) -> list[dict[str, Any]]:
    if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
        raise _error(
            "NIM returned an invalid model catalog", 502, "catalog_sync_failed"
        )
    entries = []
    for item in payload["data"]:
        if not isinstance(item, dict):
            continue
        entries.append({
            key: item[key] for key in ("id", "object", "created", "owned_by")
            if key in item
        })
    return entries


async def fetch_catalog_for_key(
    client: Any, key: str = "", *, timeout: float = 15,
) -> list[dict[str, Any]]:
    """Fetch public model metadata; this never validates an API credential."""
    del key  # Backward-compatible call signature; credentials are not sent.
    try:
        response = await client.get(NIM_MODELS_URL, timeout=timeout)
    except Exception as exc:
        raise _error("cannot reach the NIM model catalog", 502, "catalog_sync_failed") from exc
    if response.status_code != 200:
        raise _error(
            f"NIM model catalog returned HTTP {response.status_code}",
            502, "catalog_sync_failed",
        )
    try:
        payload = response.json()
    except ValueError as exc:
        raise _error("NIM returned invalid model JSON", 502, "catalog_sync_failed") from exc
    return catalog_from_upstream(payload)
