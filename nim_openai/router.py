"""Route public model names to local Playground wrappers or NIM accounts.

Selection and affinity are scoped by model. There is never cross-model or
cross-provider failover; ``@node`` and ``@account-N`` only pin a target.
"""

from __future__ import annotations

import asyncio
import hashlib
import ipaddress
import json
import logging
import os
import time
import uuid
from collections import deque
from pathlib import Path
from typing import Any

import httpx
from starlette.responses import JSONResponse, StreamingResponse

from .drain import tracked_task, admission
from .completion import SseCompletionAggregator
from .errors import InvalidRequest, OpenAIError, UpstreamTimeout, upstream_timeout_error
from .failures import classify_failure
from .maintenance import MaintenanceState
from .models import model_by_public_id, model_for_instance, node_id
from .nim_pool import NimKeyPool, load_api_keys
from .nim_provider_settings import (
    NimProviderSettings,
    fetch_catalog as fetch_nim_catalog,
    normalize_model_id as normalize_nim_model_id,
)
from .opencode_go import OpenCodeGoBackend
from .opencode_go_settings import (
    OpenCodeGoSettings,
    fetch_catalog,
    normalize_model_id,
)
from .openai_oauth import (
    OPENAI_OAUTH_AUTHORIZE_URL,
    OPENAI_OAUTH_CLIENT_ID,
    OPENAI_OAUTH_REDIRECT_URI,
    OPENAI_OAUTH_REVOKE_URL,
    OPENAI_OAUTH_SCOPES,
    OPENAI_OAUTH_TOKEN_URL,
    OpenAIOAuthConfig,
    OpenAIOAuthManager,
)
from .openai_provider import OpenAIProviderBackend
from .openai_provider_settings import OpenAIProviderSettings
from .playground_race import Lane, race_playground
from .playground_race_settings import PlaygroundRaceSettings
from .usage_events import UsageEventLog
from .sse import complete_sse_events, sse_done
from .probe import measure_stream, probe_headers, proxy_attempt, proxy_test, wrapper_origin_headers

log = logging.getLogger(__name__)

_PROBE_PROMPT = (
    "Count from 1 to 100, separated by commas, without any other text."
)


def _read_env(path: Path) -> dict[str, str]:
    env: dict[str, str] = {}
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return env
    for line in lines:
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        env[key.strip()] = value
    return env


def discover_instances(directory: str) -> dict[str, dict[str, str]]:
    """Map instance ids to loopback URLs and explicit model/node metadata."""
    root = Path(directory).expanduser()
    result: dict[str, dict[str, str]] = {}
    try:
        names = sorted(os.listdir(root))
    except OSError:
        return result
    for name in names:
        env = _read_env(root / name / "env")
        if "NIM_PORT" not in env:
            continue
        instance = env.get("NIM_INSTANCE", name)
        model = model_for_instance(instance)
        result[instance] = {
            "port": env.get("NIM_PORT", ""),
            "proxy": env.get("NIM_PH_PROXY", ""),
            "node": env.get("NIM_NODE_LABEL", "?"),
            "node_id": node_id(instance, model) if model else instance,
            "model": env.get("NIM_PUBLIC_MODEL") or (model.public_id if model else ""),
            "url": f"http://127.0.0.1:{env.get('NIM_PORT', '')}",
            # Never include this private credential in public model entries.
            "probe_key": env.get("NIM_MONITOR_PROBE_KEY", ""),
        }
    return result


def session_key(body: dict[str, Any]) -> str:
    """Hash the initial context; never store prompt text in the router."""
    prefix = []
    for message in body.get("messages", []):
        prefix.append(message)
        if message.get("role") == "user":
            break
    raw = json.dumps(
        {"tools": body.get("tools"), "messages": prefix},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    )
    return hashlib.sha256(raw.encode()).hexdigest()


def _not_found(model: str) -> OpenAIError:
    return OpenAIError(
        f"The model `{model}` does not exist.",
        status_code=404,
        error_type="invalid_request_error",
        code="model_not_found",
    )


def _restore_stream_model(chunk: bytes, model: str) -> bytes:
    """Rewrite JSON ``data:`` lines; pass incomplete/non-JSON data through."""
    lines = chunk.splitlines(keepends=True)
    for index, line in enumerate(lines):
        stripped = line.lstrip()
        if not stripped.startswith(b"data:"):
            continue
        payload = stripped[5:].strip()
        if not payload or payload == b"[DONE]":
            continue
        try:
            data = json.loads(payload)
        except ValueError:
            continue
        if not isinstance(data, dict) or "model" not in data:
            continue
        data["model"] = model
        prefix = line[: len(line) - len(stripped)] + b"data: "
        newline = b"\r\n" if line.endswith(b"\r\n") else b"\n" if line.endswith(b"\n") else b""
        lines[index] = prefix + json.dumps(
            data, ensure_ascii=False, separators=(",", ":")
        ).encode() + newline
    return b"".join(lines)


def _race_error_category(status_code: int, code: str) -> str:
    if code == "router_queue_timeout":
        return "router_queue_timeout"
    if code == "upstream_capacity" or status_code == 503:
        return "upstream_capacity"
    if status_code == 504 or code == "upstream_timeout":
        return "upstream_timeout"
    return "upstream_error"


class RouterBackend:
    """Forward each request within its explicit model's instance group."""

    def __init__(self, cfg: Any) -> None:
        self.cfg = cfg
        self.is_router = True
        self.maintenance = MaintenanceState(cfg.router_maintenance_state)
        self.instances = discover_instances(cfg.router_instances_dir)
        self._client: httpx.AsyncClient | None = None
        self._refresh_lock = asyncio.Lock()
        self._route_lock = asyncio.Lock()
        self._last_scan = time.time() - 15
        self._health_cache: dict[str, tuple[bool, float]] = {}
        self._instance_states: dict[str, dict[str, Any]] = {}
        # Gross router reservations per node (monotonic) and the value
        # snapshotted before the newest /health probe was dispatched. A slot
        # released after that sample keeps counting until a fresher sample
        # covers the wrapper, because the wrapper frees it on its own
        # schedule. The generation drops older concurrent probe results.
        self._reserve_seq: dict[str, int] = {}
        self._sample_mark: dict[str, int] = {}
        self._health_generation = 0
        self._wrapper_probe_generation: dict[str, int] = {}
        self._probe_dispatch: dict[str, float] = {}
        self._probe_attempts: dict[str, asyncio.Task[None]] = {}
        self._probes: dict[str, dict[str, Any]] = {}
        self._probe_history: dict[str, deque[dict[str, Any]]] = {}
        self._probe_task: asyncio.Task[None] | None = None
        self._probe_inflight: dict[str, int] = {}
        self._affinity: dict[tuple[str, str], tuple[str, float]] = {}
        self._inflight: dict[str, int] = {}
        # Each model has its own FIFO. Only its head may reserve a freed slot;
        # one model's waiters must not block another model's traffic.
        self._waiters: dict[str, deque[asyncio.Future[None]]] = {}
        self._queued_now = 0
        self._queue_waits_total = 0
        self._queue_wait_samples_total = 0
        self._queue_wait_ms_total = 0.0
        self._queue_timeouts_total = 0
        # Bounded recheck while queued; see _select().
        self._queue_recheck_s = 5.0
        self._routes_total = 0
        self._sticky_routes = 0
        self._overflow_routes = 0
        self._direct_overflow = 0
        self._direct_prompt = self._direct_cached = 0
        self.playground_race_settings = PlaygroundRaceSettings(
            getattr(cfg, "playground_race_settings_file", "")
        )
        self._assert_race_loopback()
        self._playground_race_settings_lock = asyncio.Lock()
        self._playground_race_metrics: dict[str, Any] = {
            "requests_total": 0,
            "attempts_total": 0,
            "winner_selected_total": 0,
            "losers_cancelled_total": 0,
            "all_failed_total": 0,
            "client_cancelled_total": 0,
            "winner_ttft_ms_total": 0.0,
            "winner_ttft_samples_total": 0,
        }
        self._playground_race_models: dict[str, dict[str, Any]] = {}
        self._prompt_tokens_total = 0
        self._completion_tokens_total = 0
        self._cached_tokens_total = 0
        self.usage_events = UsageEventLog()
        self._lifecycle: dict[str, dict[str, Any]] = {}
        self._lifecycle_managed = False
        self._failure_state: dict[str, dict[str, Any]] = {}
        if cfg.router_lifecycle_state:
            state_path = Path(cfg.router_lifecycle_state).expanduser()
            if state_path.exists():
                try:
                    saved = json.loads(state_path.read_text(encoding="utf-8"))
                    if not isinstance(saved, dict):
                        raise ValueError("lifecycle state must be an object")
                    self.apply_lifecycle(saved)
                except (OSError, ValueError) as exc:
                    # A published state file is authoritative, even corrupt.
                    self._lifecycle_managed = True
                    log.warning(
                        "ignored corrupt lifecycle state %s: %s",
                        state_path,
                        exc,
                    )
        keys_file = cfg.router_api_keys_file or os.path.join(os.getcwd(), ".env")
        self.nim_settings = NimProviderSettings(
            getattr(cfg, "nim_provider_settings_file", ""),
            seed_keys=load_api_keys(keys_file),
        )
        self._nim_settings_lock = asyncio.Lock()
        self._nim_probe_generation = 0
        self.nim_pool = NimKeyPool(
            cfg, self.nim_settings.keys, self.usage_events,
            models=self.nim_settings.models, labels=self.nim_settings.labels,
        )
        if self.nim_pool.keys:
            source = self.nim_settings.path if self.nim_settings.managed else keys_file
            log.info("NIM API pool: %d accounts from %s", len(self.nim_pool.keys), source)
        self.opencode_go_settings = OpenCodeGoSettings(
            cfg.opencode_go_settings_file
        )
        self._go_settings_lock = asyncio.Lock()
        self._go_probe_generation = 0
        self.opencode_go = OpenCodeGoBackend(
            cfg, self.opencode_go_settings, self.usage_events
        )
        if self.opencode_go.configured:
            log.info("OpenCode Go provider: loaded dashboard settings")
        self.openai_settings = OpenAIProviderSettings(
            getattr(cfg, "openai_provider_settings_file", "")
        )
        oauth_config = OpenAIOAuthConfig(
            client_id=getattr(cfg, "openai_oauth_client_id", OPENAI_OAUTH_CLIENT_ID),
            authorize_url=getattr(
                cfg, "openai_oauth_authorize_url", OPENAI_OAUTH_AUTHORIZE_URL
            ),
            token_url=getattr(cfg, "openai_oauth_token_url", OPENAI_OAUTH_TOKEN_URL),
            revoke_url=getattr(cfg, "openai_oauth_revoke_url", OPENAI_OAUTH_REVOKE_URL),
            redirect_uri=getattr(
                cfg, "openai_oauth_redirect_uri", OPENAI_OAUTH_REDIRECT_URI
            ),
            scopes=getattr(cfg, "openai_oauth_scopes", OPENAI_OAUTH_SCOPES),
        )
        self.openai_oauth = OpenAIOAuthManager(
            getattr(cfg, "openai_provider_credentials_file", ""),
            self.openai_settings,
            oauth_config,
        )
        self.openai_provider = OpenAIProviderBackend(
            cfg, self.openai_settings, self.openai_oauth, self.usage_events
        )
        if self.openai_provider.configured:
            log.info("OpenAI provider: loaded signed-in ChatGPT account")

    def _assert_race_loopback(self) -> None:
        if not any(entry["enabled"] for entry in self.playground_race_settings.models.values()):
            return
        if not self._race_loopback_allowed():
            raise RuntimeError(
                "enabled Playground race settings require a loopback Router host"
            )

    def _race_loopback_allowed(self) -> bool:
        try:
            return ipaddress.ip_address(self.cfg.host).is_loopback
        except ValueError:
            return self.cfg.host == "localhost"

    def playground_race_settings_snapshot(self) -> dict[str, Any]:
        return self.playground_race_settings.snapshot()

    async def update_playground_race_settings(
        self, payload: dict[str, Any]
    ) -> dict[str, Any]:
        if payload.get("enabled") and not self._race_loopback_allowed():
            raise InvalidRequest(
                "enabling Playground racing requires a loopback Router host"
            )
        async with self._playground_race_settings_lock:
            before = self.playground_race_settings.state_snapshot()
            try:
                self.playground_race_settings.update(payload)
                self._assert_race_loopback()
            except BaseException:
                self.playground_race_settings.restore(before)
                raise
            return self.playground_race_settings_snapshot()

    def nim_settings_snapshot(self) -> dict[str, Any]:
        return self.nim_settings.snapshot()

    def _clear_nim_probes(self, model: str | None = None) -> None:
        models = {
            candidate for candidate in (
                *self._probes, *self._probe_history,
                *self._probe_attempts, *self._probe_dispatch,
            ) if candidate.startswith("nim/")
        }
        if model is not None:
            models.intersection_update({model})
        for candidate in models:
            self._probes.pop(candidate, None)
            self._probe_history.pop(candidate, None)
            self._probe_dispatch.pop(candidate, None)
            task = self._probe_attempts.pop(candidate, None)
            if task is not None and not task.done():
                task.cancel()

    def _apply_nim_reconfigure(
        self, action: str, model: str | None = None,
        account_index: int | None = None,
    ) -> None:
        self.nim_pool.reconfigure(
            self.nim_settings.keys, self.nim_settings.models,
            self.nim_settings.labels, action=action, model=model,
            account_index=account_index,
        )
        self._nim_probe_generation += 1
        if action == "delete_model" and model is not None:
            self._clear_nim_probes(model)
        else:
            self._clear_nim_probes()

    async def update_nim_settings(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Persist first, then activate; old operations cannot affect a new generation."""
        action = payload.get("action")
        async with self._nim_settings_lock:
            async with self.nim_pool._configuration_transaction():
                before = self.nim_settings.state_snapshot()
                previous_generation = self.nim_pool.generation
                previous_probe_generation = self._nim_probe_generation
                model = None
                account_index = None
                if action == "delete_key":
                    label = payload.get("label")
                    if isinstance(label, str) and label in self.nim_pool.accounts:
                        account_index = self.nim_pool.accounts.index(label)
                if action == "delete_model":
                    model = normalize_nim_model_id(
                        payload.get("model", payload.get("id"))
                    )
                try:
                    if action == "sync_models":
                        async with asyncio.timeout(15):
                            entries = await fetch_nim_catalog(
                                self.nim_pool._get_client(), timeout=15,
                            )
                        unlisted = self.nim_settings.sync_catalog(entries)
                    else:
                        self.nim_settings.update(payload)
                    try:
                        self._apply_nim_reconfigure(
                            str(action), model, account_index,
                        )
                    except BaseException:
                        self.nim_settings.restore(before)
                        self.nim_settings.save()
                        self._apply_nim_reconfigure("restore")
                        raise
                    snapshot = self.nim_settings_snapshot()
                    if action == "sync_models":
                        snapshot["sync"] = {
                            "catalog_count": len(self.nim_settings.catalog),
                            "unlisted_models": unlisted,
                        }
                    return snapshot
                except BaseException:
                    self.nim_settings.restore(before)
                    if self.nim_pool.generation != previous_generation:
                        self.nim_settings.save()
                        self.nim_pool.reconfigure(
                            self.nim_settings.keys, self.nim_settings.models,
                            self.nim_settings.labels, action="restore",
                        )
                    self._nim_probe_generation = previous_probe_generation
                    raise

    async def test_nim_key(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Validate with one isolated chat request, never with public metadata."""
        from .nim_pool import account_labels

        async with self._nim_settings_lock:
            label = payload.get("label")
            if not isinstance(label, str) or label not in account_labels(
                len(self.nim_settings.keys)
            ):
                raise OpenAIError(
                    "unknown account label", status_code=404, code="account_not_found",
                )
            if not self.nim_settings.models:
                raise OpenAIError(
                    "add a NIM model before testing a key",
                    status_code=409, code="model_required",
                )
            index = account_labels(len(self.nim_settings.keys)).index(label)
            model = self.nim_settings.models[0]
        started = time.perf_counter()
        try:
            _, result = await self.nim_pool.probe_model(
                model, {
                    "model": f"{model}@{label}",
                    "messages": [{"role": "user", "content": "Reply with OK."}],
                }, session=f"ses_nim_key_test_{uuid.uuid4().hex}",
                timeout=30, max_tokens=1, pinned=index, account_test=True,
            )
        except (TimeoutError, httpx.TimeoutException) as exc:
            raise OpenAIError(
                "NIM API Key test timed out after 30 seconds",
                status_code=504, error_type="upstream_error",
                code="key_test_timeout",
            ) from exc
        except (httpx.HTTPError, OSError) as exc:
            raise OpenAIError(
                "cannot reach the NIM chat endpoint",
                status_code=502, error_type="upstream_error",
                code="key_test_unreachable",
            ) from exc
        status = result.get("http_status")
        if status in (401, 403):
            raise OpenAIError(
                "NIM API Key was rejected (HTTP 401/403)",
                status_code=status, error_type="authentication_error",
                code="key_test_unauthorized",
            )
        if status == 429:
            raise OpenAIError(
                "NIM API Key was accepted, but the test was rate limited",
                status_code=429, error_type="rate_limit_error",
                code="key_test_rate_limited", credential_valid=True,
            )
        if status is None:
            error = str(result.get("error") or "").lower()
            timed_out = "timeout" in error or "timed out" in error
            raise OpenAIError(
                "NIM API Key test timed out after 30 seconds" if timed_out
                else "cannot reach the NIM chat endpoint",
                status_code=504 if timed_out else 502,
                error_type="upstream_error",
                code="key_test_timeout" if timed_out else "key_test_unreachable",
            )
        if not result.get("ok") or status != 200:
            if status == 404:
                raise OpenAIError(
                    "credential validation is inconclusive because the selected "
                    "NIM model is unavailable; test another added model",
                    status_code=502, error_type="upstream_error",
                    code="key_test_inconclusive",
                )
            raise OpenAIError(
                f"NIM API Key test returned HTTP {status}",
                status_code=502, error_type="upstream_error",
                code="key_test_failed",
            )
        # Catalog metadata is informational only and cannot make the test pass.
        try:
            entries = await fetch_nim_catalog(
                self.nim_pool._get_client(), timeout=15,
            )
            model_count = len(entries)
        except OpenAIError:
            model_count = None
        return {
            "ok": True, "label": label, "model": model,
            "latency_ms": round((time.perf_counter() - started) * 1000, 1),
            "model_count": model_count,
        }

    async def test_nim_model(self, payload: dict[str, Any]) -> dict[str, Any]:
        async with self._nim_settings_lock:
            model = normalize_nim_model_id(
                str(payload.get("model") or "").partition("@")[0]
            )
            if model not in self.nim_settings.models:
                raise OpenAIError(
                    "model is not added to NIM", status_code=404, code="model_not_found",
                )
            if not self.nim_settings.keys:
                raise OpenAIError(
                    "add a NIM API Key before testing a model",
                    status_code=409, code="api_key_required",
                )
            account = payload.get("account")
            if account is not None:
                body_model = f"{model}@{account}"
            else:
                body_model = model
            _, pinned = self.nim_pool.resolve(body_model) or (None, None)
        started = time.perf_counter()
        try:
            _, result = await self.nim_pool.probe_model(
                model, {
                    "model": body_model,
                    "messages": [{"role": "user", "content": "Reply with OK."}],
                    "stream_options": {"include_usage": True},
                }, session=f"ses_nim_test_{uuid.uuid4().hex}",
                timeout=self.cfg.nim_probe_timeout_s, max_tokens=32,
                pinned=pinned, account_test=True,
            )
        except (TimeoutError, httpx.TimeoutException) as exc:
            raise OpenAIError(
                "NIM model connectivity test timed out",
                status_code=504, error_type="upstream_error",
                code="model_test_timeout",
            ) from exc
        if not result.get("ok"):
            error = "NIM model connectivity test timed out" if (
                result.get("http_status") is None
                and "timeout" in str(result.get("error") or "").lower()
            ) else "NIM model connectivity test failed"
            raise OpenAIError(
                error,
                status_code=504 if "timed out" in error else 502,
                error_type="upstream_error", code=(
                    "model_test_timeout" if "timed out" in error
                    else "model_test_failed"
                ),
            )
        return {
            "ok": True, "model": model,
            "account": str(result.get("account") or "–"),
            "latency_ms": round(
                float(result.get("elapsed_ms") or (time.perf_counter() - started) * 1000), 1,
            ),
            "ttft_ms": result.get("ttft_ms"),
            "usage": result.get("usage") or (
                {"completion_tokens": result["completion_tokens"]}
                if result.get("completion_tokens") is not None else {}
            ),
            "completion_tokens": result.get("completion_tokens"),
        }

    def opencode_go_settings_snapshot(self) -> dict[str, Any]:
        return self.opencode_go_settings.snapshot()

    async def update_opencode_go_settings(
        self, payload: dict[str, Any],
    ) -> dict[str, Any]:
        """Atomically persist and activate one dashboard settings mutation."""
        action = payload.get("action")
        removed_models: list[str] = []
        async with self._go_settings_lock:
            old_key = self.opencode_go_settings.api_key
            settings_before = self.opencode_go_settings.state_snapshot()
            probe_generation = self._go_probe_generation
            settings_saved = False
            if action == "sync_models":
                catalog = await fetch_catalog(
                    self._get_client(), self.opencode_go_settings.api_key,
                )
            try:
                if action == "sync_models":
                    removed_models = self.opencode_go_settings.sync_catalog(catalog)
                else:
                    self.opencode_go_settings.update(payload)
                settings_saved = True
                self.opencode_go.ensure_models()
                self._go_probe_generation += 1
                snapshot = self.opencode_go_settings_snapshot()
            except BaseException:
                # Roll back before cancelling probes, which cannot be undone.
                if settings_saved:
                    settings = self.opencode_go_settings
                    settings.api_key = settings_before["api_key"]
                    settings.enabled = settings_before["enabled"]
                    settings.models = list(settings_before["models"])
                    settings.catalog = dict(settings_before["catalog"])
                    self._go_probe_generation = probe_generation
                    try:
                        settings.save()
                        self.opencode_go.ensure_models()
                    except Exception:
                        log.exception(
                            "cannot restore OpenCode Go settings after activation failure"
                        )
                raise
            stale_inflight = any(
                model not in self.opencode_go.public_models
                for model, leaf in self.opencode_go._leaves.items()
                if leaf.inflight
            )
            go_models = {
                model
                for model in (
                    *self._probes,
                    *self._probe_history,
                    *self._probe_attempts,
                    *self._probe_dispatch,
                )
                if model.startswith("opencode-go/")
            }
            for model in go_models:
                self._probes.pop(model, None)
                self._probe_history.pop(model, None)
                self._probe_dispatch.pop(model, None)
                task = self._probe_attempts.pop(model, None)
                if task is not None and not task.done():
                    task.cancel()
            for model in list(self._inflight):
                if model.startswith("opencode-go/"):
                    self._inflight.pop(model, None)
            if stale_inflight:
                log.debug("retaining Go in-flight counters until streams finish")
            if old_key != self.opencode_go_settings.api_key:
                log.info("OpenCode Go API key changed through dashboard")
            if action == "sync_models":
                snapshot["sync"] = {
                    "catalog_count": len(self.opencode_go_settings.catalog),
                    "removed_models": [
                        f"opencode-go/{model}" for model in removed_models
                    ],
                }
                log.info(
                    "OpenCode Go model catalog synced: %d models, %d removed",
                    len(self.opencode_go_settings.catalog), len(removed_models),
                )
            return snapshot

    async def test_opencode_go_model(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Send one explicit minimal request through an enabled Go model."""
        model = str(payload.get("model") or "")
        model_id = normalize_model_id(model, self.opencode_go_settings.catalog)
        if not self.opencode_go_settings.enabled:
            raise OpenAIError(
                "enable the OpenCode Go provider before testing a model",
                status_code=409,
                code="provider_disabled",
            )
        if model_id not in self.opencode_go_settings.models:
            raise OpenAIError(
                "model is not added to OpenCode Go",
                status_code=404,
                code="model_not_found",
            )
        public_id = f"opencode-go/{model_id}"
        started = time.perf_counter()
        try:
            response = await self.opencode_go.forward({
                "model": public_id,
                "messages": [{"role": "user", "content": "Reply with exactly OK."}],
                "max_tokens": 32,
            }, public_id, timeout=20, redact_errors=True)
        except (TimeoutError, httpx.TimeoutException, UpstreamTimeout) as exc:
            raise OpenAIError(
                "model connectivity test timed out after 20 seconds",
                status_code=504,
                error_type="upstream_error",
                code="model_test_timeout",
            ) from exc
        except (httpx.HTTPError, OSError) as exc:
            raise OpenAIError(
                "cannot reach the OpenCode Go model endpoint",
                status_code=502,
                error_type="upstream_error",
                code="model_test_failed",
            ) from exc
        try:
            result = json.loads(response.body)
        except (TypeError, ValueError):
            result = {}
        if response.status_code >= 400:
            raise OpenAIError(
                f"OpenCode Go model test failed with HTTP {response.status_code}",
                status_code=502,
                error_type="upstream_error",
                code="model_test_failed",
            )
        usage = result.get("usage") if isinstance(result, dict) else None
        return {
            "ok": True,
            "model": public_id,
            "latency_ms": round((time.perf_counter() - started) * 1000, 1),
            "usage": usage if isinstance(usage, dict) else {},
        }

    def openai_settings_snapshot(self) -> dict[str, Any]:
        settings = self.openai_settings.snapshot()
        provider = self.openai_provider.snapshot()
        settings.update({
            "configured": provider["configured"],
            "active": provider["active"],
            "account": self.openai_oauth.account_snapshot(),
            "usage": provider["usage"],
            "redirect_uri": self.openai_oauth.config.redirect_uri,
        })
        return settings

    async def update_openai_settings(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Persist and activate one dashboard settings mutation."""
        action = payload.get("action")
        if action == "sync_models":
            sync = await self.openai_provider.sync_models()
            snapshot = self.openai_settings_snapshot()
            snapshot["sync"] = sync
            return snapshot
        self.openai_settings.update(payload)
        return self.openai_settings_snapshot()

    async def test_openai_model(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self.openai_provider.test_model(payload)

    async def start_openai_oauth(self, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        result = self.openai_oauth.begin_login()
        result["listener"] = await self.openai_oauth.start_listener()
        return result

    async def complete_openai_oauth(self, payload: dict[str, Any]) -> dict[str, Any]:
        callback_url = payload.get("callback_url")
        code = payload.get("code")
        state = payload.get("state")
        if callback_url is not None and not isinstance(callback_url, str):
            raise OpenAIError(
                "callback_url must be a string", status_code=400,
                code="oauth_callback_invalid",
            )
        if code is not None and not isinstance(code, str):
            raise OpenAIError(
                "code must be a string", status_code=400, code="oauth_code_missing",
            )
        if state is not None and not isinstance(state, str):
            raise OpenAIError(
                "state must be a string", status_code=400, code="oauth_state_invalid",
            )
        await self.openai_oauth.complete_login(
            callback_url=callback_url, code=code, state=state,
        )
        self.openai_provider.notify_login()
        return self.openai_settings_snapshot()

    async def complete_openai_oauth_callback(
        self, params: dict[str, str],
    ) -> dict[str, Any]:
        from urllib.parse import urlencode

        callback_url = (
            "http://localhost/oauth/openai/callback?" + urlencode(params)
        )
        await self.openai_oauth.complete_login(callback_url=callback_url)
        self.openai_provider.notify_login()
        return self.openai_settings_snapshot()

    async def logout_openai(self) -> dict[str, Any]:
        await self.openai_oauth.logout()
        return self.openai_settings_snapshot()

    def _get_client(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(
                trust_env=False,
                timeout=httpx.Timeout(
                    timeout=self.cfg.read_timeout,
                    connect=self.cfg.connect_timeout,
                    pool=self.cfg.connect_timeout,
                ),
            )
        return self._client

    def apply_lifecycle(self, payload: dict[str, Any]) -> None:
        """Replace controller-owned model/node availability state."""
        models = payload.get("models")
        if not isinstance(models, dict):
            raise ValueError("models must be an object")
        if "version" in payload or "managed" in payload:
            self._lifecycle_managed = True
        previous = self._lifecycle
        clean: dict[str, dict[str, Any]] = {}
        for public_id, value in models.items():
            if not isinstance(public_id, str) or not isinstance(value, dict):
                continue
            state = str(value.get("state") or "disabled")
            raw_nodes = value.get("nodes")
            nodes: dict[str, bool] = {}
            if isinstance(raw_nodes, dict):
                for name, node_value in raw_nodes.items():
                    if isinstance(node_value, str):
                        nodes[str(name)] = node_value == "ready"
                    else:
                        nodes[str(name)] = bool(node_value)
            clean[public_id] = {"state": state, "nodes": nodes}
            old_nodes = (previous.get(public_id) or {}).get("nodes") or {}
            for instance, ready in nodes.items():
                if ready and not bool(old_nodes.get(instance)):
                    # A validated/recovered node starts with a clean streak.
                    self._failure_state.pop(instance, None)
        self._lifecycle = clean
        # Enabled/ready nodes are new candidates; re-check queued requests.
        self._wake_waiter()

    def lifecycle_snapshot(self) -> dict[str, Any]:
        return json.loads(json.dumps(self._lifecycle))

    def _lifecycle_state(self, model: str) -> dict[str, Any] | None:
        base = model.partition("@")[0]
        return self._lifecycle.get(base)

    def _route_allowed(self, model: str, instance: str) -> bool:
        state = self._lifecycle_state(model)
        if state is None:
            return not self._lifecycle_managed
        return bool(state.get("nodes", {}).get(instance, False))

    def _assert_model_available(self, model: str) -> None:
        state = self._lifecycle_state(model)
        if state is None:
            if not self._lifecycle_managed:
                return
            raise OpenAIError(
                f"The model `{model}` is disabled.",
                status_code=503,
                error_type="server_error",
                code="model_disabled",
            )
        status = str(state.get("state") or "disabled")
        if status in {"ready", "degraded"}:
            return
        codes = {
            "disabled": ("model_disabled", "The model is disabled."),
            "preparing": ("model_not_ready", "The model is preparing."),
            "draining": ("model_draining", "The model is draining."),
            "unavailable": (
                "model_unavailable",
                "The model is temporarily unavailable.",
            ),
            "blocked": (
                "model_unavailable",
                "The model is blocked and needs manual retry.",
            ),
        }
        code, message = codes.get(status, codes["unavailable"])
        raise OpenAIError(
            f"{message} `{model}`",
            status_code=503,
            error_type="server_error",
            code=code,
        )

    def _assert_node_available(self, model: str, instance: str) -> None:
        if not self._route_allowed(model, instance):
            raise OpenAIError(
                f"No healthy local instances are available for `{model}`.",
                status_code=503,
                error_type="server_error",
                code="no_healthy_instances",
            )

    def _pinned_route(self, model: str) -> tuple[str, dict[str, str]] | None:
        public_id, separator, pin = model.partition("@")
        if not separator:
            return None
        for name, entry in self.instances.items():
            if entry["model"] == public_id and entry["node_id"] == pin:
                return name, entry
        raise _not_found(model)

    def _route(self, model: str) -> tuple[str, dict[str, str]]:
        pinned = self._pinned_route(model)
        if pinned is not None:
            return pinned
        if "@" in model:
            raise _not_found(model)
        candidates = [
            (name, entry)
            for name, entry in self.instances.items()
            if entry["model"] == model
        ]
        if len(candidates) == 1:
            return candidates[0]
        raise _not_found(model)

    def _note_route_result(
        self,
        name: str,
        ok: bool,
        *,
        status_code: int | None = None,
        error: str | None = None,
        stage: str = "request",
    ) -> None:
        now = time.time()
        state = self._failure_state.setdefault(
            name,
            {
                "signature": None,
                "category": None,
                "detail": None,
                "consecutive": 0,
                "failure_times": [],
                "failure_started_ts": None,
                "last_failure_ts": None,
                "last_success_ts": None,
            },
        )
        if ok:
            state.update(
                signature=None,
                category=None,
                detail=None,
                consecutive=0,
                failure_times=[],
                failure_started_ts=None,
                last_success_ts=now,
            )
            return
        failure = classify_failure(status_code, error, stage=stage)
        if state["signature"] != failure.signature:
            state["failure_times"] = []
        times = [
            float(value)
            for value in (state.get("failure_times") or [])
            if now - float(value) <= 600
        ]
        times.append(now)
        state["failure_times"] = times[-3:]
        state["signature"] = failure.signature
        state["category"] = failure.category
        state["detail"] = failure.detail
        state["consecutive"] = len(times)
        state["failure_started_ts"] = times[0]
        state["last_failure_ts"] = now

    def _failure_snapshot(self) -> dict[str, dict[str, Any]]:
        now = time.time()
        result: dict[str, dict[str, Any]] = {}
        for name, state in self._failure_state.items():
            result[name] = {
                **state,
                "last_failure_age_s": (
                    round(now - state["last_failure_ts"], 1)
                    if state.get("last_failure_ts")
                    else None
                ),
                "last_success_age_s": (
                    round(now - state["last_success_ts"], 1)
                    if state.get("last_success_ts")
                    else None
                ),
                "failure_age_s": (
                    round(now - state["failure_started_ts"], 1)
                    if state.get("failure_started_ts")
                    else None
                ),
            }
        return result

    async def _healthy_instances(self, names: list[str]) -> set[str]:
        """Probe candidates in parallel; cache successes, not failures.

        A wrapper's answer can only reflect reservations made before the
        probe was dispatched, so each node's reservation sequence is
        snapshotted first and stored with the payload. ``_load`` counts every
        reservation made after that mark, including ones already released, so
        a lane the wrapper still runs is not forgotten until a fresh sample.
        Concurrent gathers are ordered by a generation counter: an older probe
        never overwrites a newer sample.
        """
        now = time.monotonic()
        due = [
            name for name in names
            if not self._health_cache.get(name, (False, 0.0))[0]
            or now - self._health_cache[name][1] >= 5
        ]
        if due:
            self._health_generation += 1
            generation = self._health_generation
            marks = {
                name: self._reserve_seq.get(name, 0) for name in due
            }

            async def probe(name: str) -> tuple[str, bool, dict[str, Any]]:
                inst = self.instances[name]
                try:
                    response = await self._get_client().get(
                        inst["url"] + "/health", timeout=2.0,
                    )
                    payload = response.json()
                    ok = response.status_code == 200 and payload.get("ok") is True
                except Exception:
                    ok = False
                    payload = {}
                return name, ok, payload

            checked = await asyncio.gather(*(probe(name) for name in due))
            for name, ok, payload in checked:
                if generation < self._wrapper_probe_generation.get(name, 0):
                    # A newer gather already published this node's sample and
                    # its matching reservation mark.
                    continue
                self._wrapper_probe_generation[name] = generation
                if ok:
                    self._health_cache[name] = (True, now)
                    self._instance_states[name] = payload
                    queue = payload.get("queue")
                    if isinstance(queue, dict):
                        self._sample_mark[name] = marks[name]
                    else:
                        self._sample_mark.pop(name, None)
                else:
                    self._health_cache.pop(name, None)
                    self._instance_states.pop(name, None)
                    self._sample_mark.pop(name, None)
        return {name for name in names if self._health_cache.get(name, (False, 0))[0]}

    def _is_active(self, name: str) -> bool:
        """Missing freezer metadata means an older, always-active wrapper."""
        idle = self._instance_states.get(name, {}).get("idle_freezer")
        return not isinstance(idle, dict) or idle.get("state") != "frozen"

    def _reserved(self, name: str) -> int:
        return self._inflight.get(name, 0) + self._probe_inflight.get(name, 0)

    def _wrapper_queue(self, name: str) -> dict[str, Any] | None:
        """The wrapper's own admission block, when it publishes one."""
        queue = self._instance_states.get(name, {}).get("queue")
        return queue if isinstance(queue, dict) else None

    @staticmethod
    def _queue_count(queue: dict[str, Any] | None, key: str) -> int:
        if queue is None:
            return 0
        try:
            return max(0, int(queue.get(key, 0) or 0))
        except (TypeError, ValueError):
            return 0

    def _wrapper_queued(self, name: str) -> int:
        return self._queue_count(self._wrapper_queue(name), "queued")

    def _note_reservation(self, name: str) -> None:
        """Count a real router slot reservation since the last sample."""
        self._reserve_seq[name] = self._reserve_seq.get(name, 0) + 1

    def _load(self, name: str) -> int:
        """Slots occupied on a wrapper, for admission.

        The wrapper publishes its own ``queue.in_use`` in the same ``/health``
        payload the router already probes. It includes the requests this
        router sent at that moment, so ``_load`` adds only the reservations
        made after the probe was dispatched. That count is gross, not live:
        a lane released at its race's win keeps counting until a fresher
        sample covers it, because the wrapper frees its semaphore slot on its
        own schedule (and can retry upstream capacity errors first). The
        observed in_use is never lowered by a local release. A node whose
        wrapper reports waiters is full regardless of the arithmetic (see
        ``_slot_free``); a wrapper without a queue block, or one whose sample
        predates this bookkeeping, keeps the historical router counters.
        """
        if name.startswith("opencode-go/"):
            leaf = self.opencode_go._leaves.get(name)
            return leaf.inflight if leaf is not None else 0
        reserved = self._reserved(name)
        queue = self._wrapper_queue(name)
        if queue is None:
            return reserved
        in_use = self._queue_count(queue, "in_use")
        mark = self._sample_mark.get(name)
        if mark is None:
            return max(reserved, in_use)
        capacity = self._capacity(name)
        since = min(
            capacity,
            max(0, self._reserve_seq.get(name, 0) - mark),
        )
        return max(reserved, in_use + since)

    def _slot_free(self, name: str) -> bool:
        """True when a new lane may be reserved without overfilling the wrapper."""
        if self._wrapper_queued(name) > 0:
            return False
        return self._load(name) < self._capacity(name)

    def _least_loaded(self, names: list[str]) -> str:
        return min(names, key=lambda name: (self._load(name), name))

    def _capacity(self, name: str) -> int:
        """Local wrapper cap; older wrappers retain the historical default 2."""
        queue = self._instance_states.get(name, {}).get("queue")
        if isinstance(queue, dict):
            try:
                return max(1, int(queue["max_concurrency"]))
            except (KeyError, TypeError, ValueError):
                pass
        return 2

    def _choose_free(
        self,
        candidates: list[str],
        key: tuple[str, str],
        now: float,
        *,
        race_lane: bool = False,
        avoid: set[str] | None = None,
    ) -> str | None:
        """Reserve one business slot; None means every candidate is full.

        Probe reservations count toward CAPACITY, so a wrapper cannot be
        overfilled by admitting business traffic on top of a running probe.
        Business selection ordering uses business inflight, so probes do not
        skew where business is balanced; overflow accounting uses ``_load``.
        ``avoid`` skips nodes a race already placed a lane on.
        """
        sticky = None if proxy_test.get() else self._affinity.get(key, (None, 0.0))[0]
        pool = [
            name for name in candidates if not avoid or name not in avoid
        ]
        free = [name for name in pool if self._slot_free(name)]
        if not free:
            return None
        active_free = [name for name in free if self._is_active(name)]
        if not race_lane and sticky in free and (sticky in active_free or not active_free):
            chosen = sticky
            self._sticky_routes += 1
        else:
            # Select within the active pool. Sorting all candidates first
            # would let the name tie-breaker pick a frozen node again.
            chosen = min(
                active_free or free,
                key=lambda n: (self._inflight.get(n, 0), n),
            )
            if (
                not race_lane and sticky in candidates
                and self._load(sticky) >= self._capacity(sticky)
            ):
                self._overflow_routes += 1
                if not proxy_attempt.get():
                    self._direct_overflow += 1
        self._inflight[chosen] = self._inflight.get(chosen, 0) + 1
        self._note_reservation(chosen)
        if not proxy_test.get():
            self._affinity[key] = (chosen, now)
            self._routes_total += 1
        return chosen

    def _wake_waiter(self, model: str | None = None) -> None:
        """Wake the oldest waiter for a model whose capacity may have changed."""
        if model is None:
            for queued_model in self._waiters:
                self._wake_waiter(queued_model)
            return
        # A release changes only this model. A discovery/lifecycle change uses
        # model=None and wakes every queue head, without bypassing FIFO order.
        queue = self._waiters.get(model)
        if queue:
            waiter = queue[0]
            if not waiter.done():
                waiter.set_result(None)

    def _queue_timeout_error(self) -> OpenAIError:
        return OpenAIError(
            "No local instance freed a slot within "
            f"{self.cfg.router_queue_timeout_s:g}s; retry later.",
            status_code=503,
            error_type="server_error",
            code="queue_timeout",
        )

    async def _select(
        self, body: dict[str, Any], *, monitor_probe: bool = False,
        exclude: set[str] | None = None,
        allow_queue: bool = True,
    ) -> tuple[str, dict[str, str]]:
        """Auto-route business traffic or a fresh, unrecorded probe session.

        Business requests reserve a wrapper slot before they are forwarded.
        When every candidate is full they wait here, not inside one wrapper,
        so the next freed slot can serve any waiting request. Pinned targets
        and monitor probes keep their existing non-waiting behavior.

        ``exclude`` skips nodes that just failed over. ``allow_queue=False``
        turns selection into a single immediate attempt: a capacity retry
        must not wait in line behind the requests already queued.
        """
        await self.refresh()
        model = str(body.get("model") or "")
        self._assert_model_available(model)
        pinned = self._pinned_route(model)
        if pinned is not None:
            self._assert_node_available(model, pinned[0])
            return pinned
        if "@" in model:
            raise _not_found(model)

        key = (model, session_key(body))
        queued_at: float | None = None
        waiter: asyncio.Future[None] | None = None
        deadline: float | None = None
        try:
            while True:
                if deadline is not None and time.monotonic() >= deadline:
                    self._queue_timeouts_total += 1
                    raise self._queue_timeout_error()
                # Self-throttled to one discovery scan per 15 s; also lets a
                # waiting request notice a newly added instance.
                await self.refresh()
                async with self._route_lock:
                    now = time.monotonic()
                    self._affinity = {
                        affinity_key: (name, seen)
                        for affinity_key, (name, seen) in self._affinity.items()
                        if name in self.instances
                        and now - seen < self.cfg.router_affinity_ttl_s
                    }
                    registered = sorted(
                        name for name, entry in self.instances.items()
                        if entry["model"] == model
                        and self._route_allowed(model, name)
                    )
                    if not registered:
                        if self._lifecycle_state(model) is not None:
                            raise OpenAIError(
                                "No healthy local instances are available for "
                                f"`{model}`.",
                                status_code=503,
                                error_type="server_error",
                                code="no_healthy_instances",
                            )
                        if model_by_public_id(model) is not None:
                            raise OpenAIError(
                                f"No local instances are available for `{model}`.",
                                status_code=503,
                                error_type="server_error",
                                code="no_instances",
                            )
                        raise _not_found(model)
                healthy = await self._healthy_instances(registered)
                async with self._route_lock:
                    now = time.monotonic()
                    candidates = [name for name in registered if name in healthy]
                    if exclude:
                        candidates = [
                            name for name in candidates if name not in exclude
                        ]
                    if not candidates:
                        raise OpenAIError(
                            "No healthy local instances are available for "
                            f"`{model}`.",
                            status_code=503,
                            error_type="server_error",
                            code="no_healthy_instances",
                        )
                    if monitor_probe:
                        # Probe selection prefers genuinely spare wrappers.
                        # The reservation below also counts toward business
                        # admission because the semaphore is shared, but it
                        # never affects business counters or affinity.
                        free = [
                            name for name in candidates
                            if self._slot_free(name)
                        ]
                        active_free = [
                            name for name in free if self._is_active(name)
                        ]
                        chosen = self._least_loaded(
                            active_free or free or candidates
                        )
                        self._probe_inflight[chosen] = (
                            self._probe_inflight.get(chosen, 0) + 1
                        )
                        self._note_reservation(chosen)
                        log.info(
                            "monitor probe route model=%s instance=%s",
                            model, chosen,
                        )
                        return chosen, self.instances[chosen]
                    queue = self._waiters.get(model)
                    if not allow_queue:
                        # A capacity retry never joins the FIFO: it either
                        # finds a spare slot on another node right now or the
                        # caller reports the original upstream error.
                        chosen = self._choose_free(candidates, key, now)
                        if chosen is None:
                            raise OpenAIError(
                                f"No spare local instance for `{model}`.",
                                status_code=503,
                                error_type="server_error",
                                code="no_healthy_instances",
                            )
                        log.info(
                            "capacity retry route model=%s instance=%s",
                            model, chosen,
                        )
                        return chosen, self.instances[chosen]
                    if queue and (queued_at is None or queue[0] is not waiter):
                        # Only the head may reserve capacity. A later waiter
                        # must not win while the head is checking health.
                        self._wake_waiter(model)
                    else:
                        chosen = self._choose_free(candidates, key, now)
                        if chosen is not None:
                            waited_ms = (
                                round((time.monotonic() - queued_at) * 1000, 1)
                                if queued_at is not None else 0.0
                            )
                            log.info(
                                "route model=%s instance=%s inflight=%d "
                                "queue_ms=%s",
                                model, chosen, self._inflight[chosen], waited_ms,
                            )
                            # Release this waiter before waking the next one;
                            # a second free slot must not go to a new request.
                            if waiter is not None:
                                assert queue is not None
                                queue.remove(waiter)
                                if not queue:
                                    self._waiters.pop(model, None)
                                self._wake_waiter(model)
                            return chosen, self.instances[chosen]
                    if queued_at is None:
                        limit = self.cfg.router_queue_max
                        if limit > 0 and self._queued_now >= limit:
                            raise OpenAIError(
                                "The local router admission queue is full; "
                                "retry later.",
                                status_code=503,
                                error_type="server_error",
                                code="router_busy",
                            )
                        self._queued_now += 1
                        self._queue_waits_total += 1
                        queued_at = time.monotonic()
                        if self.cfg.router_queue_timeout_s > 0:
                            deadline = (
                                queued_at + self.cfg.router_queue_timeout_s
                            )
                        waiter = asyncio.get_running_loop().create_future()
                        self._waiters.setdefault(model, deque()).append(waiter)
                        log.info(
                            "route queued model=%s candidates=%d queue=%d",
                            model, len(candidates), self._queued_now,
                        )
                # Wake on a release, but recheck at least every few seconds so
                # capacity that appears without one is not missed: a newly
                # discovered node, a recovered health probe or a lifecycle
                # transition back to ready.
                wait_s = self._queue_recheck_s
                if deadline is not None:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        self._queue_timeouts_total += 1
                        raise self._queue_timeout_error()
                    if remaining < wait_s:
                        wait_s = remaining
                try:
                    # Keep the future in the FIFO even when woken: its task
                    # still owns queue membership until reservation or exit.
                    await asyncio.wait_for(
                        asyncio.shield(waiter), wait_s,
                    )
                except TimeoutError:
                    if deadline is not None and time.monotonic() >= deadline:
                        self._queue_timeouts_total += 1
                        raise self._queue_timeout_error() from None
                # A wake can be unsuccessful (a probe/pin still owns the
                # slot, or another model was woken). Rearm before waiting
                # again so a completed future never causes a busy loop.
                queue = self._waiters.get(model)
                if queue and queue[0] is waiter:
                    replacement = asyncio.get_running_loop().create_future()
                    queue[0] = replacement
                    waiter = replacement
        finally:
            if queued_at is not None:
                self._queued_now = max(0, self._queued_now - 1)
                self._queue_wait_ms_total += (
                    time.monotonic() - queued_at
                ) * 1000
                self._queue_wait_samples_total += 1
            if waiter is not None:
                queue = self._waiters.get(model)
                if queue and waiter in queue:
                    queue.remove(waiter)
                    if not queue:
                        self._waiters.pop(model, None)
                # If a different waiter finished, the released slot may still
                # be free; wake the next oldest without yielding the lock.
                if not waiter.done():
                    waiter.cancel()
                self._wake_waiter(model)

    def _probe_targets(self) -> list[tuple[str, str]]:
        """One unified probe per enabled model, never per physical endpoint."""
        playground = sorted({
            entry["model"] for entry in self.instances.values()
            if (
                entry["model"]
                and (model := model_by_public_id(entry["model"])) is not None
                and (
                    model.enabled
                    or (
                        (control := self._lifecycle_state(entry["model"]))
                        is not None
                        and control.get("state") in {"ready", "degraded"}
                    )
                )
            )
        })
        nim = self.nim_pool.snapshot()
        nim_models = sorted(nim.get("models") or []) if nim.get("configured") else []
        go = self.opencode_go.snapshot()
        go_models = sorted(go.get("models") or []) if go.get("configured") else []
        return (
            [("playground", model) for model in playground]
            + [("nim", model) for model in nim_models]
            + [("opencode_go", model) for model in go_models]
        )

    def _empty_probe_state(
        self, provider: str, model: str, *, status: str = "unknown"
    ) -> dict[str, Any]:
        return {
            "provider": provider,
            "model": model,
            "target": "–",
            "status": status,
            "checked_ts": None,
            "http_status": None,
            "tps": None,
            "ttft_ms": None,
            "completion_tokens": None,
            "elapsed_ms": None,
            "timings": {},
            "error": None,
        }

    async def _probe_model(self, provider: str, model: str) -> None:
        """Run at most one complete, bounded attempt per model."""
        running = self._probe_attempts.get(model)
        if running is not None and not running.done():
            return
        task = tracked_task(
            self._probe_model_once(provider, model),
            name=f"nim-model-probe:{model}",
        )
        self._probe_attempts[model] = task
        try:
            # Settings changes cancel only this attempt, not the parent probe
            # cycle. A later cycle may probe a re-enabled model again.
            await asyncio.shield(task)
        except asyncio.CancelledError:
            if asyncio.current_task().cancelling():
                task.cancel()
            if task.cancelled() and not asyncio.current_task().cancelling():
                return
            raise
        finally:
            if task.cancelled():
                # Let the child finish its cleanup before reporting a release.
                await asyncio.gather(task, return_exceptions=True)
            if self._probe_attempts.get(model) is task:
                self._probe_attempts.pop(model, None)

    async def _probe_model_once(self, provider: str, model: str) -> None:
        go_generation = self._go_probe_generation
        nim_generation = self._nim_probe_generation
        nonce = uuid.uuid4().hex
        body = {
            "model": model,
            "messages": [{
                "role": "user",
                "content": _PROBE_PROMPT,
            }],
            "stream": True,
            "stream_options": {"include_usage": True},
            "max_tokens": self.cfg.nim_probe_max_tokens,
        }
        target = "–"
        selected_name: str | None = None
        self._probe_dispatch[model] = time.time()
        try:
            async with asyncio.timeout(max(0.001, self.cfg.nim_probe_timeout_s)):
                if provider == "nim":
                    account, result = await self.nim_pool.probe_model(
                        model,
                        body,
                        session=nonce,
                        timeout=self.cfg.nim_probe_timeout_s,
                        max_tokens=self.cfg.nim_probe_max_tokens,
                        outer_deadline=True,
                    )
                    target = f"@{account}"
                elif provider == "opencode_go":
                    account, result = await self.opencode_go.probe_model(
                        model,
                        body,
                        session=f"ses_probe_{nonce}",
                        timeout=self.cfg.nim_probe_timeout_s,
                        max_tokens=self.cfg.nim_probe_max_tokens,
                        outer_deadline=True,
                    )
                    target = f"@{account}"
                else:
                    selected_name, inst = await self._select(
                        body, monitor_probe=True
                    )
                    target = f"@{inst['node_id'] or selected_name}"
                    result = await measure_stream(
                        self._get_client(),
                        url=inst["url"] + "/v1/chat/completions",
                        payload=body,
                        headers=probe_headers(
                            inst["probe_key"], nonce,
                            timeout=self.cfg.nim_probe_timeout_s,
                        ),
                        timeout=self.cfg.nim_probe_timeout_s,
                        outer_deadline=True,
                    )
            ok = bool(result.get("ok"))
            state = self._empty_probe_state(
                provider, model, status="healthy" if ok else "unhealthy"
            )
            state.update({
                "target": target,
                "checked_ts": time.time(),
                "http_status": result.get("http_status"),
                "tps": result.get("tps") if ok else None,
                "ttft_ms": result.get("ttft_ms") if ok else None,
                "completion_tokens": (
                    result.get("completion_tokens") if ok else None
                ),
                "elapsed_ms": result.get("elapsed_ms") if ok else None,
                "timings": result.get("timings") or {},
                "error": None if ok else (result.get("error") or "probe failed"),
            })
            if ok:
                log.info(
                    "model probe model=%s target=%s tps=%s ttft_ms=%s",
                    model, target, state["tps"], state["ttft_ms"],
                )
            else:
                log.warning(
                    "model probe failed model=%s target=%s: %s",
                    model, target, state["error"],
                )
        except asyncio.CancelledError:
            # Reconfiguration explicitly discards this attempt. Do not turn a
            # late cancellation into fresh health, even for unusual upstreams
            # that delay or suppress cancellation during stream cleanup.
            if provider == "nim" and nim_generation != self._nim_probe_generation:
                return
            raise
        except TimeoutError:
            if provider == "nim" and nim_generation != self._nim_probe_generation:
                return
            state = self._empty_probe_state(provider, model, status="unhealthy")
            state.update({
                "target": target,
                "checked_ts": time.time(),
                "error": (
                    "probe exceeded total timeout of "
                    f"{self.cfg.nim_probe_timeout_s:g}s"
                ),
            })
            log.warning("model probe failed model=%s: %s", model, state["error"])
        except Exception as exc:  # noqa: BLE001 - expose probe failures
            if provider == "nim" and nim_generation != self._nim_probe_generation:
                return
            state = self._empty_probe_state(provider, model, status="unhealthy")
            state.update({
                "target": target,
                "checked_ts": time.time(),
                "error": f"{type(exc).__name__}: {exc}"[:300],
            })
            log.warning("model probe failed model=%s: %s", model, state["error"])
        finally:
            if selected_name is not None:
                self._release_probe(selected_name)
            self._probe_dispatch.pop(model, None)
        current_task = asyncio.current_task()
        if (
            provider == "opencode_go"
            and (
                current_task is not None and current_task.cancelled()
                or go_generation != self._go_probe_generation
                or model not in self.opencode_go.public_models
                or not self.opencode_go.configured
            )
        ):
            return
        if provider == "nim" and (
            nim_generation != self._nim_probe_generation
            or model not in self.nim_pool.models
            or not self.nim_pool.keys
        ):
            return
        self._probes[model] = state
        # Only valid samples enter detection TPS/TTFT. Failed probes remain
        # visible in _probes, but never fabricate zero-valued measurements.
        if state.get("status") == "healthy":
            samples = self._probe_history.setdefault(model, deque(maxlen=5760))
            samples.append({
                "provider": provider,
                "model": model,
                "target": state.get("target"),
                "checked_ts": state.get("checked_ts"),
                "http_status": state.get("http_status"),
                "tps": state.get("tps"),
                "ttft_ms": state.get("ttft_ms"),
                "completion_tokens": state.get("completion_tokens"),
                "elapsed_ms": state.get("elapsed_ms"),
                "timings": state.get("timings") or {},
            })

    async def probe_models(self, *, skip_nim_models: set[str] | None = None) -> None:
        """Probe each enabled unified model through its automatic route."""
        # Refresh discovery once before selecting enabled models. Selection
        # itself follows normal health checks and never records business use.
        await self.refresh()
        specs = self._probe_targets()
        known = {model for _, model in specs}
        self._probes = {
            model: state for model, state in self._probes.items() if model in known
        }
        self._probe_history = {
            model: samples for model, samples in self._probe_history.items()
            if model in known
        }
        self._probe_attempts = {
            model: attempt for model, attempt in self._probe_attempts.items()
            if model in known
        }
        self._probe_dispatch = {
            model: ts for model, ts in self._probe_dispatch.items() if model in known
        }
        skip_nim_models = skip_nim_models or set()
        dispatch_specs = [
            (provider, model)
            for provider, model in specs
            if not (provider == "nim" and model in skip_nim_models)
        ]
        for provider, model in dispatch_specs:
            self._probes.setdefault(
                model, self._empty_probe_state(provider, model)
            )
        await asyncio.gather(
            *(
                self._probe_model(provider, model)
                for provider, model in dispatch_specs
            ),
            return_exceptions=False,
        )

    def _probe_snapshot(self) -> dict[str, dict[str, Any]]:
        now = time.time()
        max_age = (
            max(1.0, self.cfg.nim_probe_interval_s) * 2
            + self.cfg.nim_probe_timeout_s
        )
        snapshot: dict[str, dict[str, Any]] = {}
        for model, state in self._probes.items():
            item = dict(state)
            result_ts = item.get("checked_ts")
            dispatch_ts = self._probe_dispatch.get(model)
            # A dispatch marks the absence of a newer result; it must not
            # refresh the age of a previous healthy/failed result.
            age_ts = min(
                (value for value in (result_ts, dispatch_ts) if value is not None),
                default=None,
            )
            age = (
                round(max(0.0, now - age_ts), 1) if age_ts is not None else None
            )
            stale = age_ts is not None and now - age_ts > max_age
            item["checked_age_s"] = age
            item["stale"] = stale
            if stale:
                item["status"] = "unknown"
                item["tps"] = None
                item["ttft_ms"] = None
                item["timings"] = {}
                item["error"] = "probe data expired"
            snapshot[model] = item
        return snapshot

    async def _probe_cycle(self) -> None:
        with admission("router") as accepted:
            if accepted:
                await self._run_probes_and_recovery()

    async def _run_probes_and_recovery(self) -> None:
        due_models = self.nim_pool.due_recovery_models()
        await self.probe_models(skip_nim_models=due_models)
        while self.nim_pool.due_recovery_models():
            with admission("router") as accepted:
                if not accepted:
                    break
                await self.nim_pool.recover_due()

    async def _probe_loop(self) -> None:
        interval = max(1.0, self.cfg.nim_probe_interval_s)
        while True:
            started = time.monotonic()
            try:
                await self._probe_cycle()
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 - keep probing after failures
                log.exception("model probe cycle failed")
            # An overlong cycle starts the next one immediately; never sleep
            # for an unrelated one-second minimum or delay cancellation.
            await asyncio.sleep(max(0.0, interval - (time.monotonic() - started)))

    async def startup(self) -> None:
        if self._probe_task is None or self._probe_task.done():
            self._probe_task = asyncio.create_task(
                self._probe_loop(), name="nim-model-probes"
            )
        await self.openai_provider.startup()

    @staticmethod
    def _token_count(value: Any) -> int:
        """Coerce an upstream token field without trusting its type.

        Usage is upstream-controlled data: a malformed value must not raise
        into the race (where it would look like an internal fault) or crash an
        otherwise valid completion.
        """
        try:
            return int(value or 0)
        except (TypeError, ValueError, OverflowError):
            return 0

    def _record_usage(self, payload: Any) -> None:
        if proxy_test.get():
            return
        usage = payload.get("usage") if isinstance(payload, dict) else None
        if not isinstance(usage, dict):
            return
        prompt = self._token_count(usage.get("prompt_tokens"))
        self._prompt_tokens_total += prompt
        if not proxy_attempt.get():
            self._direct_prompt += prompt
        self._completion_tokens_total += self._token_count(
            usage.get("completion_tokens")
        )
        details = usage.get("prompt_tokens_details")
        if isinstance(details, dict):
            cached = self._token_count(details.get("cached_tokens"))
            self._cached_tokens_total += cached
            if not proxy_attempt.get():
                self._direct_cached += cached

    def _observe_sse(self, chunk: bytes) -> str | None:
        error: str | None = None
        for block in chunk.split(b"\n\n"):
            if not block.startswith(b"data:"):
                continue
            raw = block[5:].strip()
            if raw == b"[DONE]":
                continue
            try:
                payload = json.loads(raw)
            except (ValueError, AttributeError, TypeError):
                continue
            if isinstance(payload, dict) and payload.get("error"):
                error = json.dumps(payload["error"], ensure_ascii=False)[:500]
            self._record_usage(payload)
        return error

    def _wrapper_queue_snapshot(
        self,
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        """Per-node wrapper admission plus a stable fleet aggregate."""
        per_node: dict[str, Any] = {}
        totals: dict[str, Any] = {
            "in_use": 0, "queued": 0, "nodes": 0,
            "nodes_queued": 0, "queue_waits_total": 0, "releases_total": 0,
            "slot_hold_samples_total": 0, "slot_hold_ms_avg": 0.0,
        }
        hold_ms_total = 0.0
        for name in sorted(self.instances):
            queue = self._wrapper_queue(name)
            if queue is None:
                continue
            in_use = self._queue_count(queue, "in_use")
            queued = self._queue_count(queue, "queued")
            waits = self._queue_count(queue, "queue_waits_total")
            releases = self._queue_count(queue, "releases_total")
            hold_samples = self._queue_count(queue, "slot_hold_samples_total")
            try:
                average = max(
                    0.0, round(float(queue.get("queue_wait_ms_avg") or 0.0), 1),
                )
            except (TypeError, ValueError):
                average = 0.0
            try:
                hold_average = max(
                    0.0, float(queue.get("slot_hold_ms_avg") or 0.0),
                )
            except (TypeError, ValueError):
                hold_average = 0.0
            per_node[name] = {
                "in_use": in_use,
                "queued": queued,
                "max_concurrency": self._capacity(name),
                "queue_waits_total": waits,
                "queue_wait_ms_avg": average,
                "releases_total": releases,
                "slot_hold_samples_total": hold_samples,
                "slot_hold_ms_avg": round(hold_average, 1),
            }
            totals["in_use"] += in_use
            totals["queued"] += queued
            totals["nodes"] += 1
            totals["nodes_queued"] += 1 if queued else 0
            totals["queue_waits_total"] += waits
            totals["releases_total"] += releases
            totals["slot_hold_samples_total"] += hold_samples
            hold_ms_total += hold_average * hold_samples
        if totals["slot_hold_samples_total"]:
            totals["slot_hold_ms_avg"] = round(
                hold_ms_total / totals["slot_hold_samples_total"], 1,
            )
        return per_node, totals

    def routing_metrics(self) -> dict[str, Any]:
        wrapper_queue, wrapper_queue_totals = self._wrapper_queue_snapshot()
        return {
            "affinity_entries": len(self._affinity),
            "routes_total": self._routes_total,
            "sticky_routes": self._sticky_routes,
            "overflow_routes": self._overflow_routes,
            "direct": {
                "overflow_routes": self._direct_overflow,
                "prompt_tokens_total": self._direct_prompt,
                "cached_tokens_total": self._direct_cached,
            },
            "queued_now": self._queued_now,
            "queue_waits_total": self._queue_waits_total,
            "queue_wait_samples_total": self._queue_wait_samples_total,
            "queue_wait_ms_avg": (
                round(
                    self._queue_wait_ms_total / self._queue_wait_samples_total,
                    1,
                )
                if self._queue_wait_samples_total else 0.0
            ),
            "queue_timeouts_total": self._queue_timeouts_total,
            "prompt_tokens_total": self._prompt_tokens_total,
            "completion_tokens_total": self._completion_tokens_total,
            "cached_tokens_total": self._cached_tokens_total,
            "cache_hit_rate": round(
                self._cached_tokens_total / self._prompt_tokens_total, 4
            ) if self._prompt_tokens_total else 0.0,
            "inflight": {
                **self._inflight,
                **{
                    model: leaf.inflight
                    for model, leaf in self.opencode_go._leaves.items()
                    if model in self.opencode_go.public_models
                    and self.opencode_go.configured
                },
                **{
                    model: leaf.inflight
                    for model, leaf in self.openai_provider._leaves.items()
                    if model in self.openai_provider.public_models()
                },
            },
            "probe_inflight": {
                name: count
                for name, count in self._probe_inflight.items()
                if count
            },
            # Wrapper-local admission, reported by each wrapper's /health. The
            # router gauge above counts only its own FIFO.
            "wrapper_queue": wrapper_queue,
            "wrapper_queue_totals": wrapper_queue_totals,
            "lifecycle": self.lifecycle_snapshot(),
            "maintenance": self.maintenance.snapshot(),
            "instance_failures": self._failure_snapshot(),
            "probes": self._probe_snapshot(),
            "probe_history": {
                model: list(samples)
                for model, samples in self._probe_history.items()
            },
            "nim": self.nim_pool.snapshot(),
            "opencode_go": self.opencode_go.snapshot(),
            "openai": self.openai_provider.snapshot(),
            "playground_race": self.playground_race_metrics(),
        }

    async def models(self) -> list[dict[str, Any]]:
        await self.refresh()
        entries: list[dict[str, Any]] = []
        groups: dict[str, list[tuple[str, dict[str, str]]]] = {}
        for name, entry in sorted(self.instances.items()):
            groups.setdefault(entry["model"], []).append((name, entry))
        for public_id, instances in sorted(groups.items()):
            if not public_id:
                continue
            control = self._lifecycle.get(public_id)
            if control is None and self._lifecycle_managed:
                continue
            if control is not None and control.get("state") not in {
                "ready", "degraded",
            }:
                continue
            ready_instances = [
                (name, entry)
                for name, entry in instances
                if self._route_allowed(public_id, name)
            ]
            if not ready_instances:
                continue
            entries.append({
                "id": public_id, "object": "model", "created": 0,
                "owned_by": "playground",
            })
            for _, entry in ready_instances:
                entries.append({
                    "id": f"{public_id}@{entry['node_id']}",
                    "object": "model", "created": 0,
                    "owned_by": entry.get("node", "local"),
                })
        entries.extend(self.nim_pool.model_entries())
        entries.extend(self.opencode_go.model_entries())
        entries.extend(self.openai_provider.model_entries())
        return entries

    async def health(self) -> dict[str, Any]:
        await self.refresh()
        enabled: list[str] = []
        inactive: list[dict[str, Any]] = []
        for name, entry in self.instances.items():
            state = self._lifecycle_state(entry["model"])
            if state is not None and not state.get("nodes", {}).get(name, False):
                # A controller-disabled node is intentionally offline. Keep it
                # visible for lifecycle diagnostics without marking readiness
                # red or probing a wrapper that should stay stopped.
                inactive.append({"name": name, "enabled": False})
            else:
                enabled.append(name)
        healthy = await self._healthy_instances(enabled)
        statuses = [{"name": name, "ok": name in healthy} for name in enabled]
        return {
            "ok": bool(statuses) and all(s["ok"] for s in statuses),
            "router": self.cfg.router_default,
            "instances": statuses,
            "instance_count": len(statuses),
            "inactive_instances": inactive,
            "inactive_instance_count": len(inactive),
            "nim": self.nim_pool.health(),
            "opencode_go": self.opencode_go.health(),
            "openai": self.openai_provider.health(),
        }

    async def refresh(self) -> None:
        now = time.time()
        if now - self._last_scan < 15:
            return
        async with self._refresh_lock:
            if time.time() - self._last_scan < 15:
                return
            self.instances = discover_instances(self.cfg.router_instances_dir)
            self._health_cache = {
                name: value for name, value in self._health_cache.items()
                if name in self.instances
            }
            self._reserve_seq = {
                name: value for name, value in self._reserve_seq.items()
                if name in self.instances
            }
            self._sample_mark = {
                name: value for name, value in self._sample_mark.items()
                if name in self.instances
            }
            self._wrapper_probe_generation = {
                name: value
                for name, value in self._wrapper_probe_generation.items()
                if name in self.instances
            }
            for name in self.instances:
                self._inflight.setdefault(name, 0)
                self._probe_inflight.setdefault(name, 0)
            self._last_scan = time.time()
            # Discovery may have added candidate capacity; let waiters retry.
            self._wake_waiter()

    async def proxy_chat(
        self,
        body: dict[str, Any],
        *,
        started: float | None = None,
        session: str | None = None,
        race_canary: bool | None = False,
        request_id: str | None = None,
    ) -> JSONResponse | StreamingResponse:
        """Forward one validated body; pinned names become wrapper names."""
        model = str(body.get("model") or "")
        # The openai/ prefix is exclusive: failures never fall through to
        # NIM, OpenCode Go or Playground.
        if model == "openai" or model.startswith("openai/"):
            return await self.openai_provider.forward(
                body, started=started, session=session,
            )
        nim_target = self.nim_pool.resolve(model)
        if nim_target is not None:
            base, pinned = nim_target
            return await self.nim_pool.forward(body, base, pinned, started=started)
        go_target = self.opencode_go.resolve(model)
        if go_target is not None:
            return await self.opencode_go.forward(
                body, go_target, started=started, session=session,
            )
        race_lanes, race_admission, race_scope = (
            self.playground_race_settings.admission_for(model)
            if "@" not in model and race_canary is not None else (1, "degraded", "canary")
        )
        if race_lanes > 1 and (race_scope == "all" or race_canary):
            self._playground_race_metrics["requests_total"] += 1
            self._race_model_metrics(model)["requests_total"] += 1
            self._race_begin(model)
            response: JSONResponse | StreamingResponse | None = None
            try:
                selected = await self._select_race_lanes(
                    body, race_lanes, admission=race_admission,
                )
                response = await race_playground(
                    self, body, selected, started=started,
                    request_id=request_id,
                )
                if isinstance(response, StreamingResponse):
                    response.body_iterator = self._race_track_stream(
                        model, response.body_iterator, response.status_code,
                    )
                else:
                    self._race_finish_response(model, response)
                return response
            except BaseException as exc:
                self._race_finish_exception(model, exc)
                raise
            finally:
                if response is None or not isinstance(response, StreamingResponse):
                    self._race_end(model)
        name = ""
        inst: dict[str, str] = {}
        payload: dict[str, Any] = {}
        url = ""
        client = self._get_client()
        aggregate = False
        # A pre-stream capacity error is safe to retry on another node: no
        # bytes reached the client and the upstream produced nothing we keep.
        # Pinned ``@node`` requests keep their no-failover contract.
        retried = False
        exclude: set[str] = set()
        last_response: JSONResponse | None = None
        while True:
            try:
                name, inst = await self._select(
                    body, exclude=exclude, allow_queue=not retried,
                )
            except OpenAIError:
                if last_response is not None:
                    # Failover found no spare node; the original upstream
                    # capacity error is more useful than a queue error.
                    return last_response
                raise
            payload = dict(body)
            if "@" in model:
                payload["model"] = inst["model"]
                self._inflight[name] = self._inflight.get(name, 0) + 1
                self._note_reservation(name)
            url = inst["url"] + "/v1/chat/completions"
            aggregate = not payload.get("stream")
            if aggregate:
                payload["stream"] = True
                stream_options = dict(payload.get("stream_options") or {})
                stream_options["include_usage"] = True
                payload["stream_options"] = stream_options
            if payload.get("stream"):
                try:
                    options = {}
                    if proxy_attempt.get():
                        options["headers"] = wrapper_origin_headers()
                    if proxy_test.get() and inst.get("probe_key"):
                        options["headers"] = probe_headers(
                            inst["probe_key"], uuid.uuid4().hex,
                            timeout=self.cfg.nim_probe_timeout_s,
                        )
                    cm = client.stream("POST", url, json=payload, **options)
                    upstream = await cm.__aenter__()
                except BaseException as exc:
                    if isinstance(exc, httpx.TimeoutException):
                        error = upstream_timeout_error(
                            exc,
                            read_timeout=self.cfg.read_timeout,
                            connect_timeout=self.cfg.connect_timeout,
                            stage="waiting for response headers",
                        )
                        self._note_route_result(
                            name, False, error=str(error), stage="stream_connect",
                        )
                        self._release(name)
                        raise error from exc
                    if isinstance(exc, Exception):
                        self._note_route_result(
                            name, False, error=f"{type(exc).__name__}: {exc}",
                            stage="stream_connect",
                        )
                    self._release(name)
                    raise
                if upstream.status_code >= 400:
                    response, category = await self._forward_error(
                        cm, upstream, name,
                    )
                    if (
                        category == "capacity"
                        and "@" not in model
                        and not retried
                    ):
                        retried = True
                        last_response = response
                        exclude.add(name)
                        async with self._route_lock:
                            self._drop_affinity(model, name)
                        log.info(
                            "capacity failover model=%s from=%s; "
                            "trying another node",
                            model, name,
                        )
                        continue
                    return response

                if aggregate:
                    collector = SseCompletionAggregator(payload, started=started)
                    try:
                        async for _ in collector.iter_chunks(upstream):
                            pass
                        result = collector.finish()
                        if "@" in model and isinstance(result, dict):
                            result = dict(result)
                            result["model"] = model
                        self._record_usage(result)
                        self._note_route_result(name, True, stage="request")
                        return JSONResponse(result)
                    except Exception as exc:
                        if isinstance(exc, httpx.TimeoutException):
                            error = upstream_timeout_error(
                                exc,
                                read_timeout=self.cfg.read_timeout,
                                connect_timeout=self.cfg.connect_timeout,
                                stage="non-streaming response",
                            )
                            self._note_route_result(
                                name, False, error=str(error), stage="request",
                            )
                            raise error from exc
                        error_text = str(exc) if isinstance(exc, OpenAIError) else (
                            f"{type(exc).__name__}: {exc}"
                        )
                        self._note_route_result(
                            name, False, error=error_text, stage="request",
                        )
                        raise
                    finally:
                        await cm.__aexit__(None, None, None)
                        self._release(name)

                async def stream():
                    error_text = None
                    completed = False
                    pending = b""
                    try:
                        async for chunk in upstream.aiter_bytes():
                            if "@" in model:
                                chunk = _restore_stream_model(chunk, model)
                            events, pending = complete_sse_events(pending + chunk)
                            for event in events:
                                sse_error = self._observe_sse(event)
                                if sse_error and error_text is None:
                                    error_text = sse_error
                                if sse_done(event):
                                    completed = True
                            yield chunk
                        completed = True
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        error_text = f"{type(exc).__name__}: {exc}"
                        raise
                    finally:
                        await cm.__aexit__(None, None, None)
                        self._release(name)
                        if error_text is not None:
                            self._note_route_result(
                                name, False, error=error_text, stage="stream",
                            )
                        elif completed:
                            self._note_route_result(name, True, stage="stream")

                return StreamingResponse(stream(), media_type="text/event-stream")
            raise AssertionError("non-streaming requests use the aggregation path")

    async def _select_race_lanes(
        self, body: dict[str, Any], count: int, *, admission: str,
    ) -> list[tuple[str, dict[str, str]]]:
        """Reserve all effective lanes at the FIFO head, on distinct nodes.

        One race never places two lanes on the same wrapper: repeated lanes
        share that wrapper's page, captcha broker and egress, so they add cost
        without adding an independent attempt. Degraded admission races
        ``min(N, healthy, distinct selectable)`` lanes, so a short fleet starts
        a smaller race instead of queueing for N or stacking lanes; strict
        admission keeps its all-N contract and waits for N distinct nodes.
        """
        await self.refresh()
        model = str(body.get("model") or "")
        self._assert_model_available(model)
        key = (model, session_key(body))
        queued_at: float | None = None
        waiter: asyncio.Future[None] | None = None
        deadline: float | None = None
        try:
            while True:
                if deadline is not None and time.monotonic() >= deadline:
                    self._queue_timeouts_total += 1
                    raise self._queue_timeout_error()
                await self.refresh()
                async with self._route_lock:
                    now = time.monotonic()
                    self._affinity = {
                        affinity_key: (name, seen)
                        for affinity_key, (name, seen) in self._affinity.items()
                        if name in self.instances
                        and now - seen < self.cfg.router_affinity_ttl_s
                    }
                    registered = sorted(
                        name for name, entry in self.instances.items()
                        if entry["model"] == model
                        and self._route_allowed(model, name)
                    )
                    if not registered:
                        if self._lifecycle_state(model) is not None:
                            raise OpenAIError(
                                "No healthy local instances are available for "
                                f"`{model}`.", status_code=503,
                                error_type="server_error", code="no_healthy_instances",
                            )
                        if model_by_public_id(model) is not None:
                            raise OpenAIError(
                                f"No local instances are available for `{model}`.",
                                status_code=503, error_type="server_error", code="no_instances",
                            )
                        raise _not_found(model)
                healthy = await self._healthy_instances(registered)
                async with self._route_lock:
                    now = time.monotonic()
                    candidates = [name for name in registered if name in healthy]
                    if not candidates:
                        raise OpenAIError(
                            "No healthy local instances are available for "
                            f"`{model}`.", status_code=503,
                            error_type="server_error", code="no_healthy_instances",
                        )
                    if len(candidates) < count and admission == "strict":
                        raise OpenAIError(
                            f"At least {count} healthy local instances are required "
                            f"to race `{model}`.", status_code=503,
                            error_type="server_error", code="race_nodes_unavailable",
                        )
                    target = count if admission == "strict" else min(count, len(candidates))
                    queue = self._waiters.get(model)
                    if queue and (queued_at is None or queue[0] is not waiter):
                        self._wake_waiter(model)
                    else:
                        eligible = [
                            name for name in candidates if self._slot_free(name)
                        ]
                        # Lanes go to distinct nodes only. Degraded admission
                        # races the distinct lanes it can actually use; strict
                        # keeps its all-N contract and waits for N nodes.
                        if admission != "strict":
                            target = min(target, len(eligible))
                        if target and len(eligible) >= target:
                            before = (
                                dict(self._affinity), self._routes_total,
                                self._sticky_routes, self._overflow_routes,
                            )
                            selected: list[str] = []
                            used: set[str] = set()
                            classifications: list[tuple[bool, bool]] = []
                            for _ in range(target):
                                sticky_before = self._sticky_routes
                                overflow_before = self._overflow_routes
                                chosen = self._choose_free(
                                    candidates, key, now,
                                    race_lane=bool(selected), avoid=used,
                                )
                                if chosen is None:
                                    break
                                selected.append(chosen)
                                used.add(chosen)
                                classifications.append((
                                    self._sticky_routes > sticky_before,
                                    self._overflow_routes > overflow_before,
                                ))
                            if len(selected) == target:
                                if waiter is not None:
                                    assert queue is not None
                                    queue.remove(waiter)
                                    if not queue:
                                        self._waiters.pop(model, None)
                                    self._wake_waiter(model)
                                log.info(
                                    "playground race route model=%s "
                                    "instances=%s lanes=%d",
                                    model, selected, target,
                                )
                                return [
                                    (name, self.instances[name], *classification)
                                    for name, classification
                                    in zip(selected, classifications)
                                ]
                            self._race_rollback_selection(before, selected)
                    if queued_at is None:
                        limit = self.cfg.router_queue_max
                        if limit > 0 and self._queued_now >= limit:
                            raise OpenAIError(
                                "The local router admission queue is full; retry later.",
                                status_code=503, error_type="server_error", code="router_busy",
                            )
                        self._queued_now += 1
                        self._queue_waits_total += 1
                        queued_at = time.monotonic()
                        if self.cfg.router_queue_timeout_s > 0:
                            deadline = queued_at + self.cfg.router_queue_timeout_s
                        waiter = asyncio.get_running_loop().create_future()
                        self._waiters.setdefault(model, deque()).append(waiter)
                        log.info(
                            "playground race queued model=%s candidates=%d queue=%d",
                            model, len(candidates), self._queued_now,
                        )
                wait_s = self._queue_recheck_s
                if deadline is not None:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        self._queue_timeouts_total += 1
                        raise self._queue_timeout_error()
                    wait_s = min(wait_s, remaining)
                try:
                    await asyncio.wait_for(asyncio.shield(waiter), wait_s)
                except TimeoutError:
                    if deadline is not None and time.monotonic() >= deadline:
                        self._queue_timeouts_total += 1
                        raise self._queue_timeout_error() from None
                # A completed future must be rearmed without changing its
                # position in the model FIFO.
                queue = self._waiters.get(model)
                if queue and queue[0] is waiter:
                    replacement = asyncio.get_running_loop().create_future()
                    queue[0] = replacement
                    waiter = replacement
        finally:
            if queued_at is not None:
                self._queued_now = max(0, self._queued_now - 1)
                self._queue_wait_ms_total += (time.monotonic() - queued_at) * 1000
                self._queue_wait_samples_total += 1
            if waiter is not None:
                queue = self._waiters.get(model)
                if queue and waiter in queue:
                    queue.remove(waiter)
                    if not queue:
                        self._waiters.pop(model, None)
                if not waiter.done():
                    waiter.cancel()
                self._wake_waiter(model)

    def _race_rollback_selection(
        self,
        before: tuple[dict[tuple[str, str], tuple[str, float]], int, int, int],
        selected: list[str],
    ) -> None:
        if not proxy_attempt.get():
            self._direct_overflow -= self._overflow_routes - before[3]
        self._affinity, self._routes_total, self._sticky_routes, self._overflow_routes = before
        for name in selected:
            # A rollback restores tentative reservations; it does not free
            # capacity or wake the waiter whose selection just failed. The
            # reservation sequence is rolled back too: a tentative lane never
            # reached a wrapper, so it must not look like released work.
            self._inflight[name] = max(0, self._inflight.get(name, 0) - 1)
            self._reserve_seq[name] = max(
                0, self._reserve_seq.get(name, 0) - 1
            )

    def _race_select_replacement(
        self, body: dict[str, Any], exclude: set[str],
    ) -> tuple[str, dict[str, str]] | None:
        """Reserve an immediate, non-sticky replacement; never join the FIFO."""
        model = str(body.get("model") or "")
        candidates = sorted(
            name for name, entry in self.instances.items()
            if entry["model"] == model and name not in exclude
            and self._route_allowed(model, name)
            and self._health_cache.get(name, (False, 0))[0]
        )
        free = [name for name in candidates if self._slot_free(name)]
        active = [name for name in free if self._is_active(name)]
        if not (active or free):
            return None
        chosen = min(active or free, key=lambda name: (self._inflight.get(name, 0), name))
        self._inflight[chosen] = self._inflight.get(chosen, 0) + 1
        self._note_reservation(chosen)
        return chosen, self.instances[chosen]

    async def _race_track_stream(self, model: str, stream: Any, status_code: int):
        pending = b""
        done = False
        try:
            async for chunk in stream:
                frames, pending = complete_sse_events(pending + chunk)
                done = done or any(sse_done(frame) for frame in frames)
                yield chunk
        except GeneratorExit as exc:
            if done:
                self._race_finish_status(model, status_code)
            else:
                self._race_finish_exception(model, exc)
            raise
        except BaseException as exc:
            self._race_finish_exception(model, exc)
            raise
        else:
            self._race_finish_status(model, status_code)
        finally:
            self._race_end(model)
            if hasattr(stream, "aclose"):
                await stream.aclose()

    def _race_begin(self, model: str) -> None:
        metrics = self._race_model_metrics(model)
        metrics["accepted_total"] += 1
        metrics["active_races"] += 1

    def _race_end(self, model: str) -> None:
        self._race_model_metrics(model)["active_races"] = max(
            0, self._race_model_metrics(model)["active_races"] - 1,
        )

    def _race_finish_response(self, model: str, response: JSONResponse | StreamingResponse) -> None:
        code = ""
        if response.status_code >= 400:
            try:
                payload = json.loads(response.body)
                error = payload.get("error") if isinstance(payload, dict) else None
                if isinstance(error, dict):
                    code = str(error.get("code") or "")
            except (ValueError, TypeError):
                pass
        self._race_finish_status(model, response.status_code, code)

    def _race_finish_status(self, model: str, status_code: int, code: str = "") -> None:
        metrics = self._race_model_metrics(model)
        metrics["completed_total"] += 1
        if status_code >= 400:
            metrics["errors_total"] += 1
            self._race_record_error(model, _race_error_category(status_code, code))
            if code == "router_queue_timeout":
                metrics["queue_timeouts_total"] += 1

    def _race_finish_exception(self, model: str, exc: BaseException) -> None:
        metrics = self._race_model_metrics(model)
        metrics["completed_total"] += 1
        metrics["errors_total"] += 1
        if isinstance(exc, asyncio.CancelledError):
            category = "client_cancelled"
        elif isinstance(exc, OpenAIError):
            category = "router_queue_timeout" if exc.code == "router_queue_timeout" else "upstream_error"
        else:
            category = "internal_error"
        self._race_record_error(model, category)
        if category == "router_queue_timeout":
            metrics["queue_timeouts_total"] += 1

    def _race_record_error(self, model: str, category: str) -> None:
        metrics = self._race_model_metrics(model)
        metrics["error_counts"][category] = metrics["error_counts"].get(category, 0) + 1

    def _race_internal_error(self, model: str) -> None:
        """Count a race-internal fault that a lane otherwise swallows.

        Expected cancellation, loser cleanup, and upstream transport failures
        must not call this; the counter is observability only.
        """
        self._race_record_error(model, "internal_error")

    def _race_record_cleanup_failure(self, model: str) -> None:
        self._race_model_metrics(model)["cleanup_failures_total"] += 1

    def _race_model_metrics(self, model: str) -> dict[str, Any]:
        return self._playground_race_models.setdefault(model, {
            "active_races": 0, "active_lanes": 0, "cleanup_failures_total": 0,
            "accepted_total": 0, "completed_total": 0, "errors_total": 0,
            "queue_timeouts_total": 0, "error_counts": {"internal_error": 0},
            "requests_total": 0, "attempts_total": 0,
            "winner_selected_total": 0, "losers_cancelled_total": 0,
            "all_failed_total": 0, "client_cancelled_total": 0,
            "winner_ttft_ms_total": 0.0, "winner_ttft_samples_total": 0,
            "nodes": {},
        })

    def _race_node_metrics(self, model: str, name: str) -> dict[str, int]:
        return self._race_model_metrics(model)["nodes"].setdefault(name, {
            "attempts_total": 0, "wins_total": 0,
            "cancelled_total": 0, "headers_errors_total": 0,
        })

    def _race_record_attempt(self, model: str, name: str) -> None:
        self._playground_race_metrics["attempts_total"] += 1
        metrics = self._race_model_metrics(model)
        metrics["attempts_total"] += 1
        metrics["active_lanes"] += 1
        self._race_node_metrics(model, name)["attempts_total"] += 1

    def _race_lane_closed(self, model: str) -> None:
        metrics = self._race_model_metrics(model)
        metrics["active_lanes"] = max(0, metrics["active_lanes"] - 1)

    def _race_record_cancelled(self, model: str, lane: Lane) -> None:
        if lane.cancelled_recorded or lane.attempts == 0:
            return
        lane.cancelled_recorded = True
        lane.cancel_requested = True
        self._playground_race_metrics["losers_cancelled_total"] += 1
        self._race_model_metrics(model)["losers_cancelled_total"] += 1
        self._race_node_metrics(model, lane.name)["cancelled_total"] += 1

    def _race_rollback_attempt(self, lane: Lane) -> None:
        if lane.sticky:
            self._sticky_routes -= 1
            lane.sticky = False
        if lane.overflow:
            self._overflow_routes -= 1
            if not proxy_attempt.get():
                self._direct_overflow -= 1
            lane.overflow = False
        if lane.route_counted:
            lane.route_counted = False
            self._routes_total = max(0, self._routes_total - 1)

    def _race_headers_error(
        self, model: str, name: str, response: JSONResponse, category: str | None,
    ) -> None:
        self._race_node_metrics(model, name)["headers_errors_total"] += 1

    def _race_commit(self, model: str, lanes: list[Lane], winner: Lane) -> None:
        key = (model, session_key(winner.body))
        if winner.route_counted:
            winner.route_counted = False
            self._routes_total = max(0, self._routes_total - 1)
        self._affinity = {
            affinity_key: entry for affinity_key, entry in self._affinity.items()
            if affinity_key != key
        }
        self._affinity[key] = (winner.name, time.monotonic())
        self._routes_total += 1

    def _race_rollback(self, lanes: list[Lane]) -> None:
        if lanes:
            self._affinity.pop((lanes[0].model, session_key(lanes[0].body)), None)
            self._routes_total = max(
                0, self._routes_total - sum(lane.route_counted for lane in lanes)
            )
        for lane in lanes:
            self._race_rollback_attempt(lane)
            lane.release()

    def _race_winner(self, model: str, lane: Lane, elapsed_ms: float) -> None:
        self._playground_race_metrics["winner_selected_total"] += 1
        self._playground_race_metrics["winner_ttft_ms_total"] += elapsed_ms
        self._playground_race_metrics["winner_ttft_samples_total"] += 1
        metrics = self._race_model_metrics(model)
        metrics["winner_selected_total"] += 1
        metrics["winner_ttft_ms_total"] += elapsed_ms
        metrics["winner_ttft_samples_total"] += 1
        self._race_node_metrics(model, lane.name)["wins_total"] += 1

    def _race_empty_fallback(self, model: str, lane: Lane) -> None:
        # Empty fallback is a response, not a token winner; no TTFT sample.
        self._playground_race_metrics["winner_selected_total"] += 1
        self._race_model_metrics(model)["winner_selected_total"] += 1
        self._race_node_metrics(model, lane.name)["wins_total"] += 1

    def _race_failures(self, model: str, lanes: list[Lane]) -> None:
        self._playground_race_metrics["all_failed_total"] += 1
        self._race_model_metrics(model)["all_failed_total"] += 1
        for lane in lanes:
            lane.release()

    def _race_client_cancelled(self, model: str) -> None:
        self._playground_race_metrics["client_cancelled_total"] += 1
        self._race_model_metrics(model)["client_cancelled_total"] += 1

    def playground_race_metrics(self) -> dict[str, Any]:
        """Return an isolated JSON-safe snapshot for metrics API consumers."""
        return json.loads(json.dumps({
            **self._playground_race_metrics,
            "models": self._playground_race_models,
        }))

    def _release_probe(self, name: str) -> None:
        self._probe_inflight[name] = max(0, self._probe_inflight.get(name, 0) - 1)
        # Probes share wrapper capacity even though they have separate counts.
        model = self.instances.get(name, {}).get("model")
        if model:
            self._wake_waiter(model)

    def _release(self, name: str) -> None:
        self._inflight[name] = max(0, self._inflight.get(name, 0) - 1)
        # Only the oldest waiter for this model may take the freed slot.
        model = self.instances.get(name, {}).get("model")
        if model:
            self._wake_waiter(model)

    def _drop_affinity(self, model: str, name: str) -> None:
        """Forget sticky routes to a node that just failed over.

        Callers hold ``_route_lock``; selection and affinity writes share it.
        Without this the very next selection would stick the same session
        back onto the node that already returned a capacity error.
        """
        self._affinity = {
            key: entry
            for key, entry in self._affinity.items()
            if not (key[0] == model and entry[0] == name)
        }

    async def _forward_error(
        self, cm: Any, upstream: Any, name: str,
    ) -> tuple[JSONResponse, str | None]:
        """Render the upstream error and report its failure category.

        The category tells the caller whether another node could help: only
        pre-stream capacity errors are worth a failover.
        """
        category: str | None = None
        try:
            try:
                data = await upstream.aread()
            except httpx.TimeoutException as exc:
                error = upstream_timeout_error(
                    exc,
                    read_timeout=self.cfg.read_timeout,
                    connect_timeout=self.cfg.connect_timeout,
                    stage="reading error response",
                )
                self._note_route_result(
                    name, False, error=str(error), stage="stream_request",
                )
                return JSONResponse(error.to_dict(), status_code=504), "timeout"
            status = upstream.status_code
            text = data.decode(errors="replace")
            try:
                payload: Any = json.loads(data)
            except ValueError:
                payload = {"error": {"message": text[:400]}}
            category = classify_failure(
                status, text[:500], stage="stream_request",
            ).category
            self._note_route_result(
                name,
                False,
                status_code=status,
                error=text[:500],
                stage="stream_request",
            )
        finally:
            await cm.__aexit__(None, None, None)
            self._release(name)
        return JSONResponse(payload, status_code=status), category

    async def close(self) -> None:
        try:
            if self._probe_task is not None:
                self._probe_task.cancel()
                try:
                    await self._probe_task
                except asyncio.CancelledError:
                    pass
                self._probe_task = None
            attempts = list(self._probe_attempts.values())
            for attempt in attempts:
                attempt.cancel()
            if attempts:
                await asyncio.gather(*attempts, return_exceptions=True)
            self._probe_attempts.clear()
            await self.nim_pool.close()
            await self.opencode_go.close()
            await self.openai_provider.close()
            if self._client is not None:
                await self._client.aclose()
                self._client = None
        finally:
            self.maintenance.close()
