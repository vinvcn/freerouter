"""Shared API-key pool for the official NIM endpoint.

The router loads ``NIM_API_KEYS`` (one ``.env`` line, comma separated)
and treats every key as one account. All accounts serve the same models.
Auto mode picks the least-loaded account per model and keeps a session
stuck to it for ``router_affinity_ttl_s`` after its last request (sliding
TTL, same as the Playground router: each sticky hit renews the affinity,
so only an idle session loses it); ``model@account-N`` pins one
account and only rewrites the ``model`` field. Upstream errors are
forwarded without inline retry or failover; a 429 only changes eligibility
for later automatic requests.

Keys exist only in memory and in the ``Authorization`` header. They are
never logged and never appear in any endpoint payload; account labels
are the positional ``account-1 .. account-N``.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import math
import re
import time
from collections import Counter
from pathlib import Path
from typing import Any

import httpx
from starlette.responses import JSONResponse, StreamingResponse

from .completion import SseCompletionAggregator
from .errors import OpenAIError, upstream_timeout_error
from .probe import proxy_attempt, proxy_test, empty_measurement, upstream_error_text
from .request_metrics import (
    add_request_metrics,
    empty_request_metrics,
    request_metric_sample,
    request_metrics_totals,
)
from .sse import SseTokenDetector, complete_sse_events, observe_sse_event, sse_done
from .usage_events import UsageEventLog

log = logging.getLogger(__name__)

NIM_UPSTREAM = "https://integrate.api.nvidia.com/v1/chat/completions"
# deepseek-ai/deepseek-v4.1-flash reached upstream end of life on
# 2026-11-16 and was dropped by decision; add replacements here.
NIM_MODELS: tuple[str, ...] = (
    "nim/z-ai/glm-5.3-flash",
    "nim/moonshotai/kimi-k3.1-pro",
    "nim/nvidia/nemotron-3.5-super-vl-120b-a12b",
    "nim/nvidia/nemotron-3.5-lightning-30b-a3b",
    "nim/nvidia/nemotron-3-ultra-550b-a55b",
    "nim/nvidia/nemotron-3-nano-omni-30b-a3b-reasoning",
    "nim/google/gemma-4-31b-it",
    "nim/minimaxai/minimax-m3.1-flash",
    "nim/mistralai/mistral-large-4-1t-a52b",
    "nim/stepfun-ai/step-5-preview",
    "nim/thinkingmachines/inkling-2-small",
)
NIM_UPSTREAM_MODELS: dict[str, str] = {
    model: model.removeprefix("nim/") for model in NIM_MODELS
}
NIM_MODEL_LABELS: dict[str, str] = {
    "nim/z-ai/glm-5.3-flash": "GLM 5.3 Flash",
    "nim/moonshotai/kimi-k3.1-pro": "Kimi K3.1 Pro · NIM",
    "nim/nvidia/nemotron-3.5-super-vl-120b-a12b": "Nemotron 3.5 Super VL 120B A12B",
    "nim/nvidia/nemotron-3.5-lightning-30b-a3b": "Nemotron 3.5 Lightning 30B A3B",
    "nim/nvidia/nemotron-3-ultra-550b-a55b": "Nemotron 3 Ultra 550B A55B",
    "nim/nvidia/nemotron-3-nano-omni-30b-a3b-reasoning": "Nemotron 3 Nano Omni 30B A3B Reasoning",
    "nim/google/gemma-4-31b-it": "Gemma 4 31B IT",
    "nim/minimaxai/minimax-m3.1-flash": "MiniMax M3.1 Flash",
    "nim/mistralai/mistral-large-4-1t-a52b": "Mistral Large 4 1T A52B",
    "nim/stepfun-ai/step-5-preview": "Step 5 Preview · NIM",
    "nim/thinkingmachines/inkling-2-small": "Inkling 2 Small · NIM",
}
_ACCOUNT_RE = re.compile(r"account-(\d+)")
_RECOVERY_CHECKPOINTS_S = (300, 900, 1800, 3600, 7200, 14400, 28800, 43200)
_PERSISTENT_PROBE_INTERVAL_S = 6 * 3600
_RECOVERY_BATCH_SIZE = 2
_RECOVERY_TIMEOUT_S = 10.0  # Fast-model default; see recovery_timeout().
# Models whose healthy TTFT is far above the fast default. Measured on
# 2026-12-01: kimi-k3.1-pro answers in 30-250 s, so a 10 s recovery probe
# always ended in transport_error and the account stayed limited for hours.
_SLOW_MODELS = frozenset({
    "nim/moonshotai/kimi-k3.1-pro",
})


def parse_api_keys(text: str) -> list[str]:
    """Parse the comma separated ``NIM_API_KEYS`` value; dedupe in order."""
    keys: list[str] = []
    seen: set[str] = set()
    for part in text.split(","):
        part = part.strip().strip("\"'")
        if part and part not in seen:
            seen.add(part)
            keys.append(part)
    return keys


def load_api_keys(path: str | Path) -> list[str]:
    """Read ``NIM_API_KEYS`` from an env-style file; [] when absent."""
    try:
        text = Path(path).expanduser().read_text(encoding="utf-8")
    except OSError:
        return []
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        name, _, value = line.partition("=")
        if name.strip() == "NIM_API_KEYS":
            return parse_api_keys(value)
    return []


def account_labels(count: int) -> list[str]:
    return [f"account-{i}" for i in range(1, count + 1)]


class _Leaf:
    """Counters for one (model, account) pair."""

    __slots__ = (
        "direct",
        "inflight",
        "prompt",
        "completion",
        "cached",
        "requests",
        "errors",
        "routes",
        "sticky",
        "ttft_ms_total",
        "ttft_samples",
        "request_metrics",
        "last_error",
        "last_error_ts",
        "rate_limit_state",
        "rate_limited_since_ts",
        "consecutive_rate_limits",
        "last_rate_limit_ts",
        "next_recovery_probe_ts",
        "last_recovery_probe_ts",
        "last_recovery_probe_status",
        "last_success_ts",
        "rate_limit_epoch",
        "success_generation",
    )

    def record_direct(self, **increments):
        if not proxy_attempt.get() and not proxy_test.get():
            self.direct.update(increments)

    def __init__(self) -> None:
        self.direct = Counter(ttft_ms_total=0, ttft_samples_total=0)
        self.inflight = 0
        self.prompt = 0
        self.completion = 0
        self.cached = 0
        self.requests = 0
        self.errors = 0
        self.routes = 0
        self.sticky = 0
        self.ttft_ms_total = 0.0
        self.ttft_samples = 0
        self.request_metrics = empty_request_metrics()
        self.last_error: str | None = None
        self.last_error_ts: float | None = None
        self.rate_limit_state = "available"
        self.rate_limited_since_ts: float | None = None
        self.consecutive_rate_limits = 0
        self.last_rate_limit_ts: float | None = None
        self.next_recovery_probe_ts: float | None = None
        self.last_recovery_probe_ts: float | None = None
        self.last_recovery_probe_status: str | None = None
        self.last_success_ts: float | None = None
        self.rate_limit_epoch = 0
        self.success_generation = 0

    def record_usage(self, usage: Any) -> None:
        if not isinstance(usage, dict):
            return
        prompt = int(usage.get("prompt_tokens") or 0)
        completion = int(usage.get("completion_tokens") or 0)
        details = usage.get("prompt_tokens_details") or {}
        cached = int(details.get("cached_tokens") or 0)
        self.prompt += prompt
        self.completion += completion
        self.cached += cached
        self.record_direct(
            prompt_tokens_total=prompt, completion_tokens_total=completion,
            cached_tokens_total=cached,
        )

    def record_result(self, ok: bool, error: str | None, ttft_s: float | None) -> None:
        if ok and ttft_s is not None:
            ms = max(0.0, ttft_s) * 1000
            self.ttft_ms_total += ms
            self.ttft_samples += 1
            self.record_direct(ttft_ms_total=ms, ttft_samples_total=1)
        if not ok:
            self.errors += 1
            self.record_direct(errors_total=1)
            self.last_error = error or "upstream error"
            self.last_error_ts = time.time()


class NimKeyPool:
    """Route NIM API models over the configured accounts; no failover."""

    def __init__(
        self, cfg: Any, keys: list[str], usage_events: UsageEventLog | None = None,
        *, models: list[str] | tuple[str, ...] | None = None,
        labels: dict[str, str] | None = None,
    ) -> None:
        self.cfg = cfg
        self.keys = list(keys)
        self.models = list(NIM_MODELS if models is None else models)
        self.labels = dict(NIM_MODEL_LABELS if labels is None else labels)
        self.generation = 0
        self.usage_events = usage_events
        self.network_proxy = None
        self.accounts = account_labels(len(self.keys))
        self._client: httpx.AsyncClient | None = None
        self._select_lock = asyncio.Lock()
        self._affinity: dict[str, tuple[int, float]] = {}
        self._selection_cursor: dict[str, int] = {}
        self._probe_selection_cursor: dict[str, int] = {}
        self._leaves: dict[tuple[str, int], _Leaf] = {}
        self._probe_inflight: dict[tuple[str, int], int] = {}
        self._probe_tasks: dict[tuple[str, int], set[asyncio.Task[Any]]] = {}
        self._account_test_inflight: dict[tuple[str, int], int] = {}
        self._recovery_inflight: set[tuple[str, int]] = set()
        self._recovery_lock = asyncio.Lock()
        self._config_lock = asyncio.Lock()
        self._configuration_owner: asyncio.Task[Any] | None = None
        state_file = getattr(cfg, "nim_rate_limit_state_file", "")
        self._state_file = Path(state_file).expanduser() if state_file else None
        self._load_state()

    # -- setup -----------------------------------------------------------

    def _is_current(
        self, generation: int, leaf: _Leaf, model: str, index: int,
    ) -> bool:
        return (
            generation == self.generation
            and self._leaves.get((model, index)) is leaf
            and index < len(self.keys)
            and model in self.models
        )

    def _configuration_busy(self) -> OpenAIError:
        return OpenAIError(
            "NIM accounts cannot be deleted or reordered while requests or "
            "recovery probes are active",
            status_code=409, error_type="invalid_request_error",
            code="configuration_busy",
        )

    def _require_key_mutation_idle(
        self, affected: set[int] | None = None,
        *, allow_busy_monitor: bool = False,
    ) -> None:
        """Reject only work whose account identity a key mutation would change."""
        selected = (
            lambda _model, index: affected is None or index in affected
        )
        if (
            any(
                leaf.inflight and selected(model, index)
                for (model, index), leaf in self._leaves.items()
            )
            or any(
                count and selected(model, index)
                for (model, index), count in self._probe_inflight.items()
                if not allow_busy_monitor
            )
            or any(
                count and selected(model, index)
                for (model, index), count in self._account_test_inflight.items()
            )
            or any(selected(model, index) for model, index in self._recovery_inflight)
        ):
            raise self._configuration_busy()

    def _require_model_mutation_idle(
        self, model: str, *, allow_busy_monitor: bool = False,
    ) -> None:
        if (
            any(
                leaf.inflight for (leaf_model, _), leaf in self._leaves.items()
                if leaf_model == model
            )
            or any(
                count for (test_model, _), count in self._account_test_inflight.items()
                if test_model == model
            )
            or any(
                count for (probe_model, _), count in self._probe_inflight.items()
                if probe_model == model and not allow_busy_monitor
            )
            or any(
                recovery_model == model
                for recovery_model, _ in self._recovery_inflight
            )
        ):
            raise self._configuration_busy()

    async def configuration_barrier(self) -> None:
        """Wait for an active configuration transaction unless it owns this task."""
        if self._configuration_owner is asyncio.current_task():
            return
        async with self._config_lock:
            pass

    @contextlib.asynccontextmanager
    async def _configuration_transaction(self):
        """Serialize configuration ownership without non-reentrant deadlocks."""
        if self._configuration_owner is asyncio.current_task():
            yield
            return
        async with self._config_lock:
            self._configuration_owner = asyncio.current_task()
            try:
                yield
            finally:
                self._configuration_owner = None

    def reconfigure(
        self, keys: list[str], models: list[str], labels: dict[str, str], *,
        action: str = "", model: str | None = None,
        account_index: int | None = None,
    ) -> None:
        """Install one persisted config, retaining stable in-flight leaves."""
        if action in {"delete_key", "clear_keys"}:
            # delete_key shifts every later account-N alias, not just the row
            # removed from the UI. clear_keys affects the complete pool.
            affected = (
                None if action == "clear_keys" or account_index is None
                else set(range(account_index, len(self.keys)))
            )
            self._require_key_mutation_idle(
                affected, allow_busy_monitor=True,
            )
        elif action == "delete_model" and model is not None:
            self._require_model_mutation_idle(model, allow_busy_monitor=True)
        self.generation += 1
        self.keys = list(keys)
        self.models = list(models)
        self.labels = dict(labels)
        self.accounts = account_labels(len(self.keys))
        if action in {"delete_key", "clear_keys", "delete_model"}:
            if action == "delete_model" and model is not None:
                self._affinity = {
                    key: entry for key, entry in self._affinity.items()
                    if not key.startswith(f"{model}|")
                }
            else:
                self._affinity.clear()
            self._selection_cursor.clear()
            self._probe_selection_cursor.clear()
        if action in {"delete_key", "clear_keys"}:
            for tasks in self._probe_tasks.values():
                for task in tasks:
                    task.cancel()
            if action == "clear_keys":
                self._leaves.clear()
                self._recovery_inflight.clear()
            elif account_index is not None:
                # Earlier aliases are stable and may still be active. Later
                # aliases shift left, so retain their cooldown/accounting under
                # the new index instead of silently making limited keys eligible.
                def remap_index(index: int) -> int | None:
                    if index == account_index:
                        return None
                    return index - 1 if index > account_index else index

                def remap_items(mapping: dict) -> dict:
                    return {
                        (model, new_index): value
                        for (model, index), value in mapping.items()
                        if (new_index := remap_index(index)) is not None
                    }

                self._leaves = remap_items(self._leaves)
                # Every ordinary monitor was canceled above and its cleanup
                # still owns the pre-remap key. Drop both registries rather than
                # moving an entry its finalizer could never find/decrement.
                # Account tests are rejected by the busy check and never enter
                # this remapping path.
                self._probe_inflight.clear()
                self._probe_tasks.clear()
                self._account_test_inflight = remap_items(
                    self._account_test_inflight,
                )
                self._recovery_inflight = {
                    (model, new_index)
                    for model, index in self._recovery_inflight
                    if (new_index := remap_index(index)) is not None
                }
        elif action == "delete_model" and model is not None:
            self._leaves = {
                key: leaf for key, leaf in self._leaves.items() if key[0] != model
            }
            for key, tasks in self._probe_tasks.items():
                if key[0] == model:
                    for task in tasks:
                        task.cancel()
            self._probe_inflight = {
                key: count for key, count in self._probe_inflight.items()
                if key[0] != model
            }
            self._account_test_inflight = {
                key: count for key, count in self._account_test_inflight.items()
                if key[0] != model
            }
            self._recovery_inflight = {
                key for key in self._recovery_inflight if key[0] != model
            }
        elif action == "add_key":
            self._selection_cursor.clear()
            self._probe_selection_cursor.clear()
        self._save_state()

    def _model_client(self, model):
        proxy = self.network_proxy.for_model(model) if self.network_proxy else None
        return proxy or self._get_client(), "proxy" if proxy else "direct"

    def _get_client(self) -> httpx.AsyncClient:
        if self._client is None:
            self._client = httpx.AsyncClient(
                trust_env=False,
                # Long streamed answers must not hit an httpx default
                # timeout, same as the Playground wrappers.
                timeout=httpx.Timeout(
                    timeout=self.cfg.read_timeout,
                    connect=self.cfg.connect_timeout,
                    pool=self.cfg.connect_timeout,
                ),
            )
        return self._client

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    def _load_state(self) -> None:
        if self._state_file is None:
            return
        try:
            payload = json.loads(self._state_file.read_text(encoding="utf-8"))
            if not isinstance(payload, dict) or payload.get("version") != 1:
                return
            entries = payload.get("entries")
            if not isinstance(entries, list):
                return

            def finite_float(value: Any) -> float | None:
                if value is None:
                    return None
                number = float(value)
                if not math.isfinite(number):
                    raise ValueError("non-finite timestamp")
                return number

            for entry in entries:
                if not isinstance(entry, dict):
                    continue
                model = entry.get("model")
                label = entry.get("account")
                state = entry.get("state")
                if (
                    model not in self.models
                    or label not in self.accounts
                    or not isinstance(state, str)
                    or state not in {"cooling", "persistent"}
                ):
                    continue
                try:
                    limited_since = finite_float(entry.get("rate_limited_since_ts"))
                    next_probe = finite_float(entry.get("next_recovery_probe_ts"))
                except (TypeError, ValueError, OverflowError):
                    continue
                if limited_since is None or next_probe is None:
                    continue
                index = self.accounts.index(label)
                leaf = self._leaf(model, index)
                leaf.rate_limit_state = state
                leaf.rate_limited_since_ts = limited_since
                leaf.next_recovery_probe_ts = next_probe
                for field in (
                    "last_rate_limit_ts",
                    "last_recovery_probe_ts",
                    "last_success_ts",
                ):
                    try:
                        setattr(leaf, field, finite_float(entry.get(field)))
                    except (TypeError, ValueError, OverflowError):
                        setattr(leaf, field, None)
                try:
                    leaf.consecutive_rate_limits = max(
                        0, int(entry.get("consecutive_rate_limits") or 0)
                    )
                except (TypeError, ValueError, OverflowError):
                    leaf.consecutive_rate_limits = 0
                status = entry.get("last_recovery_probe_status")
                leaf.last_recovery_probe_status = (
                    status if isinstance(status, str) else None
                )
        except FileNotFoundError:
            return
        except (OSError, ValueError, TypeError, AttributeError, OverflowError) as exc:
            log.warning("ignoring invalid NIM rate-limit state: %s", exc)

    def _save_state(self) -> None:
        if self._state_file is None:
            return
        entries = []
        for (model, index), leaf in list(self._leaves.items()):
            if model not in self.models or index >= len(self.keys):
                continue
            if leaf.rate_limit_state == "available":
                continue
            entries.append({
                "model": model,
                "account": f"account-{index + 1}",
                "state": leaf.rate_limit_state,
                "rate_limited_since_ts": leaf.rate_limited_since_ts,
                "consecutive_rate_limits": leaf.consecutive_rate_limits,
                "last_rate_limit_ts": leaf.last_rate_limit_ts,
                "next_recovery_probe_ts": leaf.next_recovery_probe_ts,
                "last_recovery_probe_ts": leaf.last_recovery_probe_ts,
                "last_recovery_probe_status": leaf.last_recovery_probe_status,
                "last_success_ts": leaf.last_success_ts,
            })
        try:
            self._state_file.parent.mkdir(parents=True, exist_ok=True)
            temporary = self._state_file.with_suffix(self._state_file.suffix + ".tmp")
            temporary.write_text(
                json.dumps({"version": 1, "entries": entries}, indent=2) + "\n",
                encoding="utf-8",
            )
            temporary.replace(self._state_file)
        except OSError as exc:
            log.warning("could not persist NIM rate-limit state: %s", exc)

    # -- routing ---------------------------------------------------------

    def resolve(self, model: str) -> tuple[str, int | None] | None:
        """Map ``model`` / ``model@account-N`` to (base, pinned index).

        Returns None when the model does not belong to this pool, so the
        caller can fall through to Playground routing.
        """
        base, sep, pin = model.partition("@")
        if base not in self.models:
            return None
        if not self.keys:
            raise OpenAIError(
                f"The model `{model}` does not exist.",
                status_code=404,
                error_type="invalid_request_error",
                code="model_not_found",
            )
        if not sep:
            return base, None
        matched = _ACCOUNT_RE.fullmatch(pin)
        index = int(matched.group(1)) - 1 if matched else -1
        if not 0 <= index < len(self.keys):
            raise OpenAIError(
                f"The model `{model}` does not exist.",
                status_code=404,
                error_type="invalid_request_error",
                code="model_not_found",
            )
        return base, index

    def _leaf(self, model: str, index: int) -> _Leaf:
        return self._leaves.setdefault((model, index), _Leaf())

    def _load(self, model: str, index: int, *, monitor_probe: bool) -> int:
        if monitor_probe:
            # Health selection is read-only: merely observing an idle pair must
            # not create state that later blocks key deletion or model removal.
            leaf = self._leaves.get((model, index))
            return (
                (leaf.inflight if leaf is not None else 0)
                + self._probe_inflight.get((model, index), 0)
            )
        return self._leaf(model, index).inflight

    def _available(self, model: str, index: int) -> bool:
        leaf = self._leaves.get((model, index))
        return leaf is None or leaf.rate_limit_state == "available"

    def rate_limited_targets(self) -> set[str]:
        """Public IDs without an available account, including pinned aliases."""
        limited = set()
        for model in self.models:
            available = False
            for index, label in enumerate(self.accounts):
                if self._available(model, index):
                    available = True
                else:
                    limited.add(f"{model}@{label}")
            if self.accounts and not available:
                limited.add(model)
        return limited

    def _pool_exhausted(self, model: str) -> OpenAIError:
        if not self.keys:
            return OpenAIError(
                f"The model `{model}` does not exist.",
                status_code=404, error_type="invalid_request_error",
                code="model_not_found",
            )
        next_probe = min(
            (
                leaf.next_recovery_probe_ts
                for (leaf_model, _), leaf in self._leaves.items()
                if leaf_model == model and leaf.next_recovery_probe_ts is not None
            ),
            default=time.time() + 300,
        )
        retry_after = max(1, int(next_probe - time.time() + 0.999))
        return OpenAIError(
            f"All NIM accounts for `{model}` are temporarily rate limited.",
            status_code=429,
            error_type="rate_limit_error",
            code="account_pool_exhausted",
            headers={"retry-after": str(retry_after)},
        )

    def _least_loaded(self, model: str, *, monitor_probe: bool = False) -> int:
        eligible = [i for i in range(len(self.keys)) if self._available(model, i)]
        if not eligible:
            raise self._pool_exhausted(model)
        cursors = self._probe_selection_cursor if monitor_probe else self._selection_cursor
        cursor = cursors.get(model, 0)
        chosen = min(
            eligible,
            key=lambda i: (
                self._load(model, i, monitor_probe=monitor_probe),
                (i - cursor) % len(self.keys),
            ),
        )
        cursors[model] = (chosen + 1) % len(self.keys)
        return chosen

    async def _auto_select(
        self, model: str, session: str, *, count: bool = True
    ) -> int:
        """Reuse an eligible sticky account, else the least-loaded account."""
        async with self._select_lock:
            if not count:
                # A unique monitor session measures the automatic selection
                # without adding affinity or incrementing route counters.
                return self._least_loaded(model, monitor_probe=True)
            now = time.monotonic()
            ttl = self.cfg.router_affinity_ttl_s
            self._affinity = {
                key: entry
                for key, entry in self._affinity.items()
                if now - entry[1] < ttl
            }
            key = f"{model}|{session}"
            sticky = self._affinity.get(key)
            if sticky is not None and self._available(model, sticky[0]):
                index = sticky[0]
                self._leaf(model, index).sticky += 1
                # Sliding TTL, matching the Playground router: an active
                # session keeps its account (and prompt-cache locality) for
                # as long as it keeps making requests; only idling past the
                # TTL releases the affinity.
                self._affinity[key] = (index, now)
            else:
                if sticky is not None:
                    self._affinity.pop(key, None)
                index = self._least_loaded(model)
                self._leaf(model, index).routes += 1
                self._affinity[key] = (index, now)
            return index

    async def probe_model(
        self,
        model: str,
        body: dict[str, Any],
        *,
        session: str,
        timeout: float,
        max_tokens: int,
        outer_deadline: bool = False,
        pinned: int | None = None,
        account_test: bool = False,
    ) -> tuple[str, dict[str, Any]]:
        """Measure through automatic selection without affecting routing."""
        from .probe import measure_stream

        probe_key: tuple[str, int] | None = None
        current_task = asyncio.current_task()
        # Selection, credential capture and operation registration are one
        # configuration transaction. A probe waiting on this lock cannot slip
        # past a delete/clear and then index a removed account or model.
        async with self._configuration_transaction():
            if (
                not self.keys or model not in self.models
                or pinned is not None and not 0 <= pinned < len(self.keys)
            ):
                result = empty_measurement()
                result["error"] = "NIM API account or model is not configured"
                return "–", result
            try:
                index = (
                    await self._auto_select(model, session, count=False)
                    if pinned is None else pinned
                )
            except OpenAIError as exc:
                result = empty_measurement()
                result["http_status"] = exc.status_code
                result["error"] = exc.message
                return "–", result
            probe_key = (model, index)
            generation = self.generation
            account = self.accounts[index]
            key = self.keys[index]
            leaf = self._leaf(model, index)
            self._probe_inflight[probe_key] = (
                self._probe_inflight.get(probe_key, 0) + 1
            )
            if current_task is not None:
                self._probe_tasks.setdefault(probe_key, set()).add(current_task)
            if account_test:
                self._account_test_inflight[probe_key] = (
                    self._account_test_inflight.get(probe_key, 0) + 1
                )
        try:
            payload = dict(body)
            payload["model"] = model.removeprefix("nim/")
            payload["stream"] = True
            payload["max_tokens"] = max_tokens
            # Credential tests classify 401/403/429 without retaining upstream
            # response bodies. This is local control state, never a request
            # field: NVIDIA rejects unknown JSON keys with HTTP 400.
            skip_error_body = account_test and max_tokens == 1
            request_epoch = leaf.rate_limit_epoch
            request_success_generation = leaf.success_generation
            if generation != self.generation:
                return account, {
                    **empty_measurement(), "account": account,
                    "error": "NIM configuration changed before probe dispatch",
                }
            result = await measure_stream(
                self._model_client(model)[0],
                url=NIM_UPSTREAM,
                payload=payload,
                headers={"authorization": f"Bearer {key}"},
                timeout=timeout,
                outer_deadline=outer_deadline,
                skip_error_body=skip_error_body,
            )
            if not account_test:
                if result.get("http_status") == 429:
                    self._record_rate_limit(
                        model, index, leaf=leaf, generation=generation,
                        expected_success_generation=request_success_generation,
                    )
                elif result.get("ok") and result.get("http_status") == 200:
                    self._record_success(
                        model, index, leaf=leaf, generation=generation,
                        expected_epoch=request_epoch,
                    )
            result["account"] = account
            return account, result
        finally:
            if probe_key is not None:
                remaining = max(
                    0, self._probe_inflight.get(probe_key, 0) - 1,
                )
                if remaining:
                    self._probe_inflight[probe_key] = remaining
                else:
                    self._probe_inflight.pop(probe_key, None)
                if current_task is not None:
                    tasks = self._probe_tasks.get(probe_key)
                    if tasks is not None:
                        tasks.discard(current_task)
                        if not tasks:
                            self._probe_tasks.pop(probe_key, None)
                if account_test:
                    remaining = max(
                        0, self._account_test_inflight.get(probe_key, 0) - 1,
                    )
                    if remaining:
                        self._account_test_inflight[probe_key] = remaining
                    else:
                        self._account_test_inflight.pop(probe_key, None)

    def due_recovery_models(self) -> set[str]:
        now = time.time()
        return {
            model
            for (model, index), leaf in self._leaves.items()
            if leaf.rate_limit_state in {"cooling", "persistent"}
            and leaf.next_recovery_probe_ts is not None
            and leaf.next_recovery_probe_ts <= now
            and (model, index) not in self._recovery_inflight
        }

    async def recover_due(self) -> set[str]:
        """Probe due pairs once; return models recovered by a complete HTTP 200."""
        recovered: set[str] = set()
        async with self._recovery_lock:
            now = time.time()
            due = [
                (model, index)
                for (model, index), leaf in self._leaves.items()
                if leaf.rate_limit_state in {"cooling", "persistent"}
                and leaf.next_recovery_probe_ts is not None
                and leaf.next_recovery_probe_ts <= now
                and (model, index) not in self._recovery_inflight
            ][:_RECOVERY_BATCH_SIZE]
            semaphore = asyncio.Semaphore(2)

            async def run(model: str, index: int) -> None:
                async with semaphore:
                    if await self._recover_pair(model, index):
                        recovered.add(model)

            await asyncio.gather(*(run(model, index) for model, index in due))
        return recovered

    async def _recover_pair(self, model: str, index: int) -> bool:
        from .probe import measure_stream

        key = (model, index)
        leaf = self._leaf(model, index)
        if (
            leaf.rate_limit_state not in {"cooling", "persistent"}
            or leaf.next_recovery_probe_ts is None
            or leaf.next_recovery_probe_ts > time.time()
            or key in self._recovery_inflight
        ):
            return False
        self._recovery_inflight.add(key)
        await self.configuration_barrier()
        generation = self.generation
        if not self._is_current(generation, leaf, model, index):
            self._recovery_inflight.discard(key)
            return False
        api_key = self.keys[index]
        try:
            payload = {
                "model": model.removeprefix("nim/"),
                "messages": [{"role": "user", "content": "Reply OK."}],
                "stream": True,
                "max_tokens": 1,
            }
            request_epoch = leaf.rate_limit_epoch
            request_success_generation = leaf.success_generation
            result = await measure_stream(
                self._model_client(model)[0],
                url=NIM_UPSTREAM,
                payload=payload,
                headers={"authorization": f"Bearer {api_key}"},
                timeout=self.recovery_timeout(model),
            )
            if not self._is_current(generation, leaf, model, index):
                return False
            checked_at = time.time()
            leaf.last_recovery_probe_ts = checked_at
            status = result.get("http_status")
            if result.get("ok") and status == 200:
                leaf.last_recovery_probe_status = "200"
                return self._record_success(
                    model, index, leaf=leaf, generation=generation,
                    expected_epoch=request_epoch,
                )
            if status == 429:
                leaf.last_recovery_probe_status = "429"
                self._record_rate_limit(
                    model, index, leaf=leaf, generation=generation,
                    expected_success_generation=request_success_generation,
                )
            else:
                leaf.last_recovery_probe_status = (
                    f"http_{status}" if status is not None else "transport_error"
                )
                if (
                    leaf.rate_limited_since_ts is not None
                    and checked_at - leaf.rate_limited_since_ts >= 43200
                ):
                    leaf.rate_limit_state = "persistent"
                leaf.next_recovery_probe_ts = self._next_recovery_probe(
                    leaf.rate_limited_since_ts or checked_at, checked_at,
                )
        except Exception:
            if not self._is_current(generation, leaf, model, index):
                return False
            checked_at = time.time()
            leaf.last_recovery_probe_ts = checked_at
            leaf.last_recovery_probe_status = "transport_error"
            if (
                leaf.rate_limited_since_ts is not None
                and checked_at - leaf.rate_limited_since_ts >= 43200
            ):
                leaf.rate_limit_state = "persistent"
            leaf.next_recovery_probe_ts = self._next_recovery_probe(
                leaf.rate_limited_since_ts or checked_at, checked_at,
            )
        finally:
            self._recovery_inflight.discard(key)
            if self._is_current(generation, leaf, model, index):
                self._save_state()
        return False

    def _session(self, body: dict[str, Any]) -> str:
        # Imported lazily: router.py imports this module at load time.
        from .router import session_key

        return session_key(body)

    # -- accounting ------------------------------------------------------

    def _release(self, model: str, index: int, leaf: _Leaf | None = None) -> None:
        leaf = leaf or self._leaf(model, index)
        leaf.inflight = max(0, leaf.inflight - 1)
        leaf.record_direct(inflight=-1)

    def _record_usage(
        self, model: str, index: int, usage: Any, leaf: _Leaf | None = None,
    ) -> None:
        (leaf or self._leaf(model, index)).record_usage(usage)

    def _commit_usage(
        self, model: str, index: int, usage: Any, *, started: float,
        first_token_s: float | None, stream: bool, status: str,
        egress: str | None = None,
        leaf: _Leaf | None = None, account: str | None = None,
    ) -> None:
        if proxy_test.get() or not isinstance(usage, dict):
            return
        self._record_usage(model, index, usage, leaf=leaf)
        if self.usage_events is not None:
            self.usage_events.record(
                provider="nim", model=model,
                account=account or self.accounts[index],
                started=started, first_token_s=first_token_s, stream=stream,
                status=status, usage=usage, egress=egress,
            )
        if status == "ok" and "completion_tokens" in usage:
            add_request_metrics(self._leaf(model, index).request_metrics, request_metric_sample(
                completion_tokens=int(usage.get("completion_tokens") or 0),
                duration_s=max(0.0, time.perf_counter() - started),
                ttft_s=first_token_s, stream=stream,
            ))

    def _record_end(
        self, model: str, index: int, *, ok: bool, error: str | None,
        ttft_s: float | None = None, leaf: _Leaf | None = None,
    ) -> None:
        if proxy_test.get():
            return
        leaf = leaf or self._leaf(model, index)
        leaf.record_result(ok, error, ttft_s)

    def recovery_timeout(self, model: str) -> float:
        """Recovery probes wait as long as a healthy model needs to answer."""
        if model in _SLOW_MODELS:
            return min(
                self.cfg.nim_recovery_probe_timeout_s,
                self.cfg.nim_probe_timeout_s,
            )
        return min(_RECOVERY_TIMEOUT_S, self.cfg.nim_probe_timeout_s)

    def _next_recovery_probe(self, limited_since: float, now: float) -> float:
        cap = self.cfg.nim_recovery_probe_max_interval_s
        for checkpoint in _RECOVERY_CHECKPOINTS_S:
            if cap > 0:
                checkpoint = min(checkpoint, cap)
            candidate = limited_since + checkpoint
            if candidate > now:
                return candidate
        if cap > 0:
            # The durable "persistent" cadence must not defeat the cap.
            return now + min(_PERSISTENT_PROBE_INTERVAL_S, cap)
        return now + _PERSISTENT_PROBE_INTERVAL_S

    def _evict_affinity(self, model: str, index: int) -> None:
        prefix = f"{model}|"
        self._affinity = {
            key: entry
            for key, entry in self._affinity.items()
            if not (key.startswith(prefix) and entry[0] == index)
        }

    def _record_rate_limit(
        self, model: str, index: int, *,
        leaf: _Leaf | None = None, generation: int | None = None,
        expected_success_generation: int | None = None,
    ) -> None:
        leaf = leaf or self._leaf(model, index)
        if (
            generation is not None
            and not self._is_current(generation, leaf, model, index)
            or expected_success_generation is not None
            and leaf.success_generation != expected_success_generation
        ):
            return
        now = time.time()
        if leaf.rate_limited_since_ts is None:
            leaf.rate_limited_since_ts = now
        leaf.rate_limit_state = (
            "persistent"
            if now - leaf.rate_limited_since_ts >= 43200
            else "cooling"
        )
        leaf.rate_limit_epoch += 1
        leaf.consecutive_rate_limits += 1
        leaf.last_rate_limit_ts = now
        leaf.next_recovery_probe_ts = self._next_recovery_probe(
            leaf.rate_limited_since_ts, now,
        )
        self._evict_affinity(model, index)
        self._save_state()

    def _record_success(
        self, model: str, index: int, *, expected_epoch: int | None = None,
        leaf: _Leaf | None = None, generation: int | None = None,
    ) -> bool:
        leaf = leaf or self._leaf(model, index)
        if generation is not None and not self._is_current(
            generation, leaf, model, index
        ):
            return False
        if expected_epoch is not None and leaf.rate_limit_epoch != expected_epoch:
            return False
        was_limited = leaf.rate_limit_state != "available"
        leaf.rate_limit_state = "available"
        leaf.rate_limited_since_ts = None
        leaf.consecutive_rate_limits = 0
        leaf.next_recovery_probe_ts = None
        leaf.last_success_ts = time.time()
        if was_limited:
            leaf.success_generation += 1
            self._save_state()
        return True

    # -- forwarding ------------------------------------------------------

    @staticmethod
    def _restore_model(result: Any, public_model: str) -> Any:
        if isinstance(result, dict) and "model" in result:
            result = dict(result)
            result["model"] = public_model
        return result

    @staticmethod
    def _error_headers(upstream: Any) -> dict[str, str]:
        headers = getattr(upstream, "headers", None) or {}
        safe = {"retry-after", "x-request-id"}
        return {
            key: value
            for key, value in headers.items()
            if key.lower() in safe or key.lower().startswith("x-ratelimit-")
        }

    async def forward(
        self, body: dict[str, Any], base: str, pinned: int | None,
        *, started: float | None = None,
    ) -> JSONResponse | StreamingResponse:
        """Send one chat-completions body upstream with the account key.

        The public provider prefix is stripped for the canonical upstream
        model; responses restore the caller's public model name. ``started``
        carries the router request-entry clock when the caller has one.
        """
        if started is None:
            started = time.perf_counter()
        # Keep account selection and in-flight registration in the same
        # configuration transaction as delete/clear. A request that was only
        # waiting for this lock must re-resolve against the new configuration.
        async with self._configuration_transaction():
            if (
                base not in self.models or not self.keys
                or pinned is not None and not 0 <= pinned < len(self.keys)
            ):
                raise OpenAIError(
                    f"The model `{body.get('model') or base}` does not exist.",
                    status_code=404, error_type="invalid_request_error",
                    code="model_not_found",
                )
            if pinned is None:
                index = await self._auto_select(base, self._session(body), count=not proxy_test.get())
            else:
                index = pinned
            client, egress = self._model_client(base)
            leaf = self._leaf(base, index)
            generation = self.generation
            account = self.accounts[index]
            request_epoch = leaf.rate_limit_epoch
            request_success_generation = leaf.success_generation
            leaf.inflight += 1
            leaf.record_direct(inflight=1, requests_total=1)
            if not proxy_test.get():
                leaf.requests += 1
            api_key = self.keys[index]
        public_model = str(body.get("model") or base)
        payload = dict(body)
        payload["model"] = base.removeprefix("nim/")
        headers = {"authorization": f"Bearer {api_key}"}
        aggregate = not payload.get("stream")
        if aggregate:
            payload["stream"] = True
            stream_options = dict(payload.get("stream_options") or {})
            stream_options["include_usage"] = True
            payload["stream_options"] = stream_options
        if payload.get("stream"):
            try:
                cm = client.stream(
                    "POST", NIM_UPSTREAM, json=payload, headers=headers
                )
                upstream = await cm.__aenter__()
            except BaseException as exc:
                self._release(base, index, leaf)
                if isinstance(exc, httpx.TimeoutException):
                    error = upstream_timeout_error(
                        exc,
                        read_timeout=self.cfg.read_timeout,
                        connect_timeout=self.cfg.connect_timeout,
                        stage="waiting for response headers",
                    )
                    self._record_end(base, index, ok=False, error=str(error), leaf=leaf)
                    raise error from exc
                self._record_end(
                    base, index, ok=False, error="upstream connect failed", leaf=leaf
                )
                raise
            if upstream.status_code == 429:
                self._record_rate_limit(
                    base, index, leaf=leaf, generation=generation,
                    expected_success_generation=request_success_generation,
                )
            if upstream.status_code >= 400:
                status = upstream.status_code
                error_headers = self._error_headers(upstream)
                try:
                    data = await upstream.aread()
                    try:
                        result: Any = json.loads(data)
                    except ValueError:
                        result = {
                            "error": {
                                "message": data.decode(errors="replace")[:400]
                            }
                        }
                except Exception as exc:
                    if status == 429:
                        self._record_end(
                            base, index, ok=False, error="upstream HTTP 429", leaf=leaf,
                        )
                        return JSONResponse(
                            {
                                "error": {
                                    "message": "Too Many Requests",
                                    "type": "rate_limit_error",
                                    "code": "rate_limit_exceeded",
                                }
                            },
                            status_code=429,
                            headers=error_headers,
                        )
                    if isinstance(exc, httpx.TimeoutException):
                        error = upstream_timeout_error(
                            exc,
                            read_timeout=self.cfg.read_timeout,
                            connect_timeout=self.cfg.connect_timeout,
                            stage="reading error response",
                        )
                        self._record_end(base, index, ok=False, error=str(error), leaf=leaf)
                        return JSONResponse(
                            error.to_dict(), status_code=504, headers=error_headers,
                        )
                    raise
                finally:
                    await cm.__aexit__(None, None, None)
                    self._release(base, index, leaf)
                self._record_end(
                    base,
                    index,
                    ok=False,
                    error=upstream_error_text(result, status), leaf=leaf,
                )
                return JSONResponse(
                    self._restore_model(result, public_model),
                    status_code=status,
                    headers=error_headers,
                )

            if aggregate:
                collector = SseCompletionAggregator(body, started=started)
                event_status = "cancelled"
                usage_attempted = False
                try:
                    result = await collector.collect(upstream)
                    result = self._restore_model(result, public_model)
                    response = JSONResponse(result)
                    usage_attempted = True
                    self._commit_usage(
                        base, index, collector.usage, started=started,
                        first_token_s=collector.first_token_s, stream=False,
                        status="ok", leaf=leaf, account=account,
                        egress=egress,
                    )
                    self._record_success(
                        base, index, leaf=leaf, generation=generation,
                        expected_epoch=request_epoch,
                    )
                    self._record_end(base, index, ok=True, error=None, leaf=leaf)
                    event_status = "ok"
                    return response
                except Exception as exc:
                    event_status = "error"
                    if isinstance(exc, httpx.TimeoutException):
                        error = upstream_timeout_error(
                            exc,
                            read_timeout=self.cfg.read_timeout,
                            connect_timeout=self.cfg.connect_timeout,
                            stage="non-streaming response",
                        )
                        self._record_end(base, index, ok=False, error=str(error), leaf=leaf)
                        raise error from exc
                    error_text = str(exc) if isinstance(exc, OpenAIError) else (
                        f"{type(exc).__name__}: {exc}"[:300]
                    )
                    self._record_end(base, index, ok=False, error=error_text, leaf=leaf)
                    raise
                finally:
                    await cm.__aexit__(None, None, None)
                    self._release(base, index, leaf)
                    if not usage_attempted:
                        self._commit_usage(
                            base, index, collector.usage, started=started,
                            first_token_s=collector.first_token_s, stream=False,
                            status=event_status, leaf=leaf, account=account,
                            egress=egress,
                        )

            async def stream():
                first_token_s: float | None = None
                detector = SseTokenDetector()
                completed = False
                saw_done = False
                final_usage: dict[str, Any] | None = None
                stream_error: str | None = None
                event_status = "cancelled"
                sse_buffer = b""

                def consume(event: bytes) -> bytes:
                    nonlocal final_usage, stream_error, completed, event_status, saw_done
                    # Imported lazily: router.py imports this module at load time.
                    from .router import _restore_stream_model

                    error, usage = observe_sse_event(event)
                    if usage is not None:
                        final_usage = usage
                    if error and stream_error is None:
                        stream_error = error
                        event_status = "error"
                    if sse_done(event):
                        completed = True
                        saw_done = True
                    return _restore_stream_model(event, public_model)

                try:
                    async for chunk in upstream.aiter_bytes():
                        if first_token_s is None and detector.observe(chunk):
                            first_token_s = time.perf_counter() - started
                        sse_buffer += chunk
                        events, sse_buffer = complete_sse_events(sse_buffer)
                        for event in events:
                            yield consume(event)
                    if sse_buffer:
                        yield consume(sse_buffer)
                    if first_token_s is None and detector.finish():
                        first_token_s = time.perf_counter() - started
                    completed = True
                    if stream_error is None:
                        event_status = "ok"
                except (asyncio.CancelledError, GeneratorExit):
                    event_status = (
                        "ok" if completed and stream_error is None else "cancelled"
                    )
                    raise
                except Exception as exc:
                    stream_error = f"{type(exc).__name__}: {exc}"[:300]
                    event_status = "error"
                    raise
                finally:
                    await cm.__aexit__(None, None, None)
                    self._release(base, index, leaf)
                    self._commit_usage(
                        base, index, final_usage, started=started,
                        first_token_s=first_token_s, stream=True,
                        status=event_status, leaf=leaf, account=account,
                        egress=egress,
                    )
                    if saw_done and event_status == "ok" and stream_error is None:
                        self._record_success(
                        base, index, leaf=leaf, generation=generation,
                        expected_epoch=request_epoch,
                    )
                    # Preserve the pool's existing stream error accounting;
                    # event status above distinguishes cancellation/errors.
                    self._record_end(
                        base, index, ok=True, error=None, leaf=leaf,
                        ttft_s=first_token_s if completed else None,
                    )

            return StreamingResponse(stream(), media_type="text/event-stream")
        raise AssertionError("non-streaming requests use the aggregation path")

    # -- reporting -------------------------------------------------------

    def _leaf_state(self, model: str, index: int) -> dict[str, Any]:
        leaf = self._leaf(model, index)
        now = time.time()
        return {
            "inflight": leaf.inflight,
            "direct": dict(leaf.direct),
            "prompt_tokens_total": leaf.prompt,
            "completion_tokens_total": leaf.completion,
            "cached_tokens_total": leaf.cached,
            "requests_total": leaf.requests,
            "errors_total": leaf.errors,
            "routes_total": leaf.routes,
            "sticky_routes": leaf.sticky,
            "ttft_ms_total": round(leaf.ttft_ms_total, 3),
            "ttft_samples_total": leaf.ttft_samples,
            **request_metrics_totals(leaf.request_metrics),
            "ttft_ms_avg": (
                round(leaf.ttft_ms_total / leaf.ttft_samples, 3)
                if leaf.ttft_samples else None
            ),
            "last_error": leaf.last_error,
            "last_error_age_s": (
                round(now - leaf.last_error_ts, 1)
                if leaf.last_error_ts is not None
                else None
            ),
            "rate_limit_state": (
                "probing"
                if leaf.rate_limit_state != "available"
                and (model, index) in self._recovery_inflight
                else leaf.rate_limit_state
            ),
            "rate_limited_since_ts": leaf.rate_limited_since_ts,
            "rate_limit_age_s": (
                round(max(0.0, now - leaf.rate_limited_since_ts), 1)
                if leaf.rate_limited_since_ts is not None
                else None
            ),
            "consecutive_rate_limits": leaf.consecutive_rate_limits,
            "last_rate_limit_ts": leaf.last_rate_limit_ts,
            "next_recovery_probe_ts": leaf.next_recovery_probe_ts,
            "next_recovery_probe_in_s": (
                round(max(0.0, leaf.next_recovery_probe_ts - now), 1)
                if leaf.next_recovery_probe_ts is not None
                else None
            ),
            "last_recovery_probe_ts": leaf.last_recovery_probe_ts,
            "last_recovery_probe_status": leaf.last_recovery_probe_status,
            "last_success_ts": leaf.last_success_ts,
            "last_success_age_s": (
                round(max(0.0, now - leaf.last_success_ts), 1)
                if leaf.last_success_ts is not None
                else None
            ),
        }

    def snapshot(self) -> dict[str, Any]:
        """Metrics for the dashboard. Never includes key material."""
        models_state: dict[str, Any] = {}
        routes = sticky = 0
        for model in self.models:
            accounts_state = {
                label: self._leaf_state(model, index)
                for index, label in enumerate(self.accounts)
            }
            models_state[model] = {
                "inflight": sum(
                    a["inflight"] for a in accounts_state.values()
                ),
                "routes_total": sum(
                    a["routes_total"] for a in accounts_state.values()
                ),
                "sticky_routes": sum(
                    a["sticky_routes"] for a in accounts_state.values()
                ),
                "accounts": accounts_state,
            }
            routes += models_state[model]["routes_total"]
            sticky += models_state[model]["sticky_routes"]
        return {
            "configured": bool(self.keys),
            "accounts": len(self.keys),
            "models": list(self.models),
            "routes_total": routes,
            "sticky_routes": sticky,
            "models_state": models_state,
        }

    def health(self) -> dict[str, Any]:
        """Configured accounts only — the API is never probed actively."""
        newest: tuple[float, str] | None = None
        for (model, _), leaf in self._leaves.items():
            if leaf.last_error_ts is None:
                continue
            if newest is None or leaf.last_error_ts > newest[0]:
                newest = (leaf.last_error_ts, leaf.last_error or "?")
        return {
            "configured": bool(self.keys),
            "accounts": len(self.keys),
            "models": list(self.models),
            "last_error": newest[1] if newest else None,
            "last_error_age_s": (
                round(time.time() - newest[0], 1) if newest else None
            ),
        }

    def model_entries(self) -> list[dict[str, Any]]:
        """``/v1/models`` entries: registered models plus pinned aliases."""
        if not self.keys:
            return []
        entries: list[dict[str, Any]] = []
        for model in self.models:
            entries.append(
                {
                    "id": model,
                    "object": "model",
                    "created": 0,
                    "owned_by": "nim-api",
                }
            )
            for label in self.accounts:
                entries.append(
                    {
                        "id": f"{model}@{label}",
                        "object": "model",
                        "created": 0,
                        "owned_by": "nim-api",
                    }
                )
        return entries
