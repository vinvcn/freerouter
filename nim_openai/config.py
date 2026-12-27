from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from .proxy import is_direct


BUILDAPI_URL = (
    "https://buildapi.ngc.nvidia.com/v2/predict/models/"
    "qc69jvmznzxy/kimi-k3_1-pro"
)
FUNCTION_ID = "b79234a1-64e1-479e-87e7-1c8e3af74262"
UPSTREAM_MODEL = "moonshotai/kimi-k3.1-pro"
PAGE_URL_SUBSTR = "build.nvidia.com/moonshotai/kimi-k3_1-pro"
PAGE_URL = "https://build.nvidia.com/moonshotai/kimi-k3_1-pro/playground"
DEFAULT_MAX_TOKENS = 16384
DEFAULT_REASONING_EFFORT = "low"
DEFAULT_SEED = 0


@dataclass
class Config:
    backend: str = "playground"
    host: str = "127.0.0.1"
    port: int = 8000

    # playground backend
    cdp_transport: str = "auto"  # auto | ws | harness
    cdp_ws: str | None = None
    harness_socket: str | None = None
    harness_name: str = "default"
    chrome_profile: str | None = None
    page_url_substr: str = PAGE_URL_SUBSTR
    page_url: str = PAGE_URL
    buildapi_url: str = BUILDAPI_URL
    function_id: str = FUNCTION_ID
    model: str = UPSTREAM_MODEL
    public_model: str = "playground/moonshotai/kimi-k3.1-pro"
    model_aliases: tuple[str, ...] = ()
    default_max_tokens: int = DEFAULT_MAX_TOKENS
    default_reasoning_effort: str = DEFAULT_REASONING_EFFORT
    default_seed: int = DEFAULT_SEED

    # official NIM backend
    nim_api_key: str | None = None
    nim_base_url: str = "https://integrate.api.nvidia.com/v1/chat/completions"
    nim_model: str = "moonshotai/kimi-k2.6"

    # server behavior
    expose_reasoning: bool = True
    local_api_key: str | None = None
    allow_unverified_model: bool = os.environ.get(
        "NIM_ALLOW_UNVERIFIED_MODEL", "0"
    ).lower() in {"1", "true", "yes"}
    nim_monitor_probe_key: str | None = os.environ.get(
        "NIM_MONITOR_PROBE_KEY"
    )
    max_concurrency: int = 5
    proxy: str | None = None
    # Explicit direct egress: ignore HTTP_PROXY/HTTPS_PROXY/ALL_PROXY.
    direct: bool = False
    connect_timeout: float = 15.0
    read_timeout: float = 300.0
    mint_timeout: float = 30.0
    log_level: str = "INFO"

    # unified local router backend
    router_instances_dir: str = os.environ.get(
        "NIM_ROUTER_INSTANCES_DIR", "~/.local/share/nim-openai/instances"
    )
    router_default: str = "playground/moonshotai/kimi-k3.1-pro"
    router_affinity_ttl_s: float = float(
        os.environ.get("NIM_ROUTER_AFFINITY_TTL_S", "300")
    )
    # Automatic traffic waits at the router when every candidate wrapper is
    # already at its local in-flight limit. The wait is bounded so a request
    # never sits behind a queue for the client's whole header timeout.
    router_queue_timeout_s: float = float(
        os.environ.get("NIM_ROUTER_QUEUE_TIMEOUT_S", "300")
    )
    router_queue_max: int = int(
        os.environ.get("NIM_ROUTER_QUEUE_MAX", "64")
    )
    # File holding NIM_API_KEYS (comma separated). Empty means "./.env".
    router_api_keys_file: str = os.environ.get("NIM_ROUTER_API_KEYS_FILE", "")
    # Last controller-published model/node state, loaded after router restart.
    # Empty keeps library/tests isolated; the CLI supplies the production path.
    router_lifecycle_state: str = os.environ.get(
        "NIM_ROUTER_LIFECYCLE_STATE", ""
    )
    # Durable new-business fence; the CLI supplies the production path.
    router_maintenance_state: str = os.environ.get(
        "NIM_ROUTER_MAINTENANCE_STATE", ""
    )
    # Dashboard-owned NIM settings. Empty keeps library/tests off production.
    nim_provider_settings_file: str = os.environ.get(
        "NIM_PROVIDER_SETTINGS_FILE", ""
    )
    # Dashboard-owned Go settings. This is a file path, never a credential.
    opencode_go_settings_file: str = os.environ.get(
        "NIM_OPENCODE_GO_SETTINGS_FILE", ""
    )
    # Dashboard-owned OpenAI provider settings and OAuth credentials.
    openai_provider_settings_file: str = os.environ.get(
        "NIM_OPENAI_PROVIDER_SETTINGS_FILE", ""
    )
    openai_provider_credentials_file: str = os.environ.get(
        "NIM_OPENAI_PROVIDER_CREDENTIALS_FILE", ""
    )
    # Official ChatGPT OAuth client defaults; overridable for tests/proxies.
    openai_oauth_client_id: str = os.environ.get(
        "NIM_OPENAI_OAUTH_CLIENT_ID", "app_EMoamEEZ73f0CkXaXp7hrann"
    )
    openai_oauth_authorize_url: str = os.environ.get(
        "NIM_OPENAI_OAUTH_AUTHORIZE_URL",
        "https://auth.openai.com/oauth/authorize",
    )
    openai_oauth_token_url: str = os.environ.get(
        "NIM_OPENAI_OAUTH_TOKEN_URL",
        "https://auth.openai.com/oauth/token",
    )
    openai_oauth_revoke_url: str = os.environ.get(
        "NIM_OPENAI_OAUTH_REVOKE_URL",
        "https://auth.openai.com/oauth/revoke",
    )
    openai_oauth_redirect_uri: str = os.environ.get(
        "NIM_OPENAI_OAUTH_REDIRECT_URI",
        "http://localhost:1455/auth/callback",
    )
    openai_oauth_scopes: str = os.environ.get(
        "NIM_OPENAI_OAUTH_SCOPES",
        "openid profile email offline_access",
    )
    model_proxy_file: str = os.environ.get("NIM_MODEL_PROXY_FILE", "")
    # Per-model manual Playground request-racing settings.
    playground_race_settings_file: str = os.environ.get(
        "NIM_PLAYGROUND_RACE_SETTINGS_FILE", ""
    )
    # Durable NIM account/model cooldown ledger. Empty keeps tests isolated;
    # the CLI supplies the production path.
    nim_rate_limit_state_file: str = os.environ.get(
        "NIM_RATE_LIMIT_STATE_FILE", ""
    )
    # One unified-model probe per model group. Probe traffic is excluded
    # from business TPS/request/error counters.
    nim_probe_interval_s: float = float(
        os.environ.get("NIM_PROBE_INTERVAL_S", "300")
    )
    nim_probe_timeout_s: float = float(
        os.environ.get("NIM_PROBE_TIMEOUT_S", "250")
    )
    nim_probe_max_tokens: int = int(
        os.environ.get("NIM_PROBE_MAX_TOKENS", "100")
    )
    # A rate-limit recovery probe must wait at least as long as a healthy
    # model needs to produce its first token. A single global 10 s limit
    # marked every slow model as "still limited" forever, so accounts never
    # left cooldown even though business traffic on them would succeed.
    nim_recovery_probe_timeout_s: float = float(
        os.environ.get("NIM_RECOVERY_PROBE_TIMEOUT_S", "120")
    )
    # Optional cooldown backoff cap for a limited account. 0 keeps the
    # historical uncapped checkpoint schedule; production sets a cap so a
    # recovered account is re-tested within minutes, not after half a day.
    nim_recovery_probe_max_interval_s: float = float(
        os.environ.get("NIM_RECOVERY_PROBE_MAX_INTERVAL_S", "0")
    )

    # idle page freeze (save CPU when no requests are in flight)
    freeze_idle: bool = False
    idle_freeze_after_s: float = 300.0
    idle_keeper_dir: str = os.environ.get(
        "NIM_IDLE_KEEPER_DIR", "~/.local/share/nim-openai/idle-keeper"
    )

    def __post_init__(self) -> None:
        if not self.model_aliases:
            self.model_aliases = (self.public_model,)
        if self.proxy is not None:
            if is_direct(self.proxy):
                self.proxy = None
                self.direct = True
            else:
                self.proxy = self.proxy.strip()

    def resolved_cdp_ws(self) -> str:
        if self.cdp_ws:
            return self.cdp_ws
        return discover_cdp_ws(self.chrome_profile)

    def resolved_harness_socket(self) -> str:
        if self.harness_socket:
            return str(Path(self.harness_socket).expanduser())
        return discover_harness_socket(self.harness_name)

    def resolved_nim_api_key(self) -> str | None:
        return self.nim_api_key or os.environ.get("NVIDIA_API_KEY")


def discover_harness_socket(name: str = "default") -> str:
    """Path to the browser-harness daemon socket for this BU_NAME."""
    base = os.environ.get("BH_RUNTIME_DIR")
    root = (
        Path(base).expanduser()
        if base
        else Path.home() / ".config" / "browser-harness" / "runtime"
    )
    candidates = [root / f"bu-{name}.sock", root / "bu.sock"]
    for candidate in candidates:
        if candidate.exists():
            return str(candidate)
    return str(candidates[0])


def discover_cdp_ws(profile: str | None = None) -> str:
    """Read Chrome's DevToolsActivePort and build the browser WebSocket URL.

    Chrome 147+ serves 404 on /json/version for the default profile, so the
    WebSocket path from DevToolsActivePort is used directly.
    """
    candidates: list[Path] = []
    if profile:
        candidates.append(Path(profile).expanduser())
    candidates.extend(
        [
            Path.home() / ".config" / "google-chrome",
            Path.home() / ".config" / "chromium",
            Path.home() / ".browser-harness" / "chrome-profile",
        ]
    )

    for base in candidates:
        marker = base / "DevToolsActivePort"
        if not marker.exists():
            continue
        lines = marker.read_text(encoding="utf-8", errors="replace").splitlines()
        if len(lines) < 2:
            continue
        port = lines[0].strip()
        path = lines[1].strip()
        if port and path:
            return f"ws://127.0.0.1:{port}{path}"

    raise RuntimeError(
        "Chrome DevToolsActivePort not found. Start Chrome with remote "
        "debugging, or pass --cdp-ws ws://127.0.0.1:<port>/devtools/browser/<id>."
    )
