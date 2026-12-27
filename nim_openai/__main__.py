from __future__ import annotations

import argparse
import logging
import os

import uvicorn

from .config import (
    DEFAULT_MAX_TOKENS,
    DEFAULT_REASONING_EFFORT,
    DEFAULT_SEED,
    Config,
)
from .models import model_by_public_id
from .nim_provider_settings import DEFAULT_SETTINGS_FILE
from .openai_oauth import SensitiveAccessLogFilter
from .server import create_app


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="nim-openai",
        description="OpenAI-compatible wrapper for the NVIDIA Playground.",
    )
    parser.add_argument("--backend", choices=["playground", "nim", "router"], default="playground")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    r = parser.add_argument_group("router backend")
    r.add_argument("--router-instances-dir", default=os.environ.get("NIM_ROUTER_INSTANCES_DIR", "~/.local/share/nim-openai/instances"))
    r.add_argument(
        "--router-default", default="playground/moonshotai/kimi-k3.1-pro"
    )
    r.add_argument(
        "--router-affinity-ttl-s",
        type=float,
        default=float(os.environ.get("NIM_ROUTER_AFFINITY_TTL_S", "300")),
    )
    r.add_argument(
        "--router-api-keys-file",
        default=os.environ.get("NIM_ROUTER_API_KEYS_FILE", ""),
        help="Env-style file with NIM_API_KEYS=... (default: ./.env)",
    )
    r.add_argument(
        "--nim-provider-settings-file",
        default=os.environ.get("NIM_PROVIDER_SETTINGS_FILE", DEFAULT_SETTINGS_FILE),
        help="Dashboard-managed NIM accounts and shared model catalog JSON",
    )
    r.add_argument(
        "--opencode-go-settings-file",
        default=os.environ.get(
            "NIM_OPENCODE_GO_SETTINGS_FILE",
            "~/.local/share/nim-openai/opencode-go-settings.json",
        ),
        help="Dashboard-managed OpenCode Go configuration JSON (never an env key)",
    )
    r.add_argument(
        "--openai-provider-settings-file",
        default=os.environ.get(
            "NIM_OPENAI_PROVIDER_SETTINGS_FILE",
            "~/.local/share/nim-openai/openai-provider-settings.json",
        ),
        help="Dashboard-managed OpenAI provider settings JSON",
    )
    r.add_argument(
        "--openai-provider-credentials-file",
        default=os.environ.get(
            "NIM_OPENAI_PROVIDER_CREDENTIALS_FILE",
            "~/.local/share/nim-openai/openai-provider-credentials.json",
        ),
        help="OpenAI ChatGPT OAuth credentials JSON (mode 0600, never in a release directory)",
    )
    r.add_argument(
        "--model-proxy-file",
        default=os.environ.get(
            "NIM_MODEL_PROXY_FILE", "~/.local/share/nim-openai/model-proxy.json",
        ),
        help="Dashboard-managed model proxy configuration and totals",
    )
    r.add_argument(
        "--playground-race-settings-file",
        default=os.environ.get(
            "NIM_PLAYGROUND_RACE_SETTINGS_FILE",
            "~/.local/share/nim-openai/playground-race-settings.json",
        ),
        help="Per-model manual Playground request-racing settings JSON",
    )
    r.add_argument(
        "--router-lifecycle-state",
        default=os.environ.get(
            "NIM_ROUTER_LIFECYCLE_STATE",
            "~/.local/share/nim-openai/lifecycle/router-state.json",
        ),
        help="Last controller-published lifecycle state JSON",
    )
    r.add_argument(
        "--router-maintenance-state",
        default=os.environ.get(
            "NIM_ROUTER_MAINTENANCE_STATE",
            "~/.local/share/nim-openai/router-maintenance.json",
        ),
        help="Durable Router maintenance fence JSON (never in a release directory)",
    )
    r.add_argument(
        "--nim-rate-limit-state-file",
        default=os.environ.get(
            "NIM_RATE_LIMIT_STATE_FILE",
            "~/.local/share/nim-openai/nim-rate-limit-state.json",
        ),
        help="Durable NIM account/model cooldown ledger (never contains API keys)",
    )

    g = parser.add_argument_group("playground backend")
    g.add_argument("--cdp-transport", choices=["auto", "ws", "harness"], default="auto")
    g.add_argument("--cdp-ws", help="Chrome browser WebSocket URL")
    g.add_argument("--harness-socket", help="browser-harness daemon Unix socket")
    g.add_argument("--chrome-profile", help="Chrome profile directory with DevToolsActivePort")
    g.add_argument("--public-model", default=os.environ.get("NIM_PUBLIC_MODEL"))
    g.add_argument("--page-url")
    g.add_argument("--page-url-substr")
    g.add_argument("--buildapi-url")
    g.add_argument("--function-id")
    g.add_argument("--model")
    g.add_argument("--max-tokens", type=int, default=DEFAULT_MAX_TOKENS)
    g.add_argument("--reasoning-effort", default=DEFAULT_REASONING_EFFORT)
    g.add_argument("--seed", type=int, default=DEFAULT_SEED)

    n = parser.add_argument_group("nim backend")
    n.add_argument("--nim-api-key", default=None)
    n.add_argument(
        "--nim-base-url",
        default="https://integrate.api.nvidia.com/v1/chat/completions",
    )
    n.add_argument("--nim-model", default="moonshotai/kimi-k2.6")

    s = parser.add_argument_group("server")
    s.add_argument("--no-reasoning", action="store_true")
    s.add_argument("--local-api-key", default=None)
    s.add_argument(
        "--allow-unverified-model",
        action="store_true",
        default=os.environ.get("NIM_ALLOW_UNVERIFIED_MODEL", "0").lower()
        in {"1", "true", "yes"},
        help=argparse.SUPPRESS,
    )
    s.add_argument(
        "--monitor-probe-key",
        default=os.environ.get("NIM_MONITOR_PROBE_KEY"),
        help=argparse.SUPPRESS,  # supplied privately by the instance env
    )
    s.add_argument("--max-concurrency", type=int, default=5)
    egress = s.add_mutually_exclusive_group()
    egress.add_argument(
        "--proxy",
        default=None,
        help=(
            "HTTP proxy for upstream NVIDIA requests only, e.g. "
            "http://127.0.0.1:17897; 'direct' disables the proxy"
        ),
    )
    egress.add_argument(
        "--no-proxy",
        action="store_true",
        help=(
            "Connect directly and ignore HTTP_PROXY/HTTPS_PROXY/ALL_PROXY "
            "for upstream requests"
        ),
    )
    s.add_argument("--connect-timeout", type=float, default=15.0)
    s.add_argument("--read-timeout", type=float, default=300.0)
    s.add_argument("--mint-timeout", type=float, default=30.0)
    s.add_argument("--log-level", default="INFO")
    s.add_argument(
        "--freeze-idle",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Freeze idle Playground tabs and elect one active keeper per model",
    )
    s.add_argument(
        "--idle-freeze-after-s",
        type=float,
        default=300.0,
        help="Seconds of inactivity before freezing a non-keeper page",
    )
    return parser


def main() -> None:
    args = build_parser().parse_args()
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    # OAuth callbacks carry a one-time code/state in the query string; keep
    # them out of plaintext access logs.
    logging.getLogger("uvicorn.access").addFilter(SensitiveAccessLogFilter())

    registry_model = (
        model_by_public_id(args.public_model) if args.public_model else None
    )
    if args.backend == "playground" and args.public_model and registry_model is None:
        raise SystemExit(f"unknown public Playground model: {args.public_model}")
    if (
        args.backend == "playground" and registry_model is not None
        and not registry_model.enabled
        and not args.allow_unverified_model
    ):
        raise SystemExit(
            f"Playground model is not verified/enabled: {args.public_model}"
        )

    cfg = Config(
        backend=args.backend,
        host=args.host,
        port=args.port,
        cdp_ws=args.cdp_ws,
        cdp_transport=args.cdp_transport,
        harness_socket=args.harness_socket,
        chrome_profile=args.chrome_profile,
        public_model=args.public_model or Config.public_model,
        page_url=args.page_url or (
            registry_model.page_url if registry_model else Config.page_url
        ),
        page_url_substr=args.page_url_substr or (
            registry_model.page_url_substr if registry_model else Config.page_url_substr
        ),
        buildapi_url=args.buildapi_url or (
            registry_model.buildapi_url if registry_model else Config.buildapi_url
        ),
        function_id=args.function_id or (
            registry_model.function_id if registry_model else Config.function_id
        ),
        model=args.model or (
            registry_model.upstream_model if registry_model else Config.model
        ),
        default_max_tokens=args.max_tokens,
        default_reasoning_effort=args.reasoning_effort,
        default_seed=args.seed,
        nim_api_key=args.nim_api_key,
        nim_base_url=args.nim_base_url,
        nim_model=args.nim_model,
        expose_reasoning=not args.no_reasoning,
        local_api_key=args.local_api_key,
        allow_unverified_model=args.allow_unverified_model,
        nim_monitor_probe_key=args.monitor_probe_key,
        max_concurrency=args.max_concurrency,
        proxy=args.proxy,
        direct=args.no_proxy,
        connect_timeout=args.connect_timeout,
        read_timeout=args.read_timeout,
        mint_timeout=args.mint_timeout,
        log_level=args.log_level,
        freeze_idle=args.freeze_idle,
        idle_freeze_after_s=args.idle_freeze_after_s,
        idle_keeper_dir=os.environ.get(
            "NIM_IDLE_KEEPER_DIR", "~/.local/share/nim-openai/idle-keeper"
        ),
        router_instances_dir=args.router_instances_dir,
        router_default=args.router_default,
        router_affinity_ttl_s=args.router_affinity_ttl_s,
        router_api_keys_file=args.router_api_keys_file,
        router_lifecycle_state=args.router_lifecycle_state,
        router_maintenance_state=args.router_maintenance_state,
        opencode_go_settings_file=args.opencode_go_settings_file,
        openai_provider_settings_file=args.openai_provider_settings_file,
        openai_provider_credentials_file=args.openai_provider_credentials_file,
        model_proxy_file=args.model_proxy_file,
        playground_race_settings_file=args.playground_race_settings_file,
        nim_provider_settings_file=args.nim_provider_settings_file,
        nim_rate_limit_state_file=args.nim_rate_limit_state_file,
    )

    app = create_app(cfg)
    uvicorn.run(
        app, host=cfg.host, port=cfg.port, log_level=cfg.log_level.lower(),
        # Loopback control endpoints must see the real socket peer, never a
        # forwarded header. All services here bind 127.0.0.1 directly.
        proxy_headers=False,
    )


if __name__ == "__main__":
    main()
