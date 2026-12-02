"""Run the isolated image provider without changing the text router."""

from __future__ import annotations

import argparse
import json
import logging
import os
import stat
import urllib.request
from pathlib import Path

import uvicorn

from .image_provider import ImageConfig, ImageProvider
from .image_server import create_image_app


def resolve_local_api_key(args: argparse.Namespace) -> str | None:
    if args.local_api_key_file is None:
        return args.local_api_key
    if args.local_api_key:
        raise ValueError("choose only one local API key source")
    flags = os.O_RDONLY
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    try:
        descriptor = os.open(args.local_api_key_file, flags)
        with os.fdopen(descriptor, encoding="utf-8") as handle:
            info = os.fstat(handle.fileno())
            if not stat.S_ISREG(info.st_mode):
                raise ValueError("local API key file must be a regular file")
            if info.st_uid != os.geteuid():
                raise ValueError("local API key file must be owned by the service user")
            if stat.S_IMODE(info.st_mode) & 0o077:
                raise ValueError("local API key file must have mode 0600")
            key = handle.read().strip()
    except OSError as exc:
        raise ValueError(f"cannot read local API key file: {exc}") from exc
    if not key:
        raise ValueError("local API key file is empty")
    return key


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m nim_openai.image_main")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=21480)
    parser.add_argument("--cdp-ws", default=os.environ.get("NIM_IMAGE_CDP_WS"))
    parser.add_argument(
        "--cdp-port",
        type=int,
        default=int(os.environ.get("NIM_IMAGE_CDP_PORT", "21509")),
    )
    parser.add_argument(
        "--proxy", default=os.environ.get("NIM_IMAGE_PROXY", "http://127.0.0.1:21482")
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path(os.environ.get("NIM_IMAGE_OUTPUT_DIR", ".tmp/output")),
    )
    parser.add_argument(
        "--chrome-profile", default=os.environ.get("NIM_IMAGE_CHROME_PROFILE", "")
    )
    parser.add_argument("--local-api-key", default=os.environ.get("NIM_IMAGE_API_KEY"))
    parser.add_argument(
        "--local-api-key-file",
        type=Path,
        default=os.environ.get("NIM_IMAGE_API_KEY_FILE"),
    )
    parser.add_argument(
        "--state-dir", type=Path, default=os.environ.get("NIM_IMAGE_STATE_DIR")
    )
    parser.add_argument("--request-timeout-s", type=float, default=300.0)
    parser.add_argument("--idle-freeze-after-s", type=float, default=120.0)
    parser.add_argument("--node-label", default="Hongkong-02")
    parser.add_argument("--worker-url", action="append", default=[])
    parser.add_argument("--inherit-legacy-metrics", action="store_true")
    parser.add_argument("--log-level", default="INFO")
    return parser


def main() -> None:
    args = build_parser().parse_args()
    try:
        args.local_api_key = resolve_local_api_key(args)
    except ValueError as exc:
        raise SystemExit(str(exc)) from exc
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper()),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    if args.cdp_ws:
        ws = args.cdp_ws
    elif args.worker_url:
        ws = "ws://frontend-without-browser.invalid"
    else:
        with urllib.request.urlopen(
            f"http://127.0.0.1:{args.cdp_port}/json/version", timeout=10
        ) as response:
            ws = json.load(response)["webSocketDebuggerUrl"]
    cfg = ImageConfig(
        cdp_ws=ws,
        output_dir=args.output_dir,
        host=args.host,
        port=args.port,
        proxy=args.proxy,
        local_api_key=args.local_api_key,
        node_label=args.node_label,
        request_timeout_s=args.request_timeout_s,
        idle_freeze_after_s=args.idle_freeze_after_s,
        worker_urls=tuple(args.worker_url),
        inherit_legacy_metrics=args.inherit_legacy_metrics,
        state_dir=args.state_dir,
    )
    # CDPClient re-resolves the browser UUID from /json/version after restarts.
    provider = ImageProvider(cfg)
    app = create_image_app(provider, chrome_profile=args.chrome_profile)
    uvicorn.run(app, host=args.host, port=args.port, log_level=args.log_level.lower())


if __name__ == "__main__":
    main()
