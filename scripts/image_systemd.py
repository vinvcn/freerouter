#!/usr/bin/env python3
"""Render isolated Images units and prepare their owned browser pages."""

from __future__ import annotations

import argparse
import os
import secrets
import socket
import stat
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import image_node
from image_node import configure_egress, ports_for_base, wait_port

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_ROOT = Path(os.environ.get("FREEROUTER_ROOT", ROOT))
DEFAULT_RELEASE = Path(
    os.environ.get("FREEROUTER_RELEASE", DEFAULT_ROOT / "current/images")
)
DEFAULT_RUNTIME = Path(
    os.environ.get(
        "FREEROUTER_RUNTIME_DIR",
        os.environ.get("NIM_IMAGE_RUNTIME_DIR", DEFAULT_ROOT / "runtime/images"),
    )
)
LEGACY_RUNTIME = os.environ.get("NIM_IMAGE_RUNTIME_DIR") and not os.environ.get(
    "FREEROUTER_ROOT"
)
DEFAULT_CONFIG = Path(
    os.environ.get(
        "FREEROUTER_CONFIG_DIR",
        str(DEFAULT_RUNTIME) if LEGACY_RUNTIME else str(DEFAULT_ROOT / "config"),
    )
)
DEFAULT_LOGS = Path(
    os.environ.get(
        "FREEROUTER_LOGS_DIR",
        str(DEFAULT_RUNTIME) if LEGACY_RUNTIME else str(DEFAULT_ROOT / "logs"),
    )
)
UNIT_NAMES = (
    "nim-image-xvfb.service",
    "nim-image-mihomo@1.service",
    "nim-image-mihomo@2.service",
    "nim-image-chrome@1.service",
    "nim-image-chrome@2.service",
    "nim-image-worker@1.service",
    "nim-image-worker@2.service",
    "nim-image-frontend.service",
)


def render_units(
    root: Path,
    python: Path,
    base: int,
    display: str,
    runtime: Path,
    *,
    config: Path | None = None,
    logs: Path | None = None,
) -> dict[str, str]:
    config = config or runtime
    logs = logs or runtime
    key = config / "image-api-key"
    ports, workers = ports_for_base(base)
    if not display.startswith(":") or not display[1:].isdigit():
        raise RuntimeError("NIM_IMAGE_DISPLAY must be a numeric display, such as :13")
    auth = runtime / "xvfb/Xauthority"
    common = (
        "Type=simple\n"
        f"WorkingDirectory={root}\n"
        "Restart=on-failure\n"
        "RestartSec=10\n"
        "TimeoutStopSec=30\n"
        "KillMode=control-group\n"
        "SendSIGKILL=yes\n"
        "UMask=0077\n"
        "NoNewPrivileges=true\n"
        f"StandardOutput=append:{logs}/images.log\n"
        f"StandardError=append:{logs}/images.log\n"
    )
    units = {
        "nim-image-xvfb.service": f"""[Unit]
Description=Private display for isolated Images workers
PartOf=nim-image-frontend.service
After=basic.target

[Service]
{common}Environment=NIM_DISPLAY={display}
Environment=NIM_IMAGE_XVFB_DIR={runtime}/xvfb
ExecStartPre={root}/scripts/image-xvfb-prestart.sh
ExecStart=/usr/bin/Xvfb {display} -screen 0 1440x1000x24 -nolisten tcp -auth {auth} -noreset
ExecStartPost={python} {root}/scripts/image_systemd.py wait-display --display {display}
ExecStartPost=/usr/bin/systemctl --user start --no-block nim-image-chrome@1.service nim-image-chrome@2.service
""",
        "nim-image-frontend.service": f"""[Unit]
Description=Isolated Images frontend with two browser workers
Wants=nim-image-worker@1.service nim-image-worker@2.service
After=nim-image-worker@1.service nim-image-worker@2.service

[Service]
{common}ExecStartPre={python} {root}/scripts/image_systemd.py check-private-file {key}
Environment=NIM_IMAGE_PORT_BASE={base}
ExecStart={python} -m nim_openai.image_main --port {ports['provider']} --proxy http://127.0.0.1:{workers[0]['proxy']} --output-dir {runtime}/output --state-dir {runtime}/state/frontend --local-api-key-file {key} --chrome-profile {runtime / workers[0]['profile']},{runtime / workers[1]['profile']} --idle-freeze-after-s 120 --worker-url http://127.0.0.1:{workers[0]['port']} --worker-url http://127.0.0.1:{workers[1]['port']}
ExecStartPost={python} {root}/scripts/image_probe.py --key-file {key} --wait 120
TimeoutStartSec=150

[Install]
WantedBy=default.target
""",
    }
    for index, worker in enumerate(workers, 1):
        profile = runtime / worker["profile"]
        egress = runtime / f"egress/{worker['id']}"
        units[f"nim-image-mihomo@{index}.service"] = f"""[Unit]
Description=Isolated Images egress for worker {index}
PartOf=nim-image-frontend.service
After=network-online.target
Before=nim-image-chrome@{index}.service

[Service]
{common}ExecStartPre={python} {root}/scripts/image_systemd.py check-private-file {egress}/mihomo.yaml
ExecStart=/usr/bin/verge-mihomo -d {egress} -f {egress}/mihomo.yaml
ExecStartPost={python} {root}/scripts/image_systemd.py wait-port --port {worker['proxy']}
ExecStartPost=/usr/bin/systemctl --user start --no-block nim-image-chrome@{index}.service
"""
        units[f"nim-image-chrome@{index}.service"] = f"""[Unit]
Description=Isolated Images Chrome for worker {index}
PartOf=nim-image-frontend.service
BindsTo=nim-image-xvfb.service nim-image-mihomo@{index}.service
After=nim-image-xvfb.service nim-image-mihomo@{index}.service
Before=nim-image-worker@{index}.service

[Service]
{common}Environment=DISPLAY={display}
Environment=XAUTHORITY={auth}
ExecStartPre=/usr/bin/install -d -m 0700 {profile}
ExecStart=/opt/google/chrome/chrome --user-data-dir={profile} --remote-debugging-port={worker['cdp']} --remote-debugging-address=127.0.0.1 --proxy-server=http://127.0.0.1:{worker['proxy']} --no-first-run --no-default-browser-check --disable-sync --disable-background-networking --disable-component-update --disable-default-apps --disable-extensions --password-store=basic --window-size=1440,1000 about:blank
ExecStartPost={python} {root}/scripts/image_systemd.py prepare-chrome --cdp-port {worker['cdp']} --node-label {worker['node']} --runtime-dir {runtime} --output {runtime}/probe/{worker['id']}-pages.json
ExecStartPost=/usr/bin/systemctl --user start --no-block nim-image-worker@{index}.service
TimeoutStartSec=180
"""
        units[f"nim-image-worker@{index}.service"] = f"""[Unit]
Description=Isolated Images browser worker {index}
PartOf=nim-image-frontend.service
BindsTo=nim-image-chrome@{index}.service
After=nim-image-chrome@{index}.service
Before=nim-image-frontend.service

[Service]
{common}ExecStartPre={python} {root}/scripts/image_systemd.py check-private-file {key}
Environment=NIM_IMAGE_PORT_BASE={base}
ExecStart={python} -m nim_openai.image_main --port {worker['port']} --cdp-port {worker['cdp']} --proxy http://127.0.0.1:{worker['proxy']} --output-dir {runtime}/output --state-dir {runtime}/state/{worker['id']} --local-api-key-file {key} --chrome-profile {profile} --idle-freeze-after-s 120 --node-label {worker['node']}
"""
    return units


def require_owned_file(path: Path) -> None:
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode):
        raise RuntimeError(f"{path} must be a regular, non-symlink file")
    if info.st_uid != os.geteuid():
        raise RuntimeError(f"{path} must be owned by the service user")


def require_private_file(path: Path) -> None:
    require_owned_file(path)
    if stat.S_IMODE(path.lstat().st_mode) & 0o077:
        raise RuntimeError(f"{path} must not be accessible by group or others")


def reject_symlink_path(path: Path) -> None:
    if path.is_symlink():
        raise RuntimeError(f"{path} must be a real directory, not a symlink")
    for parent in path.parents:
        if parent.is_symlink():
            raise RuntimeError(f"{parent} must be a real directory, not a symlink")


def require_owned_directory(path: Path) -> None:
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode):
        raise RuntimeError(f"{path} must be a real directory, not a symlink")
    if info.st_uid != os.geteuid():
        raise RuntimeError(f"{path} must be owned by the service user")


def write_rendered(target: Path, content: str) -> None:
    private_directory(target.parent)
    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    descriptor = os.open(target, flags, 0o644)
    with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
        handle.write(content)
    require_owned_file(target)
    target.chmod(0o644)


def private_directory(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    require_owned_directory(path)
    path.chmod(0o700)


def create_key(path: Path) -> None:
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    descriptor = os.open(path, flags, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
        handle.write(secrets.token_urlsafe(32) + "\n")


def render(args: argparse.Namespace) -> None:
    reject_symlink_path(args.runtime)
    reject_symlink_path(args.unit_dir)
    reject_symlink_path(args.config)
    reject_symlink_path(args.logs)
    root = args.root.resolve()
    runtime = args.runtime.resolve()
    python = args.python.absolute()
    unit_dir = args.unit_dir.resolve()
    for path in (root, runtime, python, args.config, args.logs):
        if any(character.isspace() for character in str(path)):
            raise RuntimeError(f"unit path must not contain whitespace: {path}")
    real_unit_dir = (Path.home() / ".config/systemd/user").resolve()
    if unit_dir == real_unit_dir or real_unit_dir in unit_dir.parents:
        raise RuntimeError("render-only refuses to write the real user unit directory")
    units = render_units(
        root,
        python,
        args.port_base,
        args.display,
        runtime,
        config=args.config.resolve(),
        logs=args.logs.resolve(),
    )
    if set(units) != set(UNIT_NAMES):
        raise RuntimeError("unit set is incomplete")

    private_directory(runtime)
    for directory in ("output", "probe", "chrome", "state", "xvfb"):
        private_directory(runtime / directory)
    previous_runtime = image_node.RUNTIME
    previous_source = image_node.SOURCE
    image_node.RUNTIME = runtime
    if args.egress_source is not None:
        image_node.SOURCE = args.egress_source.resolve()
    try:
        _, workers = ports_for_base(args.port_base)
        private_directory(runtime / "egress")
        for worker in workers:
            private_directory(runtime / f"egress/{worker['id']}")
            config = runtime / f"egress/{worker['id']}/mihomo.yaml"
            if config.exists() or config.is_symlink():
                require_private_file(config)
            configure_egress(worker)
            require_private_file(config)
    finally:
        image_node.RUNTIME = previous_runtime
        image_node.SOURCE = previous_source
    key = args.config.resolve() / "image-api-key"
    private_directory(key.parent)
    private_directory(args.logs.resolve())
    if not key.exists() and not key.is_symlink():
        # Only the explicit unified-release contract may bootstrap a private
        # key. Bare developer/test invocations must never create secret
        # artifacts in the source checkout's config/ directory.
        if "FREEROUTER_ROOT" not in os.environ:
            raise RuntimeError(
                f"missing private Images API key: {key}; provide a 0600 key in "
                "a temporary runtime or set the explicit FREEROUTER_ROOT contract"
            )
        create_key(key)
    require_private_file(key)
    if not key.read_text(encoding="utf-8").strip():
        raise RuntimeError(f"{key} must not be empty")
    for name, content in units.items():
        target = unit_dir / name
        write_rendered(target, content)
        print(f"rendered {target}")


def wait_display(display: str, timeout: float = 30) -> None:
    if not display.startswith(":") or not display[1:].isdigit():
        raise RuntimeError("display must be numeric, such as :13")
    path = f"/tmp/.X11-unix/X{display[1:]}"
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        client = socket.socket(socket.AF_UNIX)
        client.settimeout(1)
        try:
            client.connect(path)
        except OSError:
            time.sleep(0.2)
        else:
            return
        finally:
            client.close()
    raise TimeoutError(f"private display {display} did not become ready")


def prepare_chrome(args: argparse.Namespace) -> None:
    wait_port(args.cdp_port, timeout=args.timeout)
    subprocess.run(
        [
            sys.executable,
            str(ROOT / "scripts/prepare_image_node.py"),
            "--cdp-port",
            str(args.cdp_port),
            "--node-label",
            args.node_label,
            "--runtime-dir",
            str(args.runtime_dir),
            "--output",
            str(args.output),
        ],
        cwd=ROOT,
        check=True,
        timeout=args.timeout,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    render_parser = commands.add_parser("render-only")
    render_parser.add_argument("--root", type=Path, default=DEFAULT_RELEASE)
    render_parser.add_argument("--runtime", type=Path, default=DEFAULT_RUNTIME)
    render_parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    render_parser.add_argument("--logs", type=Path, default=DEFAULT_LOGS)
    render_parser.add_argument("--unit-dir", type=Path, required=True)
    render_parser.add_argument("--python", type=Path, default=Path(sys.executable))
    render_parser.add_argument("--port-base", type=int, default=image_node.DEFAULT_PORT_BASE)
    render_parser.add_argument("--display", default=":13")
    render_parser.add_argument("--egress-source", type=Path)
    wait_parser = commands.add_parser("wait-port")
    wait_parser.add_argument("--port", type=int, required=True)
    wait_parser.add_argument("--timeout", type=float, default=30)
    display_parser = commands.add_parser("wait-display")
    display_parser.add_argument("--display", required=True)
    display_parser.add_argument("--timeout", type=float, default=30)
    prepare_parser = commands.add_parser("prepare-chrome")
    prepare_parser.add_argument("--cdp-port", type=int, required=True)
    prepare_parser.add_argument("--node-label", required=True)
    prepare_parser.add_argument("--runtime-dir", type=Path, required=True)
    prepare_parser.add_argument("--output", type=Path, required=True)
    prepare_parser.add_argument("--timeout", type=float, default=120)
    check_parser = commands.add_parser("check-private-file")
    check_parser.add_argument("path", type=Path)
    args = parser.parse_args()
    if args.command == "render-only":
        render(args)
    elif args.command == "wait-port":
        wait_port(args.port, timeout=args.timeout)
    elif args.command == "wait-display":
        wait_display(args.display, timeout=args.timeout)
    elif args.command == "prepare-chrome":
        prepare_chrome(args)
    else:
        require_private_file(args.path)


if __name__ == "__main__":
    main()
