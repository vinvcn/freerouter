#!/usr/bin/env python3
"""Render isolated Images units and prepare their owned browser pages."""

from __future__ import annotations

import argparse
import os
import secrets
import stat
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import image_node
from image_node import configure_egress, ports_for_base, wait_port

ROOT = Path(__file__).resolve().parents[1]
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
    root: Path, python: Path, base: int, display: str, runtime: Path
) -> dict[str, str]:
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
    )
    units = {
        "nim-image-xvfb.service": f"""[Unit]
Description=Private display for isolated Images workers
PartOf=nim-image-frontend.service
After=basic.target

[Service]
{common}Environment=NIM_DISPLAY={display}
Environment=NIM_XVFB_DIR={runtime}/xvfb
ExecStartPre={root}/scripts/xvfb-prestart.sh
ExecStart=/usr/bin/Xvfb {display} -screen 0 1440x1000x24 -nolisten tcp -auth {auth} -noreset
ExecStartPost=/usr/bin/systemctl --user start --no-block nim-image-chrome@1.service nim-image-chrome@2.service
""",
        "nim-image-frontend.service": f"""[Unit]
Description=Isolated Images frontend with two browser workers
Wants=nim-image-worker@1.service nim-image-worker@2.service
After=nim-image-worker@1.service nim-image-worker@2.service

[Service]
{common}ExecStartPre={python} {root}/scripts/image_systemd.py check-private-file {runtime}/image-api-key
Environment=NIM_IMAGE_PORT_BASE={base}
ExecStart={python} -m nim_openai.image_main --port {ports['provider']} --proxy http://127.0.0.1:{workers[0]['proxy']} --output-dir {runtime}/output --state-dir {runtime}/state/frontend --local-api-key-file {runtime}/image-api-key --chrome-profile {runtime / workers[0]['profile']},{runtime / workers[1]['profile']} --idle-freeze-after-s 120 --worker-url http://127.0.0.1:{workers[0]['port']} --worker-url http://127.0.0.1:{workers[1]['port']}
ExecStartPost={python} {root}/scripts/image_probe.py --key-file {runtime}/image-api-key --wait 120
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
{common}ExecStartPre={python} {root}/scripts/image_systemd.py check-private-file {runtime}/image-api-key
Environment=NIM_IMAGE_PORT_BASE={base}
ExecStart={python} -m nim_openai.image_main --port {worker['port']} --cdp-port {worker['cdp']} --proxy http://127.0.0.1:{worker['proxy']} --output-dir {runtime}/output --state-dir {runtime}/state/{worker['id']} --local-api-key-file {runtime}/image-api-key --chrome-profile {profile} --idle-freeze-after-s 120 --node-label {worker['node']}
"""
    return units


def require_private_file(path: Path) -> None:
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode):
        raise RuntimeError(f"{path} must be a regular, non-symlink file")
    if info.st_uid != os.geteuid():
        raise RuntimeError(f"{path} must be owned by the service user")
    if stat.S_IMODE(info.st_mode) & 0o077:
        raise RuntimeError(f"{path} must not be accessible by group or others")


def write_rendered(target: Path, content: str) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(content, encoding="utf-8")
    target.chmod(0o644)


def private_directory(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True, mode=0o700)
    path.chmod(0o700)


def create_key(path: Path) -> None:
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    descriptor = os.open(path, flags, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
        handle.write(secrets.token_urlsafe(32) + "\n")


def render(args: argparse.Namespace) -> None:
    root = args.root.resolve()
    runtime = args.runtime.resolve()
    python = args.python.resolve()
    unit_dir = args.unit_dir.resolve()
    for path in (root, runtime, python):
        if any(character.isspace() for character in str(path)):
            raise RuntimeError(f"unit path must not contain whitespace: {path}")
    real_unit_dir = (Path.home() / ".config/systemd/user").resolve()
    if unit_dir == real_unit_dir or real_unit_dir in unit_dir.parents:
        raise RuntimeError("render-only refuses to write the real user unit directory")
    units = render_units(root, python, args.port_base, args.display, runtime)
    if set(units) != set(UNIT_NAMES):
        raise RuntimeError("unit set is incomplete")

    private_directory(runtime)
    for directory in ("output", "probe", "chrome", "state"):
        private_directory(runtime / directory)
    previous_runtime = image_node.RUNTIME
    previous_source = image_node.SOURCE
    image_node.RUNTIME = runtime
    if args.egress_source is not None:
        image_node.SOURCE = args.egress_source.resolve()
    try:
        _, workers = ports_for_base(args.port_base)
        for worker in workers:
            configure_egress(worker)
            private_directory(runtime / "egress")
            private_directory(runtime / f"egress/{worker['id']}")
            require_private_file(runtime / f"egress/{worker['id']}/mihomo.yaml")
    finally:
        image_node.RUNTIME = previous_runtime
        image_node.SOURCE = previous_source
    key = runtime / "image-api-key"
    if not key.exists() and not key.is_symlink():
        create_key(key)
    require_private_file(key)
    if not key.read_text(encoding="utf-8").strip():
        raise RuntimeError(f"{key} must not be empty")
    for name, content in units.items():
        write_rendered(unit_dir / name, content)
        print(f"rendered {unit_dir / name}")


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
    render_parser.add_argument("--root", type=Path, default=ROOT)
    render_parser.add_argument("--runtime", type=Path, default=ROOT / ".tmp")
    render_parser.add_argument("--unit-dir", type=Path, required=True)
    render_parser.add_argument("--python", type=Path, default=Path(sys.executable))
    render_parser.add_argument("--port-base", type=int, default=21240)
    render_parser.add_argument("--display", default=":13")
    render_parser.add_argument("--egress-source", type=Path)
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
    elif args.command == "prepare-chrome":
        prepare_chrome(args)
    else:
        require_private_file(args.path)


if __name__ == "__main__":
    main()
