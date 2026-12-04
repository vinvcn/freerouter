#!/usr/bin/env python3
"""Render-only systemd scheduling for the isolated Images service."""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from image_systemd import (
    private_directory,
    reject_symlink_path,
    require_private_file,
    write_rendered,
)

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


def render_operations(
    root: Path,
    runtime: Path,
    python: Path,
    *,
    port_base: int | None = None,
    config: Path | None = None,
    logs: Path | None = None,
    retention_execute: bool = False,
) -> dict[str, str]:
    from image_node import DEFAULT_PORT_BASE

    port_base = DEFAULT_PORT_BASE if port_base is None else port_base
    config = config or runtime
    logs = logs or runtime
    key = config / "image-api-key"
    output = runtime / "output"
    state = runtime / "state/monitor.json"
    for path in (root, runtime, python, key, output, state, logs):
        if any(character.isspace() for character in str(path)):
            raise RuntimeError(f"unit path must not contain whitespace: {path}")
    monitor_command = (
        f"{python} {root}/scripts/image_monitor.py "
        f"--base-url http://127.0.0.1:{port_base} --key-file {key} "
        f"--port-base {port_base} --state-file {state} --required-failures 3"
    )
    retention_command = (
        f"{python} {root}/scripts/image_retention.py "
        f"--output-dir {output} --retention-hours 24"
        f"{' --execute' if retention_execute else ''}"
    )
    return {
        "nim-image-monitor.service": f"""[Unit]
Description=Passive Images monitoring; journal-only alerts
After=nim-image-frontend.service

[Service]
Type=oneshot
WorkingDirectory={root}
Environment=NIM_IMAGE_PORT_BASE={port_base}
ExecStart={monitor_command}
StandardOutput=append:{logs}/image-monitor.log
StandardError=append:{logs}/image-monitor.log
""",
        "nim-image-monitor.timer": """[Unit]
Description=Run passive Images monitor every 30 seconds

[Timer]
OnBootSec=60s
OnUnitActiveSec=30s
AccuracySec=5s
Persistent=true
Unit=nim-image-monitor.service

[Install]
WantedBy=timers.target
""",
        "nim-image-retention.service": f"""[Unit]
Description=Report expired Images output (dry-run) or apply 24-hour retention

[Service]
Type=oneshot
WorkingDirectory={root}
ExecStart={retention_command}
StandardOutput=append:{logs}/image-retention.log
StandardError=append:{logs}/image-retention.log
""",
        "nim-image-retention.timer": """[Unit]
Description=Apply Images retention every hour

[Timer]
OnCalendar=hourly
Persistent=true
Unit=nim-image-retention.service

[Install]
WantedBy=timers.target
""",
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=DEFAULT_RELEASE)
    parser.add_argument("--runtime", type=Path, default=DEFAULT_RUNTIME)
    parser.add_argument(
        "--config",
        type=Path,
        default=DEFAULT_CONFIG if os.environ.get("FREEROUTER_ROOT") else None,
    )
    parser.add_argument(
        "--logs",
        type=Path,
        default=DEFAULT_LOGS if os.environ.get("FREEROUTER_ROOT") else None,
    )
    parser.add_argument("--unit-dir", type=Path, required=True)
    parser.add_argument("--python", type=Path, default=Path(sys.executable))
    parser.add_argument("--port-base", type=int)
    parser.add_argument("--retention-execute", action="store_true")
    args = parser.parse_args()
    reject_symlink_path(args.root)
    reject_symlink_path(args.runtime)
    reject_symlink_path(args.unit_dir)
    if args.config is not None:
        reject_symlink_path(args.config)
    if args.logs is not None:
        reject_symlink_path(args.logs)
    root = args.root.resolve()
    runtime = args.runtime.resolve()
    unit_dir = args.unit_dir.resolve()
    real_unit_dir = (Path.home() / ".config/systemd/user").resolve()
    if unit_dir == real_unit_dir or real_unit_dir in unit_dir.parents:
        raise RuntimeError("render-only refuses the real user unit directory")
    config = (args.config or runtime).resolve()
    logs = (args.logs or runtime).resolve()
    require_private_file(config / "image-api-key")
    private_directory(unit_dir)
    private_directory(logs)
    units = render_operations(
        root,
        runtime,
        args.python.absolute(),
        port_base=args.port_base,
        config=config,
        logs=logs,
        retention_execute=args.retention_execute,
    )
    for name, content in units.items():
        write_rendered(unit_dir / name, content)
        print(f"rendered {unit_dir / name}")


if __name__ == "__main__":
    main()
