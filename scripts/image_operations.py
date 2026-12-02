#!/usr/bin/env python3
"""Render-only systemd scheduling for the isolated Images service."""

from __future__ import annotations

import argparse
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


def render_operations(
    root: Path, runtime: Path, python: Path, *, retention_execute: bool = False
) -> dict[str, str]:
    key = runtime / "image-api-key"
    output = runtime / "output"
    state = runtime / "state/monitor.json"
    for path in (root, runtime, python, key, output, state):
        if any(character.isspace() for character in str(path)):
            raise RuntimeError(f"unit path must not contain whitespace: {path}")
    monitor_command = (
        f"{python} {root}/scripts/image_monitor.py "
        f"--base-url http://127.0.0.1:21240 --key-file {key} "
        f"--port-base 21240 --state-file {state} --required-failures 3"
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
ExecStart={monitor_command}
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
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--runtime", type=Path, required=True)
    parser.add_argument("--unit-dir", type=Path, required=True)
    parser.add_argument("--python", type=Path, required=True)
    parser.add_argument("--retention-execute", action="store_true")
    args = parser.parse_args()
    reject_symlink_path(args.root)
    reject_symlink_path(args.runtime)
    reject_symlink_path(args.unit_dir)
    root = args.root.resolve()
    runtime = args.runtime.resolve()
    unit_dir = args.unit_dir.resolve()
    real_unit_dir = (Path.home() / ".config/systemd/user").resolve()
    if unit_dir == real_unit_dir or real_unit_dir in unit_dir.parents:
        raise RuntimeError("render-only refuses the real user unit directory")
    require_private_file(args.runtime / "image-api-key")
    require_private_file(runtime / "image-api-key")
    private_directory(unit_dir)
    units = render_operations(
        root, runtime, args.python.absolute(), retention_execute=args.retention_execute
    )
    for name, content in units.items():
        write_rendered(unit_dir / name, content)
        print(f"rendered {unit_dir / name}")


if __name__ == "__main__":
    main()
