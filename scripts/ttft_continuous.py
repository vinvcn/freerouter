#!/usr/bin/env python3
"""Compatibility entry point; the service implementation is in ttft_monitor."""

from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from ttft_monitor.monitor import *  # noqa: E402,F403


if __name__ == "__main__":
    main()  # noqa: F405
