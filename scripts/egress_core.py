#!/usr/bin/env python3
"""Resolve the mihomo binary used by isolated egress cores.

Clash Verge Rev 2.5.10+ refuses to start its own core while another process
named ``verge-mihomo`` is running (its sidecar single-core guard scans
``ps`` before starting).  The Images egress cores therefore run through a
project-owned alias, ``nim-mihomo``, so their process name stays distinct
without copying the ~60 MB binary.  The alias is a symlink to Clash Verge's
installed core and follows package upgrades automatically.
"""

from __future__ import annotations

import os
from pathlib import Path

VERGE_MIHOMO = Path("/usr/bin/verge-mihomo")
DEFAULT_ALIAS = Path.home() / ".local" / "bin" / "nim-mihomo"


def mihomo_binary() -> Path:
    """Return the egress core path, creating the alias when needed.

    ``NIM_MIHOMO_BIN`` overrides the path for tests and non-standard installs.
    """
    override = os.environ.get("NIM_MIHOMO_BIN")
    if override:
        path = Path(override).expanduser()
        if not path.exists():
            raise FileNotFoundError(f"NIM_MIHOMO_BIN does not exist: {path}")
        return path

    if DEFAULT_ALIAS.exists():
        return DEFAULT_ALIAS
    if DEFAULT_ALIAS.is_symlink():
        DEFAULT_ALIAS.unlink()

    if not VERGE_MIHOMO.exists():
        raise FileNotFoundError(
            "egress mihomo core not found; install Clash Verge or set NIM_MIHOMO_BIN"
        )
    DEFAULT_ALIAS.parent.mkdir(parents=True, exist_ok=True)
    DEFAULT_ALIAS.symlink_to(VERGE_MIHOMO)
    return DEFAULT_ALIAS
