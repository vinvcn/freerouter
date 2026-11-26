"""Isolated, read-only TTFT/TPS egress monitoring service.

This package never writes production routing, production Clash or NIM units.
Consumers may read its loopback API; the monitor has no routing callbacks.
"""

__version__ = "1.0.0"
