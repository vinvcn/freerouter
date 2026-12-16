from __future__ import annotations

import logging
import time

from mcp.server.transport_security import TransportSecuritySettings

from .config import Settings
from .identity import load_or_create_secret
from .proxy import CacheProxy
from .server import create_server
from .store import CacheStore
from .upstream import RemoteContext7


def transport_security(settings: Settings) -> TransportSecuritySettings:
    """Keep safe local origins when adding a reverse-proxy origin."""
    return TransportSecuritySettings(
        allowed_hosts=[
            "127.0.0.1:*", "localhost:*", "[::1]:*",
            *settings.allowed_hosts,
        ],
        allowed_origins=[
            "http://127.0.0.1:*", "http://localhost:*",
            "http://[::1]:*", *settings.allowed_origins,
        ],
    )


def main() -> None:
    settings = Settings.from_env()
    logging.basicConfig(
        level=getattr(logging, settings.log_level, logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    secret = load_or_create_secret(settings.secret_path)
    with CacheStore(settings.cache_path) as store:
        removed = store.prune(
            now=time.time(),
            unused_days=settings.cache_unused_days,
            history_days=settings.history_retention_days,
        )
        if any(removed.values()):
            logging.getLogger(__name__).info("cache retention cleanup: %s", removed)
        upstream = RemoteContext7(
            settings.endpoint,
            api_key=settings.api_key,
            connect_timeout=settings.connect_timeout,
            read_timeout=settings.read_timeout,
        )
        proxy = CacheProxy(
            store=store,
            upstream=upstream,
            secret=secret,
            endpoint=settings.endpoint,
            credential=settings.api_key,
            ttl_seconds=settings.ttl_seconds,
            refresh_lease_seconds=settings.refresh_lease_seconds,
        )
        # The remote connection is lazy: startup and fresh cache hits need no
        # upstream request or persistent remote session.
        server = create_server(proxy)
        if settings.transport == "streamable-http":
            server.run(
                "streamable-http",
                host=settings.host,
                port=settings.port,
                stateless_http=True,
                transport_security=transport_security(settings),
            )
        else:
            server.run()


if __name__ == "__main__":
    main()
