from __future__ import annotations

import logging
import time

from .config import Settings
from .identity import load_or_create_secret
from .proxy import CacheProxy
from .server import create_server
from .store import CacheStore
from .upstream import RemoteContext7


def main() -> None:
    settings = Settings.from_env()
    logging.basicConfig(
        level=getattr(logging, settings.log_level, logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    secret = load_or_create_secret(settings.secret_path)
    with CacheStore(settings.cache_path) as store:
        store.prune(now=time.time())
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
        )
        # The remote connection is lazy: startup and fresh cache hits need no
        # upstream request or persistent remote session.
        create_server(proxy).run()


if __name__ == "__main__":
    main()
