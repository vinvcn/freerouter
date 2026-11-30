from __future__ import annotations

import argparse
import json
import time

from .config import Settings
from .identity import load_or_create_secret, principal_id
from .store import CacheStore


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Inspect the local Context7 cache without contacting upstream."
    )
    parser.add_argument("--entry", help="Print one cache key, including its stored result")
    parser.add_argument("--history", metavar="CACHE_KEY", help="Print fetch history for a cache key")
    parser.add_argument("--limit", type=int, default=100)
    args = parser.parse_args()
    settings = Settings.from_env()
    with CacheStore(settings.cache_path) as store:
        if args.history:
            payload = store.history(args.history, limit=args.limit)
        elif args.entry:
            payload = store.get(args.entry)
        else:
            principal = principal_id(
                load_or_create_secret(settings.secret_path), settings.api_key
            )
            now = time.time()
            entries = []
            for entry in store.list_entries(principal=principal):
                entries.append({
                    key: value for key, value in entry.items() if key != "result"
                } | {
                    "state": "fresh" if now - entry["last_fetched_at"] < settings.ttl_seconds else "expired",
                    "remaining_ttl_s": round(settings.ttl_seconds - (now - entry["last_fetched_at"]), 3),
                })
            payload = {"summary": store.summary(principal=principal), "entries": entries}
    print(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
