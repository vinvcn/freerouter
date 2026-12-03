#!/usr/bin/env python3
"""Read-only Images readiness probe; never wakes pages or generates images."""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from collections import Counter
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from nim_openai.image_models import IMAGE_MODELS
from scripts.image_node import DEFAULT_PORT_BASE, ports_for_base


def probe(
    base_url: str, key: str, *, require_idle: bool = False, require_frozen: bool = False
) -> dict:
    headers = {"Authorization": f"Bearer {key}"}
    with httpx.Client(
        base_url=base_url, headers=headers, timeout=5, trust_env=False
    ) as client:
        state_response = client.get("/api/state")
        state_response.raise_for_status()
        state = state_response.json()
        metrics_response = client.get("/metrics")
        metrics_response.raise_for_status()
        metrics = metrics_response.json()
        resources_response = client.get("/api/resources")
        resources_response.raise_for_status()
        resources = resources_response.json()

    workers = state.get("workers")
    pages = state.get("pages")
    if not isinstance(workers, list) or not isinstance(pages, list):
        raise RuntimeError("state must contain worker and page lists")
    if state.get("parallelism") != 2 or len(workers) != 2:
        raise RuntimeError("two independent workers are not ready")
    if len(pages) != 4:
        raise RuntimeError("four persistent FLUX pages are not ready")
    expected = {"worker-1", "worker-2"}
    assignments = Counter(page.get("worker") for page in pages)
    if set(assignments) != expected or set(assignments.values()) != {2}:
        raise RuntimeError("each worker must own exactly two persistent pages")
    expected_models = {model.public_id for model in IMAGE_MODELS if model.available}
    for worker in sorted(expected):
        models = [page.get("model") for page in pages if page.get("worker") == worker]
        if set(models) != expected_models:
            raise RuntimeError(f"{worker} does not own the two distinct FLUX models")
    if any(not page.get("enabled") for page in pages):
        raise RuntimeError("an enabled FLUX page is missing")
    if require_frozen and any(page.get("frozen") is not True for page in pages):
        raise RuntimeError("not all FLUX pages are frozen")
    if any(page.get("last_error") for page in pages):
        raise RuntimeError("a FLUX page reports an error")
    if any(worker.get("error") for worker in workers):
        raise RuntimeError("a worker reports an error")
    activity_keys = ("active_requests", "running_requests", "waiting_requests")
    for name in activity_keys:
        if not isinstance(metrics.get(name), int) or metrics[name] < 0:
            raise RuntimeError("request metrics are missing or invalid")
    if require_idle and any(metrics[name] for name in activity_keys):
        raise RuntimeError("image requests are still active")
    if resources.get("complete") is not True or resources.get("errors") != {}:
        raise RuntimeError("resource snapshot is incomplete")
    if resources.get("history") != []:
        raise RuntimeError("frontend resource history must stay empty")
    if len(resources.get("workers") or []) != 2:
        raise RuntimeError("both worker resource trees are required")
    return {
        "ok": True,
        "workers": [worker["id"] for worker in workers],
        "pages": len(pages),
        "frozen_pages": sum(page.get("frozen") is True for page in pages),
        "active_requests": metrics["active_requests"],
        "complete": resources["complete"],
        "pss_mb": resources["pss_mb"],
        "uss_mb": resources["uss_mb"],
        "rss_mb": resources["rss_mb"],
        "processes": resources["processes"],
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int)
    parser.add_argument("--base-url")
    parser.add_argument("--key-file", type=Path)
    parser.add_argument("--wait", type=float, default=0)
    parser.add_argument(
        "--require-frozen",
        action="store_true",
        help="also require all four pages frozen; for idle rehearsal only",
    )
    parser.add_argument(
        "--require-idle",
        action="store_true",
        help="also reject active requests; for isolated rehearsal only",
    )
    args = parser.parse_args()
    if args.wait < 0:
        parser.error("--wait must not be negative")
    if args.require_frozen and not args.require_idle:
        parser.error("--require-frozen requires --require-idle")
    base_url = args.base_url
    if base_url is None:
        override = os.environ.get("NIM_IMAGE_PORT_BASE")
        base = int(override) if override is not None else DEFAULT_PORT_BASE
        port = args.port or ports_for_base(
            base, allow_nonproduction=override is not None
        )[0]["provider"]
        base_url = f"http://127.0.0.1:{port}"
    key_path = args.key_file or Path(os.environ.get(
        "NIM_IMAGE_API_KEY_FILE", str(ROOT / ".tmp/image-api-key")
    ))
    key = key_path.read_text(encoding="utf-8").strip()
    if not key:
        raise SystemExit("local API key is empty")
    deadline = time.monotonic() + args.wait
    while True:
        try:
            result = probe(
                base_url,
                key,
                require_idle=args.require_idle,
                require_frozen=args.require_frozen,
            )
        except Exception as exc:
            if time.monotonic() >= deadline:
                print(f"Images readiness failed: {type(exc).__name__}: {exc}", file=sys.stderr)
                raise SystemExit(1) from exc
            time.sleep(1)
        else:
            print(json.dumps(result, indent=2, ensure_ascii=False))
            return


if __name__ == "__main__":
    main()
