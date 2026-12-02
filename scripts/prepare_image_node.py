#!/usr/bin/env python3
"""Register/recover only this provider's model pages on its owned CDP node."""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from nim_openai.cdp import CDPClient
from nim_openai.image_browser import adopt_pages, create_page, read_owner
from nim_openai.image_models import IMAGE_MODELS


async def main(args: argparse.Namespace) -> int:
    with urllib.request.urlopen(
        f"http://127.0.0.1:{args.cdp_port}/json/version", timeout=10
    ) as response:
        ws = json.load(response)["webSocketDebuggerUrl"]
    cdp = CDPClient(ws, timeout=25)
    await cdp.connect()
    models = [
        model for model in IMAGE_MODELS if model.available or args.include_unavailable
    ]
    results = []
    try:
        adopted = {}
        if not args.fresh:
            adopted = await adopt_pages(
                cdp, models, node_label=args.node_label
            )
        # Close only positively marked duplicate pages from this node. A URL is
        # never sufficient authority to close a context, even on our own Chrome.
        targets = (await cdp.send("Target.getTargets")).get("targetInfos", [])
        retained = {page.target_id for page in adopted.values()}
        for target in targets:
            if target.get("type") != "page":
                continue
            if target.get("targetId") in retained:
                continue
            model = next(
                (
                    item
                    for item in models
                    if item.matches_page_url(target.get("url") or "")
                ),
                None,
            )
            if model is None:
                continue
            expected = json.dumps(
                {"model": model.public_id, "node": args.node_label},
                separators=(",", ":"),
            )
            try:
                owned = await read_owner(cdp, target["targetId"]) == expected
            except Exception:
                owned = False
            if not owned:
                continue
            await cdp.send("Target.closeTarget", {"targetId": target["targetId"]})
            if target.get("browserContextId"):
                await cdp.send(
                    "Target.disposeBrowserContext",
                    {"browserContextId": target["browserContextId"]},
                )
        for model in models:
            if model.public_id in adopted:
                results.append(
                    {
                        "model": model.public_id,
                        "status": "adopted",
                        "target_id": adopted[model.public_id].target_id,
                        "context_id": adopted[model.public_id].context_id,
                    }
                )
                continue
            try:
                page = await create_page(
                    cdp,
                    model,
                    node_label=args.node_label,
                    keep_diagnostic=args.include_unavailable,
                )
                results.append(
                    {
                        "model": model.public_id,
                        "status": "ready" if page.enabled else "diagnostic_frozen",
                        "target_id": page.target_id,
                        "context_id": page.context_id,
                    }
                )
            except Exception as exc:
                results.append(
                    {
                        "model": model.public_id,
                        "status": "failed",
                        "error": str(exc)[:1200],
                    }
                )
        destination = Path(args.output)
        destination.parent.mkdir(parents=True, exist_ok=True)
        import os

        runtime_registry = args.runtime_dir / f"{args.node_label}-pages.json"
        runtime_registry.parent.mkdir(parents=True, exist_ok=True)
        temporary = runtime_registry.with_suffix(".tmp")
        temporary.write_text(
            json.dumps(
                {"node": args.node_label, "pages": results},
                indent=2,
                ensure_ascii=False,
            )
            + "\n",
            encoding="utf-8",
        )
        os.replace(temporary, runtime_registry)
        destination.write_text(
            json.dumps(
                {"node": args.node_label, "pages": results},
                indent=2,
                ensure_ascii=False,
            )
            + "\n"
        )
        print(
            json.dumps(
                {
                    "node": args.node_label,
                    "pages": results,
                    "evidence": str(destination),
                },
                indent=2,
                ensure_ascii=False,
            )
        )
        by_id = {item["model"]: item for item in results}
        flux_ready = all(
            by_id.get(model.public_id, {}).get("status") in {"ready", "adopted"}
            for model in IMAGE_MODELS
            if model.available
        )
        return (
            0
            if flux_ready and not any(item["status"] == "failed" for item in results)
            else 1
        )
    finally:
        await cdp.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--cdp-port", type=int, default=21509)
    parser.add_argument("--node-label", default="Hongkong-02")
    parser.add_argument("--fresh", action="store_true")
    parser.add_argument("--include-unavailable", action="store_true")
    parser.add_argument("--runtime-dir", type=Path, default=Path(".tmp"))
    parser.add_argument(
        "--output", default=".tmp/image-acceptance/pages.json"
    )
    raise SystemExit(asyncio.run(main(parser.parse_args())))
