#!/usr/bin/env python3
"""Export committed benchmark observations and compute reproducible statistics."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from .race_benchmark import export_committed
from .race_benchmark_analysis import analyze


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--bootstrap-samples", type=int, default=2000)
    parser.add_argument("--seed", type=int, default=20261206)
    args = parser.parse_args()
    root = args.root.resolve()
    exported = export_committed(root)
    records = json.loads((root / "committed-records.json").read_text(encoding="utf-8"))
    snapshots = json.loads((root / "committed-snapshots.json").read_text(encoding="utf-8"))
    result = analyze(
        records, snapshots, seed=args.seed, bootstrap_samples=args.bootstrap_samples,
    )
    result["export"] = exported
    output = root / "analysis.json"
    output.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"output": str(output), **exported}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
