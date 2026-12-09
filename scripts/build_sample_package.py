#!/usr/bin/env python3
"""Generate the deterministic grease sample-package tree.

Usage (from the repository root)::

    PYTHONPATH=src python3 scripts/build_sample_package.py \
        --output samples/extreme_temp_mixed_order --items 1000

The generated package is pure stdlib JSONL + manifest and is the fixture used
by ``python3 -m grease_sub_rank.cli run --package samples/extreme_temp_mixed_order``.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from grease_sub_rank.sample_package import generate_extreme_temp_package  # noqa: E402


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build the usable grease sample package")
    parser.add_argument("--output", "-o", default=str(ROOT / "samples" / "extreme_temp_mixed_order"))
    parser.add_argument("--items", type=int, default=1000)
    parser.add_argument("--seed", type=int, default=2611)
    parser.add_argument("--order-id", default="ORD-EXT-2026-12")
    args = parser.parse_args(argv)

    out = generate_extreme_temp_package(
        out_dir=args.output, item_count=args.items, seed=args.seed, order_id=args.order_id
    )
    total = 0
    batch_files = sorted((out / "batches").glob("*.jsonl"))
    for batch_file in batch_files:
        with batch_file.open("r", encoding="utf-8") as handle:
            total += sum(1 for line in handle if line.strip())
    print(json.dumps({
        "output_dir": str(out),
        "manifest": str(out / "manifest.json"),
        "batch_files": [p.name for p in batch_files],
        "record_count": total,
        "seed": args.seed,
    }, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
