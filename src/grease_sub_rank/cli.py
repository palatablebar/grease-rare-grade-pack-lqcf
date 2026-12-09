"""Command-line entry point for grease_sub_rank demo, bench, fault-replay, and serve."""

from __future__ import annotations

import argparse
import json
import os
import sys
from dataclasses import asdict
from typing import Any, Dict, List, Optional, Sequence

from grease_sub_rank.grease_fuzz_bench.service import (
    process_batch_pipeline,
    run_fault_replay_suite,
    run_linear_benchmark,
)
from grease_sub_rank.grease_rule_wal.service import RuleLedgerStore
from grease_sub_rank.http_api import create_http_server
from grease_sub_rank.lube_audit_check.service import AuditJournal, build_audit_overview
from grease_sub_rank.lube_query_batch.service import build_synthetic_grease_catalog
from grease_sub_rank.sample_package import (
    generate_extreme_temp_package,
    run_sample_package,
)
from grease_sub_rank.sample_package.contracts import SamplePackageError


def run_demo_command(db_path: str = ":memory:", batch_size: int = 7, items: int = 35) -> Dict[str, Any]:
    """Run an end-to-end industrial grease substitute ranking & rollback diagnostic demo."""
    store = RuleLedgerStore(db_path=db_path)
    journal = AuditJournal(db_path=db_path)
    try:
        catalog = build_synthetic_grease_catalog(items, seed=42, batch_id="demo-batch-01", pad_every=10)
        res_v1 = process_batch_pipeline(
            store=store,
            journal=journal,
            raw_items=catalog,
            batch_id="demo-batch-01",
            commit_key="demo-ck-01",
            cutoff_ts=1760000000,
            micro_batch_size=batch_size,
        )
        v2 = store.publish_rule_version(rule_tag="nlgi-strict-v2", expected_version=1, decay_rate=0.92)
        res_v2 = process_batch_pipeline(
            store=store,
            journal=journal,
            raw_items=build_synthetic_grease_catalog(20, seed=99, batch_id="demo-batch-02"),
            batch_id="demo-batch-02",
            commit_key="demo-ck-02",
            cutoff_ts=1760000000,
            micro_batch_size=batch_size,
        )
        rb = store.rollback_to_version(1, reason="demo_canary_rollback")
        journal.freeze_for_rollback(rb)
        overview = build_audit_overview(store, journal)
        return {
            "command": "demo",
            "v1_batch": res_v1,
            "published_v2": v2.version_id,
            "v2_batch": res_v2,
            "rollback_outcome": {
                "previous_version": rb.previous_version,
                "active_version": rb.active_version,
                "invalidated_checkpoints": rb.invalidated_checkpoints,
                "frozen_batches": list(rb.frozen_batches),
            },
            "audit_overview": {
                "active_rule_version": overview.active_rule_version,
                "total_audited_batches": overview.total_audited_batches,
                "committed_count": overview.committed_count,
                "frozen_count": overview.frozen_count,
                "total_banned_mixtures": overview.total_banned_mixtures,
                "max_observed_parity_delta": overview.max_observed_parity_delta,
            },
        }
    finally:
        journal.close()
        store.close()


def run_sample_package_command(
    package: str,
    output: Optional[str] = None,
    db_path: str = ":memory:",
    min_samples: int = 5,
    adjacent_radius: int = 1,
    borrow_strength: int = 5,
    top_k: int = 0,
    cutoff_ts: Optional[int] = None,
    order_id: Optional[str] = None,
    strict: bool = False,
    perf: bool = True,
    csv_output: bool = True,
) -> Dict[str, Any]:
    """Load a usable sample package and deliver the whole-order substitute board."""
    report = run_sample_package(
        package=package,
        output_path=output,
        db_path=db_path,
        policy={
            "min_direct_samples": min_samples,
            "adjacent_radius": adjacent_radius,
            "borrow_strength": borrow_strength,
            "top_k": top_k,
            "strict_records": strict,
        },
        order_id=order_id,
        cutoff_ts=cutoff_ts,
        measure_perf=perf,
        write_csv=csv_output,
        publish=True,
    )
    return report.to_dict()


def build_parser() -> argparse.ArgumentParser:
    """Build CLI argument parser for demo, bench, fault-replay/fuzz, and serve."""
    parser = argparse.ArgumentParser(
        prog="grease-sub-rank",
        description="Batch-invariant industrial grease substitute ranking CLI",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_demo = sub.add_parser("demo", help="Run end-to-end grease substitute ranking demo")
    p_demo.add_argument("--db-path", default=":memory:")
    p_demo.add_argument("--batch-size", type=int, default=7)
    p_demo.add_argument("--items", type=int, default=35)

    p_bench = sub.add_parser("bench", help="Run O(N) linear throughput and tracemalloc benchmark")
    p_bench.add_argument("--items", type=int, default=1500)
    p_bench.add_argument("--batch-size", type=int, default=50)
    p_bench.add_argument("--seed", type=int, default=42)

    p_run = sub.add_parser(
        "run",
        aliases=["sample-run", "board", "search", "retrieve", "sample-package"],
        help="Load a sample package and deliver the whole-order substitute board",
    )
    p_run.add_argument("--package", "-p", "--input", "-i", "--sample-package", dest="package",
                      required=True, help="Sample package directory or .json/.jsonl/.csv file")
    p_run.add_argument("--output", "-o", "--board", "--board-output", dest="output", default=None,
                        help="Atomic JSON board output path (CSV companion written alongside)")
    p_run.add_argument("--db-path", default=":memory:", help="SQLite WAL ledger for idempotent board publication")
    p_run.add_argument("--order-id", default=None, help="Override the package order id")
    p_run.add_argument("--cutoff-ts", type=int, default=None, help="Batch processing cutoff Unix seconds")
    p_run.add_argument("--min-samples", type=int, default=5, help="Direct sample count required for HEALTHY_DIRECT")
    p_run.add_argument("--adjacent-radius", type=int, default=1, help="Max adjacent NLGI hops allowed for borrow fill")
    p_run.add_argument("--borrow-strength", type=int, default=5, help="Shrinkage weight given to the neighbor pool")
    p_run.add_argument("--top-k", type=int, default=0, help="Keep only top K entries per query (0 = full board)")
    p_run.add_argument("--strict", action="store_true", help="Fail on the first unparseable record instead of quarantining")
    p_run.add_argument("--no-perf", action="store_true", help="Skip the 1.5x time/memory budget measurement")
    p_run.add_argument("--no-csv", action="store_true", help="Do not write the CSV board companion")

    p_make = sub.add_parser(
        "make-sample-package",
        aliases=["gen-sample", "init-sample"],
        help="Generate the deterministic 1000-row mixed sample package tree",
    )
    p_make.add_argument("--output-dir", "-o", default="samples/extreme_temp_mixed_order")
    p_make.add_argument("--items", type=int, default=1000)
    p_make.add_argument("--seed", type=int, default=2611)
    p_make.add_argument("--order-id", default="ORD-EXT-2026-12")

    p_replay = sub.add_parser(
        "fault-replay",
        aliases=["fuzz"],
        help="Run 5-way parity and adversarial edge-case replay suite",
    )
    p_replay.add_argument("--seed", type=int, default=42)

    p_serve = sub.add_parser("serve", help="Start standard-library HTTP API server")
    p_serve.add_argument("--host", default="0.0.0.0")
    p_serve.add_argument("--port", type=int, default=8000)
    # Container image/compose export GREASE_DB_PATH=/data/grease_rules.db;
    # bare local runs fall back to an ephemeral in-memory ledger.
    p_serve.add_argument("--db-path", default=os.environ.get("GREASE_DB_PATH", ":memory:"))

    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    """CLI entrypoint returning exit status code."""
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)

    if args.command == "demo":
        output = run_demo_command(db_path=args.db_path, batch_size=args.batch_size, items=args.items)
        print(json.dumps(output, ensure_ascii=False, indent=2))
        return 0

    if args.command == "bench":
        metrics = run_linear_benchmark(items=args.items, batch_size=args.batch_size, seed=args.seed)
        print(json.dumps(asdict(metrics), ensure_ascii=False, indent=2))
        return 0

    if args.command in {"run", "sample-run", "board", "search", "retrieve", "sample-package"}:
        try:
            output = run_sample_package_command(
                package=args.package,
                output=args.output,
                db_path=args.db_path,
                min_samples=args.min_samples,
                adjacent_radius=args.adjacent_radius,
                borrow_strength=args.borrow_strength,
                top_k=args.top_k,
                cutoff_ts=args.cutoff_ts,
                order_id=args.order_id,
                strict=args.strict,
                perf=not args.no_perf,
                csv_output=not args.no_csv,
            )
        except SamplePackageError as exc:
            print(json.dumps({"error": "sample_package_error", "detail": str(exc)}, ensure_ascii=False), file=sys.stderr)
            return 2
        print(json.dumps(output, ensure_ascii=False, indent=2))
        return 0

    if args.command in {"make-sample-package", "gen-sample", "init-sample"}:
        path = generate_extreme_temp_package(
            out_dir=args.output_dir, item_count=args.items, seed=args.seed, order_id=args.order_id
        )
        record_count = 0
        for batch_file in sorted((path / "batches").glob("*.jsonl")):
            with batch_file.open("r", encoding="utf-8") as handle:
                record_count += sum(1 for line in handle if line.strip())
        print(json.dumps({
            "command": "make-sample-package",
            "output_dir": str(path),
            "manifest": str(path / "manifest.json"),
            "items": args.items,
            "record_count": record_count,
            "seed": args.seed,
        }, ensure_ascii=False, indent=2))
        return 0

    if args.command in {"fault-replay", "fuzz"}:
        summary = run_fault_replay_suite(seed=args.seed)
        payload = {
            "seed": summary.seed,
            "all_passed": summary.all_passed,
            "cases": [asdict(c) for c in summary.cases],
        }
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return 0 if summary.all_passed else 1

    if args.command == "serve":
        server, ctx = create_http_server(host=args.host, port=args.port, db_path=args.db_path)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            server.server_close()
            ctx.close()
        return 0

    return 2


if __name__ == "__main__":
    sys.exit(main())
