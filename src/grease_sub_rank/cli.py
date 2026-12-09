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

    p_replay = sub.add_parser(
        "fault-replay",
        aliases=["fuzz"],
        help="Run 5-way parity and adversarial edge-case replay suite",
    )
    p_replay.add_argument("--seed", type=int, default=42)

    p_serve = sub.add_parser("serve", help="Start standard-library HTTP API server")
    p_serve.add_argument("--host", default="0.0.0.0")
    p_serve.add_argument("--port", type=int, default=8000)
    p_serve.add_argument("--db-path", default=os.environ.get("GREASE_DB_PATH", "/data/grease_rules.db"))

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
