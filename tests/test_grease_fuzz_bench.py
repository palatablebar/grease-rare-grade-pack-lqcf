"""Unit tests for grease_fuzz_bench 5-way parity, linear bench, and fault replay."""

from __future__ import annotations

import unittest

from grease_sub_rank.grease_fuzz_bench import (
    process_batch_pipeline,
    run_fault_replay_suite,
    run_linear_benchmark,
    verify_five_way_parity,
)
from grease_sub_rank.grease_rule_wal import RuleLedgerStore
from grease_sub_rank.lube_audit_check import AuditJournal
from grease_sub_rank.lube_query_batch import build_synthetic_grease_catalog


class TestGreaseFuzzBench(unittest.TestCase):
    def test_five_way_parity_across_50_items(self) -> None:
        store = RuleLedgerStore(":memory:")
        try:
            rule = store.get_active_rule()
            cands = build_synthetic_grease_catalog(50, seed=42, pad_every=9, include_incompatible=True)
            report = verify_five_way_parity(cands, rule=rule, micro_batch_size=7, seed=42)
            self.assertTrue(report.passed)
            self.assertTrue(report.ranking_exact_match)
            self.assertTrue(report.ban_set_exact_match)
            self.assertLessEqual(report.max_weight_delta, 1e-12)
            self.assertLessEqual(report.max_feature_delta, 1e-12)
        finally:
            store.close()

    def test_fault_replay_suite_all_cases_pass(self) -> None:
        summary = run_fault_replay_suite(seed=19)
        self.assertTrue(summary.all_passed, msg=str(summary.cases))
        self.assertGreaterEqual(len(summary.cases), 5)

    def test_linear_benchmark_small_slice(self) -> None:
        metrics = run_linear_benchmark(items=120, batch_size=24, seed=7)
        self.assertEqual(metrics.items, 120)
        self.assertGreater(metrics.throughput_items_per_sec, 0.0)
        self.assertGreater(metrics.peak_memory_kib, 0.0)
        self.assertLessEqual(metrics.parity_max_diff, 1e-12)

    def test_end_to_end_pipeline_commits_and_records_audit(self) -> None:
        store = RuleLedgerStore(":memory:")
        journal = AuditJournal(":memory:")
        try:
            raw = build_synthetic_grease_catalog(25, seed=88, batch_id="pipe-01")
            res = process_batch_pipeline(
                store=store,
                journal=journal,
                raw_items=raw,
                batch_id="pipe-01",
                commit_key="ck-pipe-01",
                cutoff_ts=1760000000,
                micro_batch_size=5,
            )
            self.assertTrue(res["approved"])
            self.assertTrue(res["parity_passed"])
            self.assertGreater(res["banned_mix_count"], 0)
            self.assertEqual(len(journal.list_reports()), 1)
        finally:
            journal.close()
            store.close()

    def test_five_way_parity_with_single_query_and_empty_shards(self) -> None:
        store = RuleLedgerStore(":memory:")
        try:
            rule = store.get_active_rule()
            cands = build_synthetic_grease_catalog(5, seed=3, include_incompatible=False)
            report = verify_five_way_parity(cands, rule=rule, micro_batch_size=3, seed=9)
            self.assertTrue(report.passed)
            self.assertEqual(len(report.mode_signatures), 5)
        finally:
            store.close()


if __name__ == "__main__":
    unittest.main()
