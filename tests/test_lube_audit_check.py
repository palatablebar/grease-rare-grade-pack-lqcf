"""Unit tests for lube_audit_check reconciliation and rollback watermark freezing."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from grease_sub_rank.grade_shard_merge import reduce_canonical_sequences
from grease_sub_rank.grease_rule_wal import RuleLedgerStore
from grease_sub_rank.incompat_mix_gate import evaluate_and_commit_gate
from grease_sub_rank.lube_audit_check import (
    AuditJournal,
    build_audit_overview,
    record_batch_audit,
)
from grease_sub_rank.lube_query_batch import build_synthetic_grease_catalog, ingest_query_batch
from grease_sub_rank.sub_rank_stepper import run_ranking_step
from grease_sub_rank.thickener_mask_norm import normalize_candidate_batch


def _run_and_record(store: RuleLedgerStore, journal: AuditJournal, batch_id: str, seed: int) -> None:
    rule = store.get_active_rule()
    raw = build_synthetic_grease_catalog(15, seed=seed, batch_id=batch_id, pad_every=7)
    accepted, manifest = ingest_query_batch(raw, batch_id=batch_id, cutoff_ts=1760000000)
    norm = normalize_candidate_batch(accepted, rule, batch_id, 1760000000).items
    merged = reduce_canonical_sequences({"ALL": norm}, rule.version_id)
    step_res = run_ranking_step(norm, rule)
    gate_eval = evaluate_and_commit_gate(store, batch_id, f"ck-{batch_id}", norm, merged, step_res, 0.0)
    record_batch_audit(store, journal, manifest, merged, step_res, gate_eval)


class TestLubeAuditCheck(unittest.TestCase):
    def test_record_batch_audit_and_overview_counts(self) -> None:
        store = RuleLedgerStore(":memory:")
        journal = AuditJournal(":memory:")
        try:
            _run_and_record(store, journal, "audit-b1", seed=1)
            overview = build_audit_overview(store, journal)
            self.assertEqual(overview.total_audited_batches, 1)
            self.assertEqual(overview.committed_count, 1)
            self.assertGreater(overview.total_banned_mixtures, 0)
            self.assertEqual(overview.recent_reports[0].batch_id, "audit-b1")
        finally:
            journal.close()
            store.close()

    def test_rollback_freezes_superseded_audit_entries(self) -> None:
        store = RuleLedgerStore(":memory:")
        journal = AuditJournal(":memory:")
        try:
            _run_and_record(store, journal, "b-v1", seed=2)
            store.publish_rule_version("v2", expected_version=1)
            _run_and_record(store, journal, "b-v2", seed=3)

            rb = store.rollback_to_version(1, reason="parity_alert")
            frozen_cnt = journal.freeze_for_rollback(rb)
            self.assertEqual(frozen_cnt, 1)

            overview = build_audit_overview(store, journal)
            self.assertEqual(overview.active_rule_version, 1)
            self.assertEqual(overview.frozen_count, 1)
            self.assertIn("b-v2", overview.frozen_batch_ids)
        finally:
            journal.close()
            store.close()

    def test_retract_batch_freezes_audit_report(self) -> None:
        store = RuleLedgerStore(":memory:")
        journal = AuditJournal(":memory:")
        try:
            _run_and_record(store, journal, "b-ret", seed=4)
            store.retract_late_batch("b-ret", reason="lab_mismatch")
            frozen = journal.freeze_retracted_batch("b-ret", reason="lab_mismatch")
            self.assertEqual(frozen, 1)
            reports = journal.list_reports()
            self.assertTrue(reports[0].stale_frozen)
            self.assertEqual(reports[0].decision_status, "RETRACTED")
        finally:
            journal.close()
            store.close()

    def test_audit_journal_persists_to_sqlite_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "audit.db"
            s1 = RuleLedgerStore(db_path)
            j1 = AuditJournal(db_path)
            _run_and_record(s1, j1, "b-file", seed=5)
            j1.close()
            s1.close()

            j2 = AuditJournal(db_path)
            try:
                reports = j2.list_reports()
                self.assertEqual(len(reports), 1)
                self.assertEqual(reports[0].batch_id, "b-file")
            finally:
                j2.close()

    def test_blocked_batch_counted_in_overview(self) -> None:
        store = RuleLedgerStore(":memory:")
        journal = AuditJournal(":memory:")
        try:
            rule = store.get_active_rule()
            raw = build_synthetic_grease_catalog(10, seed=6, batch_id="b-blk")
            accepted, manifest = ingest_query_batch(raw, "b-blk", 1760000000)
            norm = normalize_candidate_batch(accepted, rule, "b-blk", 1760000000).items
            merged = reduce_canonical_sequences({"ALL": norm}, rule.version_id)
            step_res = run_ranking_step(norm, rule)
            gate_eval = evaluate_and_commit_gate(store, "b-blk", "ck-blk", norm, merged, step_res, parity_delta=0.1)
            record_batch_audit(store, journal, manifest, merged, step_res, gate_eval)

            overview = build_audit_overview(store, journal)
            self.assertEqual(overview.blocked_count, 1)
            self.assertEqual(overview.committed_count, 0)
        finally:
            journal.close()
            store.close()


if __name__ == "__main__":
    unittest.main()
