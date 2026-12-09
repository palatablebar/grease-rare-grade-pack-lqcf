"""Unit tests for grease_rule_wal SQLite WAL ledger, checkpoints, and rollback."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from grease_sub_rank.grease_rule_wal import (
    RuleLedgerStore,
    RuleNotFoundError,
    VersionConflictError,
)


class TestGreaseRuleWal(unittest.TestCase):
    def test_seed_rule_and_optimistic_version_publish(self) -> None:
        store = RuleLedgerStore(":memory:")
        try:
            v1 = store.get_active_rule()
            self.assertEqual(v1.version_id, 1)
            self.assertTrue(v1.is_active)

            v2 = store.publish_rule_version("nlgi-v2", expected_version=1, decay_rate=0.90)
            self.assertEqual(v2.version_id, 2)
            self.assertEqual(store.get_active_rule().version_id, 2)

            with self.assertRaises(VersionConflictError):
                store.publish_rule_version("stale-v3", expected_version=1)
        finally:
            store.close()

    def test_wal_file_persistence_across_reopen(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "rules.db"
            s1 = RuleLedgerStore(db_path)
            v2 = s1.publish_rule_version("persisted-v2", expected_version=1)
            s1.save_checkpoint(v2.version_id, 4, (0.2,) * 8, (0.0,) * 8, 0.12)
            s1.close()

            s2 = RuleLedgerStore(db_path)
            try:
                self.assertEqual(s2.get_active_rule().version_id, 2)
                ckpt = s2.load_latest_checkpoint(2)
                self.assertIsNotNone(ckpt)
                assert ckpt is not None
                self.assertEqual(ckpt.step_index, 4)
            finally:
                s2.close()

    def test_rollback_invalidates_newer_checkpoints_and_freezes_batches(self) -> None:
        store = RuleLedgerStore(":memory:")
        try:
            store.save_checkpoint(1, 1, (0.1,) * 8, (0.0,) * 8, 0.5)
            v2 = store.publish_rule_version("v2", expected_version=1)
            store.save_checkpoint(v2.version_id, 2, (0.3,) * 8, (0.0,) * 8, 0.25)
            store.commit_batch_idempotent("ck-2", "batch-v2", v2.version_id, "COMMITTED", 12, 2.4, "h2")

            outcome = store.rollback_to_version(1, reason="drift_regression")
            self.assertEqual(outcome.active_version, 1)
            self.assertEqual(outcome.invalidated_checkpoints, 1)
            self.assertEqual(outcome.frozen_batches, ("batch-v2",))
            self.assertIsNone(store.load_latest_checkpoint(2))
            self.assertIsNotNone(store.load_latest_checkpoint(1))
            self.assertTrue(store.is_batch_frozen("batch-v2"))
        finally:
            store.close()

    def test_idempotent_commit_and_stale_commit_rejection(self) -> None:
        store = RuleLedgerStore(":memory:")
        try:
            r1 = store.commit_batch_idempotent("ck-a", "b-a", 1, "COMMITTED", 5, 1.1, "h1")
            r2 = store.commit_batch_idempotent("ck-a", "b-a", 1, "COMMITTED", 5, 1.1, "h1")
            self.assertFalse(r1.replayed)
            self.assertTrue(r2.replayed)

            store.publish_rule_version("v2", expected_version=1)
            with self.assertRaises(VersionConflictError):
                store.commit_batch_idempotent("ck-b", "b-b", 1, "COMMITTED", 5, 1.1, "h2")
        finally:
            store.close()

    def test_late_batch_retraction_blocks_subsequent_commits(self) -> None:
        store = RuleLedgerStore(":memory:")
        try:
            store.commit_batch_idempotent("ck-1", "batch-late", 1, "COMMITTED", 8, 1.5, "h1")
            _, rows_updated = store.retract_late_batch("batch-late", reason="qc_failure")
            self.assertEqual(rows_updated, 1)
            self.assertTrue(store.is_batch_frozen("batch-late"))

            with self.assertRaises(VersionConflictError):
                store.commit_batch_idempotent("ck-2", "batch-late", 1, "COMMITTED", 8, 1.5, "h2")
        finally:
            store.close()

    def test_unknown_rule_version_raises_not_found(self) -> None:
        store = RuleLedgerStore(":memory:")
        try:
            with self.assertRaises(RuleNotFoundError):
                store.get_rule_version(999)
        finally:
            store.close()


if __name__ == "__main__":
    unittest.main()
