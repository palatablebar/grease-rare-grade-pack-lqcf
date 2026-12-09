"""Unit tests for incompat_mix_gate mixing ban isolation and commit gating."""

from __future__ import annotations

import unittest

from grease_sub_rank.grade_shard_merge import reduce_canonical_sequences
from grease_sub_rank.grease_rule_wal import RuleLedgerStore
from grease_sub_rank.incompat_mix_gate import (
    GateBlockedError,
    evaluate_and_commit_gate,
    isolate_banned_mixtures,
)
from grease_sub_rank.lube_query_batch import build_synthetic_grease_catalog
from grease_sub_rank.sub_rank_stepper import RankedSubstitute, WeightStepResult, run_ranking_step
from grease_sub_rank.thickener_mask_norm import normalize_candidate_batch


class TestIncompatMixGate(unittest.TestCase):
    def setUp(self) -> None:
        self.store = RuleLedgerStore(":memory:")
        self.rule = self.store.get_active_rule()

    def tearDown(self) -> None:
        self.store.close()

    def test_isolates_incompatible_thickeners_and_commits(self) -> None:
        cands = build_synthetic_grease_catalog(25, seed=10, include_incompatible=True)
        norm = normalize_candidate_batch(cands, self.rule, "b-gate-1", 1760000000).items
        merged = reduce_canonical_sequences({"ALL": norm}, self.rule.version_id)
        step_res = run_ranking_step(norm, self.rule)

        ev = evaluate_and_commit_gate(
            self.store, "b-gate-1", "ck-gate-1", norm, merged, step_res, parity_delta=0.0
        )
        self.assertTrue(ev.approved)
        self.assertEqual(ev.decision_status, "COMMITTED")
        self.assertGreater(ev.banned_count, 0)
        self.assertFalse(ev.leak_detected)
        self.assertIsNotNone(ev.snapshot_id)

    def test_idempotent_replay_on_same_commit_key(self) -> None:
        cands = build_synthetic_grease_catalog(15, seed=11)
        norm = normalize_candidate_batch(cands, self.rule, "b-idem", 1760000000).items
        merged = reduce_canonical_sequences({"ALL": norm}, self.rule.version_id)
        step_res = run_ranking_step(norm, self.rule)

        ev1 = evaluate_and_commit_gate(self.store, "b-idem", "ck-idem", norm, merged, step_res, 0.0)
        ev2 = evaluate_and_commit_gate(self.store, "b-idem", "ck-idem", norm, merged, step_res, 0.0)
        self.assertTrue(ev1.approved)
        self.assertFalse(ev1.commit_replayed)
        self.assertTrue(ev2.approved)
        self.assertTrue(ev2.commit_replayed)
        self.assertEqual(ev2.decision_status, "REPLAYED")

    def test_blocks_stale_rule_version_batch(self) -> None:
        cands = build_synthetic_grease_catalog(10, seed=3)
        norm_v1 = normalize_candidate_batch(cands, self.rule, "b-stale-v1", 1760000000).items
        merged_v1 = reduce_canonical_sequences({"ALL": norm_v1}, self.rule.version_id)
        step_v1 = run_ranking_step(norm_v1, self.rule)

        self.store.publish_rule_version("v2-new", expected_version=1)
        ev = evaluate_and_commit_gate(self.store, "b-stale-v1", "ck-stale", norm_v1, merged_v1, step_v1, 0.0)
        self.assertFalse(ev.approved)
        self.assertEqual(ev.decision_status, "BLOCKED")
        self.assertTrue(any("STALE_RULE_VERSION" in r for r in ev.rejection_reasons))

    def test_blocks_parity_tolerance_exceeded(self) -> None:
        cands = build_synthetic_grease_catalog(10, seed=4)
        norm = normalize_candidate_batch(cands, self.rule, "b-par", 1760000000).items
        merged = reduce_canonical_sequences({"ALL": norm}, self.rule.version_id)
        step_res = run_ranking_step(norm, self.rule)

        with self.assertRaises(GateBlockedError):
            evaluate_and_commit_gate(
                self.store,
                "b-par",
                "ck-par",
                norm,
                merged,
                step_res,
                parity_delta=1e-3,
                raise_on_block=True,
            )

    def test_detects_banned_candidate_leak_into_top_substitutes(self) -> None:
        cands = build_synthetic_grease_catalog(10, seed=12, include_incompatible=True)
        norm = normalize_candidate_batch(cands, self.rule, "b-leak", 1760000000).items
        merged = reduce_canonical_sequences({"ALL": norm}, self.rule.version_id)
        banned, _ = isolate_banned_mixtures(norm)
        leaked_item = banned[0]
        fake_step = WeightStepResult(
            rule_version_id=self.rule.version_id,
            step_index=0,
            effective_lr=0.08,
            pair_count=1,
            active_query_count=1,
            avg_loss=0.2,
            raw_grad_norm=0.1,
            clipped_grad_norm=0.1,
            was_clipped=False,
            weights_before=(0.1,) * 8,
            weights_after=(0.1,) * 8,
            momentum_after=(0.0,) * 8,
            top_substitutes={
                leaked_item.query_id: (
                    RankedSubstitute(
                        query_id=leaked_item.query_id,
                        candidate_id=leaked_item.candidate_id,
                        nlgi_shard=leaked_item.nlgi_shard,
                        thickener_type=leaked_item.candidate_thickener,
                        score=1.0,
                        relevance_tier=1,
                        rank=1,
                    ),
                )
            },
        )
        ev = evaluate_and_commit_gate(self.store, "b-leak", "ck-leak", norm, merged, fake_step, 0.0)
        self.assertFalse(ev.approved)
        self.assertTrue(ev.leak_detected)
        self.assertIn("INCOMPATIBLE_THICKENER_LEAK", ev.rejection_reasons)


if __name__ == "__main__":
    unittest.main()
