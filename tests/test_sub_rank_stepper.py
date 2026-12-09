"""Unit tests for sub_rank_stepper pairwise ranking accumulation and scheduling."""

from __future__ import annotations

import math
import random
import unittest

from grease_sub_rank.grease_rule_wal import RuleLedgerStore
from grease_sub_rank.lube_query_batch import build_synthetic_grease_catalog
from grease_sub_rank.sub_rank_stepper import (
    DEFAULT_INIT_WEIGHTS,
    PairwiseGradientAccumulator,
    StaleVersionError,
    run_ranking_step,
    stable_pairwise_logistic,
)
from grease_sub_rank.thickener_mask_norm import normalize_candidate_batch


class TestSubRankStepper(unittest.TestCase):
    def setUp(self) -> None:
        self.store = RuleLedgerStore(":memory:")
        self.rule = self.store.get_active_rule()

    def tearDown(self) -> None:
        self.store.close()

    def test_extreme_margin_loss_no_overflow_or_underflow(self) -> None:
        loss_hi, prob_hi = stable_pairwise_logistic(1000.0)
        loss_lo, prob_lo = stable_pairwise_logistic(-1000.0)
        self.assertTrue(math.isfinite(loss_hi) and math.isfinite(prob_hi))
        self.assertTrue(math.isfinite(loss_lo) and math.isfinite(prob_lo))
        self.assertAlmostEqual(loss_hi, 0.0, places=12)
        self.assertAlmostEqual(loss_lo, 1000.0, places=9)
        self.assertAlmostEqual(prob_lo, 1.0, places=12)

    def test_micro_batch_accumulation_matches_full_batch(self) -> None:
        cands = build_synthetic_grease_catalog(30, seed=21, pad_every=6)
        norm = normalize_candidate_batch(cands, self.rule, "b-step", 1760000000).items
        full_res = run_ranking_step(norm, self.rule, weights=DEFAULT_INIT_WEIGHTS, step_index=2)

        rng = random.Random(55)
        shuffled = list(norm)
        rng.shuffle(shuffled)
        acc = PairwiseGradientAccumulator(self.rule)
        for i in range(0, len(shuffled), 4):
            acc.ingest_slice(shuffled[i : i + 4])
        micro_res = acc.step(weights=DEFAULT_INIT_WEIGHTS, step_index=2)

        self.assertEqual(full_res.pair_count, micro_res.pair_count)
        self.assertAlmostEqual(full_res.avg_loss, micro_res.avg_loss, places=12)
        for a, b in zip(full_res.weights_after, micro_res.weights_after):
            self.assertAlmostEqual(a, b, places=12)

    def test_l2_norm_clipping_enforced(self) -> None:
        tight_rule = self.store.publish_rule_version("tight-clip", expected_version=1, clip_norm=0.05)
        cands = build_synthetic_grease_catalog(20, seed=33)
        norm = normalize_candidate_batch(cands, tight_rule, "b-clip", 1760000000).items
        res = run_ranking_step(norm, tight_rule)
        self.assertTrue(res.was_clipped)
        self.assertAlmostEqual(res.clipped_grad_norm, 0.05, places=12)

    def test_step_decay_schedule_reduces_effective_lr(self) -> None:
        cands = build_synthetic_grease_catalog(15, seed=8)
        norm = normalize_candidate_batch(cands, self.rule, "b-decay", 1760000000).items
        r0 = run_ranking_step(norm, self.rule, step_index=0, base_lr=0.1)
        r3 = run_ranking_step(norm, self.rule, step_index=3, base_lr=0.1)
        self.assertAlmostEqual(r0.effective_lr, 0.1, places=12)
        self.assertAlmostEqual(r3.effective_lr, 0.1 * (self.rule.decay_rate ** 3), places=12)
        self.assertLess(r3.effective_lr, r0.effective_lr)

    def test_zero_pair_guard_when_all_banned(self) -> None:
        cands = build_synthetic_grease_catalog(5, seed=1, include_incompatible=True)
        only_banned = [c for c in cands if c.thickener_type == "bentone_clay"]
        norm = normalize_candidate_batch(only_banned, self.rule, "b-nopair", 1760000000).items
        res = run_ranking_step(norm, self.rule)
        self.assertEqual(res.pair_count, 0)
        self.assertEqual(res.avg_loss, 0.0)
        self.assertEqual(res.weights_after, DEFAULT_INIT_WEIGHTS)

    def test_stale_version_slice_rejected(self) -> None:
        v2 = self.store.publish_rule_version("v2-step", expected_version=1)
        cands = build_synthetic_grease_catalog(5, seed=2)
        norm_v1 = normalize_candidate_batch(cands, self.rule, "b-stale", 1760000000).items
        acc = PairwiseGradientAccumulator(v2)
        with self.assertRaises(StaleVersionError):
            acc.ingest_slice(norm_v1)


if __name__ == "__main__":
    unittest.main()
