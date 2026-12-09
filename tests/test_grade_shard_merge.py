"""Unit tests for grade_shard_merge canonical reduction and shard merging."""

from __future__ import annotations

import random
import unittest

from grease_sub_rank.grade_shard_merge import (
    ShardMergeError,
    merge_shard_accumulators,
    reduce_canonical_sequences,
    reduce_normalized_slice,
    verify_reduction_equivalence,
)
from grease_sub_rank.grease_rule_wal import RuleLedgerStore
from grease_sub_rank.lube_query_batch import FEATURE_NAMES, GreaseQueryCandidate, build_synthetic_grease_catalog
from grease_sub_rank.thickener_mask_norm import normalize_candidate_batch


class TestGradeShardMerge(unittest.TestCase):
    def setUp(self) -> None:
        self.store = RuleLedgerStore(":memory:")
        self.rule = self.store.get_active_rule()

    def tearDown(self) -> None:
        self.store.close()

    def test_single_vs_micro_vs_shuffled_exact_equivalence(self) -> None:
        cands = build_synthetic_grease_catalog(45, seed=17, pad_every=8)
        norm = normalize_candidate_batch(cands, self.rule, "b-eq", 1760000000).items

        single_accs = [
            reduce_normalized_slice([it], f"s-{idx}", self.rule.version_id)
            for idx, it in enumerate(norm)
        ]
        res_single = merge_shard_accumulators(single_accs, self.rule.version_id)

        rng = random.Random(123)
        shuffled = list(norm)
        rng.shuffle(shuffled)
        micro_accs = [
            reduce_normalized_slice(shuffled[i : i + 6], f"m-{i}", self.rule.version_id)
            for i in range(0, len(shuffled), 6)
        ]
        res_micro = merge_shard_accumulators(micro_accs, self.rule.version_id)

        ok, delta = verify_reduction_equivalence(res_single, res_micro, tol=1e-12)
        self.assertTrue(ok)
        self.assertLessEqual(delta, 1e-12)

    def test_large_offset_cancellation_prevented(self) -> None:
        big_rule = self.store.publish_rule_version(
            rule_tag="cancel-test",
            expected_version=1,
            feature_offsets={k: 0.0 for k in FEATURE_NAMES},
            feature_scales={k: 1.0 for k in FEATURE_NAMES},
        )
        vals = [1e12, 0.25, -1e12, 0.75]
        cands = [
            GreaseQueryCandidate(
                query_id="Q-C",
                candidate_id=f"C-{i}",
                nlgi_shard="NLGI-2",
                seq_index=i,
                window_ts=1759999000,
                target_thickener="lithium_complex",
                thickener_type="lithium_complex",
                features={k: v for k in FEATURE_NAMES},
                relevance_tier=1,
            )
            for i, v in enumerate(vals)
        ]
        norm = normalize_candidate_batch(cands, big_rule, "b-cancel", 1760000000).items
        acc = reduce_normalized_slice(norm, "NLGI-2", big_rule.version_id)
        merged = merge_shard_accumulators([acc], big_rule.version_id)
        self.assertAlmostEqual(merged.feature_totals[0], 1.0, places=12)

    def test_empty_nlgi_shard_does_not_skew_means(self) -> None:
        cands = build_synthetic_grease_catalog(12, seed=5, include_incompatible=False)
        norm = normalize_candidate_batch(cands, self.rule, "b-empty", 1760000000).items
        merged_plain = reduce_canonical_sequences({"NLGI-2": norm}, self.rule.version_id)
        merged_with_empty = reduce_canonical_sequences(
            {"NLGI-000": (), "NLGI-2": norm, "NLGI-3": ()},
            self.rule.version_id,
        )
        ok, delta = verify_reduction_equivalence(merged_plain, merged_with_empty, tol=1e-12)
        self.assertTrue(ok)
        self.assertEqual(delta, 0.0)
        self.assertEqual(merged_plain.feature_means, merged_with_empty.feature_means)

    def test_version_mismatch_between_shards_raises(self) -> None:
        v2 = self.store.publish_rule_version("v2", expected_version=1)
        c1 = build_synthetic_grease_catalog(4, seed=1)
        n1 = normalize_candidate_batch(c1, self.rule, "b1", 1760000000).items
        n2 = normalize_candidate_batch(c1, v2, "b2", 1760000000).items
        acc1 = reduce_normalized_slice(n1, "s1", self.rule.version_id)
        acc2 = reduce_normalized_slice(n2, "s2", v2.version_id)
        with self.assertRaises(ShardMergeError):
            merge_shard_accumulators([acc1, acc2], expected_version_id=v2.version_id)

    def test_banned_and_padded_items_excluded_from_active_totals(self) -> None:
        cands = build_synthetic_grease_catalog(10, seed=9, pad_every=2, include_incompatible=True)
        norm = normalize_candidate_batch(cands, self.rule, "b-excl", 1760000000).items
        merged = reduce_canonical_sequences({"ALL": norm}, self.rule.version_id)
        expected_active = sum(1 for it in norm if it.is_active and not it.mix_banned)
        self.assertEqual(merged.active_count, expected_active)
        self.assertGreater(merged.excluded_count, 0)


if __name__ == "__main__":
    unittest.main()
