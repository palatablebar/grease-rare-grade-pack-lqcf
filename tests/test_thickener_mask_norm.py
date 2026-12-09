"""Unit tests for thickener_mask_norm feature scaling and slot masking."""

from __future__ import annotations

import math
import unittest

from grease_sub_rank.grease_rule_wal import RuleLedgerStore
from grease_sub_rank.lube_query_batch import FEATURE_NAMES, MISSING_SENTINEL, GreaseQueryCandidate
from grease_sub_rank.thickener_mask_norm import normalize_candidate, normalize_candidate_batch


def _make_cand(
    cid: str,
    thickener: str = "lithium_complex",
    target: str = "lithium_complex",
    dropping: float = 265.0,
    is_padded: bool = False,
    window_ts: int = 1759999000,
    slots: tuple = (0.9, 0.8, 0.7, 0.6, 0.5, 0.4, 0.0, 0.0),
) -> GreaseQueryCandidate:
    feats = {name: 100.0 for name in FEATURE_NAMES}
    feats["dropping_point_c"] = dropping
    return GreaseQueryCandidate(
        query_id="Q-NORM",
        candidate_id=cid,
        nlgi_shard="NLGI-2",
        seq_index=0,
        window_ts=window_ts,
        target_thickener=target,
        thickener_type=thickener,
        features=feats,
        thickener_slots=slots,
        relevance_tier=2,
        is_padded=is_padded,
    )


class TestThickenerMaskNorm(unittest.TestCase):
    def setUp(self) -> None:
        self.store = RuleLedgerStore(":memory:")
        self.rule = self.store.get_active_rule()

    def tearDown(self) -> None:
        self.store.close()

    def test_incompatible_thickener_zeros_slots(self) -> None:
        cand = _make_cand("C-BENT", thickener="bentone_clay", target="lithium_complex")
        norm = normalize_candidate(cand, self.rule, cutoff_ts=1760000000)
        self.assertTrue(norm.mix_banned)
        self.assertEqual(norm.ban_reason, "BENTONE_SOAP_SOFTENING")
        self.assertEqual(norm.masked_slots, (0.0,) * 8)

    def test_padded_and_future_candidates_are_inactive(self) -> None:
        pad = _make_cand("C-PAD", is_padded=True, dropping=9999.0)
        fut = _make_cand("C-FUT", window_ts=1760001000, dropping=9999.0)
        res = normalize_candidate_batch([pad, fut], self.rule, batch_id="b-mask", cutoff_ts=1760000000)
        self.assertEqual(res.stats.padded_excluded, 1)
        self.assertEqual(res.stats.future_excluded_count, 1)
        self.assertEqual(res.stats.active_counts[0], 0)
        self.assertTrue(all(not item.is_active for item in res.items))

    def test_missing_sentinel_isolated_from_mean_and_variance(self) -> None:
        c1 = _make_cand("C-1", dropping=220.0)
        c2 = _make_cand("C-2", dropping=265.0)
        c3 = _make_cand("C-3", dropping=MISSING_SENTINEL)
        c4 = _make_cand("C-4", dropping=float("nan"))
        res_with_miss = normalize_candidate_batch([c1, c2, c3, c4], self.rule, "b-miss", 1760000000)
        res_clean = normalize_candidate_batch([c1, c2], self.rule, "b-clean", 1760000000)
        self.assertEqual(res_with_miss.stats.active_counts[0], 2)
        self.assertAlmostEqual(res_with_miss.stats.means[0], res_clean.stats.means[0], places=12)
        self.assertAlmostEqual(res_with_miss.stats.variances[0], res_clean.stats.variances[0], places=12)

    def test_zero_variance_and_zero_scale_guard(self) -> None:
        zero_rule = self.store.publish_rule_version(
            rule_tag="zero-scale",
            expected_version=1,
            feature_scales={k: 0.0 for k in FEATURE_NAMES},
        )
        c1 = _make_cand("C-Z1", dropping=200.0)
        c2 = _make_cand("C-Z2", dropping=200.0)
        res = normalize_candidate_batch([c1, c2], zero_rule, "b-z", 1760000000)
        self.assertTrue(all(math.isfinite(m) and m == 0.0 for m in res.stats.means))
        self.assertTrue(all(res.stats.zero_variance_mask))

    def test_large_offset_preserves_precision(self) -> None:
        big = 1e12
        big_rule = self.store.publish_rule_version(
            rule_tag="big-offset",
            expected_version=1,
            feature_offsets={k: big for k in FEATURE_NAMES},
            feature_scales={k: 1.0 for k in FEATURE_NAMES},
        )
        c1 = _make_cand("C-B1", dropping=big + 1.0)
        c2 = _make_cand("C-B2", dropping=big + 3.0)
        res = normalize_candidate_batch([c1, c2], big_rule, "b-big", 1760000000)
        self.assertAlmostEqual(res.stats.means[0], 2.0, places=9)
        self.assertAlmostEqual(res.stats.variances[0], 1.0, places=9)

    def test_rule_version_tag_propagates_to_normalized_items(self) -> None:
        v2 = self.store.publish_rule_version(rule_tag="v2-norm", expected_version=1)
        res = normalize_candidate_batch([_make_cand("C-V2")], v2, "b-v2", 1760000000)
        self.assertEqual(res.rule_version_id, v2.version_id)
        self.assertEqual(res.items[0].rule_version_id, v2.version_id)


if __name__ == "__main__":
    unittest.main()
