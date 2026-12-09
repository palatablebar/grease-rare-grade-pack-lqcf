"""Unit tests for lube_query_batch ingestion, windowing, and chunking."""

from __future__ import annotations

import unittest

from grease_sub_rank.lube_query_batch import (
    MISSING_SENTINEL,
    BatchValidationError,
    build_synthetic_grease_catalog,
    chunk_candidates,
    compute_manifest_digest,
    ingest_query_batch,
    parse_candidate_dict,
    partition_by_grade_shard,
)


def _sample_dict(
    cid: str = "LUBE-101",
    qid: str = "Q-1",
    shard: str = "NLGI-2",
    seq: int = 0,
    window_ts: int = 1759999000,
    thickener: str = "lithium_complex",
    dropping: float | None = 260.0,
) -> dict:
    return {
        "query_id": qid,
        "candidate_id": cid,
        "nlgi_shard": shard,
        "seq_index": seq,
        "window_ts": window_ts,
        "target_thickener": "lithium_complex",
        "thickener_type": thickener,
        "features": {
            "dropping_point_c": dropping,
            "base_oil_visc_40c": 220.0,
            "base_oil_visc_100c": 24.0,
            "nlgi_grade": 2.0,
            "four_ball_weld_n": 3150.0,
            "worked_penetration_dmm": 275.0,
            "operating_temp_max_c": 170.0,
            "copper_corrosion_score": 1.0,
        },
        "thickener_slots": [0.8, 0.7, 0.5],
        "relevance_tier": 3,
    }


class TestLubeQueryBatch(unittest.TestCase):
    def test_parse_and_shard_normalization(self) -> None:
        cand = parse_candidate_dict(_sample_dict(shard="2", dropping=None))
        self.assertEqual(cand.nlgi_shard, "NLGI-2")
        self.assertEqual(cand.features["dropping_point_c"], MISSING_SENTINEL)
        self.assertEqual(len(cand.thickener_slots), 8)

    def test_future_window_filtered_and_strict_mode(self) -> None:
        items = [
            _sample_dict(cid="PAST-1", seq=0, window_ts=1759999500),
            _sample_dict(cid="FUT-1", seq=1, window_ts=1760000500),
        ]
        accepted, manifest = ingest_query_batch(items, batch_id="b1", cutoff_ts=1760000000)
        self.assertEqual(len(accepted), 1)
        self.assertEqual(accepted[0].candidate_id, "PAST-1")
        self.assertEqual(manifest.future_rejected_ids, ("FUT-1",))

        with self.assertRaises(BatchValidationError):
            ingest_query_batch(items, batch_id="b1", cutoff_ts=1760000000, reject_future_strict=True)

    def test_canonical_digest_is_order_invariant(self) -> None:
        cands = build_synthetic_grease_catalog(15, seed=7)
        d1 = compute_manifest_digest(cands)
        d2 = compute_manifest_digest(list(reversed(cands)))
        self.assertEqual(d1, d2)

    def test_chunk_candidates_with_padding(self) -> None:
        cands = build_synthetic_grease_catalog(10, seed=11)
        chunks = chunk_candidates(cands, batch_size=4, batch_id="b-pad", cutoff_ts=1760000000, pad_to_batch=True)
        self.assertEqual(len(chunks), 3)
        self.assertEqual(chunks[-1].active_count, 2)
        self.assertEqual(chunks[-1].padded_count, 2)
        self.assertEqual(len(chunks[-1].items), 4)

    def test_partition_by_grade_shard_includes_empty_shards(self) -> None:
        cands = [parse_candidate_dict(_sample_dict(cid="A", shard="NLGI-2"))]
        shards = partition_by_grade_shard(cands, batch_id="b-sh", cutoff_ts=1760000000, include_empty_shards=True)
        self.assertEqual(len(shards), 6)
        self.assertEqual(shards["NLGI-2"].active_count, 1)
        self.assertEqual(shards["NLGI-000"].active_count, 0)

    def test_invalid_thickener_raises_validation_error(self) -> None:
        bad = _sample_dict(thickener="unknown_soap")
        with self.assertRaises(BatchValidationError):
            parse_candidate_dict(bad)


if __name__ == "__main__":
    unittest.main()
