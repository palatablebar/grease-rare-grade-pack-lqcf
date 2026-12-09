"""Canonical sorted high-precision reduction across micro-batches and NLGI grade shards."""

from __future__ import annotations

import hashlib
import json
import math
from decimal import Decimal, localcontext
from typing import Dict, Iterable, List, Mapping, Sequence, Tuple

from grease_sub_rank.grade_shard_merge.contracts import (
    MergedShardResult,
    ShardAccumulator,
    ShardMergeError,
)
from grease_sub_rank.thickener_mask_norm.contracts import NormalizedCandidate

REDUCTION_PREC: int = 50


def _infer_dims(items: Sequence[NormalizedCandidate]) -> Tuple[int, int]:
    for item in items:
        return len(item.scaled_features), len(item.masked_slots)
    return 8, 8


def reduce_normalized_slice(
    items: Sequence[NormalizedCandidate],
    shard_label: str,
    rule_version_id: int,
    feature_dim: int = 8,
    slot_dim: int = 8,
) -> ShardAccumulator:
    """Reduce a micro-batch or NLGI shard into an exact order-invariant accumulator."""
    if items:
        feature_dim, slot_dim = _infer_dims(items)

    ordered = sorted(items, key=lambda it: it.canonical_key())
    for item in ordered:
        if item.rule_version_id != rule_version_id:
            raise ShardMergeError(
                f"Version mismatch in shard {shard_label}: "
                f"expected {rule_version_id}, got {item.rule_version_id}"
            )

    active_count = 0
    excluded_count = 0
    keys: List[Tuple[str, str, str, int]] = []

    with localcontext() as ctx:
        ctx.prec = REDUCTION_PREC
        feat_acc = [Decimal(0)] * feature_dim
        slot_acc = [Decimal(0)] * slot_dim

        for item in ordered:
            if not item.is_active or item.mix_banned:
                excluded_count += 1
                continue
            active_count += 1
            keys.append(item.canonical_key())
            for i in range(feature_dim):
                if not item.missing_mask[i]:
                    val = item.scaled_features[i]
                    if math.isfinite(val):
                        feat_acc[i] += Decimal.from_float(val)
            for j in range(slot_dim):
                sval = item.masked_slots[j]
                if math.isfinite(sval):
                    slot_acc[j] += Decimal.from_float(sval)

    return ShardAccumulator(
        shard_label=shard_label,
        rule_version_id=rule_version_id,
        active_count=active_count,
        excluded_count=excluded_count,
        feature_sums_dec=tuple(str(x) for x in feat_acc),
        slot_sums_dec=tuple(str(x) for x in slot_acc),
        canonical_keys=tuple(keys),
    )


def merge_shard_accumulators(
    accumulators: Iterable[ShardAccumulator],
    expected_version_id: int,
    feature_dim: int = 8,
    slot_dim: int = 8,
) -> MergedShardResult:
    """Merge shard or micro-batch accumulators in canonical order with exact precision."""
    acc_list = sorted(
        list(accumulators),
        key=lambda a: (a.shard_label, a.canonical_keys[0] if a.canonical_keys else ("", "", "", 0)),
    )
    if acc_list:
        feature_dim = len(acc_list[0].feature_sums_dec)
        slot_dim = len(acc_list[0].slot_sums_dec)

    total_active = 0
    total_excluded = 0
    shard_active_counts: Dict[str, int] = {}
    all_keys: List[Tuple[str, str, str, int]] = []

    with localcontext() as ctx:
        ctx.prec = REDUCTION_PREC
        feat_total = [Decimal(0)] * feature_dim
        slot_total = [Decimal(0)] * slot_dim

        for acc in acc_list:
            if acc.rule_version_id != expected_version_id:
                raise ShardMergeError(
                    f"Cannot merge shard {acc.shard_label} of version {acc.rule_version_id} "
                    f"under active version {expected_version_id}"
                )
            total_active += acc.active_count
            total_excluded += acc.excluded_count
            shard_active_counts[acc.shard_label] = (
                shard_active_counts.get(acc.shard_label, 0) + acc.active_count
            )
            all_keys.extend(acc.canonical_keys)
            for i in range(feature_dim):
                feat_total[i] += Decimal(acc.feature_sums_dec[i])
            for j in range(slot_dim):
                slot_total[j] += Decimal(acc.slot_sums_dec[j])

        feat_floats = tuple(float(v) for v in feat_total)
        slot_floats = tuple(float(v) for v in slot_total)
        if total_active > 0:
            denom = Decimal(total_active)
            feat_means = tuple(float(v / denom) for v in feat_total)
        else:
            feat_means = (0.0,) * feature_dim

    all_keys.sort()
    digest_payload = json.dumps(
        {
            "version": expected_version_id,
            "active": total_active,
            "features": [round(x, 12) for x in feat_floats],
            "slots": [round(x, 12) for x in slot_floats],
            "keys_len": len(all_keys),
        },
        separators=(",", ":"),
        sort_keys=True,
    )
    digest = hashlib.sha256(digest_payload.encode("utf-8")).hexdigest()[:16]

    return MergedShardResult(
        rule_version_id=expected_version_id,
        shard_count=len(acc_list),
        active_count=total_active,
        excluded_count=total_excluded,
        feature_totals=feat_floats,
        feature_means=feat_means,
        slot_totals=slot_floats,
        shard_active_counts=dict(sorted(shard_active_counts.items())),
        merged_digest=digest,
    )


def reduce_canonical_sequences(
    sharded_items: Mapping[str, Sequence[NormalizedCandidate]],
    expected_version_id: int,
) -> MergedShardResult:
    """Convenience helper reducing named shard buckets into a single merged result."""
    accumulators = [
        reduce_normalized_slice(items, shard_label=label, rule_version_id=expected_version_id)
        for label, items in sorted(sharded_items.items())
    ]
    return merge_shard_accumulators(accumulators, expected_version_id=expected_version_id)


def verify_reduction_equivalence(
    baseline: MergedShardResult,
    candidate: MergedShardResult,
    tol: float = 1e-12,
) -> Tuple[bool, float]:
    """Compare two merged shard results and report maximum absolute elementwise delta."""
    if baseline.active_count != candidate.active_count:
        return False, float("inf")
    max_delta = 0.0
    for a, b in zip(baseline.feature_totals, candidate.feature_totals):
        max_delta = max(max_delta, abs(a - b))
    for a, b in zip(baseline.slot_totals, candidate.slot_totals):
        max_delta = max(max_delta, abs(a - b))
    return max_delta <= tol, max_delta
