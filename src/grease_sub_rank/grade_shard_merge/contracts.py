"""Public contracts for canonical sorted compensated summation across NLGI grade shards."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Tuple


class ShardMergeError(RuntimeError):
    """Raised when shard accumulators violate version consistency or numeric validity."""


@dataclass(frozen=True)
class ShardAccumulator:
    """Precision-preserving partial reduction state for one micro-batch or NLGI shard."""

    shard_label: str
    rule_version_id: int
    active_count: int
    excluded_count: int
    feature_sums_dec: Tuple[str, ...]
    slot_sums_dec: Tuple[str, ...]
    canonical_keys: Tuple[Tuple[str, str, str, int], ...]

    def feature_sums_float(self) -> Tuple[float, ...]:
        """Convert exact decimal feature partial sums to IEEE-754 floats."""
        return tuple(float(val) for val in self.feature_sums_dec)

    def slot_sums_float(self) -> Tuple[float, ...]:
        """Convert exact decimal slot partial sums to IEEE-754 floats."""
        return tuple(float(val) for val in self.slot_sums_dec)


@dataclass(frozen=True)
class MergedShardResult:
    """Merged deterministic feature and slot totals across shards and micro-batches."""

    rule_version_id: int
    shard_count: int
    active_count: int
    excluded_count: int
    feature_totals: Tuple[float, ...]
    feature_means: Tuple[float, ...]
    slot_totals: Tuple[float, ...]
    shard_active_counts: Dict[str, int]
    merged_digest: str
