"""Public facade for canonical NLGI grade shard reduction and merging."""

from __future__ import annotations

from grease_sub_rank.grade_shard_merge.contracts import (
    MergedShardResult,
    ShardAccumulator,
    ShardMergeError,
)
from grease_sub_rank.grade_shard_merge.service import (
    merge_shard_accumulators,
    reduce_canonical_sequences,
    reduce_normalized_slice,
    verify_reduction_equivalence,
)

__all__ = [
    "MergedShardResult",
    "ShardAccumulator",
    "ShardMergeError",
    "merge_shard_accumulators",
    "reduce_canonical_sequences",
    "reduce_normalized_slice",
    "verify_reduction_equivalence",
]
