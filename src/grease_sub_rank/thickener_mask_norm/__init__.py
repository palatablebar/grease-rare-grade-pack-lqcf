"""Public facade for versioned grease feature normalization and thickener masking."""

from __future__ import annotations

from grease_sub_rank.thickener_mask_norm.contracts import (
    MaskedFeatureStats,
    NormalizedBatchResult,
    NormalizedCandidate,
)
from grease_sub_rank.thickener_mask_norm.service import (
    compute_masked_feature_stats,
    normalize_candidate,
    normalize_candidate_batch,
    resolve_ban_reason,
)

__all__ = [
    "MaskedFeatureStats",
    "NormalizedBatchResult",
    "NormalizedCandidate",
    "compute_masked_feature_stats",
    "normalize_candidate",
    "normalize_candidate_batch",
    "resolve_ban_reason",
]
