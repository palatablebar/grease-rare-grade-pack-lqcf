"""Public contracts for versioned grease feature scaling and thickener slot masking."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Tuple


@dataclass(frozen=True)
class NormalizedCandidate:
    """Normalized candidate record tagged with rule version and mask diagnostics."""

    query_id: str
    candidate_id: str
    nlgi_shard: str
    seq_index: int
    batch_id: str
    rule_version_id: int
    target_thickener: str
    thickener_type: str
    relevance_tier: int
    scaled_features: Tuple[float, ...]
    masked_slots: Tuple[float, ...]
    missing_mask: Tuple[bool, ...]
    is_active: bool
    is_padded: bool
    mix_banned: bool
    future_excluded: bool
    ban_reason: str

    def canonical_key(self) -> Tuple[str, str, str, int]:
        """Return deterministic identity key for order-invariant downstream merging."""
        return (self.query_id, self.nlgi_shard, self.candidate_id, self.seq_index)


@dataclass(frozen=True)
class MaskedFeatureStats:
    """Order-invariant masked feature statistics excluding padded and sentinel slots."""

    rule_version_id: int
    active_counts: Tuple[int, ...]
    means: Tuple[float, ...]
    variances: Tuple[float, ...]
    zero_variance_mask: Tuple[bool, ...]
    padded_excluded: int
    banned_count: int
    future_excluded_count: int


@dataclass(frozen=True)
class NormalizedBatchResult:
    """Output bundle from thickener-aware feature scaling and masking."""

    batch_id: str
    rule_version_id: int
    items: Tuple[NormalizedCandidate, ...]
    stats: MaskedFeatureStats
    ban_summary: Dict[str, int]
