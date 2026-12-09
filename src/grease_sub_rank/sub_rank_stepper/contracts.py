"""Public contracts for pairwise substitute ranking loss, gradient clipping, and step decay."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Tuple


class StaleVersionError(RuntimeError):
    """Raised when ranking stepper receives items or checkpoints from a stale rule version."""


@dataclass(frozen=True)
class RankedSubstitute:
    """Scored and ordered grease substitute candidate for a query."""

    query_id: str
    candidate_id: str
    nlgi_shard: str
    thickener_type: str
    score: float
    relevance_tier: int
    rank: int


@dataclass(frozen=True)
class WeightStepResult:
    """Deterministic outcome of a pairwise ranking gradient accumulation and weight step."""

    rule_version_id: int
    step_index: int
    effective_lr: float
    pair_count: int
    active_query_count: int
    avg_loss: float
    raw_grad_norm: float
    clipped_grad_norm: float
    was_clipped: bool
    weights_before: Tuple[float, ...]
    weights_after: Tuple[float, ...]
    momentum_after: Tuple[float, ...]
    top_substitutes: Dict[str, Tuple[RankedSubstitute, ...]]
