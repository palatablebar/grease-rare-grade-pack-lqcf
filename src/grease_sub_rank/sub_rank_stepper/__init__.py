"""Public facade for pairwise substitute ranking gradient accumulation and scheduling."""

from __future__ import annotations

from grease_sub_rank.sub_rank_stepper.contracts import (
    RankedSubstitute,
    StaleVersionError,
    WeightStepResult,
)
from grease_sub_rank.sub_rank_stepper.service import (
    DEFAULT_INIT_WEIGHTS,
    PairwiseGradientAccumulator,
    run_ranking_step,
    score_candidate,
    stable_pairwise_logistic,
)

__all__ = [
    "DEFAULT_INIT_WEIGHTS",
    "PairwiseGradientAccumulator",
    "RankedSubstitute",
    "StaleVersionError",
    "WeightStepResult",
    "run_ranking_step",
    "score_candidate",
    "stable_pairwise_logistic",
]
