"""Pairwise substitute ranking loss accumulation, L2 norm clipping, and decay schedule."""

from __future__ import annotations

import math
from decimal import Decimal, localcontext
from typing import Dict, Iterable, List, Sequence, Tuple

from grease_sub_rank.grease_rule_wal.contracts import RuleSnapshot
from grease_sub_rank.sub_rank_stepper.contracts import (
    RankedSubstitute,
    StaleVersionError,
    WeightStepResult,
)
from grease_sub_rank.thickener_mask_norm.contracts import NormalizedCandidate

DEFAULT_INIT_WEIGHTS: Tuple[float, ...] = (0.35, 0.25, 0.15, 0.20, 0.30, -0.10, 0.25, -0.15)
ACCUM_PREC: int = 50


def stable_pairwise_logistic(margin: float) -> Tuple[float, float]:
    """Compute numerically stable pairwise logistic loss and negative-margin sigmoid."""
    if not math.isfinite(margin):
        return (0.0, 0.0) if margin > 0 else (100.0, 1.0)
    if margin >= 0.0:
        exp_neg = math.exp(-margin)
        loss = math.log1p(exp_neg)
        neg_prob = exp_neg / (1.0 + exp_neg)
        return loss, neg_prob
    exp_pos = math.exp(margin)
    loss = (-margin) + math.log1p(exp_pos)
    neg_prob = 1.0 / (1.0 + exp_pos)
    return loss, neg_prob


def score_candidate(item: NormalizedCandidate, weights: Sequence[float]) -> float:
    """Compute deterministic substitute ranking score for a single active candidate."""
    with localcontext() as ctx:
        ctx.prec = ACCUM_PREC
        feat_score = sum(
            (Decimal.from_float(w) * Decimal.from_float(x) for w, x in zip(weights, item.scaled_features)),
            Decimal(0),
        )
        slot_bonus = sum((Decimal.from_float(s) for s in item.masked_slots), Decimal(0)) * Decimal("0.05")
        return float(feat_score + slot_bonus)


class PairwiseGradientAccumulator:
    """Order-invariant accumulator collecting micro-batches before deterministic step."""

    def __init__(self, rule: RuleSnapshot, feature_dim: int = 8) -> None:
        self.rule = rule
        self.feature_dim = feature_dim
        self._items_by_key: Dict[Tuple[str, str, str, int], NormalizedCandidate] = {}

    def ingest_slice(self, items: Iterable[NormalizedCandidate]) -> int:
        """Accept a micro-batch or shard slice while enforcing rule version match."""
        added = 0
        for item in items:
            if item.rule_version_id != self.rule.version_id:
                raise StaleVersionError(
                    f"Candidate {item.candidate_id} carries rule version {item.rule_version_id}, "
                    f"expected active version {self.rule.version_id}"
                )
            if not item.is_active or item.mix_banned:
                continue
            self._items_by_key[item.canonical_key()] = item
            added += 1
        return added

    def active_count(self) -> int:
        """Return deduplicated active non-banned candidate count."""
        return len(self._items_by_key)

    def _grouped_by_query(self) -> Dict[str, List[NormalizedCandidate]]:
        groups: Dict[str, List[NormalizedCandidate]] = {}
        for key in sorted(self._items_by_key):
            item = self._items_by_key[key]
            groups.setdefault(item.query_id, []).append(item)
        return groups

    def step(
        self,
        weights: Sequence[float] = DEFAULT_INIT_WEIGHTS,
        momentum: Sequence[float] | None = None,
        step_index: int = 0,
        base_lr: float = 0.08,
        momentum_beta: float = 0.25,
        top_k: int = 3,
    ) -> WeightStepResult:
        """Accumulate pairwise gradients canonically, clip L2 norm, and apply decayed update."""
        dim = len(weights)
        w_tuple = tuple(float(x) for x in weights)
        mom_tuple = tuple(float(x) for x in momentum) if momentum is not None else (0.0,) * dim
        effective_lr = float(base_lr) * (float(self.rule.decay_rate) ** max(0, int(step_index)))

        groups = self._grouped_by_query()
        pair_count = 0

        with localcontext() as ctx:
            ctx.prec = ACCUM_PREC
            grad_acc = [Decimal(0)] * dim
            loss_acc = Decimal(0)

            for query_id in sorted(groups):
                cands = groups[query_id]
                scores = {c.canonical_key(): score_candidate(c, w_tuple) for c in cands}
                n = len(cands)
                for i in range(n):
                    pos = cands[i]
                    for j in range(n):
                        if i == j:
                            continue
                        neg = cands[j]
                        if pos.relevance_tier <= neg.relevance_tier:
                            continue
                        margin = scores[pos.canonical_key()] - scores[neg.canonical_key()]
                        loss_val, neg_prob = stable_pairwise_logistic(margin)
                        loss_acc += Decimal.from_float(loss_val)
                        prob_dec = Decimal.from_float(neg_prob)
                        for d in range(dim):
                            diff = Decimal.from_float(pos.scaled_features[d]) - Decimal.from_float(
                                neg.scaled_features[d]
                            )
                            grad_acc[d] -= prob_dec * diff
                        pair_count += 1

            if pair_count > 0:
                denom = Decimal(pair_count)
                avg_loss = float(loss_acc / denom)
                mean_grad = [float(g / denom) for g in grad_acc]
            else:
                avg_loss = 0.0
                mean_grad = [0.0] * dim

        raw_norm = math.sqrt(sum(g * g for g in mean_grad))
        clip_limit = max(1e-12, float(self.rule.clip_norm))
        was_clipped = raw_norm > clip_limit
        if was_clipped and raw_norm > 0.0:
            scale_factor = clip_limit / raw_norm
            clipped_grad = [g * scale_factor for g in mean_grad]
            clipped_norm = clip_limit
        else:
            clipped_grad = mean_grad
            clipped_norm = raw_norm

        new_momentum = [
            momentum_beta * mom_tuple[d] + clipped_grad[d]
            for d in range(dim)
        ]
        new_weights = [
            w_tuple[d] - effective_lr * new_momentum[d]
            for d in range(dim)
        ]

        top_substitutes: Dict[str, Tuple[RankedSubstitute, ...]] = {}
        for query_id in sorted(groups):
            scored: List[Tuple[float, Tuple[str, str, str, int], NormalizedCandidate]] = []
            for cand in groups[query_id]:
                sc = score_candidate(cand, new_weights)
                scored.append((-sc, cand.canonical_key(), cand))
            scored.sort(key=lambda t: (t[0], t[1]))
            ranked_list = [
                RankedSubstitute(
                    query_id=query_id,
                    candidate_id=cand.candidate_id,
                    nlgi_shard=cand.nlgi_shard,
                    thickener_type=cand.thickener_type,
                    score=round(-neg_sc, 10),
                    relevance_tier=cand.relevance_tier,
                    rank=rank_idx + 1,
                )
                for rank_idx, (neg_sc, _, cand) in enumerate(scored[:top_k])
            ]
            top_substitutes[query_id] = tuple(ranked_list)

        return WeightStepResult(
            rule_version_id=self.rule.version_id,
            step_index=step_index,
            effective_lr=effective_lr,
            pair_count=pair_count,
            active_query_count=len(groups),
            avg_loss=avg_loss,
            raw_grad_norm=raw_norm,
            clipped_grad_norm=clipped_norm,
            was_clipped=was_clipped,
            weights_before=w_tuple,
            weights_after=tuple(new_weights),
            momentum_after=tuple(new_momentum),
            top_substitutes=top_substitutes,
        )


def run_ranking_step(
    items: Sequence[NormalizedCandidate],
    rule: RuleSnapshot,
    weights: Sequence[float] = DEFAULT_INIT_WEIGHTS,
    momentum: Sequence[float] | None = None,
    step_index: int = 0,
    base_lr: float = 0.08,
) -> WeightStepResult:
    """Execute single-call pairwise ranking accumulation and weight update."""
    acc = PairwiseGradientAccumulator(rule=rule, feature_dim=len(weights))
    acc.ingest_slice(items)
    return acc.step(weights=weights, momentum=momentum, step_index=step_index, base_lr=base_lr)
