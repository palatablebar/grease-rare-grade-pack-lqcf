"""Versioned grease feature scaling, sentinel isolation, and incompatible thickener zero-masking."""

from __future__ import annotations

import math
from decimal import Decimal, localcontext
from typing import Dict, List, Sequence, Tuple

from grease_sub_rank.grease_rule_wal.contracts import RuleSnapshot
from grease_sub_rank.lube_query_batch.contracts import (
    DEFAULT_SLOT_WIDTH,
    FEATURE_NAMES,
    MISSING_SENTINEL,
    GreaseQueryCandidate,
)
from grease_sub_rank.thickener_mask_norm.contracts import (
    MaskedFeatureStats,
    NormalizedBatchResult,
    NormalizedCandidate,
)

SCALE_EPS: float = 1e-15
MAX_MAGNITUDE_CLAMP: float = 1e6

BAN_REASON_CODES: Dict[Tuple[str, str], str] = {
    ("bentone_clay", "lithium_simple"): "BENTONE_SOAP_SOFTENING",
    ("bentone_clay", "lithium_complex"): "BENTONE_SOAP_SOFTENING",
    ("bentone_clay", "calcium_sulfonate"): "BENTONE_SOAP_SOFTENING",
    ("bentone_clay", "aluminum_complex"): "BENTONE_SOAP_SOFTENING",
    ("polyurea", "calcium_sulfonate"): "POLYUREA_SULFONATE_INCOMPAT",
    ("calcium_sulfonate", "polyurea"): "POLYUREA_SULFONATE_INCOMPAT",
    ("ptfe_fluorinated", "lithium_complex"): "PFPE_HYDROCARBON_SEPARATION",
    ("ptfe_fluorinated", "lithium_simple"): "PFPE_HYDROCARBON_SEPARATION",
}


def resolve_ban_reason(target_thickener: str, candidate_thickener: str, rule: RuleSnapshot) -> Tuple[bool, str]:
    """Determine if candidate thickener violates mixing ban against target thickener."""
    banned_set = rule.thickener_ban_matrix.get(target_thickener, ())
    if candidate_thickener not in banned_set:
        return False, ""
    reason = BAN_REASON_CODES.get(
        (candidate_thickener, target_thickener),
        BAN_REASON_CODES.get((target_thickener, candidate_thickener), "THICKENER_MIX_BANNED"),
    )
    return True, reason


def _safe_scale_value(raw_val: float, offset: float, scale: float) -> Tuple[float, bool]:
    """Scale single feature with sentinel isolation, zero-span guard, and safe clamping."""
    if not math.isfinite(raw_val) or raw_val == MISSING_SENTINEL:
        return 0.0, True
    if not math.isfinite(offset) or not math.isfinite(scale) or abs(scale) <= SCALE_EPS:
        return 0.0, False
    with localcontext() as ctx:
        ctx.prec = 50
        shifted = Decimal.from_float(raw_val) - Decimal.from_float(offset)
        ratio = float(shifted / Decimal.from_float(scale))
    if not math.isfinite(ratio):
        ratio = MAX_MAGNITUDE_CLAMP if ratio > 0 else -MAX_MAGNITUDE_CLAMP
    elif ratio > MAX_MAGNITUDE_CLAMP:
        ratio = MAX_MAGNITUDE_CLAMP
    elif ratio < -MAX_MAGNITUDE_CLAMP:
        ratio = -MAX_MAGNITUDE_CLAMP
    return ratio, False


def normalize_candidate(
    cand: GreaseQueryCandidate,
    rule: RuleSnapshot,
    cutoff_ts: int,
) -> NormalizedCandidate:
    """Normalize a single candidate under the supplied rule version and cutoff window."""
    dim = len(FEATURE_NAMES)
    future_excluded = cand.window_ts > cutoff_ts
    mix_banned, ban_reason = resolve_ban_reason(cand.target_thickener, cand.thickener_type, rule)

    if cand.is_padded or cand.is_retracted or future_excluded:
        return NormalizedCandidate(
            query_id=cand.query_id,
            candidate_id=cand.candidate_id,
            nlgi_shard=cand.nlgi_shard,
            seq_index=cand.seq_index,
            batch_id=cand.batch_id,
            rule_version_id=rule.version_id,
            target_thickener=cand.target_thickener,
            thickener_type=cand.thickener_type,
            relevance_tier=cand.relevance_tier,
            scaled_features=(0.0,) * dim,
            masked_slots=(0.0,) * DEFAULT_SLOT_WIDTH,
            missing_mask=(True,) * dim,
            is_active=False,
            is_padded=cand.is_padded,
            mix_banned=mix_banned,
            future_excluded=future_excluded,
            ban_reason=ban_reason,
        )

    scaled_list: List[float] = []
    missing_list: List[bool] = []
    for fname in FEATURE_NAMES:
        raw_val = cand.features.get(fname, MISSING_SENTINEL)
        offset = rule.feature_offsets.get(fname, 0.0)
        scale = rule.feature_scales.get(fname, 1.0)
        scaled, is_miss = _safe_scale_value(raw_val, offset, scale)
        scaled_list.append(scaled)
        missing_list.append(is_miss)

    if mix_banned:
        masked_slots = (0.0,) * DEFAULT_SLOT_WIDTH
    else:
        masked_slots = tuple(
            0.0 if (not math.isfinite(s) or s == MISSING_SENTINEL) else max(-10.0, min(10.0, float(s)))
            for s in cand.thickener_slots[:DEFAULT_SLOT_WIDTH]
        )
        if len(masked_slots) < DEFAULT_SLOT_WIDTH:
            masked_slots = masked_slots + (0.0,) * (DEFAULT_SLOT_WIDTH - len(masked_slots))

    return NormalizedCandidate(
        query_id=cand.query_id,
        candidate_id=cand.candidate_id,
        nlgi_shard=cand.nlgi_shard,
        seq_index=cand.seq_index,
        batch_id=cand.batch_id,
        rule_version_id=rule.version_id,
        target_thickener=cand.target_thickener,
        thickener_type=cand.thickener_type,
        relevance_tier=cand.relevance_tier,
        scaled_features=tuple(scaled_list),
        masked_slots=masked_slots,
        missing_mask=tuple(missing_list),
        is_active=True,
        is_padded=False,
        mix_banned=mix_banned,
        future_excluded=False,
        ban_reason=ban_reason,
    )


def compute_masked_feature_stats(
    items: Sequence[NormalizedCandidate],
    rule_version_id: int,
) -> MaskedFeatureStats:
    """Compute order-invariant masked mean/variance excluding padded, missing, and future rows."""
    dim = len(FEATURE_NAMES)
    padded_excluded = sum(1 for item in items if item.is_padded)
    banned_count = sum(1 for item in items if item.is_active and item.mix_banned)
    future_excluded_count = sum(1 for item in items if item.future_excluded)

    active_counts: List[int] = [0] * dim
    means: List[float] = [0.0] * dim
    variances: List[float] = [0.0] * dim
    zero_var_mask: List[bool] = [True] * dim

    with localcontext() as ctx:
        ctx.prec = 50
        for col in range(dim):
            vals: List[Decimal] = []
            for item in items:
                if not item.is_active or item.mix_banned:
                    continue
                if item.missing_mask[col]:
                    continue
                vals.append(Decimal.from_float(item.scaled_features[col]))
            cnt = len(vals)
            active_counts[col] = cnt
            if cnt == 0:
                continue
            anchor = vals[0]
            shifted_sum = sum((v - anchor for v in vals), Decimal(0))
            mean_dec = anchor + (shifted_sum / Decimal(cnt))
            means[col] = float(mean_dec)
            if cnt >= 2:
                sq_sum = sum(((v - mean_dec) * (v - mean_dec) for v in vals), Decimal(0))
                var_val = float(sq_sum / Decimal(cnt))
                variances[col] = max(0.0, var_val)
                zero_var_mask[col] = variances[col] <= 1e-18
            else:
                variances[col] = 0.0
                zero_var_mask[col] = True

    return MaskedFeatureStats(
        rule_version_id=rule_version_id,
        active_counts=tuple(active_counts),
        means=tuple(means),
        variances=tuple(variances),
        zero_variance_mask=tuple(zero_var_mask),
        padded_excluded=padded_excluded,
        banned_count=banned_count,
        future_excluded_count=future_excluded_count,
    )


def normalize_candidate_batch(
    candidates: Sequence[GreaseQueryCandidate],
    rule: RuleSnapshot,
    batch_id: str,
    cutoff_ts: int,
) -> NormalizedBatchResult:
    """Normalize an entire candidate sequence under rule snapshot and produce masked stats."""
    ordered = sorted(candidates, key=lambda c: c.canonical_identity())
    normalized = tuple(normalize_candidate(c, rule, cutoff_ts) for c in ordered)
    stats = compute_masked_feature_stats(normalized, rule.version_id)
    ban_summary: Dict[str, int] = {}
    for item in normalized:
        if item.is_active and item.mix_banned:
            key = item.ban_reason or "THICKENER_MIX_BANNED"
            ban_summary[key] = ban_summary.get(key, 0) + 1
    return NormalizedBatchResult(
        batch_id=batch_id,
        rule_version_id=rule.version_id,
        items=normalized,
        stats=stats,
        ban_summary=dict(sorted(ban_summary.items())),
    )
