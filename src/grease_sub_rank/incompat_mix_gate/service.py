"""Thickener mixing ban isolation, numerical parity verification, and commit gate."""

from __future__ import annotations

import math
from typing import Dict, List, Optional, Sequence, Tuple

from grease_sub_rank.grade_shard_merge.contracts import MergedShardResult
from grease_sub_rank.grease_rule_wal.contracts import VersionConflictError
from grease_sub_rank.grease_rule_wal.service import RuleLedgerStore
from grease_sub_rank.incompat_mix_gate.contracts import (
    BannedMixtureRecord,
    GateBlockedError,
    GateEvaluation,
)
from grease_sub_rank.sub_rank_stepper.contracts import WeightStepResult
from grease_sub_rank.thickener_mask_norm.contracts import NormalizedCandidate


def isolate_banned_mixtures(
    normalized_items: Sequence[NormalizedCandidate],
) -> Tuple[Tuple[BannedMixtureRecord, ...], Dict[str, int]]:
    """Extract incompatible thickener candidates into isolated ban records."""
    records: List[BannedMixtureRecord] = []
    reason_counts: Dict[str, int] = {}
    for item in sorted(normalized_items, key=lambda c: c.canonical_key()):
        if item.is_active and item.mix_banned:
            reason = item.ban_reason or "THICKENER_MIX_BANNED"
            records.append(
                BannedMixtureRecord(
                    query_id=item.query_id,
                    candidate_id=item.candidate_id,
                    nlgi_shard=item.nlgi_shard,
                    target_thickener=item.target_thickener,
                    candidate_thickener=item.thickener_type,
                    ban_reason=reason,
                )
            )
            reason_counts[reason] = reason_counts.get(reason, 0) + 1
    return tuple(records), dict(sorted(reason_counts.items()))


def check_banned_leakage(
    banned_records: Sequence[BannedMixtureRecord],
    step_result: WeightStepResult,
) -> bool:
    """Verify no banned candidate appears in top substitute recommendations."""
    banned_pairs = {(rec.query_id, rec.candidate_id) for rec in banned_records}
    for q_id, ranked in step_result.top_substitutes.items():
        for entry in ranked:
            if (q_id, entry.candidate_id) in banned_pairs:
                return True
    return False


def evaluate_and_commit_gate(
    store: RuleLedgerStore,
    batch_id: str,
    commit_key: str,
    normalized_items: Sequence[NormalizedCandidate],
    merged_result: MergedShardResult,
    step_result: WeightStepResult,
    parity_delta: float = 0.0,
    raise_on_block: bool = False,
) -> GateEvaluation:
    """Verify mixing bans, numerical parity, and rule version before committing to WAL."""
    active_rule = store.get_active_rule()
    banned_records, reason_counts = isolate_banned_mixtures(normalized_items)
    leak_detected = check_banned_leakage(banned_records, step_result)

    reasons: List[str] = []
    if store.is_batch_frozen(batch_id):
        reasons.append(f"BATCH_FROZEN_OR_RETRACTED:{batch_id}")
    if step_result.rule_version_id != active_rule.version_id:
        reasons.append(
            f"STALE_RULE_VERSION:{step_result.rule_version_id}!=active:{active_rule.version_id}"
        )
    if merged_result.rule_version_id != active_rule.version_id:
        reasons.append(
            f"STALE_MERGE_VERSION:{merged_result.rule_version_id}!=active:{active_rule.version_id}"
        )

    parity_passed = math.isfinite(parity_delta) and parity_delta <= active_rule.parity_tol
    if not parity_passed:
        reasons.append(f"PARITY_TOLERANCE_EXCEEDED:{parity_delta:.3e}>{active_rule.parity_tol:.3e}")

    if leak_detected:
        reasons.append("INCOMPATIBLE_THICKENER_LEAK")

    if not all(math.isfinite(w) for w in step_result.weights_after):
        reasons.append("NON_FINITE_WEIGHTS")

    if reasons:
        if raise_on_block:
            raise GateBlockedError("; ".join(reasons))
        return GateEvaluation(
            batch_id=batch_id,
            commit_key=commit_key,
            rule_version_id=step_result.rule_version_id,
            approved=False,
            decision_status="BLOCKED",
            parity_delta=float(parity_delta),
            parity_passed=parity_passed,
            banned_count=len(banned_records),
            banned_records=banned_records,
            ban_reason_counts=reason_counts,
            leak_detected=leak_detected,
            checkpoint_hash="",
            commit_replayed=False,
            rejection_reasons=tuple(reasons),
            snapshot_id=None,
        )

    weight_sum = sum(step_result.weights_after)
    snapshot_id: Optional[int] = None
    try:
        ckpt = store.save_checkpoint(
            version_id=active_rule.version_id,
            step_index=step_result.step_index + 1,
            weights=step_result.weights_after,
            momentum=step_result.momentum_after,
            accum_loss=step_result.avg_loss,
        )
        snapshot_id = ckpt.snapshot_id
        receipt = store.commit_batch_idempotent(
            commit_key=commit_key,
            batch_id=batch_id,
            expected_version=active_rule.version_id,
            status="COMMITTED",
            item_count=merged_result.active_count,
            weight_sum=weight_sum,
            checkpoint_hash=ckpt.checksum,
        )
    except VersionConflictError as exc:
        if raise_on_block:
            raise GateBlockedError(str(exc)) from exc
        return GateEvaluation(
            batch_id=batch_id,
            commit_key=commit_key,
            rule_version_id=step_result.rule_version_id,
            approved=False,
            decision_status="CONFLICT_BLOCKED",
            parity_delta=float(parity_delta),
            parity_passed=parity_passed,
            banned_count=len(banned_records),
            banned_records=banned_records,
            ban_reason_counts=reason_counts,
            leak_detected=leak_detected,
            checkpoint_hash="",
            commit_replayed=False,
            rejection_reasons=(str(exc),),
            snapshot_id=snapshot_id,
        )

    return GateEvaluation(
        batch_id=batch_id,
        commit_key=commit_key,
        rule_version_id=receipt.version_id,
        approved=True,
        decision_status="REPLAYED" if receipt.replayed else receipt.status,
        parity_delta=float(parity_delta),
        parity_passed=parity_passed,
        banned_count=len(banned_records),
        banned_records=banned_records,
        ban_reason_counts=reason_counts,
        leak_detected=leak_detected,
        checkpoint_hash=receipt.checkpoint_hash,
        commit_replayed=receipt.replayed,
        rejection_reasons=(),
        snapshot_id=snapshot_id,
    )
