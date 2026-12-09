"""Public contracts for reconciliation summaries and audit journaling."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Tuple


@dataclass(frozen=True)
class ReconciliationReport:
    """Pre-commit vs post-commit numerical and safety reconciliation for one batch."""

    batch_id: str
    rule_version_id: int
    total_received: int
    accepted_count: int
    active_ranked_count: int
    padded_count: int
    future_rejected_count: int
    banned_mix_count: int
    parity_delta: float
    parity_passed: bool
    avg_loss: float
    weight_l2_before: float
    weight_l2_after: float
    decision_status: str
    checkpoint_hash: str
    stale_frozen: bool
    ban_reason_counts: Dict[str, int]
    rejection_reasons: Tuple[str, ...]


@dataclass(frozen=True)
class AuditOverview:
    """Aggregated audit state combining journal entries and WAL ledger watermarks."""

    active_rule_version: int
    total_audited_batches: int
    committed_count: int
    blocked_count: int
    frozen_count: int
    total_banned_mixtures: int
    max_observed_parity_delta: float
    frozen_batch_ids: Tuple[str, ...]
    recent_reports: Tuple[ReconciliationReport, ...]
