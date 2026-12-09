"""Public contracts for thickener mixing ban isolation, parity gate, and commit gate."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Optional, Tuple


class GateBlockedError(RuntimeError):
    """Raised when strict gate mode blocks a stale, frozen, or divergent batch."""


@dataclass(frozen=True)
class BannedMixtureRecord:
    """Isolated incompatible thickener candidate blocked from substitute recommendations."""

    query_id: str
    candidate_id: str
    nlgi_shard: str
    target_thickener: str
    candidate_thickener: str
    ban_reason: str


@dataclass(frozen=True)
class GateEvaluation:
    """Verdict from thickener mixing ban gate, parity verification, and version check."""

    batch_id: str
    commit_key: str
    rule_version_id: int
    approved: bool
    decision_status: str
    parity_delta: float
    parity_passed: bool
    banned_count: int
    banned_records: Tuple[BannedMixtureRecord, ...]
    ban_reason_counts: Dict[str, int]
    leak_detected: bool
    checkpoint_hash: str
    commit_replayed: bool
    rejection_reasons: Tuple[str, ...]
    snapshot_id: Optional[int]
