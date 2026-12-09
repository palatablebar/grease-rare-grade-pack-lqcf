"""Public contracts for SQLite WAL rule versioning, checkpoints, and rollback."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Tuple


class VersionConflictError(RuntimeError):
    """Raised when optimistic rule version locking fails during write or commit."""


class RuleNotFoundError(KeyError):
    """Raised when a requested grease rule version does not exist in the ledger."""


DEFAULT_FEATURE_OFFSETS: Dict[str, float] = {
    "dropping_point_c": 220.0, "base_oil_visc_40c": 220.0,
    "base_oil_visc_100c": 24.0, "nlgi_grade": 1.5,
    "four_ball_weld_n": 2500.0, "worked_penetration_dmm": 270.0,
    "operating_temp_max_c": 150.0, "copper_corrosion_score": 1.5,
}

DEFAULT_FEATURE_SCALES: Dict[str, float] = {
    "dropping_point_c": 45.0, "base_oil_visc_40c": 120.0,
    "base_oil_visc_100c": 14.0, "nlgi_grade": 1.5,
    "four_ball_weld_n": 700.0, "worked_penetration_dmm": 40.0,
    "operating_temp_max_c": 35.0, "copper_corrosion_score": 0.5,
}

DEFAULT_THICKENER_BANS: Dict[str, Tuple[str, ...]] = {
    "lithium_simple": ("bentone_clay", "sodium_base", "ptfe_fluorinated"),
    "lithium_complex": ("bentone_clay", "sodium_base", "ptfe_fluorinated"),
    "polyurea": ("bentone_clay", "calcium_sulfonate", "sodium_base", "aluminum_complex"),
    "calcium_sulfonate": ("bentone_clay", "polyurea", "sodium_base", "ptfe_fluorinated"),
    "bentone_clay": ("lithium_simple", "lithium_complex", "polyurea", "calcium_sulfonate", "aluminum_complex", "sodium_base"),
    "aluminum_complex": ("bentone_clay", "polyurea", "sodium_base", "ptfe_fluorinated"),
    "ptfe_fluorinated": ("lithium_simple", "lithium_complex", "calcium_sulfonate", "aluminum_complex", "sodium_base"),
    "sodium_base": ("lithium_simple", "lithium_complex", "polyurea", "calcium_sulfonate", "bentone_clay", "aluminum_complex", "ptfe_fluorinated"),
}


@dataclass(frozen=True)
class RuleSnapshot:
    """Immutable rule version snapshot governing scaling, mixing bans, and stepper."""

    version_id: int
    rule_tag: str
    feature_offsets: Dict[str, float]
    feature_scales: Dict[str, float]
    thickener_ban_matrix: Dict[str, Tuple[str, ...]]
    decay_rate: float
    clip_norm: float
    parity_tol: float
    is_active: bool
    created_at: str


@dataclass(frozen=True)
class CheckpointSnapshot:
    """Persisted optimization checkpoint bound to a specific rule version."""

    snapshot_id: int
    version_id: int
    step_index: int
    weights: Tuple[float, ...]
    momentum: Tuple[float, ...]
    accum_loss: float
    checksum: str
    is_valid: bool
    created_at: str


@dataclass(frozen=True)
class CommitReceipt:
    """Idempotent batch commit receipt recorded in the WAL ledger."""

    commit_key: str
    batch_id: str
    version_id: int
    status: str
    item_count: int
    weight_sum: float
    checkpoint_hash: str
    replayed: bool
    created_at: str


@dataclass(frozen=True)
class RollbackOutcome:
    """Result of rolling back the active rule version and freezing stale state."""

    previous_version: int
    active_version: int
    invalidated_checkpoints: int
    frozen_batches: Tuple[str, ...]
    reason: str


@dataclass(frozen=True)
class BoardPublicationReceipt:
    """Idempotent publication record for a sample-package whole-order board."""

    commit_key: str
    order_id: str
    package_digest: str
    board_digest: str
    board_path: str
    candidate_count: int
    status: str
    replayed: bool
    replay_count: int
    created_at: str
