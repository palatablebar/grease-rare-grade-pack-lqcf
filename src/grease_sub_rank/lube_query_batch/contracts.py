"""Public contracts for industrial grease substitute query ingestion and chunking."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, Tuple

FEATURE_NAMES: Tuple[str, ...] = (
    "dropping_point_c",
    "base_oil_visc_40c",
    "base_oil_visc_100c",
    "nlgi_grade",
    "four_ball_weld_n",
    "worked_penetration_dmm",
    "operating_temp_max_c",
    "copper_corrosion_score",
)

NLGI_SHARDS: Tuple[str, ...] = (
    "NLGI-000",
    "NLGI-00",
    "NLGI-0",
    "NLGI-1",
    "NLGI-2",
    "NLGI-3",
)

THICKENER_SYSTEMS: Tuple[str, ...] = (
    "lithium_simple",
    "lithium_complex",
    "polyurea",
    "calcium_sulfonate",
    "bentone_clay",
    "aluminum_complex",
    "ptfe_fluorinated",
    "sodium_base",
)

MISSING_SENTINEL: float = -999.0
DEFAULT_SLOT_WIDTH: int = 8


class BatchValidationError(ValueError):
    """Raised when incoming grease query payload violates schema constraints."""


@dataclass(frozen=True)
class GreaseQueryCandidate:
    """Single grease substitute candidate record entering the ranking pipeline."""

    query_id: str
    candidate_id: str
    nlgi_shard: str
    seq_index: int
    window_ts: int
    target_thickener: str
    thickener_type: str
    features: Dict[str, float]
    thickener_slots: Tuple[float, ...] = field(default_factory=lambda: (0.0,) * DEFAULT_SLOT_WIDTH)
    relevance_tier: int = 0
    is_padded: bool = False
    is_retracted: bool = False
    batch_id: str = "batch-default"

    def canonical_identity(self) -> Tuple[str, str, str, int]:
        """Return deterministic canonical ordering key independent of arrival order."""
        return (self.query_id, self.nlgi_shard, self.candidate_id, self.seq_index)


@dataclass(frozen=True)
class QueryMicroBatch:
    """Chunked micro-batch or NLGI grade shard carrying cutoff boundary metadata."""

    batch_id: str
    shard_label: str
    micro_index: int
    cutoff_ts: int
    items: Tuple[GreaseQueryCandidate, ...]
    active_count: int
    padded_count: int
    future_rejected_count: int = 0


@dataclass(frozen=True)
class IngestManifest:
    """Diagnostic summary produced during candidate ingestion and time-window filtering."""

    batch_id: str
    cutoff_ts: int
    total_received: int
    accepted_count: int
    padded_count: int
    future_rejected_ids: Tuple[str, ...]
    shard_counts: Dict[str, int]
    canonical_digest: str
