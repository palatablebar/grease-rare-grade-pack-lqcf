"""Public contracts for the sample-package whole-order substitute board.

The sample package entry turns a mixed delivery of grease sample readings
(high-consistency and regular NLGI grades, compound thickeners, large-offset
readings, and sparse extreme-temperature grades) into one deterministic
whole-order replacement ranking.

Core adjudication vocabulary (see docs/SPEC.md -> sample package board):

* ``HEALTHY_DIRECT``            - grade owns enough direct samples; scored from
                                  its own profile and never touched by borrowing.
* ``SCARCE_ADJACENT_BORROW``    - under-sampled grade filled only from the
                                  adjudicated adjacent NLGI tier pool.
* ``SCARCE_UNFILLED``           - no safe adjacent pool inside the scope; the
                                  grade is omitted from the board and reported.
* ``ZERO_VARIANCE_EXCLUDED``    - degenerate constant readings; never a candidate.
* ``COMPOUND_EXCLUDED``         - lithium-aluminum blend / compound thickener;
                                  isolated at the ingestion boundary.
* ``BANNED_MIX_EXCLUDED``       - rule-versioned thickener mixing ban.
* ``EXTREME_OFFSET_EXCLUDED``   - readings whose scaled magnitude destroys the
                                  ranking scale; isolated from profiles.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, Optional, Sequence, Tuple

from grease_sub_rank.lube_query_batch.contracts import FEATURE_NAMES

# ---------------------------------------------------------------------------
# Policy constants
# ---------------------------------------------------------------------------

DEFAULT_MIN_DIRECT_SAMPLES: int = 5
DEFAULT_ADJACENT_RADIUS: int = 1
DEFAULT_BORROW_STRENGTH: int = DEFAULT_MIN_DIRECT_SAMPLES
DEFAULT_TOP_K: int = 0  # 0 means "deliver the full contiguous board"
DEFAULT_EXTREME_SCALE_THRESHOLD: float = 50.0
ZERO_VAR_SCALED_EPS: float = 1e-18
BOARD_BUDGET_MULTIPLIER: float = 1.5

#: Canonical quarantine label for the lithium-aluminum 复配 blend that is not
#: one of the eight single-system thickeners in lube_query_batch.
COMPOUND_LI_AL: str = "lithium_aluminum_compound"
COMPOUND_BLEND: str = "compound_thickener_blend"
UNKNOWN_THICKENER: str = "unknown_thickener_system"

# Quarantine reason codes (stable strings used in reports / audit).
REASON_COMPOUND_LI_AL = "COMPOUND_LI_AL_BLEND_EXCLUDED"
REASON_COMPOUND_BLEND = "COMPOUND_THICKENER_BLEND_EXCLUDED"
REASON_UNKNOWN_THICKENER = "UNKNOWN_THICKENER_SYSTEM"
REASON_BANNED_MIX = "THICKENER_MIX_BANNED"
REASON_FUTURE_WINDOW = "FUTURE_WINDOW_LEAK"
REASON_PADDED = "PADDED_SLOT_EXCLUDED"
REASON_RETRACTED = "RETRACTED_BATCH_EXCLUDED"
REASON_SCHEMA = "SCHEMA_VALIDATION_ERROR"
REASON_EXTREME_OFFSET = "EXTREME_OFFSET_READING_ISOLATED"
REASON_ZERO_VARIANCE = "ZERO_VARIANCE_READINGS_EXCLUDED"
REASON_UNFILLED = "ADJACENT_BORROW_UNAVAILABLE"

# Grade / board status codes.
STATUS_HEALTHY = "HEALTHY_DIRECT"
STATUS_FILLED = "SCARCE_ADJACENT_BORROW_FILLED"
STATUS_UNFILLED = "SCARCE_UNFILLED"
STATUS_ZERO_VAR = "ZERO_VARIANCE_EXCLUDED"
STATUS_COMPOUND = "COMPOUND_EXCLUDED"
STATUS_BANNED = "BANNED_MIX_EXCLUDED"
STATUS_EXTREME = "EXTREME_OFFSET_EXCLUDED"
STATUS_NO_SAMPLE = "NO_SAMPLE"

PROVENANCE_DIRECT = "direct"
PROVENANCE_BORROW = "adjacent_borrow_shrinkage"

#: Chinese / alias labels that denote the forbidden lithium-aluminum 复配.
LI_AL_LABEL_TOKENS: Tuple[str, ...] = (
    "lithium_aluminum",
    "lithium-aluminum",
    "lithiumaluminum",
    "li_al",
    "li-al",
    "lial",
    "lithium_aluminium",
    "锂铝复配",
    "锂铝复合",
    "锂铝",
    "铝锂复配",
    "铝锂复合",
)

#: Common Chinese thickener names mapped onto the canonical enum systems.
CHINESE_THICKENER_ALIASES: Dict[str, str] = {
    "锂基": "lithium_simple",
    "锂基脂": "lithium_simple",
    "通用锂基": "lithium_simple",
    "复合锂": "lithium_complex",
    "复合锂基": "lithium_complex",
    "锂复合": "lithium_complex",
    "聚脲": "polyurea",
    "聚脲基": "polyurea",
    "磺酸钙": "calcium_sulfonate",
    "复合磺酸钙": "calcium_sulfonate",
    "钙基磺酸": "calcium_sulfonate",
    "膨润土": "bentone_clay",
    "膨润土 clay": "bentone_clay",
    "蒙脱土": "bentone_clay",
    "复合铝": "aluminum_complex",
    "铝复合": "aluminum_complex",
    "全氟聚醚": "ptfe_fluorinated",
    "pfpe": "ptfe_fluorinated",
    "聚四氟乙烯": "ptfe_fluorinated",
    "钠基": "sodium_base",
    "钠基脂": "sodium_base",
}


class SamplePackageError(ValueError):
    """Base class for sample package loading / adjudication failures."""


class PackageNotFoundError(SamplePackageError):
    """Raised when the requested sample package path does not exist."""


class PackageSchemaError(SamplePackageError):
    """Raised when a package record cannot be interpreted in strict mode."""


@dataclass(frozen=True)
class PackagePolicy:
    """Adjudication policy for fill scope, isolation boundary, and ranking."""

    min_direct_samples: int = DEFAULT_MIN_DIRECT_SAMPLES
    adjacent_radius: int = DEFAULT_ADJACENT_RADIUS
    borrow_strength: int = DEFAULT_BORROW_STRENGTH
    top_k: int = DEFAULT_TOP_K
    extreme_scale_threshold: float = DEFAULT_EXTREME_SCALE_THRESHOLD
    robust_score_clip: float = 0.0
    default_target_thickener: str = "lithium_complex"
    strict_records: bool = False
    rule_overrides: Optional[Dict[str, Any]] = None

    def __post_init__(self) -> None:
        if self.min_direct_samples < 1:
            raise SamplePackageError("min_direct_samples must be >= 1")
        if self.adjacent_radius < 0 or self.adjacent_radius > 5:
            raise SamplePackageError("adjacent_radius must be within [0, 5]")
        if self.borrow_strength < 1:
            raise SamplePackageError("borrow_strength must be >= 1")
        if self.top_k < 0:
            raise SamplePackageError("top_k must be >= 0 (0 = full board)")
        if not (math_isfinite(self.extreme_scale_threshold) and self.extreme_scale_threshold > 0):
            raise SamplePackageError("extreme_scale_threshold must be finite and positive")
        if not (math_isfinite(self.robust_score_clip) and self.robust_score_clip >= 0):
            raise SamplePackageError("robust_score_clip must be finite and >= 0")

    @classmethod
    def from_mapping(cls, raw: Optional[Dict[str, Any]]) -> "PackagePolicy":
        """Build a policy from a manifest/CLI mapping, ignoring unknown keys."""
        if not raw:
            return cls()
        if not isinstance(raw, dict):
            raise PackageSchemaError("policy must be an object")
        kwargs: Dict[str, Any] = {}
        mapping = {
            "min_direct_samples": "min_direct_samples",
            "adjacent_radius": "adjacent_radius",
            "borrow_strength": "borrow_strength",
            "top_k": "top_k",
            "extreme_scale_threshold": "extreme_scale_threshold",
            "robust_score_clip": "robust_score_clip",
            "default_target_thickener": "default_target_thickener",
            "strict_records": "strict_records",
            "rule_overrides": "rule_overrides",
        }
        for key, attr in mapping.items():
            if key in raw and raw[key] is not None:
                kwargs[attr] = raw[key]
        # Tolerate a couple of Chinese / short aliases used by package authors.
        alias_map = {
            "min_samples": "min_direct_samples",
            "min_samples_per_grade": "min_direct_samples",
            "borrow_radius": "adjacent_radius",
            "adjacent_hops": "adjacent_radius",
            "max_hops": "adjacent_radius",
            "borrow_weight": "borrow_strength",
            "clip": "robust_score_clip",
            "threshold": "extreme_scale_threshold",
        }
        for alias, attr in alias_map.items():
            if alias in raw and raw[alias] is not None and attr not in kwargs:
                kwargs[attr] = raw[alias]
        overrides = kwargs.get("rule_overrides")
        if overrides is not None and not isinstance(overrides, dict):
            raise PackageSchemaError("policy.rule_overrides must be an object")
        return cls(**kwargs)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "min_direct_samples": self.min_direct_samples,
            "adjacent_radius": self.adjacent_radius,
            "borrow_strength": self.borrow_strength,
            "top_k": self.top_k,
            "extreme_scale_threshold": self.extreme_scale_threshold,
            "robust_score_clip": self.robust_score_clip,
            "default_target_thickener": self.default_target_thickener,
            "strict_records": self.strict_records,
            "rule_overrides": self.rule_overrides,
        }


def math_isfinite(value: float) -> bool:
    """Local finite check kept here to avoid importing math at dataclass scope."""
    import math

    return math.isfinite(float(value))


@dataclass(frozen=True)
class PackageFile:
    """One physical data file participating in a sample package."""

    relpath: str
    sha256: str
    size_bytes: int


@dataclass(frozen=True)
class SamplePackage:
    """Loaded and normalized sample package ready for board adjudication."""

    source: str
    source_kind: str  # directory | jsonl | json | csv | inline_records | inline_mapping
    order_id: str
    cutoff_ts: int
    policy: PackagePolicy
    manifest: Dict[str, Any]
    files: Tuple[PackageFile, ...]
    raw_records: Tuple[Dict[str, Any], ...]
    package_digest: str
    package_name: str = ""

    def __len__(self) -> int:
        return len(self.raw_records)


@dataclass(frozen=True)
class QuarantineRecord:
    """A row isolated from candidates with a stable reason code."""

    reason: str
    query_id: str
    grade_code: str
    candidate_id: str
    nlgi_shard: str
    thickener_type: str
    batch_id: str
    seq_index: int
    detail: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return {
            "reason": self.reason,
            "query_id": self.query_id,
            "grade_code": self.grade_code,
            "candidate_id": self.candidate_id,
            "nlgi_shard": self.nlgi_shard,
            "thickener_type": self.thickener_type,
            "batch_id": self.batch_id,
            "seq_index": self.seq_index,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class BorrowSource:
    """One adjacent NLGI shard pool selected as a fill source."""

    shard: str
    hop: int
    grade_codes: Tuple[str, ...]
    grade_count: int
    row_count: int
    profile_digest: str

    def to_dict(self) -> Dict[str, Any]:
        return {
            "shard": self.shard,
            "hop": self.hop,
            "grade_codes": list(self.grade_codes),
            "grade_count": self.grade_count,
            "row_count": self.row_count,
            "profile_digest": self.profile_digest,
        }


@dataclass(frozen=True)
class FillDecision:
    """Adjudication verdict for one scarce grade's fill scope."""

    query_id: str
    grade_code: str
    nlgi_shard: str
    status: str
    own_eligible_rows: int
    min_direct_samples: int
    radius: int
    selected: bool
    sources: Tuple[BorrowSource, ...] = ()
    own_weight: int = 0
    borrow_weight: int = 0
    formula: str = ""
    detail: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return {
            "query_id": self.query_id,
            "grade_code": self.grade_code,
            "nlgi_shard": self.nlgi_shard,
            "status": self.status,
            "own_eligible_rows": self.own_eligible_rows,
            "min_direct_samples": self.min_direct_samples,
            "radius": self.radius,
            "selected": self.selected,
            "sources": [s.to_dict() for s in self.sources],
            "own_weight": self.own_weight,
            "borrow_weight": self.borrow_weight,
            "formula": self.formula,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class GradeHealth:
    """Per-grade sample sufficiency and health verdict."""

    query_id: str
    grade_code: str
    representative_candidate_id: str
    nlgi_shard: str
    thickener_type: str
    target_thickener: str
    received_rows: int
    eligible_rows: int
    status: str
    zero_variance_columns: Tuple[str, ...] = ()
    max_scaled_variance: float = 0.0
    source_batches: Tuple[str, ...] = ()
    batch_gaps: Tuple[str, ...] = ()
    seq_min: int = 0
    seq_max: int = 0
    fill: Optional[FillDecision] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "query_id": self.query_id,
            "grade_code": self.grade_code,
            "representative_candidate_id": self.representative_candidate_id,
            "nlgi_shard": self.nlgi_shard,
            "thickener_type": self.thickener_type,
            "target_thickener": self.target_thickener,
            "received_rows": self.received_rows,
            "eligible_rows": self.eligible_rows,
            "status": self.status,
            "zero_variance_columns": list(self.zero_variance_columns),
            "max_scaled_variance": round(self.max_scaled_variance, 12),
            "source_batches": list(self.source_batches),
            "batch_gaps": list(self.batch_gaps),
            "seq_min": self.seq_min,
            "seq_max": self.seq_max,
            "fill": self.fill.to_dict() if self.fill is not None else None,
        }


@dataclass(frozen=True)
class BoardEntry:
    """One contiguous-ranked substitute row on the whole-order board."""

    rank: int
    query_id: str
    grade_code: str
    candidate_id: str
    nlgi_shard: str
    thickener_type: str
    target_thickener: str
    score: float
    score_basis: str
    sample_count: int
    eligible_rows: int
    health_status: str
    provenance: str
    borrow_sources: Tuple[BorrowSource, ...] = ()

    def to_dict(self) -> Dict[str, Any]:
        return {
            "rank": self.rank,
            "query_id": self.query_id,
            "grade_code": self.grade_code,
            "candidate_id": self.candidate_id,
            "nlgi_shard": self.nlgi_shard,
            "thickener_type": self.thickener_type,
            "target_thickener": self.target_thickener,
            "score": self.score,
            "score_basis": self.score_basis,
            "sample_count": self.sample_count,
            "eligible_rows": self.eligible_rows,
            "health_status": self.health_status,
            "provenance": self.provenance,
            "borrow_sources": [s.to_dict() for s in self.borrow_sources],
        }


@dataclass(frozen=True)
class QueryBoard:
    """Ranked board for one substitution query / order line."""

    query_id: str
    target_thickener: str
    entries: Tuple[BoardEntry, ...]

    @property
    def rank_contiguous(self) -> bool:
        return [e.rank for e in self.entries] == list(range(1, len(self.entries) + 1))

    def to_dict(self) -> Dict[str, Any]:
        return {
            "query_id": self.query_id,
            "target_thickener": self.target_thickener,
            "rank_contiguous": self.rank_contiguous,
            "entry_count": len(self.entries),
            "entries": [e.to_dict() for e in self.entries],
        }


@dataclass(frozen=True)
class AlignmentReport:
    """Proof that healthy grades align with sufficient-sample direct computation."""

    checked_grade_count: int
    max_score_delta: float
    exact_match: bool
    compared_grades: Tuple[str, ...] = ()
    mismatches: Tuple[Dict[str, Any], ...] = ()

    def to_dict(self) -> Dict[str, Any]:
        return {
            "checked_grade_count": self.checked_grade_count,
            "max_score_delta": self.max_score_delta,
            "exact_match": self.exact_match,
            "compared_grades": list(self.compared_grades),
            "mismatches": list(self.mismatches),
        }


@dataclass(frozen=True)
class IsolationBoundary:
    """Adjudicated fill scope and the quarantine boundary around borrowing."""

    radius: int
    considered_shards: Tuple[str, ...]
    allowed_source_shards: Tuple[str, ...]
    selected_source_shards: Tuple[str, ...]
    source_grade_codes: Tuple[str, ...]
    borrowed_grade_codes: Tuple[str, ...]
    compound_rows_blocked: int
    banned_rows_blocked: int
    extreme_offset_rows_isolated: int
    zero_variance_grades: Tuple[str, ...]
    direct_profiles_untouched: bool = True
    note: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return {
            "radius": self.radius,
            "considered_shards": list(self.considered_shards),
            "allowed_source_shards": list(self.allowed_source_shards),
            "selected_source_shards": list(self.selected_source_shards),
            "source_grade_codes": list(self.source_grade_codes),
            "borrowed_grade_codes": list(self.borrowed_grade_codes),
            "compound_rows_blocked": self.compound_rows_blocked,
            "banned_rows_blocked": self.banned_rows_blocked,
            "extreme_offset_rows_isolated": self.extreme_offset_rows_isolated,
            "zero_variance_grades": list(self.zero_variance_grades),
            "direct_profiles_untouched": self.direct_profiles_untouched,
            "note": self.note,
        }


@dataclass(frozen=True)
class PerfBudget:
    """Time / peak-memory comparison of the mixed package vs the direct whole order."""

    mixed_elapsed_ms: float
    mixed_peak_memory_kib: float
    direct_elapsed_ms: float
    direct_peak_memory_kib: float
    time_ratio: float
    memory_ratio: float
    budget_multiplier: float = BOARD_BUDGET_MULTIPLIER
    within_budget: bool = True

    def to_dict(self) -> Dict[str, Any]:
        return {
            "mixed_elapsed_ms": round(self.mixed_elapsed_ms, 3),
            "mixed_peak_memory_kib": round(self.mixed_peak_memory_kib, 2),
            "direct_elapsed_ms": round(self.direct_elapsed_ms, 3),
            "direct_peak_memory_kib": round(self.direct_peak_memory_kib, 2),
            "time_ratio": round(self.time_ratio, 4),
            "memory_ratio": round(self.memory_ratio, 4),
            "budget_multiplier": self.budget_multiplier,
            "within_budget": self.within_budget,
            "rule": "mixed_package <= 1.5 * direct_whole_order on both wall time and tracemalloc peak",
        }


@dataclass(frozen=True)
class PublicationInfo:
    """Idempotent ledger + atomic artifact publication receipt."""

    commit_key: str
    package_digest: str
    board_digest: str
    board_path: str
    csv_path: str
    ledger_status: str
    replayed: bool
    ledger_db_path: str
    versioned_board_path: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return {
            "commit_key": self.commit_key,
            "package_digest": self.package_digest,
            "board_digest": self.board_digest,
            "board_path": self.board_path,
            "csv_path": self.csv_path,
            "versioned_board_path": self.versioned_board_path,
            "ledger_status": self.ledger_status,
            "replayed": self.replayed,
            "ledger_db_path": self.ledger_db_path,
        }


@dataclass(frozen=True)
class OrderBoardReport:
    """The deterministic whole-order substitute ranking deliverable."""

    order_id: str
    package_source: str
    source_kind: str
    package_digest: str
    board_digest: str
    rule_version_id: int
    scaling_profile: str
    weights: Tuple[float, ...]
    policy: PackagePolicy
    counts: Dict[str, int]
    board_order: Tuple[str, ...]
    boards: Tuple[QueryBoard, ...]
    grade_health: Tuple[GradeHealth, ...]
    quarantine: Tuple[QuarantineRecord, ...]
    isolation: IsolationBoundary
    alignment: AlignmentReport
    batch_gap_diagnostics: Tuple[Dict[str, Any], ...] = ()
    perf: Optional[PerfBudget] = None
    publication: Optional[PublicationInfo] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "report_kind": "grease_sample_order_board/v1",
            "order_id": self.order_id,
            "package_source": self.package_source,
            "source_kind": self.source_kind,
            "package_digest": self.package_digest,
            "board_digest": self.board_digest,
            "rule_version_id": self.rule_version_id,
            "scaling_profile": self.scaling_profile,
            "weights": [round(float(w), 10) for w in self.weights],
            "policy": self.policy.to_dict(),
            "counts": dict(sorted(self.counts.items())),
            "board_order": list(self.board_order),
            "boards": [b.to_dict() for b in self.boards],
            "grade_health": [g.to_dict() for g in self.grade_health],
            "quarantine": [q.to_dict() for q in self.quarantine],
            "quarantine_count": len(self.quarantine),
            "isolation_boundary": self.isolation.to_dict(),
            "direct_alignment": self.alignment.to_dict(),
            "batch_gap_diagnostics": list(self.batch_gap_diagnostics),
            "perf": self.perf.to_dict() if self.perf is not None else None,
            "publication": self.publication.to_dict() if self.publication is not None else None,
        }


# Feature list re-exported for convenience of package authors.
BOARD_FEATURE_NAMES: Tuple[str, ...] = FEATURE_NAMES
