"""Public contracts for 5-way parity verification, O(N) linear bench, and fault replay."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Tuple


@dataclass(frozen=True)
class ModeSignature:
    """Numerical and ranking signature captured from one batching/ordering execution mode."""

    mode_name: str
    active_count: int
    feature_totals: Tuple[float, ...]
    avg_loss: float
    weights_after: Tuple[float, ...]
    top_candidates_by_query: Dict[str, Tuple[str, ...]]
    banned_count: int


@dataclass(frozen=True)
class FiveWayParityReport:
    """Comparison across single-item, micro-batch, full-batch, shuffled, and sharded runs."""

    passed: bool
    max_feature_delta: float
    max_weight_delta: float
    max_loss_delta: float
    ranking_exact_match: bool
    ban_set_exact_match: bool
    mode_signatures: Tuple[ModeSignature, ...]


@dataclass(frozen=True)
class BenchMetrics:
    """Throughput, P95 micro-batch latency, and tracemalloc peak memory metrics."""

    items: int
    batch_size: int
    elapsed_ms: float
    throughput_items_per_sec: float
    p95_microbatch_ms: float
    peak_memory_kib: float
    scaling_ratio: float
    parity_max_diff: float


@dataclass(frozen=True)
class FaultReplayCaseResult:
    """Outcome of a single adversarial replay scenario."""

    scenario: str
    passed: bool
    detail: str


@dataclass(frozen=True)
class FaultReplaySummary:
    """Aggregated outcome across all adversarial fault-replay checks."""

    seed: int
    all_passed: bool
    cases: Tuple[FaultReplayCaseResult, ...]
