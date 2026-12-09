"""Public facade for 5-way parity verification, linear bench, and fault replay."""

from __future__ import annotations

from grease_sub_rank.grease_fuzz_bench.contracts import (
    BenchMetrics,
    FaultReplayCaseResult,
    FaultReplaySummary,
    FiveWayParityReport,
    ModeSignature,
)
from grease_sub_rank.grease_fuzz_bench.service import (
    process_batch_pipeline,
    run_fault_replay_suite,
    run_linear_benchmark,
    verify_five_way_parity,
)

__all__ = [
    "BenchMetrics",
    "FaultReplayCaseResult",
    "FaultReplaySummary",
    "FiveWayParityReport",
    "ModeSignature",
    "process_batch_pipeline",
    "run_fault_replay_suite",
    "run_linear_benchmark",
    "verify_five_way_parity",
]
