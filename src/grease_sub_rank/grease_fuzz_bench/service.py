"""Five-way parity verifier, O(N) tracemalloc bench, fault replay, and pipeline runner."""

from __future__ import annotations

import math
import random
import time
import tracemalloc
from typing import Any, Dict, List, Mapping, Sequence, Tuple

from grease_sub_rank.grade_shard_merge.contracts import MergedShardResult, ShardAccumulator
from grease_sub_rank.grade_shard_merge.service import merge_shard_accumulators, reduce_normalized_slice
from grease_sub_rank.grease_fuzz_bench.contracts import (
    BenchMetrics,
    FaultReplayCaseResult,
    FaultReplaySummary,
    FiveWayParityReport,
    ModeSignature,
)
from grease_sub_rank.grease_rule_wal.contracts import RuleSnapshot, VersionConflictError
from grease_sub_rank.grease_rule_wal.service import RuleLedgerStore
from grease_sub_rank.incompat_mix_gate.service import evaluate_and_commit_gate
from grease_sub_rank.lube_audit_check.service import AuditJournal, record_batch_audit
from grease_sub_rank.lube_query_batch.contracts import FEATURE_NAMES, MISSING_SENTINEL, GreaseQueryCandidate
from grease_sub_rank.lube_query_batch.service import (
    build_synthetic_grease_catalog,
    chunk_candidates,
    ingest_query_batch,
    partition_by_grade_shard,
)
from grease_sub_rank.sub_rank_stepper.contracts import WeightStepResult
from grease_sub_rank.sub_rank_stepper.service import DEFAULT_INIT_WEIGHTS, PairwiseGradientAccumulator
from grease_sub_rank.thickener_mask_norm.contracts import NormalizedCandidate
from grease_sub_rank.thickener_mask_norm.service import normalize_candidate_batch


def _run_execution_mode(
    candidates: Sequence[GreaseQueryCandidate], rule: RuleSnapshot, batch_id: str, cutoff_ts: int,
    mode_name: str, micro_batch_size: int, seed: int, initial_weights: Sequence[float], step_index: int,
) -> Tuple[ModeSignature, MergedShardResult, WeightStepResult, Tuple[NormalizedCandidate, ...]]:
    working = list(candidates)
    if mode_name == "single_item":
        batches = chunk_candidates(working, 1, batch_id, cutoff_ts, pad_to_batch=False)
    elif mode_name == "micro_batch":
        batches = chunk_candidates(working, max(1, micro_batch_size), batch_id, cutoff_ts, pad_to_batch=True)
    elif mode_name == "full_batch":
        batches = chunk_candidates(working, max(1, len(working)), batch_id, cutoff_ts, pad_to_batch=False)
    elif mode_name == "shuffled":
        random.Random(seed).shuffle(working)
        batches = chunk_candidates(working, max(1, micro_batch_size), batch_id, cutoff_ts, pad_to_batch=False)
    elif mode_name == "sharded":
        shard_map = partition_by_grade_shard(working, batch_id, cutoff_ts, include_empty_shards=True)
        batches = [shard_map[k] for k in sorted(shard_map)]
    else:
        raise ValueError(f"Unsupported execution mode: {mode_name!r}")

    accumulators: List[ShardAccumulator] = []
    grad_acc = PairwiseGradientAccumulator(rule=rule, feature_dim=len(initial_weights))
    all_norm: List[NormalizedCandidate] = []
    for mb in batches:
        norm_batch = normalize_candidate_batch(mb.items, rule=rule, batch_id=batch_id, cutoff_ts=cutoff_ts)
        all_norm.extend(norm_batch.items)
        tag = mb.shard_label if mode_name == "sharded" else f"{mode_name}-{mb.micro_index}"
        accumulators.append(reduce_normalized_slice(norm_batch.items, shard_label=tag, rule_version_id=rule.version_id))
        grad_acc.ingest_slice(norm_batch.items)

    merged = merge_shard_accumulators(accumulators, expected_version_id=rule.version_id)
    step_res = grad_acc.step(weights=initial_weights, step_index=step_index)
    sig = ModeSignature(
        mode_name=mode_name,
        active_count=merged.active_count,
        feature_totals=merged.feature_totals,
        avg_loss=step_res.avg_loss,
        weights_after=step_res.weights_after,
        top_candidates_by_query={q: tuple(r.candidate_id for r in rs) for q, rs in sorted(step_res.top_substitutes.items())},
        banned_count=sum(1 for it in all_norm if it.is_active and it.mix_banned),
    )
    return sig, merged, step_res, tuple(all_norm)


def verify_five_way_parity(
    candidates: Sequence[GreaseQueryCandidate], rule: RuleSnapshot, batch_id: str = "batch-parity",
    cutoff_ts: int = 1760000000, micro_batch_size: int = 7, seed: int = 42,
    initial_weights: Sequence[float] = DEFAULT_INIT_WEIGHTS, step_index: int = 0,
) -> FiveWayParityReport:
    """Verify numerical and ranking equivalence across all 5 execution modes."""
    modes = ("single_item", "micro_batch", "full_batch", "shuffled", "sharded")
    sigs = [
        _run_execution_mode(candidates, rule, batch_id, cutoff_ts, m, micro_batch_size, seed, initial_weights, step_index)[0]
        for m in modes
    ]
    base = sigs[0]
    max_feat = max_weight = max_loss = 0.0
    rank_ok = ban_ok = True
    for sig in sigs[1:]:
        ban_ok = ban_ok and sig.active_count == base.active_count and sig.banned_count == base.banned_count
        rank_ok = rank_ok and sig.top_candidates_by_query == base.top_candidates_by_query
        max_loss = max(max_loss, abs(sig.avg_loss - base.avg_loss))
        max_feat = max(max_feat, *(abs(a - b) for a, b in zip(base.feature_totals, sig.feature_totals)))
        max_weight = max(max_weight, *(abs(a - b) for a, b in zip(base.weights_after, sig.weights_after)))
    tol = rule.parity_tol
    return FiveWayParityReport(
        passed=ban_ok and rank_ok and max_feat <= tol and max_weight <= tol and max_loss <= tol,
        max_feature_delta=max_feat, max_weight_delta=max_weight, max_loss_delta=max_loss,
        ranking_exact_match=rank_ok, ban_set_exact_match=ban_ok, mode_signatures=tuple(sigs),
    )


def run_linear_benchmark(items: int = 1500, batch_size: int = 50, seed: int = 42) -> BenchMetrics:
    """Measure O(N) runtime throughput, P95 micro-batch latency, and peak memory."""
    store = RuleLedgerStore(":memory:")
    try:
        rule = store.get_active_rule()
        catalog = build_synthetic_grease_catalog(items, seed=seed, pad_every=23)
        half_catalog = catalog[: max(5, items // 2)]

        t_half0 = time.perf_counter()
        _run_execution_mode(half_catalog, rule, "bench-half", 1760000000, "micro_batch", batch_size, seed, DEFAULT_INIT_WEIGHTS, 0)
        t_half_ms = max(0.001, (time.perf_counter() - t_half0) * 1000.0)

        t0 = time.perf_counter()
        chunks = chunk_candidates(catalog, max(1, batch_size), "bench-main", 1760000000)
        lats, accs = [], []
        grad_acc = PairwiseGradientAccumulator(rule=rule)
        for mb in chunks:
            mb0 = time.perf_counter()
            norm_res = normalize_candidate_batch(mb.items, rule=rule, batch_id="bench-main", cutoff_ts=1760000000)
            accs.append(reduce_normalized_slice(norm_res.items, f"mb-{mb.micro_index}", rule.version_id))
            grad_acc.ingest_slice(norm_res.items)
            lats.append((time.perf_counter() - mb0) * 1000.0)
        merge_shard_accumulators(accs, expected_version_id=rule.version_id)
        step_res = grad_acc.step(DEFAULT_INIT_WEIGHTS, step_index=0)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0

        tracemalloc.start()
        _run_execution_mode(catalog, rule, "bench-mem", 1760000000, "micro_batch", batch_size, seed, DEFAULT_INIT_WEIGHTS, 0)
        _, peak_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()

        _, _, full_step, _ = _run_execution_mode(catalog, rule, "bench-full", 1760000000, "full_batch", len(catalog), seed, DEFAULT_INIT_WEIGHTS, 0)
        p95 = sorted(lats)[min(len(lats) - 1, int(0.95 * max(0, len(lats) - 1)))] if lats else 0.0
        return BenchMetrics(
            items=items, batch_size=batch_size, elapsed_ms=round(elapsed_ms, 3),
            throughput_items_per_sec=round(items / max(1e-6, elapsed_ms / 1000.0), 2),
            p95_microbatch_ms=round(p95, 3), peak_memory_kib=round(peak_bytes / 1024.0, 2),
            scaling_ratio=round(elapsed_ms / t_half_ms, 3),
            parity_max_diff=max((abs(a - b) for a, b in zip(step_res.weights_after, full_step.weights_after)), default=0.0),
        )
    finally:
        store.close()


def run_fault_replay_suite(seed: int = 42) -> FaultReplaySummary:
    """Replay adversarial edge cases covering precision, masking, windowing, and rollback."""
    cases: List[FaultReplayCaseResult] = []
    store = RuleLedgerStore(":memory:")
    try:
        v1 = store.get_active_rule()
        p5 = verify_five_way_parity(build_synthetic_grease_catalog(25, seed=seed, pad_every=7), v1, "replay-5w", micro_batch_size=7, seed=seed)
        cases.append(FaultReplayCaseResult("five_way_equivalence", p5.passed, f"max_w={p5.max_weight_delta:.3e}"))

        big = 1e12
        v2 = store.publish_rule_version(
            "large-offset-v2", expected_version=1,
            feature_offsets={k: big + v for k, v in v1.feature_offsets.items()},
            feature_scales={k: (1e-12 if k == "copper_corrosion_score" else v) for k, v in v1.feature_scales.items()},
        )
        ext_items = [
            GreaseQueryCandidate("Q-EXT", f"EXT-{i}", "NLGI-2", i, 1759999000, "lithium_complex", "lithium_complex",
                                 {k: big + 3.5 + i * 0.5 for k in FEATURE_NAMES}, relevance_tier=3 - i)
            for i in range(4)
        ]
        p_ext = verify_five_way_parity(ext_items, v2, "replay-ext", micro_batch_size=2)
        cases.append(FaultReplayCaseResult("extreme_offset_and_scale", p_ext.passed and all(math.isfinite(w) for w in p_ext.mode_signatures[0].weights_after), f"max_w={p_ext.max_weight_delta:.3e}"))

        store.rollback_to_version(1, "reset_v1")
        const_items = [GreaseQueryCandidate("Q-Z", f"Z-{i}", "NLGI-1", i, 1759999000, "lithium_complex", "bentone_clay", {k: 200.0 for k in FEATURE_NAMES}, relevance_tier=i) for i in range(3)]
        nc = normalize_candidate_batch(const_items, v1, "replay-z", 1760000000)
        cases.append(FaultReplayCaseResult("zero_variance_and_all_banned", all(nc.stats.zero_variance_mask) and nc.stats.banned_count == 3, f"banned={nc.stats.banned_count}"))

        base = build_synthetic_grease_catalog(10, seed=seed, include_incompatible=False)
        extra = list(base) + [
            GreaseQueryCandidate("Q-P", "PAD-1", "NLGI-2", 99, 1759999000, "lithium_complex", "lithium_complex", {k: 99999.0 for k in FEATURE_NAMES}, is_padded=True),
            GreaseQueryCandidate("Q-F", "FUT-1", "NLGI-2", 100, 1760009999, "lithium_complex", "lithium_complex", {k: MISSING_SENTINEL for k in FEATURE_NAMES}),
        ]
        nb, npad = normalize_candidate_batch(base, v1, "b", 1760000000), normalize_candidate_batch(extra, v1, "p", 1760000000)
        cases.append(FaultReplayCaseResult("padding_sentinel_future_isolation", nb.stats.means == npad.stats.means and npad.stats.padded_excluded == 1 and npad.stats.future_excluded_count == 1, f"pad={npad.stats.padded_excluded},fut={npad.stats.future_excluded_count}"))

        v3 = store.publish_rule_version("canary-v3", expected_version=1)
        store.save_checkpoint(v3.version_id, 1, DEFAULT_INIT_WEIGHTS, (0.0,) * 8, 0.25)
        store.commit_batch_idempotent("ck-v3", "batch-v3", v3.version_id, "COMMITTED", 10, 1.0, "abc")
        rb = store.rollback_to_version(1, "canary_drift")
        store.retract_late_batch("batch-late", "lab_retest")
        retract_blocked = False
        try:
            store.commit_batch_idempotent("ck-late", "batch-late", 1, "COMMITTED", 5, 1.0, "def")
        except VersionConflictError:
            retract_blocked = True
        cases.append(FaultReplayCaseResult("rollback_and_late_retraction", rb.active_version == 1 and store.load_latest_checkpoint(v3.version_id) is None and "batch-v3" in rb.frozen_batches and retract_blocked, f"frozen={rb.frozen_batches}"))
    finally:
        store.close()
    return FaultReplaySummary(seed=seed, all_passed=all(c.passed for c in cases), cases=tuple(cases))


def process_batch_pipeline(
    store: RuleLedgerStore, journal: AuditJournal, raw_items: Sequence[Mapping[str, Any] | GreaseQueryCandidate],
    batch_id: str, commit_key: str, cutoff_ts: int, micro_batch_size: int = 7, expected_version: int | None = None,
) -> Dict[str, Any]:
    """Run full ingestion, 5-way parity check, ranking step, mix gate, and audit recording."""
    active_rule = store.get_active_rule()
    if expected_version is not None and expected_version != active_rule.version_id:
        raise VersionConflictError(f"Expected rule version {expected_version}, active is {active_rule.version_id}")

    accepted, manifest = ingest_query_batch(raw_items, batch_id=batch_id, cutoff_ts=cutoff_ts)
    ckpt = store.load_latest_checkpoint(active_rule.version_id)
    init_w, step_idx = (ckpt.weights, ckpt.step_index) if ckpt is not None else (DEFAULT_INIT_WEIGHTS, 0)

    parity = verify_five_way_parity(accepted, active_rule, batch_id, cutoff_ts, micro_batch_size, initial_weights=init_w, step_index=step_idx)
    _, merged, step_res, norm_items = _run_execution_mode(accepted, active_rule, batch_id, cutoff_ts, "micro_batch", micro_batch_size, 42, init_w, step_idx)
    max_delta = max(parity.max_feature_delta, parity.max_weight_delta, parity.max_loss_delta)
    gate_eval = evaluate_and_commit_gate(store, batch_id, commit_key, norm_items, merged, step_res, parity_delta=max_delta)
    audit_rep = record_batch_audit(store, journal, manifest, merged, step_res, gate_eval)
    return {
        "batch_id": batch_id, "rule_version_id": active_rule.version_id,
        "accepted_count": manifest.accepted_count, "future_rejected_count": len(manifest.future_rejected_ids),
        "active_ranked_count": merged.active_count, "banned_mix_count": gate_eval.banned_count,
        "parity_passed": parity.passed, "parity_max_delta": max_delta,
        "avg_loss": round(step_res.avg_loss, 8), "weights_after": [round(w, 8) for w in step_res.weights_after],
        "decision_status": gate_eval.decision_status, "approved": gate_eval.approved,
        "checkpoint_hash": gate_eval.checkpoint_hash, "audit_status": audit_rep.decision_status,
        "top_substitutes": {
            q: [{"candidate_id": r.candidate_id, "nlgi_shard": r.nlgi_shard, "thickener_type": r.thickener_type, "score": r.score, "rank": r.rank} for r in rs]
            for q, rs in sorted(step_res.top_substitutes.items())[:5]
        },
    }
