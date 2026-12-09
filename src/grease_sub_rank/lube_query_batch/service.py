"""Ingestion, canonicalization, time-window gating, and micro-batch chunking."""

from __future__ import annotations

import hashlib
import json
import math
import random
from typing import Any, Dict, Iterable, List, Mapping, Sequence, Tuple

from grease_sub_rank.lube_query_batch.contracts import (
    DEFAULT_SLOT_WIDTH,
    FEATURE_NAMES,
    MISSING_SENTINEL,
    NLGI_SHARDS,
    THICKENER_SYSTEMS,
    BatchValidationError,
    GreaseQueryCandidate,
    IngestManifest,
    QueryMicroBatch,
)


def _normalize_shard(raw_shard: Any) -> str:
    label = str(raw_shard or "NLGI-2").strip().upper()
    if label in NLGI_SHARDS:
        return label
    if label in {"000", "00", "0", "1", "2", "3"}:
        return f"NLGI-{label}"
    if label.startswith("NLGI") and f"NLGI-{label[4:]}" in NLGI_SHARDS:
        return f"NLGI-{label[4:]}"
    raise BatchValidationError(f"Unsupported NLGI shard label: {raw_shard!r}")


def _coerce_float(raw_val: Any) -> float:
    if raw_val is None:
        return MISSING_SENTINEL
    try:
        val = float(raw_val)
    except (TypeError, ValueError) as exc:
        raise BatchValidationError(f"Non-numeric feature value: {raw_val!r}") from exc
    return val if math.isfinite(val) else MISSING_SENTINEL


def _coerce_slots(raw_slots: Any, width: int = DEFAULT_SLOT_WIDTH) -> Tuple[float, ...]:
    if raw_slots is None:
        return (0.0,) * width
    if not isinstance(raw_slots, (list, tuple)):
        raise BatchValidationError("thickener_slots must be a sequence")
    return tuple(
        0.0 if (v := _coerce_float(raw_slots[i])) == MISSING_SENTINEL else v
        for i in range(min(width, len(raw_slots)))
    ) + (0.0,) * max(0, width - len(raw_slots))


def parse_candidate_dict(raw: Mapping[str, Any], default_batch_id: str = "batch-default") -> GreaseQueryCandidate:
    """Validate and convert a raw mapping payload into a GreaseQueryCandidate."""
    if not isinstance(raw, Mapping):
        raise BatchValidationError("Candidate record must be a mapping")
    qid = str(raw.get("query_id") or "").strip()
    cid = str(raw.get("candidate_id") or "").strip()
    if not qid or not cid:
        raise BatchValidationError("Both query_id and candidate_id are required")

    target = str(raw.get("target_thickener") or "lithium_complex").strip().lower()
    thickener = str(raw.get("thickener_type") or "lithium_complex").strip().lower()
    if target not in THICKENER_SYSTEMS or thickener not in THICKENER_SYSTEMS:
        raise BatchValidationError(f"Unknown thickener pair: {target!r} -> {thickener!r}")

    raw_feats = raw.get("features")
    if not isinstance(raw_feats, Mapping):
        raise BatchValidationError(f"Candidate {cid} missing features mapping")
    features = {f: _coerce_float(raw_feats.get(f, MISSING_SENTINEL)) for f in FEATURE_NAMES}

    return GreaseQueryCandidate(
        query_id=qid,
        candidate_id=cid,
        nlgi_shard=_normalize_shard(raw.get("nlgi_shard", "NLGI-2")),
        seq_index=int(raw.get("seq_index", 0)),
        window_ts=int(raw.get("window_ts", 0)),
        target_thickener=target,
        thickener_type=thickener,
        features=features,
        thickener_slots=_coerce_slots(raw.get("thickener_slots")),
        relevance_tier=int(raw.get("relevance_tier", 0)),
        is_padded=bool(raw.get("is_padded", False)),
        is_retracted=bool(raw.get("is_retracted", False)),
        batch_id=str(raw.get("batch_id") or default_batch_id).strip(),
    )


def canonical_sort_key(item: GreaseQueryCandidate) -> Tuple[str, str, str, int]:
    """Return canonical deterministic sorting tuple for a candidate."""
    return item.canonical_identity()


def compute_manifest_digest(candidates: Sequence[GreaseQueryCandidate]) -> str:
    """Compute order-invariant SHA-256 digest over canonicalized candidate identifiers."""
    payload = [
        [c.query_id, c.nlgi_shard, c.candidate_id, c.seq_index, c.window_ts, c.is_padded]
        for c in sorted(candidates, key=canonical_sort_key)
    ]
    return hashlib.sha256(json.dumps(payload, separators=(",", ":")).encode("utf-8")).hexdigest()[:16]


def ingest_query_batch(
    raw_items: Iterable[Mapping[str, Any] | GreaseQueryCandidate],
    batch_id: str,
    cutoff_ts: int,
    reject_future_strict: bool = False,
) -> Tuple[List[GreaseQueryCandidate], IngestManifest]:
    """Ingest candidate records, filter future-window formulations, and build manifest."""
    accepted: List[GreaseQueryCandidate] = []
    future_ids: List[str] = []
    shard_counts: Dict[str, int] = {}
    total_received = padded_count = 0

    for entry in raw_items:
        total_received += 1
        cand = entry if isinstance(entry, GreaseQueryCandidate) else parse_candidate_dict(entry, batch_id)
        if cand.window_ts > cutoff_ts:
            future_ids.append(cand.candidate_id)
            if reject_future_strict:
                raise BatchValidationError(f"Future-window leakage blocked for {cand.candidate_id}")
            continue
        accepted.append(cand)
        padded_count += int(cand.is_padded)
        shard_counts[cand.nlgi_shard] = shard_counts.get(cand.nlgi_shard, 0) + 1

    accepted.sort(key=canonical_sort_key)
    manifest = IngestManifest(
        batch_id=batch_id,
        cutoff_ts=cutoff_ts,
        total_received=total_received,
        accepted_count=len(accepted),
        padded_count=padded_count,
        future_rejected_ids=tuple(sorted(future_ids)),
        shard_counts=dict(sorted(shard_counts.items())),
        canonical_digest=compute_manifest_digest(accepted),
    )
    return accepted, manifest


def make_pad_candidate(batch_id: str, shard_label: str, pad_idx: int, cutoff_ts: int) -> GreaseQueryCandidate:
    """Create a zero-contribution padding slot candidate for fixed micro-batch alignment."""
    return GreaseQueryCandidate(
        query_id="PAD",
        candidate_id=f"PAD-{shard_label}-{pad_idx}",
        nlgi_shard=shard_label,
        seq_index=900000 + pad_idx,
        window_ts=cutoff_ts,
        target_thickener="lithium_complex",
        thickener_type="lithium_complex",
        features={name: MISSING_SENTINEL for name in FEATURE_NAMES},
        thickener_slots=(0.0,) * DEFAULT_SLOT_WIDTH,
        relevance_tier=0,
        is_padded=True,
        batch_id=batch_id,
    )


def _build_micro_batch(
    batch_id: str, shard_label: str, micro_index: int, cutoff_ts: int, items: Sequence[GreaseQueryCandidate]
) -> QueryMicroBatch:
    active = sum(1 for it in items if not it.is_padded and it.window_ts <= cutoff_ts)
    padded = sum(1 for it in items if it.is_padded)
    future_cnt = sum(1 for it in items if it.window_ts > cutoff_ts)
    return QueryMicroBatch(batch_id, shard_label, micro_index, cutoff_ts, tuple(items), active, padded, future_cnt)


def chunk_candidates(
    candidates: Sequence[GreaseQueryCandidate],
    batch_size: int,
    batch_id: str,
    cutoff_ts: int,
    pad_to_batch: bool = False,
) -> List[QueryMicroBatch]:
    """Split candidates into deterministic micro-batches with optional tail padding."""
    if batch_size <= 0:
        raise BatchValidationError("batch_size must be positive")
    chunks: List[QueryMicroBatch] = []
    for idx, start in enumerate(range(0, len(candidates), batch_size)):
        slice_items = list(candidates[start : start + batch_size])
        if pad_to_batch and len(slice_items) < batch_size:
            for p_idx in range(batch_size - len(slice_items)):
                slice_items.append(make_pad_candidate(batch_id, "NLGI-2", start + p_idx, cutoff_ts))
        chunks.append(_build_micro_batch(batch_id, "MIXED", idx, cutoff_ts, slice_items))
    return chunks


def partition_by_grade_shard(
    candidates: Sequence[GreaseQueryCandidate],
    batch_id: str,
    cutoff_ts: int,
    include_empty_shards: bool = False,
) -> Dict[str, QueryMicroBatch]:
    """Partition candidates by NLGI consistency shard for sharded reduction."""
    buckets: Dict[str, List[GreaseQueryCandidate]] = {s: [] for s in NLGI_SHARDS} if include_empty_shards else {}
    for cand in candidates:
        buckets.setdefault(cand.nlgi_shard, []).append(cand)
    return {
        shard: _build_micro_batch(batch_id, shard, idx, cutoff_ts, sorted(buckets[shard], key=canonical_sort_key))
        for idx, shard in enumerate(sorted(buckets))
    }


def build_synthetic_grease_catalog(
    item_count: int,
    seed: int = 42,
    batch_id: str = "batch-synth",
    cutoff_ts: int = 1760000000,
    pad_every: int = 0,
    include_incompatible: bool = True,
) -> List[GreaseQueryCandidate]:
    """Generate realistic synthetic industrial grease substitute candidates."""
    rng = random.Random(seed)
    targets = ("lithium_complex", "polyurea", "calcium_sulfonate", "aluminum_complex")
    compat = {
        "lithium_complex": ("lithium_complex", "lithium_simple", "calcium_sulfonate"),
        "polyurea": ("polyurea", "lithium_complex"),
        "calcium_sulfonate": ("calcium_sulfonate", "lithium_complex"),
        "aluminum_complex": ("aluminum_complex", "lithium_complex"),
    }
    incompat = ("bentone_clay", "sodium_base", "ptfe_fluorinated")
    nlgi_nums = {"NLGI-000": -1.0, "NLGI-00": -0.5, "NLGI-0": 0.0, "NLGI-1": 1.0, "NLGI-2": 2.0, "NLGI-3": 3.0}
    records: List[GreaseQueryCandidate] = []

    for idx in range(item_count):
        q_idx, pos = divmod(idx, 5)
        target = targets[q_idx % len(targets)]
        thickener = incompat[q_idx % 3] if (include_incompatible and pos == 4) else compat[target][(idx + q_idx) % len(compat[target])]
        shard = NLGI_SHARDS[(q_idx + pos) % len(NLGI_SHARDS)]
        nlgi_num = nlgi_nums[shard]
        visc_40 = 150.0 + (q_idx % 4) * 70.0 + rng.uniform(-12.0, 12.0)
        dropping = MISSING_SENTINEL if idx % 17 == 5 else 255.0 - pos * 14.0 + rng.uniform(-4.0, 4.0)
        slots = tuple(round(0.9 - 0.1 * ((s + pos) % 5), 4) if s < 6 else 0.0 for s in range(DEFAULT_SLOT_WIDTH))
        records.append(
            GreaseQueryCandidate(
                query_id=f"GQ-{q_idx:04d}",
                candidate_id=f"LUBE-{idx:05d}",
                nlgi_shard=shard,
                seq_index=idx,
                window_ts=cutoff_ts - 60 - (idx % 300),
                target_thickener=target,
                thickener_type=thickener,
                features={
                    "dropping_point_c": round(dropping, 4),
                    "base_oil_visc_40c": round(visc_40, 4),
                    "base_oil_visc_100c": round(visc_40 * 0.11 + rng.uniform(-0.8, 0.8), 4),
                    "nlgi_grade": nlgi_num,
                    "four_ball_weld_n": round(3150.0 - pos * 280.0 + rng.uniform(-60.0, 60.0), 4),
                    "worked_penetration_dmm": round(280.0 - nlgi_num * 30.0 + rng.uniform(-5.0, 5.0), 4),
                    "operating_temp_max_c": round(175.0 - pos * 10.0 + rng.uniform(-3.0, 3.0), 4),
                    "copper_corrosion_score": round(1.0 + pos * 0.25, 4),
                },
                thickener_slots=slots,
                relevance_tier=max(0, 4 - pos),
                is_padded=bool(pad_every > 0 and (idx + 1) % pad_every == 0),
                batch_id=batch_id,
            )
        )
    return records
