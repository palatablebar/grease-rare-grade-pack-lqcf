"""Public facade for grease substitute query batch ingestion and chunking."""

from __future__ import annotations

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
from grease_sub_rank.lube_query_batch.service import (
    build_synthetic_grease_catalog,
    canonical_sort_key,
    chunk_candidates,
    compute_manifest_digest,
    ingest_query_batch,
    make_pad_candidate,
    parse_candidate_dict,
    partition_by_grade_shard,
)

__all__ = [
    "DEFAULT_SLOT_WIDTH",
    "FEATURE_NAMES",
    "MISSING_SENTINEL",
    "NLGI_SHARDS",
    "THICKENER_SYSTEMS",
    "BatchValidationError",
    "GreaseQueryCandidate",
    "IngestManifest",
    "QueryMicroBatch",
    "build_synthetic_grease_catalog",
    "canonical_sort_key",
    "chunk_candidates",
    "compute_manifest_digest",
    "ingest_query_batch",
    "make_pad_candidate",
    "parse_candidate_dict",
    "partition_by_grade_shard",
]
