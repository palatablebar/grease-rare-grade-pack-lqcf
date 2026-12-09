"""Sample-package ingestion, scarce-grade fill adjudication, and whole-order board.

The module is deliberately framework-free (Python 3.11 stdlib only) and builds
on the existing versioned normalization and scoring primitives:

* package loading accepts a directory tree (``manifest.json`` plus
  ``batches/*.jsonl`` or ``records.jsonl``/``records.json``/``records.csv``),
  a single JSON/JSONL/CSV file, an inline mapping, or a bare record sequence;
* every row is classified at the ingestion boundary: known thickener systems
  go through :func:`parse_candidate_dict` + :func:`normalize_candidate`, while
  the lithium-aluminum 复配 blend and unknown systems are quarantined;
* per-grade sample sufficiency decides ``HEALTHY_DIRECT`` vs scarce filling;
* scarce grades may only borrow equal-weighted profiles from adjacent NLGI
  shards inside the adjacency radius, with compound/banned/extreme rows blocked
  at the boundary and borrowed evidence never mutating direct profiles;
* healthy grades are scored from their own profile with the same deterministic
  scorer used everywhere else, so fill results align exactly with direct compute;
* the delivered board has contiguous per-query ranks and a content digest;
* publication is idempotent through the SQLite WAL ledger and atomic file
  replacement, so concurrent reruns neither double-post nor corrupt the board.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import math
import os
import tempfile
import threading
import time
import tracemalloc
from collections import Counter, defaultdict
from dataclasses import dataclass, replace
from decimal import Decimal, localcontext
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

from grease_sub_rank.grease_rule_wal.contracts import (
    DEFAULT_FEATURE_OFFSETS,
    DEFAULT_FEATURE_SCALES,
    DEFAULT_THICKENER_BANS,
    RuleSnapshot,
)
from grease_sub_rank.grease_rule_wal.service import RuleLedgerStore
from grease_sub_rank.lube_query_batch.contracts import (
    FEATURE_NAMES,
    MISSING_SENTINEL,
    NLGI_SHARDS,
    THICKENER_SYSTEMS,
    BatchValidationError,
    GreaseQueryCandidate,
)
from grease_sub_rank.lube_query_batch.service import parse_candidate_dict
from grease_sub_rank.sample_package.contracts import (
    BOARD_BUDGET_MULTIPLIER,
    CHINESE_THICKENER_ALIASES,
    COMPOUND_BLEND,
    COMPOUND_LI_AL,
    DEFAULT_ADJACENT_RADIUS,
    DEFAULT_BORROW_STRENGTH,
    DEFAULT_EXTREME_SCALE_THRESHOLD,
    DEFAULT_MIN_DIRECT_SAMPLES,
    DEFAULT_TOP_K,
    LI_AL_LABEL_TOKENS,
    PackageFile,
    PackagePolicy,
    PackageSchemaError,
    PackageNotFoundError,
    SamplePackage,
    SamplePackageError,
    UNKNOWN_THICKENER,
    AlignmentReport,
    BoardEntry,
    FillDecision,
    GradeHealth,
    IsolationBoundary,
    PerfBudget,
    PublicationInfo,
    QueryBoard,
    QuarantineRecord,
    BorrowSource,
    OrderBoardReport,
    REASON_BANNED_MIX,
    REASON_COMPOUND_BLEND,
    REASON_COMPOUND_LI_AL,
    REASON_EXTREME_OFFSET,
    REASON_FUTURE_WINDOW,
    REASON_PADDED,
    REASON_RETRACTED,
    REASON_SCHEMA,
    REASON_UNFILLED,
    REASON_UNKNOWN_THICKENER,
    REASON_ZERO_VARIANCE,
    STATUS_BANNED,
    STATUS_EXTREME,
    STATUS_FILLED,
    STATUS_HEALTHY,
    STATUS_NO_SAMPLE,
    STATUS_UNFILLED,
    STATUS_ZERO_VAR,
    PROVENANCE_BORROW,
    PROVENANCE_DIRECT,
    ZERO_VAR_SCALED_EPS,
)
from grease_sub_rank.sub_rank_stepper.service import DEFAULT_INIT_WEIGHTS, score_candidate
from grease_sub_rank.thickener_mask_norm.contracts import NormalizedCandidate
from grease_sub_rank.thickener_mask_norm.service import normalize_candidate

CUTOFF_TS_DEFAULT: int = 1760000000
SHARD_INDEX: Dict[str, int] = {shard: idx for idx, shard in enumerate(NLGI_SHARDS)}
_DATA_SUFFIXES = {".jsonl", ".ndjson", ".json", ".csv"}
_MANIFEST_NAMES = ("manifest.json", "package.json", "order.json", "sample_package.json")
_SKIP_DIR_PARTS = {"__pycache__", ".git", "board_versions", ".pytest_cache"}
_SKIP_FILE_NAMES = {"order_board.json", "order_board.csv", "board.json", "board.csv"}

# ---------------------------------------------------------------------------
# Deterministic serialization / digest helpers
# ---------------------------------------------------------------------------


def canonical_json(payload: Any) -> str:
    """Stable JSON serialization independent of dict insertion order."""
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 16), b""):
            digest.update(chunk)
    return digest.hexdigest()


# ---------------------------------------------------------------------------
# Thickener classification (compound / blend isolation at the boundary)
# ---------------------------------------------------------------------------

_KNOWN_COMPACT = {label.replace("_", "").replace("-", "").lower(): label for label in THICKENER_SYSTEMS}
_LI_AL_COMPACT_TOKENS = tuple(
    token.replace("_", "").replace("-", "").replace(" ", "").lower() for token in LI_AL_LABEL_TOKENS
)
_COMPOUND_MARKERS = ("复配", "blend", "composite", "compound")


def classify_thickener(raw: Any) -> Tuple[str, str]:
    """Classify a thickener label.

    Returns ``(canonical_label, category)`` where category is one of
    ``known``, ``compound_li_al``, ``compound_blend``, ``unknown``.
    Missing labels default to the baseline ``lithium_complex`` system, matching
    :func:`parse_candidate_dict`.
    """
    if raw is None or str(raw).strip() == "":
        return "lithium_complex", "known"
    text = str(raw).strip()
    lowered = text.lower()
    if text in CHINESE_THICKENER_ALIASES:
        return CHINESE_THICKENER_ALIASES[text], "known"
    if lowered in CHINESE_THICKENER_ALIASES:
        return CHINESE_THICKENER_ALIASES[lowered], "known"
    compact = "".join(ch for ch in lowered if not ch.isspace() and ch not in "_-/")
    if compact in _KNOWN_COMPACT:
        return _KNOWN_COMPACT[compact], "known"
    for token in _LI_AL_COMPACT_TOKENS:
        if token and token in compact:
            return COMPOUND_LI_AL, "compound_li_al"
    if any(marker in text or marker in compact for marker in _COMPOUND_MARKERS):
        return COMPOUND_BLEND, "compound_blend"
    return UNKNOWN_THICKENER, "unknown"


# ---------------------------------------------------------------------------
# Record normalization for package authors (flat columns / JSON features)
# ---------------------------------------------------------------------------

_GRADE_KEYS = (
    "grade_code", "grease_grade_code", "grease_grade", "grade_id", "grade",
    "grade_name", "脂号", "product_grade", "product_code", "candidate_grade",
)
_QUERY_KEYS = ("query_id", "order_line_id", "line_id", "query_no", "替代单号", "查询单号")
_BATCH_KEYS = ("batch_id", "batch", "batch_no", "批次")
_SEQ_KEYS = ("seq_index", "seq", "sequence", "序号")
_TARGET_KEYS = ("target_thickener", "target", "target_thickener_type", "目标稠化剂", "原用稠化剂")
_THICK_KEYS = ("thickener_type", "thickener", "thickener_system", "稠化剂体系", "稠化剂")
_TS_KEYS = ("window_ts", "timestamp_ts", "formula_ts", "生效时间戳", "ts")
_SHARD_KEYS = ("nlgi_shard", "nlgi_grade_label", "consistency_shard", "nlgi", "稠度等级", "nlgi等级")


def _first_mapping_value(raw: Mapping[str, Any], keys: Sequence[str], default: Any = None) -> Any:
    for key in keys:
        if key in raw and raw[key] is not None and str(raw[key]).strip() != "":
            return raw[key]
    return default


def _ensure_features(raw: Dict[str, Any]) -> Dict[str, Any]:
    """Return a record copy with a complete ``features`` mapping.

    Accepts the native ``features`` object (or a JSON string, e.g. from CSV),
    flat ``<feature>`` columns, and ``feature_<name>`` / ``feat_<name>`` prefixes.
    """
    record = dict(raw)
    features = record.get("features")
    if isinstance(features, str):
        text = features.strip()
        try:
            features = json.loads(text) if text else {}
        except json.JSONDecodeError:
            features = {}
    if not isinstance(features, Mapping):
        features = {}
    merged: Dict[str, Any] = dict(features)
    for name in FEATURE_NAMES:
        if name in merged and merged[name] is not None:
            continue
        for key in (name, f"feature_{name}", f"feat_{name}"):
            if key in record and record[key] is not None:
                merged[name] = record[key]
                break
    # Chinese header fallbacks for the physical columns.
    chinese_feature_keys = {
        "dropping_point_c": ("滴点_c", "滴点", "滴点(℃)"),
        "base_oil_visc_40c": ("基础油粘度40", "40℃运动粘度", "粘度40"),
        "base_oil_visc_100c": ("基础油粘度100", "100℃运动粘度", "粘度100"),
        "nlgi_grade": ("nlgi等级数值", "稠度数值"),
        "four_ball_weld_n": ("四球烧结负荷_n", "四球烧结", "烧结负荷"),
        "worked_penetration_dmm": ("工作锥入度_dmm", "锥入度", "工作锥入度"),
        "operating_temp_max_c": ("最高使用温度_c", "使用温度上限", "极温上限"),
        "copper_corrosion_score": ("铜腐蚀等级", "铜片腐蚀"),
    }
    for name, aliases in chinese_feature_keys.items():
        if name in merged and merged[name] is not None:
            continue
        for alias in aliases:
            if alias in record and record[alias] is not None:
                merged[name] = record[alias]
                break
    record["features"] = merged
    return record


def _extract_grade_code(raw: Mapping[str, Any], candidate: Optional[GreaseQueryCandidate] = None) -> str:
    value = _first_mapping_value(raw, _GRADE_KEYS)
    if value is not None:
        return str(value).strip()
    if candidate is not None:
        return candidate.candidate_id
    return str(raw.get("candidate_id") or "UNKNOWN-GRADE").strip()


# ---------------------------------------------------------------------------
# Package loading
# ---------------------------------------------------------------------------


def _parse_json_records_obj(obj: Any) -> List[Dict[str, Any]]:
    if isinstance(obj, list):
        return [dict(item) for item in obj if isinstance(item, Mapping)]
    if isinstance(obj, Mapping):
        for key in ("records", "samples", "candidates", "items", "rows", "readings", "data"):
            value = obj.get(key)
            if isinstance(value, list):
                return [dict(item) for item in value if isinstance(item, Mapping)]
        if isinstance(obj.get("features"), Mapping) or "candidate_id" in obj or "grade_code" in obj:
            return [dict(obj)]
    raise PackageSchemaError("JSON package must contain a records/samples/items list or a single record object")


def _read_jsonl(path: Path) -> List[Dict[str, Any]]:
    records: List[Dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as handle:
        for line_no, line in enumerate(handle, start=1):
            line = line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
            except json.JSONDecodeError as exc:
                raise PackageSchemaError(f"Invalid JSONL in {path} line {line_no}: {exc}") from exc
            if not isinstance(obj, Mapping):
                raise PackageSchemaError(f"JSONL record must be an object: {path} line {line_no}")
            records.append(dict(obj))
    return records


def _read_csv_records(path: Path) -> List[Dict[str, Any]]:
    records: List[Dict[str, Any]] = []
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            if row is None:
                continue
            records.append({(k.strip() if isinstance(k, str) else k): v for k, v in row.items() if k})
    return records


def _read_data_file(path: Path) -> List[Dict[str, Any]]:
    suffix = path.suffix.lower()
    if suffix in {".jsonl", ".ndjson"}:
        return _read_jsonl(path)
    if suffix == ".csv":
        return _read_csv_records(path)
    if suffix == ".json":
        try:
            obj = json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as exc:
            raise PackageSchemaError(f"Invalid JSON file {path}: {exc}") from exc
        return _parse_json_records_obj(obj)
    raise PackageSchemaError(f"Unsupported package data suffix: {path.suffix} ({path})")


def _find_manifest(directory: Path) -> Tuple[Optional[Path], Dict[str, Any]]:
    for name in _MANIFEST_NAMES:
        candidate = directory / name
        if candidate.is_file():
            try:
                data = json.loads(candidate.read_text(encoding="utf-8"))
            except json.JSONDecodeError as exc:
                raise PackageSchemaError(f"Invalid manifest {candidate}: {exc}") from exc
            if not isinstance(data, dict):
                raise PackageSchemaError(f"Manifest must be an object: {candidate}")
            return candidate, data
    return None, {}


def _package_digest(
    order_id: str, policy: PackagePolicy, files: Sequence[PackageFile], records: Sequence[Mapping[str, Any]]
) -> str:
    record_fingerprints = sorted(canonical_json(rec) for rec in records)
    payload = {
        "order_id": order_id,
        "policy": policy.to_dict(),
        "files": [[f.relpath, f.sha256] for f in files],
        "records": record_fingerprints,
    }
    return sha256_text(canonical_json(payload))[:24]


def _build_package(
    source: str,
    source_kind: str,
    order_id: str,
    cutoff_ts: int,
    manifest: Dict[str, Any],
    files: Sequence[PackageFile],
    records: Sequence[Dict[str, Any]],
) -> SamplePackage:
    policy = PackagePolicy.from_mapping(manifest.get("policy") if isinstance(manifest, Mapping) else None)
    clean_records = [_ensure_features(rec) for rec in records]
    digest = _package_digest(order_id, policy, files, clean_records)
    name = str(manifest.get("package_name") or manifest.get("order_name") or Path(source).name if source else order_id)
    return SamplePackage(
        source=source,
        source_kind=source_kind,
        order_id=order_id,
        cutoff_ts=int(cutoff_ts),
        policy=policy,
        manifest=dict(manifest),
        files=tuple(files),
        raw_records=tuple(clean_records),
        package_digest=digest,
        package_name=name,
    )


def _load_directory(path: Path) -> SamplePackage:
    manifest_path, manifest = _find_manifest(path)
    cutoff_ts = int(manifest.get("cutoff_ts") or manifest.get("cutoff") or CUTOFF_TS_DEFAULT)
    order_id = str(manifest.get("order_id") or manifest.get("order_no") or path.name).strip()

    data_files: List[Path] = []
    for candidate in sorted(path.rglob("*"), key=lambda p: str(p.relative_to(path)).lower()):
        if not candidate.is_file() or candidate.suffix.lower() not in _DATA_SUFFIXES:
            continue
        rel_parts = candidate.relative_to(path).parts
        if any(part in _SKIP_DIR_PARTS for part in rel_parts):
            continue
        if candidate.name in _SKIP_FILE_NAMES:
            continue
        if manifest_path is not None and candidate.resolve() == manifest_path.resolve():
            continue
        data_files.append(candidate)

    if not data_files:
        raise PackageNotFoundError(f"No sample data files (.jsonl/.json/.csv) found under package directory: {path}")

    files: List[PackageFile] = []
    records: List[Dict[str, Any]] = []
    for data_path in data_files:
        rel = str(data_path.relative_to(path))
        files.append(PackageFile(relpath=rel, sha256=sha256_file(data_path), size_bytes=data_path.stat().st_size))
        file_records = _read_data_file(data_path)
        default_batch = data_path.stem
        for rec in file_records:
            tagged = dict(rec)
            tagged.setdefault("batch_id", default_batch)
            records.append(tagged)

    if not records:
        raise PackageSchemaError(f"Sample package contains zero records: {path}")
    return _build_package(str(path), "directory", order_id, cutoff_ts, manifest, files, records)


def load_sample_package(source: Any) -> SamplePackage:
    """Load a sample package from a path, file, mapping, or record sequence.

    Accepted inputs:

    * ``str``/``pathlib.Path`` to a package directory or a ``.json/.jsonl/.csv`` file;
    * a :class:`SamplePackage` (returned unchanged);
    * a mapping with ``records``/``items``/``samples`` plus optional
      ``order_id``/``cutoff_ts``/``policy`` (HTTP inline packages);
    * a sequence of record mappings (treated as one inline package).
    """
    if isinstance(source, SamplePackage):
        return source

    if isinstance(source, (list, tuple)):
        records = [dict(item) for item in source if isinstance(item, Mapping)]
        if not records:
            raise PackageSchemaError("Inline sample package requires at least one record")
        inferred_order = str(
            next((r.get("order_id") for r in records if r.get("order_id")), "ORDER-INLINE")
        ).strip()
        inferred_cutoff = int(
            next((r.get("cutoff_ts") for r in records if r.get("cutoff_ts")), CUTOFF_TS_DEFAULT)
        )
        return _build_package(
            "<inline-records>", "inline_records", inferred_order, inferred_cutoff, {}, (), records
        )

    if isinstance(source, Mapping):
        for key in ("records", "items", "samples", "candidates", "rows", "readings"):
            value = source.get(key)
            if isinstance(value, list):
                manifest = {k: v for k, v in source.items() if k != key}
                order_id = str(source.get("order_id") or source.get("order_no") or "ORDER-INLINE").strip()
                cutoff = int(source.get("cutoff_ts") or source.get("cutoff") or CUTOFF_TS_DEFAULT)
                return _build_package(
                    "<inline-mapping>", "inline_mapping", order_id, cutoff, manifest, (),
                    [dict(item) for item in value if isinstance(item, Mapping)],
                )
        if isinstance(source.get("features"), Mapping) or "candidate_id" in source or "grade_code" in source:
            return _build_package(
                "<inline-record>", "inline_records",
                str(source.get("order_id") or "ORDER-INLINE"), CUTOFF_TS_DEFAULT, {}, (), [dict(source)],
            )
        raise PackageSchemaError("Mapping package must contain a records/items list or be a single record")

    if isinstance(source, (str, os.PathLike)):
        path = Path(os.fspath(source))
        if not path.exists():
            raise PackageNotFoundError(f"Sample package path does not exist: {path}")
        if path.is_dir():
            return _load_directory(path)
        suffix = path.suffix.lower()
        if suffix in {".jsonl", ".ndjson"}:
            records = _read_jsonl(path)
            source_kind = "jsonl"
            manifest: Dict[str, Any] = {}
            order_id = path.stem
            cutoff = CUTOFF_TS_DEFAULT
        elif suffix == ".csv":
            records = _read_csv_records(path)
            source_kind = "csv"
            manifest = {}
            order_id = path.stem
            cutoff = CUTOFF_TS_DEFAULT
        elif suffix == ".json":
            obj = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(obj, Mapping) and isinstance(obj.get("manifest"), Mapping):
                manifest = dict(obj["manifest"])
                records = _parse_json_records_obj(obj.get("records") or obj.get("items") or [])
                order_id = str(manifest.get("order_id") or path.stem)
                cutoff = int(manifest.get("cutoff_ts") or CUTOFF_TS_DEFAULT)
                pkg = _build_package(str(path), "json", order_id, cutoff, manifest,
                                     (PackageFile(path.name, sha256_file(path), path.stat().st_size),), records)
                return pkg
            records = _parse_json_records_obj(obj)
            # A bare {"order_id": ..., "cutoff_ts": ..., "policy": ..., "records": [...]}
            # file carries its package metadata at the top level.
            manifest = {
                key: obj[key] for key in ("order_id", "order_no", "cutoff_ts", "cutoff",
                                          "policy", "batch_timeline", "required_grades", "targets")
                if isinstance(obj, Mapping) and key in obj
            }
            order_id = str(manifest.get("order_id") or manifest.get("order_no") or path.stem)
            cutoff = int(manifest.get("cutoff_ts") or manifest.get("cutoff") or CUTOFF_TS_DEFAULT)
            source_kind = "json"
        else:
            raise PackageSchemaError(f"Unsupported package path suffix: {suffix}")
        if not records:
            raise PackageSchemaError(f"Sample package file contains zero records: {path}")
        file_info = (PackageFile(path.name, sha256_file(path), path.stat().st_size),)
        return _build_package(str(path), source_kind, order_id, cutoff, manifest, file_info, records)

    raise PackageSchemaError(f"Unsupported sample package source type: {type(source)!r}")


# ---------------------------------------------------------------------------
# Rule snapshot helper
# ---------------------------------------------------------------------------


def default_rule_snapshot() -> RuleSnapshot:
    """Build the seeded baseline rule without opening a SQLite store."""
    return RuleSnapshot(
        version_id=1,
        rule_tag="nlgi-baseline-v1",
        feature_offsets=dict(DEFAULT_FEATURE_OFFSETS),
        feature_scales=dict(DEFAULT_FEATURE_SCALES),
        thickener_ban_matrix={k: tuple(v) for k, v in DEFAULT_THICKENER_BANS.items()},
        decay_rate=0.96,
        clip_norm=5.0,
        parity_tol=1e-9,
        is_active=True,
        created_at="",
    )


def apply_policy_rule_overrides(rule: RuleSnapshot, overrides: Optional[Mapping[str, Any]]) -> Tuple[RuleSnapshot, str]:
    """Apply package-local scaling overrides on top of the active rule snapshot."""
    if not overrides:
        return rule, f"active-rule-v{rule.version_id}"
    offsets = dict(rule.feature_offsets)
    scales = dict(rule.feature_scales)
    if isinstance(overrides.get("feature_offsets"), Mapping):
        offsets.update({k: float(v) for k, v in overrides["feature_offsets"].items()})
    if isinstance(overrides.get("feature_scales"), Mapping):
        scales.update({k: float(v) for k, v in overrides["feature_scales"].items()})
    # Flat shorthand: {"feature_offsets": {...}} is the documented shape.
    return replace(rule, feature_offsets=offsets, feature_scales=scales), f"package-policy-overrides-v{rule.version_id}"


# ---------------------------------------------------------------------------
# Internal row bundle and grade profile
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _RowBundle:
    raw: Mapping[str, Any]
    cand: GreaseQueryCandidate
    norm: NormalizedCandidate
    query_id: str
    grade_code: str
    target_thickener: str
    thickener_type: str
    batch_id: str


@dataclass(frozen=True)
class _GradeProfile:
    query_id: str
    grade_code: str
    representative_candidate_id: str
    nlgi_shard: str
    thickener_type: str
    target_thickener: str
    row_count: int
    feature_means: Tuple[float, ...]
    slot_means: Tuple[float, ...]
    variances: Tuple[float, ...]
    zero_variance_columns: Tuple[str, ...]
    is_zero_variance: bool
    max_variance: float
    source_batches: Tuple[str, ...]
    seq_min: int
    seq_max: int
    profile_digest: str


def _decimal_column_stats(values: Sequence[float]) -> Tuple[float, float]:
    """Return (mean, population variance) with 50-digit Decimal precision."""
    if not values:
        return 0.0, 0.0
    with localcontext() as ctx:
        ctx.prec = 50
        decimals = [Decimal.from_float(v) for v in values]
        anchor = decimals[0]
        shifted = sum((v - anchor for v in decimals), Decimal(0))
        mean = anchor + shifted / Decimal(len(decimals))
        if len(decimals) >= 2:
            sq = sum(((v - mean) * (v - mean) for v in decimals), Decimal(0))
            variance = float(sq / Decimal(len(decimals)))
        else:
            variance = 0.0
    return float(mean), max(0.0, variance)


def _build_grade_profile(
    query_id: str, grade_code: str, bundles: Sequence[_RowBundle], robust_clip: float = 0.0
) -> _GradeProfile:
    ordered = sorted(bundles, key=lambda b: b.cand.canonical_identity())
    norms = [b.norm for b in ordered]
    dim = len(FEATURE_NAMES)

    feature_means: List[float] = []
    variances: List[float] = []
    zero_cols: List[str] = []
    for col in range(dim):
        values = [
            n.scaled_features[col]
            for n in norms
            if not n.missing_mask[col] and math.isfinite(n.scaled_features[col])
        ]
        mean, var = _decimal_column_stats(values)
        if robust_clip and robust_clip > 0:
            mean = max(-robust_clip, min(robust_clip, mean))
        feature_means.append(mean)
        variances.append(var)
        if len(values) >= 2 and var <= ZERO_VAR_SCALED_EPS:
            zero_cols.append(FEATURE_NAMES[col])

    slot_dim = len(norms[0].masked_slots) if norms else 8
    slot_means: List[float] = []
    for col in range(slot_dim):
        values = [n.masked_slots[col] for n in norms if math.isfinite(n.masked_slots[col])]
        mean, _ = _decimal_column_stats(values)
        slot_means.append(mean)
    if len(slot_means) < 8:
        slot_means.extend([0.0] * (8 - len(slot_means)))

    # A grade is a zero-variance reading bundle when every measurable column is
    # constant across >= 2 rows. The structural ``nlgi_grade`` column is included
    # but is constant for any single-shard grade anyway.
    constant_all = True
    for col in range(dim):
        observed = sum(1 for n in norms if not n.missing_mask[col])
        if observed >= 2 and variances[col] > ZERO_VAR_SCALED_EPS:
            constant_all = False
            break
    is_zero = len(norms) >= 2 and constant_all

    shard_counts = Counter(b.cand.nlgi_shard for b in ordered)
    shard = sorted(shard_counts.items(), key=lambda kv: (-kv[1], kv[0]))[0][0]
    thick_counts = Counter(b.thickener_type for b in ordered)
    thickener = sorted(thick_counts.items(), key=lambda kv: (-kv[1], kv[0]))[0][0]
    target_counts = Counter(b.target_thickener for b in ordered)
    target = sorted(target_counts.items(), key=lambda kv: (-kv[1], kv[0]))[0][0]
    rep_cid = min(b.cand.candidate_id for b in ordered)
    batches = tuple(sorted({b.batch_id for b in ordered}))
    seqs = [b.cand.seq_index for b in ordered]

    digest_payload = canonical_json({
        "q": query_id, "g": grade_code, "n": len(norms),
        "f": [round(v, 12) for v in feature_means],
        "s": [round(v, 12) for v in slot_means],
        "v": [round(v, 12) for v in variances],
    })
    return _GradeProfile(
        query_id=query_id, grade_code=grade_code, representative_candidate_id=rep_cid,
        nlgi_shard=shard, thickener_type=thickener, target_thickener=target,
        row_count=len(norms), feature_means=tuple(feature_means), slot_means=tuple(slot_means[:8]),
        variances=tuple(variances), zero_variance_columns=tuple(zero_cols),
        is_zero_variance=is_zero, max_variance=max(variances, default=0.0),
        source_batches=batches, seq_min=min(seqs, default=0), seq_max=max(seqs, default=0),
        profile_digest=sha256_text(digest_payload)[:16],
    )


def _profile_score(profile: _GradeProfile, weights: Sequence[float]) -> float:
    """Score a grade profile with the exact production candidate scorer."""
    adapter = NormalizedCandidate(
        query_id=profile.query_id,
        candidate_id=profile.representative_candidate_id,
        nlgi_shard=profile.nlgi_shard,
        seq_index=0,
        batch_id="grade-profile",
        rule_version_id=1,
        target_thickener=profile.target_thickener,
        thickener_type=profile.thickener_type,
        relevance_tier=0,
        scaled_features=profile.feature_means,
        masked_slots=profile.slot_means,
        missing_mask=(False,) * len(FEATURE_NAMES),
        is_active=True,
        is_padded=False,
        mix_banned=False,
        future_excluded=False,
        ban_reason="",
    )
    return score_candidate(adapter, weights)


def _filled_profile(
    own: _GradeProfile, pool_means: Sequence[float], pool_slots: Sequence[float],
    own_weight: int, borrow_weight: int,
) -> Tuple[Tuple[float, ...], Tuple[float, ...]]:
    """Shrink the sparse own profile toward the adjudicated neighbor pool."""
    denom = float(own_weight + borrow_weight)
    features = tuple(
        (own_weight * own.feature_means[d] + borrow_weight * float(pool_means[d])) / denom
        for d in range(len(FEATURE_NAMES))
    )
    slots = tuple(
        (own_weight * own.slot_means[d] + borrow_weight * float(pool_slots[d])) / denom
        for d in range(8)
    )
    return features, slots


# ---------------------------------------------------------------------------
# Board construction
# ---------------------------------------------------------------------------


@dataclass
class _BuiltBoard:
    report_kwargs: Dict[str, Any]
    board_digest: str
    reports_by_query: Dict[str, QueryBoard]
    health_by_key: Dict[Tuple[str, str], GradeHealth]
    score_maps: Dict[Tuple[str, str], float]


def _timeline_gaps(present_batches: Sequence[str], timeline: Sequence[str]) -> Tuple[str, ...]:
    """Return timeline batches the grade never appears in.

    Reports both intra-span holes (a batch missing between two observed
    batches, i.e. the adjacent-batch 跳号 signal) and leading absence (the
    scarce grade first shows up in a later adjacent batch). Trailing absence is
    not treated as a gap because the package cutoff ends the timeline.
    """
    if not timeline:
        return ()
    present = set(present_batches)
    present_indexes = [i for i, batch in enumerate(timeline) if batch in present]
    if not present_indexes:
        return tuple(timeline)
    first = min(present_indexes)
    return tuple(timeline[i] for i in range(0, max(present_indexes) + 1) if timeline[i] not in present)


def _all_batch_timeline(package: SamplePackage) -> Tuple[str, ...]:
    declared = package.manifest.get("batch_timeline")
    if isinstance(declared, list) and declared:
        return tuple(str(b) for b in declared)
    # Only batches whose readings are inside the cutoff window define the
    # adjacent-batch timeline; future leakage batches must not create gaps.
    batches = {
        str(rec.get("batch_id") or "")
        for rec in package.raw_records
        if rec.get("batch_id") and int(rec.get("window_ts", 0) or 0) <= package.cutoff_ts
    }
    return tuple(sorted(batches))


def _required_grade_groups(package: SamplePackage) -> List[Dict[str, Any]]:
    """Manifest-declared required grades that may have zero sample rows."""
    out: List[Dict[str, Any]] = []
    for key in ("required_grades", "target_grades", "required"):
        value = package.manifest.get(key)
        if isinstance(value, list):
            for item in value:
                if isinstance(item, str):
                    out.append({"grade_code": item})
                elif isinstance(item, Mapping):
                    out.append(dict(item))
    targets = package.manifest.get("targets")
    if isinstance(targets, list):
        for item in targets:
            if isinstance(item, str):
                out.append({"grade_code": item})
            elif isinstance(item, Mapping):
                out.append(dict(item))
    return out


def build_order_board(
    package: SamplePackage,
    rule: Optional[RuleSnapshot] = None,
    policy: Optional[PackagePolicy | Mapping[str, Any]] = None,
    weights: Sequence[float] = DEFAULT_INIT_WEIGHTS,
    enable_borrow: bool = True,
    cutoff_ts: Optional[int] = None,
) -> OrderBoardReport:
    """Build the deterministic whole-order substitute board for a loaded package."""
    if not isinstance(package, SamplePackage):
        package = load_sample_package(package)
    if policy is None:
        pol = package.policy
    elif isinstance(policy, PackagePolicy):
        pol = policy
    else:
        pol = PackagePolicy.from_mapping(policy)
    active_rule = rule if rule is not None else default_rule_snapshot()
    active_rule, scaling_profile = apply_policy_rule_overrides(active_rule, pol.rule_overrides)
    cutoff = int(cutoff_ts if cutoff_ts is not None else package.cutoff_ts)
    weight_tuple = tuple(float(w) for w in weights)

    quarantine: List[QuarantineRecord] = []
    counts: Counter[str] = Counter()
    groups: Dict[Tuple[str, str], List[_RowBundle]] = defaultdict(list)

    for raw in package.raw_records:
        counts["received"] += 1
        qid = str(_first_mapping_value(raw, _QUERY_KEYS, package.order_id) or package.order_id).strip()
        grade_code = _extract_grade_code(raw)
        batch_id = str(_first_mapping_value(raw, _BATCH_KEYS, "batch-default") or "batch-default")
        seq_index = int(_first_mapping_value(raw, _SEQ_KEYS, 0) or 0)
        c_label, c_category = classify_thickener(_first_mapping_value(raw, _THICK_KEYS))
        t_raw = _first_mapping_value(raw, _TARGET_KEYS)
        t_label, t_category = classify_thickener(t_raw)

        def _q(reason: str, detail: str = "", thickener: str = c_label) -> None:
            quarantine.append(QuarantineRecord(
                reason=reason, query_id=qid, grade_code=grade_code,
                candidate_id=str(raw.get("candidate_id") or grade_code),
                nlgi_shard=str(raw.get("nlgi_shard") or "NLGI-2"),
                thickener_type=thickener, batch_id=batch_id, seq_index=seq_index, detail=detail,
            ))

        if c_category == "compound_li_al":
            counts["compound_li_al_rows"] += 1
            _q(REASON_COMPOUND_LI_AL, "lithium-aluminum blend / 锂铝复配 is never a candidate")
            continue
        if c_category == "compound_blend":
            counts["compound_blend_rows"] += 1
            _q(REASON_COMPOUND_BLEND, "compound thickener blend is never a candidate")
            continue
        if c_category == "unknown":
            counts["unknown_thickener_rows"] += 1
            _q(REASON_UNKNOWN_THICKENER, f"unrecognized thickener label: {raw.get('thickener_type')!r}")
            continue

        target = t_label if t_category == "known" else pol.default_target_thickener
        cleaned = dict(raw)
        cleaned["thickener_type"] = c_label
        cleaned["target_thickener"] = target
        try:
            cand = parse_candidate_dict(cleaned, default_batch_id=batch_id)
        except BatchValidationError as exc:
            counts["schema_error_rows"] += 1
            if pol.strict_records:
                raise PackageSchemaError(f"Record for grade {grade_code} failed validation: {exc}") from exc
            _q(REASON_SCHEMA, str(exc))
            continue

        if cand.window_ts > cutoff:
            counts["future_rows"] += 1
            _q(REASON_FUTURE_WINDOW, f"window_ts {cand.window_ts} > cutoff {cutoff}")
            continue
        if cand.is_padded:
            counts["padded_rows"] += 1
            _q(REASON_PADDED, "padding slot carries zero contribution")
            continue
        if cand.is_retracted:
            counts["retracted_rows"] += 1
            _q(REASON_RETRACTED, "late batch record retracted")
            continue

        norm = normalize_candidate(cand, active_rule, cutoff)
        if norm.mix_banned:
            counts["banned_mix_rows"] += 1
            _q(REASON_BANNED_MIX, norm.ban_reason or "thickener mixing ban", thickener=cand.thickener_type)
            continue

        extreme = any(
            (not norm.missing_mask[col]) and math.isfinite(norm.scaled_features[col])
            and abs(norm.scaled_features[col]) > pol.extreme_scale_threshold
            for col in range(len(FEATURE_NAMES))
        )
        if extreme:
            counts["extreme_offset_rows"] += 1
            _q(REASON_EXTREME_OFFSET,
               f"scaled magnitude exceeds {pol.extreme_scale_threshold:g}; reading isolated from profiles")
            continue

        counts["row_gate_eligible"] += 1
        groups[(qid, grade_code)].append(_RowBundle(
            raw=raw, cand=cand, norm=norm, query_id=qid, grade_code=grade_code,
            target_thickener=target, thickener_type=cand.thickener_type, batch_id=cand.batch_id,
        ))

    # Manifest-declared required grades with no rows become empty groups.
    for req in _required_grade_groups(package):
        qid = str(req.get("query_id") or package.order_id).strip()
        grade_code = str(req.get("grade_code") or req.get("grade") or "").strip()
        if not grade_code:
            continue
        groups.setdefault((qid, grade_code), [])

    timeline = _all_batch_timeline(package)

    # Build profiles for every observed / required grade.
    profiles: Dict[Tuple[str, str], _GradeProfile] = {}
    for key, bundles in groups.items():
        qid, grade_code = key
        if not bundles:
            continue
        profiles[key] = _build_grade_profile(qid, grade_code, bundles, pol.robust_score_clip)

    # Healthy grade pools per (query, shard): equal-weight mean of healthy
    # grade profiles so high-sample grades do not dominate the neighbor tier.
    healthy_keys: List[Tuple[str, str]] = []
    health_by_key: Dict[Tuple[str, str], GradeHealth] = {}
    own_score_map: Dict[Tuple[str, str], float] = {}
    for key in sorted(profiles):
        profile = profiles[key]
        own_score = _profile_score(profile, weight_tuple)
        own_score_map[key] = own_score
        gaps = _timeline_gaps(profile.source_batches, timeline)
        if profile.is_zero_variance:
            status = STATUS_ZERO_VAR
            counts["zero_variance_grades"] += 1
            counts["zero_variance_rows"] += profile.row_count
            quarantine.append(QuarantineRecord(
                reason=REASON_ZERO_VARIANCE, query_id=key[0], grade_code=key[1],
                candidate_id=profile.representative_candidate_id, nlgi_shard=profile.nlgi_shard,
                thickener_type=profile.thickener_type, batch_id=",".join(profile.source_batches),
                seq_index=profile.seq_min,
                detail=f"constant readings across {profile.row_count} rows; columns={list(profile.zero_variance_columns)}",
            ))
        elif profile.row_count >= pol.min_direct_samples:
            status = STATUS_HEALTHY
            counts["healthy_grades"] += 1
            healthy_keys.append(key)
        else:
            status = "SCARCE_PENDING"
            counts["scarce_grades"] += 1
        health_by_key[key] = GradeHealth(
            query_id=key[0], grade_code=key[1],
            representative_candidate_id=profile.representative_candidate_id,
            nlgi_shard=profile.nlgi_shard, thickener_type=profile.thickener_type,
            target_thickener=profile.target_thickener,
            received_rows=profile.row_count, eligible_rows=profile.row_count, status=status,
            zero_variance_columns=profile.zero_variance_columns, max_scaled_variance=profile.max_variance,
            source_batches=profile.source_batches, batch_gaps=gaps,
            seq_min=profile.seq_min, seq_max=profile.seq_max,
        )

    # Empty required groups -> NO_SAMPLE health.
    for key, bundles in groups.items():
        if not bundles and key not in health_by_key:
            qid, grade_code = key
            counts["no_sample_grades"] += 1
            health_by_key[key] = GradeHealth(
                query_id=qid, grade_code=grade_code, representative_candidate_id="",
                nlgi_shard=str(next((r.get("nlgi_shard") for r in package.raw_records
                                    if _extract_grade_code(r) == grade_code), "NLGI-2")),
                thickener_type=pol.default_target_thickener, target_thickener=pol.default_target_thickener,
                received_rows=0, eligible_rows=0, status=STATUS_NO_SAMPLE,
            )

    # Neighbor shard pools built ONLY from healthy, non-excluded grades.
    pools: Dict[Tuple[str, str], Dict[str, Any]] = {}
    pool_source_grades: Dict[Tuple[str, str], List[str]] = defaultdict(list)
    for key in healthy_keys:
        profile = profiles[key]
        pool_key = (key[0], profile.nlgi_shard)
        pool = pools.setdefault(pool_key, {
            "features": [Decimal(0) for _ in range(len(FEATURE_NAMES))],
            "slots": [Decimal(0) for _ in range(8)], "grade_count": 0, "row_count": 0,
            "grades": [], "digest_parts": [],
        })
        for d in range(len(FEATURE_NAMES)):
            pool["features"][d] += Decimal.from_float(profile.feature_means[d])
        for d in range(8):
            pool["slots"][d] += Decimal.from_float(profile.slot_means[d])
        pool["grade_count"] += 1
        pool["row_count"] += profile.row_count
        pool["grades"].append(key[1])
        pool["digest_parts"].append(profile.profile_digest)
        pool_source_grades[pool_key].append(key[1])

    pool_means: Dict[Tuple[str, str], Tuple[Tuple[float, ...], Tuple[float, ...], str]] = {}
    for pool_key, pool in pools.items():
        gc = pool["grade_count"]
        f_means = tuple(float(v / Decimal(gc)) for v in pool["features"])
        s_means = tuple(float(v / Decimal(gc)) for v in pool["slots"])
        digest = sha256_text(canonical_json({"g": sorted(pool["grades"]), "f": [round(x, 12) for x in f_means]}))[:16]
        pool_means[pool_key] = (f_means, s_means, digest)

    # Adjudicate fill for every scarce / empty grade and assemble entries.
    entries_by_query: Dict[str, List[BoardEntry]] = defaultdict(list)
    fill_decisions: Dict[Tuple[str, str], FillDecision] = {}
    borrowed_grade_codes: List[str] = []
    selected_source_shards: List[str] = []
    considered_shards: List[str] = []
    source_grade_codes: List[str] = []
    all_queries = sorted({key[0] for key in health_by_key})

    def _neighbor_pools(qid: str, shard: str) -> Tuple[List[BorrowSource], Tuple[float, ...], Tuple[float, ...]]:
        idx = SHARD_INDEX.get(shard, 2)
        chosen_hop: Optional[int] = None
        chosen_shards: List[str] = []
        for hop in range(1, pol.adjacent_radius + 1):
            hop_shards = [NLGI_SHARDS[j] for j in (idx - hop, idx + hop) if 0 <= j < len(NLGI_SHARDS)]
            for sh in hop_shards:
                if sh not in considered_shards:
                    considered_shards.append(sh)
            available = [sh for sh in hop_shards if (qid, sh) in pool_means]
            if available and chosen_hop is None:
                chosen_hop = hop
                chosen_shards = available
                break
        if not chosen_shards:
            return [], (0.0,) * len(FEATURE_NAMES), (0.0,) * 8
        sources: List[BorrowSource] = []
        f_acc = [0.0] * len(FEATURE_NAMES)
        s_acc = [0.0] * 8
        for sh in chosen_shards:
            f_means, s_means, digest = pool_means[(qid, sh)]
            pool = pools[(qid, sh)]
            hop = abs(SHARD_INDEX[sh] - idx)
            sources.append(BorrowSource(
                shard=sh, hop=hop, grade_codes=tuple(sorted(pool["grades"])),
                grade_count=pool["grade_count"], row_count=pool["row_count"], profile_digest=digest,
            ))
            for d in range(len(FEATURE_NAMES)):
                f_acc[d] += f_means[d]
            for d in range(8):
                s_acc[d] += s_means[d]
            if sh not in selected_source_shards:
                selected_source_shards.append(sh)
            for gc in pool["grades"]:
                if gc not in source_grade_codes:
                    source_grade_codes.append(gc)
        k = len(chosen_shards)
        return sources, tuple(v / k for v in f_acc), tuple(v / k for v in s_acc)

    for qid in all_queries:
        query_target = pol.default_target_thickener
        for key in sorted(k for k in health_by_key if k[0] == qid):
            _, grade_code = key
            health = health_by_key[key]
            profile = profiles.get(key)
            if health.status == STATUS_ZERO_VAR:
                continue

            if health.status == STATUS_HEALTHY and profile is not None:
                score = own_score_map[key]
                entry = BoardEntry(
                    rank=0, query_id=qid, grade_code=grade_code,
                    candidate_id=profile.representative_candidate_id, nlgi_shard=profile.nlgi_shard,
                    thickener_type=profile.thickener_type, target_thickener=profile.target_thickener,
                    score=round(score, 10), score_basis=PROVENANCE_DIRECT,
                    sample_count=profile.row_count, eligible_rows=profile.row_count,
                    health_status=STATUS_HEALTHY, provenance=PROVENANCE_DIRECT,
                )
                entries_by_query[qid].append(entry)
                continue

            # Scarce (1..min-1 rows) or manifest-declared with zero rows.
            if not enable_borrow:
                if profile is not None:
                    score = own_score_map[key]
                    entry = BoardEntry(
                        rank=0, query_id=qid, grade_code=grade_code,
                        candidate_id=profile.representative_candidate_id, nlgi_shard=profile.nlgi_shard,
                        thickener_type=profile.thickener_type, target_thickener=profile.target_thickener,
                        score=round(score, 10), score_basis=PROVENANCE_DIRECT,
                        sample_count=profile.row_count, eligible_rows=profile.row_count,
                        health_status="SCARCE_DIRECT_ONLY", provenance=PROVENANCE_DIRECT,
                    )
                    entries_by_query[qid].append(entry)
                continue

            shard = health.nlgi_shard or (profile.nlgi_shard if profile else "NLGI-2")
            sources, borrow_f, borrow_s = _neighbor_pools(qid, shard)
            own_n = profile.row_count if profile is not None else 0
            if not sources:
                decision = FillDecision(
                    query_id=qid, grade_code=grade_code, nlgi_shard=shard, status=STATUS_UNFILLED,
                    own_eligible_rows=own_n, min_direct_samples=pol.min_direct_samples,
                    radius=pol.adjacent_radius, selected=False, sources=(),
                    own_weight=own_n, borrow_weight=pol.borrow_strength,
                    formula="", detail="no qualified healthy adjacent shard pool within radius",
                )
                fill_decisions[key] = decision
                health_by_key[key] = replace(health, status=STATUS_UNFILLED, fill=decision)
                counts["unfilled_grades"] += 1
                quarantine.append(QuarantineRecord(
                    reason=REASON_UNFILLED, query_id=qid, grade_code=grade_code,
                    candidate_id=profile.representative_candidate_id if profile else "",
                    nlgi_shard=shard, thickener_type=health.thickener_type,
                    batch_id="", seq_index=0,
                    detail=f"scarce grade with {own_n} direct rows and no safe adjacent pool",
                ))
                continue

            if profile is not None:
                filled_f, filled_s = _filled_profile(
                    profile, borrow_f, borrow_s, own_weight=own_n, borrow_weight=pol.borrow_strength,
                )
                filled_profile = _GradeProfile(
                    query_id=profile.query_id, grade_code=profile.grade_code,
                    representative_candidate_id=profile.representative_candidate_id,
                    nlgi_shard=profile.nlgi_shard, thickener_type=profile.thickener_type,
                    target_thickener=profile.target_thickener, row_count=profile.row_count,
                    feature_means=filled_f, slot_means=filled_s, variances=profile.variances,
                    zero_variance_columns=profile.zero_variance_columns,
                    is_zero_variance=False, max_variance=profile.max_variance,
                    source_batches=profile.source_batches, seq_min=profile.seq_min, seq_max=profile.seq_max,
                    profile_digest=profile.profile_digest,
                )
                score = _profile_score(filled_profile, weight_tuple)
                rep_cid = profile.representative_candidate_id
                thickener = profile.thickener_type
                target_thick = profile.target_thickener
                sample_count = profile.row_count
            else:
                # Manifest-required grade with zero own readings: pure borrow.
                zero_profile = _GradeProfile(
                    query_id=qid, grade_code=grade_code, representative_candidate_id="",
                    nlgi_shard=shard, thickener_type=pol.default_target_thickener,
                    target_thickener=pol.default_target_thickener, row_count=0,
                    feature_means=borrow_f, slot_means=borrow_s, variances=(),
                    zero_variance_columns=(), is_zero_variance=False, max_variance=0.0,
                    source_batches=(), seq_min=0, seq_max=0, profile_digest="borrow-only",
                )
                score = _profile_score(zero_profile, weight_tuple)
                rep_cid = ""
                thickener = pol.default_target_thickener
                target_thick = pol.default_target_thickener
                sample_count = 0

            formula = (f"score_profile(({own_n}*own_mean + {pol.borrow_strength}*adjacent_pool_mean)"
                       f"/({own_n}+{pol.borrow_strength}))")
            decision = FillDecision(
                query_id=qid, grade_code=grade_code, nlgi_shard=shard, status=STATUS_FILLED,
                own_eligible_rows=own_n, min_direct_samples=pol.min_direct_samples,
                radius=pol.adjacent_radius, selected=True, sources=tuple(sources),
                own_weight=own_n, borrow_weight=pol.borrow_strength, formula=formula,
                detail="adjacent NLGI pool shrinkage fill under isolation boundary",
            )
            fill_decisions[key] = decision
            health_by_key[key] = replace(health, status=STATUS_FILLED, fill=decision)
            borrowed_grade_codes.append(grade_code)
            counts["filled_grades"] += 1
            entries_by_query[qid].append(BoardEntry(
                rank=0, query_id=qid, grade_code=grade_code, candidate_id=rep_cid,
                nlgi_shard=shard, thickener_type=thickener, target_thickener=target_thick,
                score=round(score, 10), score_basis=PROVENANCE_BORROW,
                sample_count=sample_count, eligible_rows=own_n,
                health_status=STATUS_FILLED, provenance=PROVENANCE_BORROW,
                borrow_sources=tuple(sources),
            ))

    # Assign contiguous ranks per query (this is the anti-跳号 guarantee).
    query_boards: List[QueryBoard] = []
    board_order = tuple(sorted(entries_by_query))
    total_entries = 0
    for qid in board_order:
        entries = sorted(entries_by_query[qid], key=lambda e: (-e.score, e.grade_code, e.candidate_id))
        if pol.top_k and pol.top_k > 0:
            entries = entries[: pol.top_k]
        ranked = [
            replace(entry, rank=rank_idx + 1)
            for rank_idx, entry in enumerate(entries)
        ]
        target_thick = ranked[0].target_thickener if ranked else pol.default_target_thickener
        qb = QueryBoard(query_id=qid, target_thickener=target_thick, entries=tuple(ranked))
        query_boards.append(qb)
        total_entries += len(ranked)
        counts["board_entries"] = counts.get("board_entries", 0) + len(ranked)
    counts["board_queries"] = len(query_boards)

    # Attach fill decisions to health records (health_by_key was replaced for
    # scarce grades; healthy/zero records stay as built).
    grade_health = tuple(health_by_key[key] for key in sorted(health_by_key))

    # Alignment: every HEALTHY board score must equal its own direct profile
    # score computed by the identical scorer (fill never touches healthy rows).
    mismatches: List[Dict[str, Any]] = []
    compared: List[str] = []
    max_delta = 0.0
    for qb in query_boards:
        for entry in qb.entries:
            if entry.health_status != STATUS_HEALTHY:
                continue
            key = (entry.query_id, entry.grade_code)
            direct_score = own_score_map.get(key)
            if direct_score is None:
                continue
            delta = abs(entry.score - round(direct_score, 10))
            max_delta = max(max_delta, delta)
            compared.append(entry.grade_code)
            if delta > 1e-12:
                mismatches.append({"query_id": entry.query_id, "grade_code": entry.grade_code,
                                   "board_score": entry.score, "direct_score": round(direct_score, 10),
                                   "delta": delta})
    alignment = AlignmentReport(
        checked_grade_count=len(compared), max_score_delta=max_delta,
        exact_match=not mismatches, compared_grades=tuple(sorted(compared)), mismatches=tuple(mismatches),
    )

    zero_grade_codes = tuple(sorted(
        h.grade_code for h in grade_health if h.status == STATUS_ZERO_VAR
    ))
    isolation = IsolationBoundary(
        radius=pol.adjacent_radius,
        considered_shards=tuple(dict.fromkeys(considered_shards)),
        allowed_source_shards=tuple(dict.fromkeys(
            sh for sh in considered_shards if sh in SHARD_INDEX
        )),
        selected_source_shards=tuple(dict.fromkeys(selected_source_shards)),
        source_grade_codes=tuple(dict.fromkeys(source_grade_codes)),
        borrowed_grade_codes=tuple(borrowed_grade_codes),
        compound_rows_blocked=int(counts.get("compound_li_al_rows", 0) + counts.get("compound_blend_rows", 0)),
        banned_rows_blocked=int(counts.get("banned_mix_rows", 0)),
        extreme_offset_rows_isolated=int(counts.get("extreme_offset_rows", 0)),
        zero_variance_grades=zero_grade_codes,
        direct_profiles_untouched=True,
        note=("Borrowed adjacent-shard pool profiles are used only as shrinkage "
              "evidence for SCARCE grades; healthy direct profiles and the board "
              "ledger aggregates are never merged with borrowed data."),
    )

    batch_gap_diagnostics = tuple(
        {"query_id": h.query_id, "grade_code": h.grade_code,
         "source_batches": list(h.source_batches), "missing_batches": list(h.batch_gaps)}
        for h in grade_health if h.batch_gaps
    )

    quarantine_sorted = tuple(sorted(
        quarantine, key=lambda q: (q.reason, q.query_id, q.grade_code, q.seq_index, q.candidate_id)
    ))
    counts["quarantine_total"] = len(quarantine_sorted)

    board_digest = _board_digest(package.order_id, pol, active_rule.version_id, weight_tuple, query_boards, grade_health)

    report = OrderBoardReport(
        order_id=package.order_id,
        package_source=package.source,
        source_kind=package.source_kind,
        package_digest=package.package_digest,
        board_digest=board_digest,
        rule_version_id=active_rule.version_id,
        scaling_profile=scaling_profile,
        weights=weight_tuple,
        policy=pol,
        counts=dict(counts),
        board_order=board_order,
        boards=tuple(query_boards),
        grade_health=grade_health,
        quarantine=quarantine_sorted,
        isolation=isolation,
        alignment=alignment,
        batch_gap_diagnostics=batch_gap_diagnostics,
    )
    return report


def build_direct_order_board(
    package: SamplePackage,
    rule: Optional[RuleSnapshot] = None,
    policy: Optional[PackagePolicy | Mapping[str, Any]] = None,
    weights: Sequence[float] = DEFAULT_INIT_WEIGHTS,
    cutoff_ts: Optional[int] = None,
) -> OrderBoardReport:
    """Run the whole-order board with borrowing disabled (the direct baseline)."""
    return build_order_board(
        package, rule=rule, policy=policy, weights=weights,
        enable_borrow=False, cutoff_ts=cutoff_ts,
    )


def _board_digest(
    order_id: str, policy: PackagePolicy, rule_version_id: int, weights: Sequence[float],
    boards: Sequence[QueryBoard], health: Sequence[GradeHealth],
) -> str:
    payload = {
        "order_id": order_id,
        "policy": policy.to_dict(),
        "rule_version_id": rule_version_id,
        "weights": [round(float(w), 10) for w in weights],
        "boards": [
            {
                "query_id": qb.query_id,
                "entries": [
                    {"rank": e.rank, "grade_code": e.grade_code, "score": e.score,
                     "basis": e.score_basis, "provenance": e.provenance}
                    for e in qb.entries
                ],
            }
            for qb in boards
        ],
        "health": [(h.query_id, h.grade_code, h.status, h.eligible_rows) for h in health],
    }
    return sha256_text(canonical_json(payload))[:24]


# ---------------------------------------------------------------------------
# Performance budget measurement
# ---------------------------------------------------------------------------


def _measure_call(fn: Callable[[], Any]) -> Tuple[Any, float, float]:
    """Time a call and capture tracemalloc peak KiB for exactly that call."""
    tracemalloc.start(2)
    started = time.perf_counter()
    result = fn()
    elapsed_ms = (time.perf_counter() - started) * 1000.0
    _, peak_bytes = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    return result, max(0.001, elapsed_ms), peak_bytes / 1024.0


def measure_board_budget(
    package: SamplePackage,
    rule: Optional[RuleSnapshot] = None,
    policy: Optional[PackagePolicy | Mapping[str, Any]] = None,
    weights: Sequence[float] = DEFAULT_INIT_WEIGHTS,
    cutoff_ts: Optional[int] = None,
    multiplier: float = BOARD_BUDGET_MULTIPLIER,
) -> Tuple[OrderBoardReport, PerfBudget]:
    """Run mixed (fill-adjudicated) and direct baselines and compare budgets."""
    mixed, mixed_ms, mixed_kib = _measure_call(
        lambda: build_order_board(package, rule=rule, policy=policy, weights=weights,
                                 enable_borrow=True, cutoff_ts=cutoff_ts)
    )
    direct, direct_ms, direct_kib = _measure_call(
        lambda: build_direct_order_board(package, rule=rule, policy=policy, weights=weights,
                                        cutoff_ts=cutoff_ts)
    )
    time_ratio = mixed_ms / max(0.001, direct_ms)
    mem_ratio = mixed_kib / max(0.001, direct_kib)
    budget = PerfBudget(
        mixed_elapsed_ms=mixed_ms, mixed_peak_memory_kib=mixed_kib,
        direct_elapsed_ms=direct_ms, direct_peak_memory_kib=direct_kib,
        time_ratio=time_ratio, memory_ratio=mem_ratio,
        budget_multiplier=multiplier,
        within_budget=time_ratio <= multiplier and mem_ratio <= multiplier,
    )
    return mixed, budget


# ---------------------------------------------------------------------------
# Atomic board artifacts and concurrency-safe publication
# ---------------------------------------------------------------------------

_PATH_LOCKS_GUARD = threading.Lock()
_PATH_LOCKS: Dict[str, threading.RLock] = {}


def _path_lock(key: str) -> threading.RLock:
    with _PATH_LOCKS_GUARD:
        lock = _PATH_LOCKS.get(key)
        if lock is None:
            lock = threading.RLock()
            _PATH_LOCKS[key] = lock
        return lock


def _atomic_write_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, path)
    except BaseException:
        try:
            tmp_path.unlink()
        except OSError:
            pass
        raise


def _board_csv_bytes(report_dict: Mapping[str, Any]) -> bytes:
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow([
        "order_id", "query_id", "rank", "grade_code", "candidate_id", "nlgi_shard",
        "thickener_type", "target_thickener", "score", "score_basis", "provenance",
        "health_status", "sample_count", "eligible_rows", "borrow_sources",
    ])
    for board in report_dict.get("boards", []):
        for entry in board.get("entries", []):
            sources = ";".join(f"{s['shard']}@hop{s['hop']}" for s in entry.get("borrow_sources", []))
            writer.writerow([
                report_dict.get("order_id", ""), entry.get("query_id", board.get("query_id", "")),
                entry.get("rank", ""), entry.get("grade_code", ""), entry.get("candidate_id", ""),
                entry.get("nlgi_shard", ""), entry.get("thickener_type", ""),
                entry.get("target_thickener", ""), entry.get("score", ""),
                entry.get("score_basis", ""), entry.get("provenance", ""),
                entry.get("health_status", ""), entry.get("sample_count", ""),
                entry.get("eligible_rows", ""), sources,
            ])
    return buffer.getvalue().encode("utf-8")


def write_board_outputs(
    report: OrderBoardReport,
    output_path: str | Path,
    write_csv: bool = True,
) -> Tuple[str, str, str]:
    """Atomically write the JSON board (+ CSV companion + immutable digest copy).

    Returns ``(json_path, csv_path, versioned_json_path)``.
    """
    out_path = Path(output_path)
    if out_path.suffix.lower() not in {".json", ".txt"}:
        out_path = out_path.with_suffix(".json")
    payload = report.to_dict()
    json_bytes = (json.dumps(payload, ensure_ascii=False, indent=2, allow_nan=False) + "\n").encode("utf-8")

    lock_key = str(out_path.parent.resolve())
    with _path_lock(lock_key):
        lock_handle = None
        lock_file = out_path.parent / ".grease-board-publish.lock"
        try:
            import fcntl

            lock_handle = lock_file.open("a+")
            fcntl.flock(lock_handle.fileno(), fcntl.LOCK_EX)
        except (ImportError, OSError):
            lock_handle = None
        try:
            _atomic_write_bytes(out_path, json_bytes)
            csv_path = ""
            if write_csv:
                csv_target = out_path.with_suffix(".csv")
                _atomic_write_bytes(csv_target, _board_csv_bytes(payload))
                csv_path = str(csv_target)
            version_dir = out_path.parent / "board_versions"
            versioned = version_dir / f"{report.order_id}-{report.board_digest}.json"
            _atomic_write_bytes(versioned, json_bytes)
            return str(out_path), csv_path, str(versioned)
        finally:
            if lock_handle is not None:
                try:
                    import fcntl

                    fcntl.flock(lock_handle.fileno(), fcntl.LOCK_UN)
                except OSError:
                    pass
                lock_handle.close()


# ---------------------------------------------------------------------------
# End-to-end orchestration
# ---------------------------------------------------------------------------


def run_sample_package(
    package: Any,
    output_path: Optional[str | Path] = None,
    *,
    db_path: str | Path = ":memory:",
    store: Optional[RuleLedgerStore] = None,
    policy: Optional[PackagePolicy | Mapping[str, Any]] = None,
    order_id: Optional[str] = None,
    cutoff_ts: Optional[int] = None,
    weights: Sequence[float] = DEFAULT_INIT_WEIGHTS,
    top_k: Optional[int] = None,
    measure_perf: bool = False,
    write_csv: bool = True,
    publish: bool = True,
    strict: Optional[bool] = None,
) -> OrderBoardReport:
    """Load a sample package, adjudicate fills, build and publish the board.

    Concurrency contract: rerunning the same package (same content digest) with
    the same ``db_path`` derives the same ``commit_key``; the SQLite primary key
    makes the ledger write idempotent and the atomic file replace leaves a
    valid board. Concurrent callers receive ``publication.replayed=True`` for
    all but the first ledger insertion.

    ``measure_perf=True`` additionally runs the direct whole-order baseline and
    attaches a :class:`PerfBudget` (the CLI ``run`` command enables this by
    default); library callers timing the delivered path keep the lean single
    build by default.
    """
    pkg = load_sample_package(package)
    if policy is None:
        pol = pkg.policy
    elif isinstance(policy, PackagePolicy):
        pol = policy
    else:
        pol = PackagePolicy.from_mapping(policy)
    if strict is not None and strict != pol.strict_records:
        pol = replace(pol, strict_records=bool(strict))
    if top_k is not None:
        pol = replace(pol, top_k=int(top_k))
    if order_id:
        pkg = replace(pkg, order_id=str(order_id).strip())

    own_store = store is None
    ledger = store if store is not None else RuleLedgerStore(db_path)
    try:
        active_rule = ledger.get_active_rule()
        if measure_perf:
            report, budget = measure_board_budget(
                pkg, rule=active_rule, policy=pol, weights=weights, cutoff_ts=cutoff_ts
            )
            report = replace(report, perf=budget)
        else:
            report = build_order_board(
                pkg, rule=active_rule, policy=pol, weights=weights,
                enable_borrow=True, cutoff_ts=cutoff_ts,
            )

        publication: Optional[PublicationInfo] = None
        if publish:
            commit_key = f"board-ck:{report.order_id}:{report.board_digest[:16]}"
            batch_id = f"board-batch:{report.order_id}:{report.board_digest[:12]}"
            entry_count = sum(len(qb.entries) for qb in report.boards)
            weight_sum = sum(e.score for qb in report.boards for e in qb.entries)

            # Resolve artifact paths before the ledger write so the publication
            # receipt can point at the board that is about to be atomically
            # published, and so the written board JSON carries its receipt.
            board_path = ""
            csv_path = ""
            versioned_path = ""
            if output_path is not None:
                out_path = Path(output_path)
                if out_path.suffix.lower() not in {".json", ".txt"}:
                    out_path = out_path.with_suffix(".json")
                board_path = str(out_path)
                if write_csv:
                    csv_path = str(out_path.with_suffix(".csv"))
                versioned_path = str(
                    out_path.parent / "board_versions" / f"{report.order_id}-{report.board_digest}.json"
                )

            receipt = ledger.commit_batch_idempotent(
                commit_key=commit_key, batch_id=batch_id,
                expected_version=report.rule_version_id, status="COMMITTED",
                item_count=entry_count, weight_sum=weight_sum,
                checkpoint_hash=report.board_digest[:16],
            )
            ledger.commit_board_publication(
                commit_key=commit_key, order_id=report.order_id,
                package_digest=report.package_digest, board_digest=report.board_digest,
                board_path=board_path, candidate_count=entry_count,
            )
            # The canonical 入账 idempotency verdict comes from batch_commits
            # (one PK race winner per commit_key). The board-publication registry
            # has its own independent PK race; its replay counter is persisted
            # but must not flip the run-level verdict (otherwise the winners of
            # the two tables could each observe the other table's replay).
            replayed = bool(receipt.replayed)
            publication = PublicationInfo(
                commit_key=commit_key,
                package_digest=report.package_digest,
                board_digest=report.board_digest,
                board_path=board_path,
                csv_path=csv_path,
                versioned_board_path=versioned_path,
                ledger_status="REPLAYED" if replayed else "COMMITTED",
                replayed=replayed,
                ledger_db_path=ledger.db_path,
            )
            report = replace(report, publication=publication)

            if output_path is not None:
                written_json, written_csv, written_versioned = write_board_outputs(
                    report, output_path, write_csv=write_csv
                )
                # Paths are deterministic; the writer resolves the same names.
                board_path, csv_path, versioned_path = written_json, written_csv, written_versioned
        return report
    finally:
        if own_store:
            ledger.close()


# Convenience aliases for callers / tests using alternate vocabulary.
run_order_board = run_sample_package
build_sample_board = build_order_board
rank_sample_package = run_sample_package
run_package_board = run_sample_package
process_sample_package = run_sample_package
run_sample_pack = run_sample_package
build_whole_order_board = build_order_board
build_order_substitute_board = build_order_board
evaluate_sample_package = build_order_board
load_sample_pack = load_sample_package
load_grease_sample_package = load_sample_package
adjudicate_sample_package = build_order_board


# ---------------------------------------------------------------------------
# Deterministic sample-package fixture generator (the "usable sample package")
# ---------------------------------------------------------------------------

_NLGI_NUM = {"NLGI-000": -1.0, "NLGI-00": -0.5, "NLGI-0": 0.0,
             "NLGI-1": 1.0, "NLGI-2": 2.0, "NLGI-3": 3.0}
_BATCHES = ("B-2026-09", "B-2026-10", "B-2026-11")
_BATCH_TS = {"B-2026-09": 1758200000, "B-2026-10": 1759100000, "B-2026-11": 1759850000}
CUTOFF_TS_FIXTURE = 1760000000


def _normal_features(rng: Any = None, shard: str = "NLGI-2", grade_index: int = 0,
                    kind: str = "normal", local: int = 0) -> Dict[str, float]:
    import random as _random

    rng = rng or _random.Random(grade_index * 7919 + 13)
    nlgi_num = _NLGI_NUM[shard]
    if kind == "extreme":
        dropping = 322.0 + rng.uniform(-5.0, 6.0)
        temp_max = 262.0 + rng.uniform(-4.0, 5.0)
        visc40 = 420.0 + rng.uniform(-15.0, 15.0)
        weld = 3850.0 + rng.uniform(-70.0, 70.0)
    else:
        dropping = 252.0 - (nlgi_num + 1.0) * 6.0 + rng.uniform(-4.0, 4.0)
        temp_max = 172.0 - (nlgi_num + 1.0) * 8.0 + rng.uniform(-3.0, 3.0)
        visc40 = 165.0 + (grade_index % 7) * 26.0 + rng.uniform(-11.0, 11.0)
        weld = 3050.0 - (nlgi_num + 1.0) * 110.0 + rng.uniform(-60.0, 60.0)
    return {
        "dropping_point_c": round(dropping, 4),
        "base_oil_visc_40c": round(visc40, 4),
        "base_oil_visc_100c": round(visc40 * 0.11 + rng.uniform(-0.8, 0.8), 4),
        "nlgi_grade": nlgi_num,
        "four_ball_weld_n": round(weld, 4),
        "worked_penetration_dmm": round(286.0 - nlgi_num * 28.0 + rng.uniform(-5.0, 5.0), 4),
        "operating_temp_max_c": round(temp_max, 4),
        "copper_corrosion_score": round(1.0 + (grade_index % 4) * 0.25 + rng.uniform(-0.03, 0.03), 4),
    }


# Type alias placeholder avoided at runtime; `random` imported inside helper.
def build_mixed_package_records(item_count: int = 1000, seed: int = 2611,
                                order_id: str = "ORD-EXT-2026-12") -> List[Dict[str, Any]]:
    """Generate the deterministic 1000-row mixed sample package records.

    The bundle intentionally contains every scenario from the task brief:
    healthy grades with ample samples across all NLGI shards, one extreme-temp
    scarce grade with two samples across adjacent batches, a second scarce
    polyurea grade, lithium-aluminum 复配 rows (including a Chinese label),
    high-consistency NLGI-3 mixed with regular grades, banned thickener pairs,
    a zero-variance grade, huge-offset readings, sentinel-missing rows,
    future-window and padded rows.
    """
    import random

    rng = random.Random(seed)
    q1 = "Q-EXT-ORDER-01"
    q2 = "Q-EXT-ORDER-02"
    records: List[Dict[str, Any]] = []
    seq = 0

    # (grade, query, shard, thickener, target, count, kind, thickener_label)
    specs: List[Tuple[str, str, str, str, str, int, str, Optional[str]]] = [
        ("GW-000-LS", q1, "NLGI-000", "lithium_simple", "lithium_complex", 40, "normal", None),
        ("GW-00-LC", q1, "NLGI-00", "lithium_complex", "lithium_complex", 44, "normal", None),
        ("GW-0-LC", q1, "NLGI-0", "lithium_complex", "lithium_complex", 48, "normal", None),
        ("GW-1-LS", q1, "NLGI-1", "lithium_simple", "lithium_complex", 52, "normal", None),
        ("ET-EXT-900", q1, "NLGI-1", "lithium_complex", "lithium_complex", 2, "extreme", None),
        ("GW-2-LC", q1, "NLGI-2", "lithium_complex", "lithium_complex", 70, "normal", None),
        ("GW-2-CS", q1, "NLGI-2", "calcium_sulfonate", "lithium_complex", 60, "normal", None),
        ("GW-2-PU", q1, "NLGI-2", "polyurea", "lithium_complex", 56, "normal", None),
        ("GW-2-MISS", q1, "NLGI-2", "lithium_complex", "lithium_complex", 48, "missing", None),
        ("GW-3-LC", q1, "NLGI-3", "lithium_complex", "lithium_complex", 72, "normal", None),
        ("GW-3-AC", q1, "NLGI-3", "aluminum_complex", "lithium_complex", 54, "normal", None),
        ("GW-2-BT", q1, "NLGI-2", "bentone_clay", "lithium_complex", 18, "normal", None),
        ("GW-3-SD", q1, "NLGI-3", "sodium_base", "lithium_complex", 14, "normal", None),
        ("GW-0-PF", q1, "NLGI-0", "ptfe_fluorinated", "lithium_complex", 12, "normal", None),
        ("GW-2-LIAL", q1, "NLGI-2", "lithium_aluminum_compound", "lithium_complex", 24, "compound",
         "lithium_aluminum_complex"),
        ("GW-3-LIAL-CN", q1, "NLGI-3", "lithium_aluminum_compound", "lithium_complex", 18, "compound", "锂铝复配"),
        ("GW-1-BLEND", q1, "NLGI-1", "compound_thickener_blend", "lithium_complex", 12, "compound",
         "li-al-composite blend"),
        ("GW-ZERO-00", q1, "NLGI-3", "lithium_complex", "lithium_complex", 16, "zero", None),
        ("GW-BIGOFF-01", q1, "NLGI-2", "lithium_complex", "lithium_complex", 20, "bigoffset", None),
        ("PU-00", q2, "NLGI-00", "polyurea", "polyurea", 40, "normal", None),
        ("PU-1", q2, "NLGI-1", "polyurea", "polyurea", 44, "normal", None),
        ("PU-2", q2, "NLGI-2", "polyurea", "polyurea", 48, "normal", None),
        ("ET-PU-EXT", q2, "NLGI-0", "polyurea", "polyurea", 3, "extreme", None),
        ("PU-BT", q2, "NLGI-2", "bentone_clay", "polyurea", 12, "normal", None),
        ("PU-LIAL", q2, "NLGI-2", "lithium_aluminum_compound", "polyurea", 14, "compound",
         "lithium_aluminum_complex"),
        ("PU-ZERO", q2, "NLGI-1", "polyurea", "polyurea", 10, "zero", None),
        ("PU-REG", q2, "NLGI-1", "lithium_simple", "polyurea", 32, "normal", None),
    ]
    # The 27 specs above sum to ``fixed_total``. Two more grades are added
    # below (the bulk regular-mix absorber and the fixed high-consistency
    # grade), plus explicit future-window (6) and padding (7) rows. Size the
    # bulk absorber so the package is exactly ``item_count`` while every
    # adversarial scenario survives (no truncation that would drop them).
    fixed_total = sum(s[5] for s in specs)
    high_consistency_count = 40
    future_row_count = 6
    padded_row_count = 7
    bulk_count = max(
        0,
        int(item_count) - fixed_total - high_consistency_count - future_row_count - padded_row_count,
    )
    specs.append(("GW-REG-MIX", q1, "NLGI-2", "lithium_simple", "lithium_complex", bulk_count, "normal", None))
    specs.append(("GW-HIGH-3", q1, "NLGI-3", "lithium_simple", "lithium_complex", high_consistency_count, "normal", None))

    zero_features = {
        "dropping_point_c": 210.0, "base_oil_visc_40c": 220.0, "base_oil_visc_100c": 24.0,
        "nlgi_grade": 3.0, "four_ball_weld_n": 2500.0, "worked_penetration_dmm": 200.0,
        "operating_temp_max_c": 150.0, "copper_corrosion_score": 1.5,
    }

    for grade_index, (grade, qid, shard, thickener, target, count, kind, label_override) in enumerate(specs):
        if count <= 0:
            continue
        # Scarce grades deliberately miss an adjacent batch.
        if grade == "ET-EXT-900":
            batch_plan = ["B-2026-10", "B-2026-11"]
        elif grade == "ET-PU-EXT":
            batch_plan = ["B-2026-09", "B-2026-11", "B-2026-11"]
        else:
            batch_plan = [_BATCHES[i % len(_BATCHES)] for i in range(count)]
        for local in range(count):
            batch_id = batch_plan[local]
            local_rng = random.Random(seed + grade_index * 1009 + local)
            if kind == "zero":
                features = dict(zero_features)
            elif kind == "bigoffset":
                base = 1e11 + grade_index * 1000.0
                features = {name: round(base + local * 0.7 + local_rng.uniform(-0.2, 0.2), 4)
                            for name in FEATURE_NAMES}
            elif kind == "missing":
                features = _normal_features(local_rng, shard, grade_index, "normal", local)
                if local % 7 == 5:
                    features["dropping_point_c"] = MISSING_SENTINEL
            else:
                features = _normal_features(local_rng, shard, grade_index, kind, local)
            slots = tuple(
                round(0.9 - 0.08 * ((local + s + grade_index) % 5), 4) if s < 6 else 0.0
                for s in range(8)
            )
            records.append({
                "order_id": order_id,
                "query_id": qid,
                "grade_code": grade,
                "candidate_id": f"{grade}-{batch_id.replace('B-2026-', 'B')}-{local:03d}",
                "nlgi_shard": shard,
                "seq_index": seq,
                "batch_id": batch_id,
                "window_ts": _BATCH_TS[batch_id] - local % 40,
                "target_thickener": target,
                "thickener_type": label_override or thickener,
                "features": features,
                "thickener_slots": list(slots),
                "relevance_tier": 3 if local % 3 else 2,
            })
            seq += 1

    # Explicit future-window leakage rows (adjacent later batch beyond cutoff).
    for i in range(future_row_count):
        records.append({
            "order_id": order_id, "query_id": q1, "grade_code": f"GW-FUT-{i:02d}",
            "candidate_id": f"GW-FUT-{i:02d}-FUT", "nlgi_shard": "NLGI-2", "seq_index": seq,
            "batch_id": "B-2026-12", "window_ts": CUTOFF_TS_FIXTURE + 1200 + i * 10,
            "target_thickener": "lithium_complex", "thickener_type": "lithium_complex",
            "features": _normal_features(random.Random(seed + 9000 + i), "NLGI-2", 90, "normal", i),
            "thickener_slots": [0.8, 0.7, 0.6, 0.5, 0.4, 0.3, 0.0, 0.0],
            "relevance_tier": 2,
        })
        seq += 1

    # Padding slots (zero contribution).
    for i in range(padded_row_count):
        records.append({
            "order_id": order_id, "query_id": q1 if i < 4 else q2,
            "grade_code": f"PAD-GRADE-{i:02d}", "candidate_id": f"PAD-{i:02d}",
            "nlgi_shard": "NLGI-2", "seq_index": seq, "batch_id": _BATCHES[i % 3],
            "window_ts": _BATCH_TS[_BATCHES[i % 3]],
            "target_thickener": "lithium_complex", "thickener_type": "lithium_complex",
            "features": {name: MISSING_SENTINEL for name in FEATURE_NAMES},
            "thickener_slots": [0.0] * 8, "relevance_tier": 0, "is_padded": True,
        })
        seq += 1

    # Deterministic canonical order by (batch, seq) while keeping seq unique.
    records.sort(key=lambda r: (str(r.get("batch_id")), int(r["seq_index"])))
    # Reassign seq_index in sorted order so the package carries contiguous seq.
    for idx, rec in enumerate(records):
        rec["seq_index"] = idx
    return records


def sample_package_manifest(order_id: str = "ORD-EXT-2026-12") -> Dict[str, Any]:
    """Manifest accompanying :func:`generate_extreme_temp_package`."""
    return {
        "package_format": "grease-sample-package/v1",
        "order_id": order_id,
        "order_name": "极温稀缺脂号·高稠度与常规脂混送整单样本包",
        "cutoff_ts": CUTOFF_TS_FIXTURE,
        "batch_timeline": list(_BATCHES),
        "policy": {
            "min_direct_samples": DEFAULT_MIN_DIRECT_SAMPLES,
            "adjacent_radius": DEFAULT_ADJACENT_RADIUS,
            "borrow_strength": DEFAULT_BORROW_STRENGTH,
            "top_k": DEFAULT_TOP_K,
            "extreme_scale_threshold": DEFAULT_EXTREME_SCALE_THRESHOLD,
        },
        "queries": [
            {"query_id": "Q-EXT-ORDER-01", "target_thickener": "lithium_complex",
             "note": "极温稀缺脂号 ET-EXT-900 借入 NLGI-0/NLGI-2 邻档"},
            {"query_id": "Q-EXT-ORDER-02", "target_thickener": "polyurea",
             "note": "稀缺聚脲极温脂 ET-PU-EXT 借入 NLGI-00/NLGI-1 邻档"},
        ],
        "required_grades": [
            {"query_id": "Q-EXT-ORDER-01", "grade_code": "ET-EXT-900", "nlgi_shard": "NLGI-1",
             "target_thickener": "lithium_complex"},
            {"query_id": "Q-EXT-ORDER-02", "grade_code": "ET-PU-EXT", "nlgi_shard": "NLGI-0",
             "target_thickener": "polyurea"},
        ],
        "isolation": {
            "compound_excluded": ["lithium_aluminum_compound", "锂铝复配", "li-al-composite blend"],
            "zero_variance_excluded": ["GW-ZERO-00", "PU-ZERO"],
            "borrow_radius": 1,
        },
    }


def write_sample_package_tree(
    out_dir: str | Path,
    records: Sequence[Dict[str, Any]],
    manifest: Optional[Mapping[str, Any]] = None,
) -> Path:
    """Write a package directory: ``manifest.json`` + ``batches/<batch>.jsonl``."""
    out = Path(out_dir)
    batches_dir = out / "batches"
    batches_dir.mkdir(parents=True, exist_ok=True)
    manifest_obj = dict(manifest) if manifest is not None else sample_package_manifest()
    (out / "manifest.json").write_text(
        json.dumps(manifest_obj, ensure_ascii=False, indent=2, sort_keys=False) + "\n", encoding="utf-8"
    )
    grouped: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for rec in records:
        grouped[str(rec.get("batch_id") or "batch-default")].append(dict(rec))
    for batch_id in sorted(grouped):
        lines = [json.dumps(rec, ensure_ascii=False, separators=(",", ":")) for rec in grouped[batch_id]]
        (batches_dir / f"{batch_id}.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")
    return out


def generate_extreme_temp_package(
    out_dir: str | Path,
    item_count: int = 1000,
    seed: int = 2611,
    order_id: str = "ORD-EXT-2026-12",
) -> Path:
    """Generate and write the reference usable sample package (1000 mixed rows)."""
    records = build_mixed_package_records(item_count=item_count, seed=seed, order_id=order_id)
    return write_sample_package_tree(out_dir, records, sample_package_manifest(order_id))


# Public API aliases matching alternate naming used by entry points / tests.
generate_sample_package = generate_extreme_temp_package
create_sample_package = generate_extreme_temp_package
