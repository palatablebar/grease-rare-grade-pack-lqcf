"""Reconciliation summary and audit journal synchronized with rule version watermarks."""

from __future__ import annotations

import json
import math
import sqlite3
import threading
from dataclasses import asdict, replace
from pathlib import Path
from typing import List, Optional, Sequence

from grease_sub_rank.grade_shard_merge.contracts import MergedShardResult
from grease_sub_rank.grease_rule_wal.contracts import RollbackOutcome
from grease_sub_rank.grease_rule_wal.service import RuleLedgerStore
from grease_sub_rank.incompat_mix_gate.contracts import GateEvaluation
from grease_sub_rank.lube_audit_check.contracts import AuditOverview, ReconciliationReport
from grease_sub_rank.lube_query_batch.contracts import IngestManifest
from grease_sub_rank.sub_rank_stepper.contracts import WeightStepResult


def _l2_norm(vec: Sequence[float]) -> float:
    return math.sqrt(sum(float(v) * float(v) for v in vec))


class AuditJournal:
    """Thread-safe audit journal tracking batch reconciliation and rollback freezing."""

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self.db_path = str(db_path)
        self._lock = threading.RLock()
        self._reports: List[ReconciliationReport] = []
        self._conn: Optional[sqlite3.Connection] = None
        if self.db_path != ":memory:":
            Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
            self._conn = sqlite3.connect(self.db_path, check_same_thread=False, timeout=15.0)
            self._conn.row_factory = sqlite3.Row
            self._conn.execute("PRAGMA busy_timeout=15000;")
            with self._conn:
                try:
                    self._conn.execute("PRAGMA journal_mode=WAL;")
                except sqlite3.OperationalError:
                    pass
                self._conn.execute(
                    "CREATE TABLE IF NOT EXISTS lube_audit_reports ("
                    "entry_id INTEGER PRIMARY KEY AUTOINCREMENT, batch_id TEXT NOT NULL, "
                    "rule_version_id INTEGER NOT NULL, decision_status TEXT NOT NULL, "
                    "stale_frozen INTEGER NOT NULL DEFAULT 0, payload_json TEXT NOT NULL);"
                )
            self._load_existing()

    def _load_existing(self) -> None:
        if self._conn is None:
            return
        rows = self._conn.execute("SELECT stale_frozen, payload_json FROM lube_audit_reports ORDER BY entry_id ASC").fetchall()
        for row in rows:
            data = json.loads(row["payload_json"])
            data["stale_frozen"] = bool(row["stale_frozen"])
            data["rejection_reasons"] = tuple(data.get("rejection_reasons", ()))
            self._reports.append(ReconciliationReport(**data))

    def append_report(self, report: ReconciliationReport) -> ReconciliationReport:
        """Persist a reconciliation report in memory and optional SQLite WAL store."""
        with self._lock:
            self._reports.append(report)
            if self._conn is not None:
                payload = asdict(report)
                payload["rejection_reasons"] = list(report.rejection_reasons)
                with self._conn:
                    self._conn.execute(
                        "INSERT INTO lube_audit_reports (batch_id, rule_version_id, decision_status, stale_frozen, payload_json) VALUES (?, ?, ?, ?, ?)",
                        (report.batch_id, report.rule_version_id, report.decision_status, int(report.stale_frozen), json.dumps(payload, sort_keys=True)),
                    )
            return report

    def freeze_for_rollback(self, outcome: RollbackOutcome) -> int:
        """Flag audit entries from superseded versions or frozen batches as stale_frozen."""
        frozen_set = set(outcome.frozen_batches)
        updated = 0
        with self._lock:
            for idx, rep in enumerate(self._reports):
                if (rep.rule_version_id > outcome.active_version or rep.batch_id in frozen_set) and not rep.stale_frozen:
                    updated += 1
                    self._reports[idx] = replace(
                        rep,
                        decision_status="FROZEN_ROLLBACK",
                        stale_frozen=True,
                        rejection_reasons=rep.rejection_reasons + (f"rollback:{outcome.reason}",),
                    )
            if self._conn is not None:
                with self._conn:
                    self._conn.execute(
                        "UPDATE lube_audit_reports SET stale_frozen = 1, decision_status = 'FROZEN_ROLLBACK' WHERE rule_version_id > ?",
                        (outcome.active_version,),
                    )
                    for bid in frozen_set:
                        self._conn.execute(
                            "UPDATE lube_audit_reports SET stale_frozen = 1, decision_status = 'FROZEN_ROLLBACK' WHERE batch_id = ?",
                            (bid,),
                        )
        return updated

    def freeze_retracted_batch(self, batch_id: str, reason: str = "late_retraction") -> int:
        """Mark all audit reports matching a retracted batch_id as stale_frozen."""
        updated = 0
        with self._lock:
            for idx, rep in enumerate(self._reports):
                if rep.batch_id == batch_id and not rep.stale_frozen:
                    updated += 1
                    self._reports[idx] = replace(
                        rep,
                        decision_status="RETRACTED",
                        stale_frozen=True,
                        rejection_reasons=rep.rejection_reasons + (f"retracted:{reason}",),
                    )
            if self._conn is not None:
                with self._conn:
                    self._conn.execute(
                        "UPDATE lube_audit_reports SET stale_frozen = 1, decision_status = 'RETRACTED' WHERE batch_id = ?",
                        (batch_id,),
                    )
        return updated

    def list_reports(self, limit: int = 50) -> List[ReconciliationReport]:
        """Return most recent reconciliation reports."""
        with self._lock:
            return list(reversed(self._reports[-limit:]))

    def close(self) -> None:
        """Close optional SQLite connection."""
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None


def record_batch_audit(
    store: RuleLedgerStore, journal: AuditJournal, manifest: IngestManifest,
    merged: MergedShardResult, step_result: WeightStepResult, gate_eval: GateEvaluation,
) -> ReconciliationReport:
    """Create and persist a pre-commit/post-commit reconciliation report."""
    report = ReconciliationReport(
        batch_id=manifest.batch_id,
        rule_version_id=gate_eval.rule_version_id,
        total_received=manifest.total_received,
        accepted_count=manifest.accepted_count,
        active_ranked_count=merged.active_count,
        padded_count=manifest.padded_count,
        future_rejected_count=len(manifest.future_rejected_ids),
        banned_mix_count=gate_eval.banned_count,
        parity_delta=gate_eval.parity_delta,
        parity_passed=gate_eval.parity_passed,
        avg_loss=step_result.avg_loss,
        weight_l2_before=round(_l2_norm(step_result.weights_before), 10),
        weight_l2_after=round(_l2_norm(step_result.weights_after), 10),
        decision_status=gate_eval.decision_status,
        checkpoint_hash=gate_eval.checkpoint_hash,
        stale_frozen=store.is_batch_frozen(manifest.batch_id),
        ban_reason_counts=dict(gate_eval.ban_reason_counts),
        rejection_reasons=gate_eval.rejection_reasons,
    )
    return journal.append_report(report)


def build_audit_overview(store: RuleLedgerStore, journal: AuditJournal, limit: int = 20) -> AuditOverview:
    """Build combined audit overview from WAL rule ledger and audit journal."""
    active_rule = store.get_active_rule()
    frozen_ids = tuple(store.list_frozen_batches())
    reports = journal.list_reports(limit=500)
    return AuditOverview(
        active_rule_version=active_rule.version_id,
        total_audited_batches=len(reports),
        committed_count=sum(1 for r in reports if r.decision_status in {"COMMITTED", "REPLAYED"} and not r.stale_frozen),
        blocked_count=sum(1 for r in reports if r.decision_status in {"BLOCKED", "CONFLICT_BLOCKED"}),
        frozen_count=sum(1 for r in reports if r.stale_frozen),
        total_banned_mixtures=sum(r.banned_mix_count for r in reports),
        max_observed_parity_delta=max((r.parity_delta for r in reports), default=0.0),
        frozen_batch_ids=frozen_ids,
        recent_reports=tuple(reports[:limit]),
    )
