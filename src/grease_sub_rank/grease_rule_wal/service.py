"""SQLite WAL implementation for grease rule versioning, checkpoints, and rollback."""

from __future__ import annotations

import fcntl
import hashlib
import json
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable, List, Mapping, Optional, Sequence, Tuple

from grease_sub_rank.grease_rule_wal.contracts import (
    DEFAULT_FEATURE_OFFSETS,
    DEFAULT_FEATURE_SCALES,
    DEFAULT_THICKENER_BANS,
    BoardPublicationReceipt,
    CheckpointSnapshot,
    CommitReceipt,
    RollbackOutcome,
    RuleNotFoundError,
    RuleSnapshot,
    VersionConflictError,
)


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


@contextmanager
def _ledger_init_lock(db_path: str):
    """Cross-process exclusive lock guarding first-time ledger seeding.

    In-process threads each own a ``RuleLedgerStore`` with a per-store RLock, so
    the SQLite primary keys plus this file lock are what make concurrent
    processes/threads initializing one file converge on a single baseline rule.
    """
    if db_path == ":memory:":
        yield
        return
    lock_path = Path(db_path + ".init.lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    handle = lock_path.open("a+")
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        yield
    finally:
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        handle.close()


def _checkpoint_digest(version_id: int, step_index: int, weights: Sequence[float], accum_loss: float) -> str:
    payload = {"v": version_id, "s": step_index, "w": [round(float(w), 12) for w in weights], "l": round(float(accum_loss), 12)}
    return hashlib.sha256(json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")).hexdigest()[:16]


class RuleLedgerStore:
    """Thread-safe SQLite WAL ledger for rule versions, checkpoints, and batch commits."""

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self.db_path = str(db_path)
        self._lock = threading.RLock()
        if self.db_path != ":memory:":
            Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False, timeout=15.0)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA busy_timeout=15000;")
        with self._conn:
            if self.db_path != ":memory:":
                # Concurrent first-openers can race the WAL conversion; the
                # persistent WAL mode is a nicety, not a correctness requirement
                # (primary-key idempotency + busy timeout cover the race).
                try:
                    self._conn.execute("PRAGMA journal_mode=WAL;")
                    self._conn.execute("PRAGMA synchronous=NORMAL;")
                except sqlite3.OperationalError:
                    pass
            self._conn.execute("PRAGMA foreign_keys=ON;")
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS rule_versions (
                    version_id INTEGER PRIMARY KEY AUTOINCREMENT, rule_tag TEXT NOT NULL,
                    feature_offsets_json TEXT NOT NULL, feature_scales_json TEXT NOT NULL,
                    thickener_ban_json TEXT NOT NULL, decay_rate REAL NOT NULL,
                    clip_norm REAL NOT NULL, parity_tol REAL NOT NULL,
                    is_active INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS checkpoint_snapshots (
                    snapshot_id INTEGER PRIMARY KEY AUTOINCREMENT, version_id INTEGER NOT NULL,
                    step_index INTEGER NOT NULL, weights_json TEXT NOT NULL, momentum_json TEXT NOT NULL,
                    accum_loss REAL NOT NULL, checksum TEXT NOT NULL, is_valid INTEGER NOT NULL DEFAULT 1,
                    created_at TEXT NOT NULL, FOREIGN KEY (version_id) REFERENCES rule_versions(version_id));
                CREATE TABLE IF NOT EXISTS batch_commits (
                    commit_key TEXT PRIMARY KEY, batch_id TEXT NOT NULL, version_id INTEGER NOT NULL,
                    status TEXT NOT NULL, item_count INTEGER NOT NULL, weight_sum REAL NOT NULL,
                    checkpoint_hash TEXT NOT NULL, created_at TEXT NOT NULL,
                    FOREIGN KEY (version_id) REFERENCES rule_versions(version_id));
                CREATE TABLE IF NOT EXISTS order_board_publications (
                    commit_key TEXT PRIMARY KEY, order_id TEXT NOT NULL, package_digest TEXT NOT NULL,
                    board_digest TEXT NOT NULL, board_path TEXT NOT NULL,
                    candidate_count INTEGER NOT NULL, status TEXT NOT NULL,
                    replay_count INTEGER NOT NULL DEFAULT 0, created_at TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS retracted_batches (
                    batch_id TEXT PRIMARY KEY, reason TEXT NOT NULL, retracted_at TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS policy_events (
                    event_id INTEGER PRIMARY KEY AUTOINCREMENT, event_type TEXT NOT NULL,
                    from_version INTEGER, to_version INTEGER, detail TEXT NOT NULL, created_at TEXT NOT NULL);
                """
            )
        if self._conn.execute("SELECT COUNT(*) FROM rule_versions").fetchone()[0] == 0:
            if self.db_path == ":memory:":
                self._insert_rule_row("nlgi-baseline-v1", DEFAULT_FEATURE_OFFSETS, DEFAULT_FEATURE_SCALES, DEFAULT_THICKENER_BANS, 0.96, 5.0, 1e-9, True)
            else:
                # Re-check under the cross-process init lock: concurrent stores
                # opening a fresh file must seed exactly one baseline version.
                with _ledger_init_lock(self.db_path):
                    if self._conn.execute("SELECT COUNT(*) FROM rule_versions").fetchone()[0] == 0:
                        self._insert_rule_row("nlgi-baseline-v1", DEFAULT_FEATURE_OFFSETS, DEFAULT_FEATURE_SCALES, DEFAULT_THICKENER_BANS, 0.96, 5.0, 1e-9, True)

    def _insert_rule_row(
        self, rule_tag: str, offsets: Mapping[str, float], scales: Mapping[str, float],
        bans: Mapping[str, Iterable[str]], decay_rate: float, clip_norm: float, parity_tol: float, activate: bool,
    ) -> int:
        ban_clean = {k: sorted(set(v)) for k, v in bans.items()}
        with self._conn:
            if activate:
                self._conn.execute("UPDATE rule_versions SET is_active = 0")
            cur = self._conn.execute(
                "INSERT INTO rule_versions (rule_tag, feature_offsets_json, feature_scales_json, "
                "thickener_ban_json, decay_rate, clip_norm, parity_tol, is_active, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (rule_tag, json.dumps(dict(offsets), sort_keys=True), json.dumps(dict(scales), sort_keys=True),
                 json.dumps(ban_clean, sort_keys=True), float(decay_rate), float(clip_norm), float(parity_tol), int(activate), _utc_now()),
            )
            return int(cur.lastrowid)

    @staticmethod
    def _row_to_rule(row: sqlite3.Row) -> RuleSnapshot:
        return RuleSnapshot(
            version_id=int(row["version_id"]),
            rule_tag=str(row["rule_tag"]),
            feature_offsets={str(k): float(v) for k, v in json.loads(row["feature_offsets_json"]).items()},
            feature_scales={str(k): float(v) for k, v in json.loads(row["feature_scales_json"]).items()},
            thickener_ban_matrix={str(k): tuple(str(x) for x in v) for k, v in json.loads(row["thickener_ban_json"]).items()},
            decay_rate=float(row["decay_rate"]),
            clip_norm=float(row["clip_norm"]),
            parity_tol=float(row["parity_tol"]),
            is_active=bool(row["is_active"]),
            created_at=str(row["created_at"]),
        )

    def get_active_rule(self) -> RuleSnapshot:
        """Fetch the currently active rule snapshot."""
        with self._lock:
            row = self._conn.execute("SELECT * FROM rule_versions WHERE is_active = 1 ORDER BY version_id DESC LIMIT 1").fetchone()
            if row is None:
                raise RuleNotFoundError("No active grease rule version in ledger")
            return self._row_to_rule(row)

    def get_rule_version(self, version_id: int) -> RuleSnapshot:
        """Fetch a specific rule version snapshot by ID."""
        with self._lock:
            row = self._conn.execute("SELECT * FROM rule_versions WHERE version_id = ?", (int(version_id),)).fetchone()
            if row is None:
                raise RuleNotFoundError(f"Rule version {version_id} not found")
            return self._row_to_rule(row)

    def list_rule_versions(self) -> List[RuleSnapshot]:
        """List all persisted rule versions ordered by version_id ascending."""
        with self._lock:
            return [self._row_to_rule(r) for r in self._conn.execute("SELECT * FROM rule_versions ORDER BY version_id ASC").fetchall()]

    def publish_rule_version(
        self, rule_tag: str, expected_version: Optional[int] = None,
        feature_offsets: Optional[Mapping[str, float]] = None, feature_scales: Optional[Mapping[str, float]] = None,
        thickener_ban_matrix: Optional[Mapping[str, Iterable[str]]] = None, decay_rate: Optional[float] = None,
        clip_norm: Optional[float] = None, parity_tol: Optional[float] = None,
    ) -> RuleSnapshot:
        """Publish and activate a new rule version with optional optimistic version check."""
        with self._lock:
            cur = self.get_active_rule()
            if expected_version is not None and cur.version_id != expected_version:
                raise VersionConflictError(f"Expected active rule version {expected_version}, found {cur.version_id}")
            new_id = self._insert_rule_row(
                rule_tag, feature_offsets or cur.feature_offsets, feature_scales or cur.feature_scales,
                thickener_ban_matrix or cur.thickener_ban_matrix,
                decay_rate if decay_rate is not None else cur.decay_rate,
                clip_norm if clip_norm is not None else cur.clip_norm,
                parity_tol if parity_tol is not None else cur.parity_tol, True,
            )
            with self._conn:
                self._conn.execute(
                    "INSERT INTO policy_events (event_type, from_version, to_version, detail, created_at) VALUES (?, ?, ?, ?, ?)",
                    ("PUBLISH", cur.version_id, new_id, f"Published {rule_tag}", _utc_now()),
                )
            return self.get_rule_version(new_id)

    def save_checkpoint(self, version_id: int, step_index: int, weights: Sequence[float], momentum: Sequence[float], accum_loss: float) -> CheckpointSnapshot:
        """Persist a training/ranking checkpoint bound to the active rule version."""
        with self._lock:
            active = self.get_active_rule()
            if int(version_id) != active.version_id:
                raise VersionConflictError(f"Stale checkpoint version {version_id}; active is {active.version_id}")
            checksum = _checkpoint_digest(version_id, step_index, weights, accum_loss)
            now = _utc_now()
            with self._conn:
                cur = self._conn.execute(
                    "INSERT INTO checkpoint_snapshots (version_id, step_index, weights_json, momentum_json, accum_loss, checksum, is_valid, created_at) VALUES (?, ?, ?, ?, ?, ?, 1, ?)",
                    (int(version_id), int(step_index), json.dumps([float(x) for x in weights]), json.dumps([float(x) for x in momentum]), float(accum_loss), checksum, now),
                )
            return CheckpointSnapshot(int(cur.lastrowid), int(version_id), int(step_index), tuple(float(x) for x in weights), tuple(float(x) for x in momentum), float(accum_loss), checksum, True, now)

    def load_latest_checkpoint(self, version_id: Optional[int] = None) -> Optional[CheckpointSnapshot]:
        """Load the latest valid checkpoint matching the active or requested version."""
        with self._lock:
            target = int(version_id) if version_id is not None else self.get_active_rule().version_id
            row = self._conn.execute("SELECT * FROM checkpoint_snapshots WHERE version_id = ? AND is_valid = 1 ORDER BY snapshot_id DESC LIMIT 1", (target,)).fetchone()
            if row is None:
                return None
            return CheckpointSnapshot(
                int(row["snapshot_id"]), int(row["version_id"]), int(row["step_index"]),
                tuple(float(x) for x in json.loads(row["weights_json"])),
                tuple(float(x) for x in json.loads(row["momentum_json"])),
                float(row["accum_loss"]), str(row["checksum"]), bool(row["is_valid"]), str(row["created_at"]),
            )

    def commit_batch_idempotent(
        self, commit_key: str, batch_id: str, expected_version: int, status: str,
        item_count: int, weight_sum: float, checkpoint_hash: str,
    ) -> CommitReceipt:
        """Commit batch result idempotently using optimistic version locking."""
        with self._lock:
            row = self._conn.execute("SELECT * FROM batch_commits WHERE commit_key = ?", (commit_key,)).fetchone()
            if row is not None:
                return CommitReceipt(str(row["commit_key"]), str(row["batch_id"]), int(row["version_id"]), str(row["status"]), int(row["item_count"]), float(row["weight_sum"]), str(row["checkpoint_hash"]), True, str(row["created_at"]))
            if self._conn.execute("SELECT 1 FROM retracted_batches WHERE batch_id = ?", (batch_id,)).fetchone() is not None:
                raise VersionConflictError(f"Batch {batch_id} has been retracted and frozen")
            active = self.get_active_rule()
            if int(expected_version) != active.version_id:
                raise VersionConflictError(f"Stale rule version {expected_version}; active is {active.version_id}")
            now = _utc_now()
            try:
                with self._conn:
                    self._conn.execute(
                        "INSERT INTO batch_commits (commit_key, batch_id, version_id, status, item_count, weight_sum, checkpoint_hash, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                        (commit_key, batch_id, active.version_id, status, int(item_count), float(weight_sum), checkpoint_hash, now),
                    )
            except sqlite3.IntegrityError:
                # Concurrent rerun raced the SELECT/INSERT; the primary key is
                # the idempotency boundary, so replay the persisted receipt.
                row = self._conn.execute("SELECT * FROM batch_commits WHERE commit_key = ?", (commit_key,)).fetchone()
                if row is None:
                    raise
                return CommitReceipt(str(row["commit_key"]), str(row["batch_id"]), int(row["version_id"]), str(row["status"]), int(row["item_count"]), float(row["weight_sum"]), str(row["checkpoint_hash"]), True, str(row["created_at"]))
            return CommitReceipt(commit_key, batch_id, active.version_id, status, int(item_count), float(weight_sum), checkpoint_hash, False, now)

    def commit_board_publication(
        self,
        commit_key: str,
        order_id: str,
        package_digest: str,
        board_digest: str,
        board_path: str,
        candidate_count: int,
        status: str = "COMMITTED",
    ) -> BoardPublicationReceipt:
        """Publish a whole-order board idempotently; concurrent reruns replay."""
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM order_board_publications WHERE commit_key = ?", (commit_key,)
            ).fetchone()
            if row is not None:
                with self._conn:
                    self._conn.execute(
                        "UPDATE order_board_publications SET replay_count = replay_count + 1 WHERE commit_key = ?",
                        (commit_key,),
                    )
                return BoardPublicationReceipt(
                    str(row["commit_key"]), str(row["order_id"]), str(row["package_digest"]),
                    str(row["board_digest"]), str(row["board_path"]), int(row["candidate_count"]),
                    str(row["status"]), True, int(row["replay_count"]) + 1, str(row["created_at"]),
                )
            now = _utc_now()
            try:
                with self._conn:
                    self._conn.execute(
                        "INSERT INTO order_board_publications (commit_key, order_id, package_digest, board_digest, "
                        "board_path, candidate_count, status, replay_count, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?)",
                        (commit_key, order_id, package_digest, board_digest, board_path, int(candidate_count), status, now),
                    )
            except sqlite3.IntegrityError:
                row = self._conn.execute(
                    "SELECT * FROM order_board_publications WHERE commit_key = ?", (commit_key,)
                ).fetchone()
                if row is None:
                    raise
                with self._conn:
                    self._conn.execute(
                        "UPDATE order_board_publications SET replay_count = replay_count + 1 WHERE commit_key = ?",
                        (commit_key,),
                    )
                return BoardPublicationReceipt(
                    str(row["commit_key"]), str(row["order_id"]), str(row["package_digest"]),
                    str(row["board_digest"]), str(row["board_path"]), int(row["candidate_count"]),
                    str(row["status"]), True, int(row["replay_count"]) + 1, str(row["created_at"]),
                )
            return BoardPublicationReceipt(
                commit_key, order_id, package_digest, board_digest, board_path,
                int(candidate_count), status, False, 0, now,
            )

    def list_board_publications(self, limit: int = 50) -> List[BoardPublicationReceipt]:
        """List recent board publication receipts ordered by rowid descending."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM order_board_publications ORDER BY rowid DESC LIMIT ?", (int(limit),)
            ).fetchall()
            return [
                BoardPublicationReceipt(
                    str(r["commit_key"]), str(r["order_id"]), str(r["package_digest"]),
                    str(r["board_digest"]), str(r["board_path"]), int(r["candidate_count"]),
                    str(r["status"]), False, int(r["replay_count"]), str(r["created_at"]),
                )
                for r in rows
            ]

    def rollback_to_version(self, target_version_id: int, reason: str = "policy_rollback") -> RollbackOutcome:
        """Roll back active rule version, invalidate newer checkpoints, and freeze stale batches."""
        with self._lock:
            current = self.get_active_rule()
            target = self.get_rule_version(target_version_id)
            with self._conn:
                self._conn.execute("UPDATE rule_versions SET is_active = 0")
                self._conn.execute("UPDATE rule_versions SET is_active = 1 WHERE version_id = ?", (target.version_id,))
                cur_ckpt = self._conn.execute("UPDATE checkpoint_snapshots SET is_valid = 0 WHERE version_id > ?", (target.version_id,))
                stale_rows = self._conn.execute("SELECT DISTINCT batch_id FROM batch_commits WHERE version_id > ? AND status = 'COMMITTED'", (target.version_id,)).fetchall()
                frozen_ids = tuple(sorted(str(r["batch_id"]) for r in stale_rows))
                self._conn.execute("UPDATE batch_commits SET status = 'FROZEN_ROLLBACK' WHERE version_id > ? AND status = 'COMMITTED'", (target.version_id,))
                self._conn.execute("INSERT INTO policy_events (event_type, from_version, to_version, detail, created_at) VALUES (?, ?, ?, ?, ?)", ("ROLLBACK", current.version_id, target.version_id, reason, _utc_now()))
            return RollbackOutcome(current.version_id, target.version_id, int(cur_ckpt.rowcount or 0), frozen_ids, reason)

    def retract_late_batch(self, batch_id: str, reason: str = "late_retraction") -> Tuple[str, int]:
        """Retract a late-arriving batch and freeze any committed records for it."""
        with self._lock:
            now = _utc_now()
            with self._conn:
                self._conn.execute("INSERT OR REPLACE INTO retracted_batches (batch_id, reason, retracted_at) VALUES (?, ?, ?)", (batch_id, reason, now))
                cur = self._conn.execute("UPDATE batch_commits SET status = 'RETRACTED' WHERE batch_id = ?", (batch_id,))
                self._conn.execute("INSERT INTO policy_events (event_type, from_version, to_version, detail, created_at) VALUES (?, NULL, NULL, ?, ?)", ("RETRACT", f"{batch_id}:{reason}", now))
            return batch_id, int(cur.rowcount or 0)

    def is_batch_frozen(self, batch_id: str) -> bool:
        """Check whether a batch is retracted or frozen due to rule rollback."""
        with self._lock:
            return bool(
                self._conn.execute("SELECT 1 FROM retracted_batches WHERE batch_id = ?", (batch_id,)).fetchone()
                or self._conn.execute("SELECT 1 FROM batch_commits WHERE batch_id = ? AND status IN ('FROZEN_ROLLBACK', 'RETRACTED')", (batch_id,)).fetchone()
            )

    def list_frozen_batches(self) -> List[str]:
        """Return sorted list of batch_ids that are retracted or frozen by rollback."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT batch_id FROM retracted_batches UNION SELECT batch_id FROM batch_commits WHERE status IN ('FROZEN_ROLLBACK', 'RETRACTED') ORDER BY batch_id ASC"
            ).fetchall()
            return [str(r["batch_id"]) for r in rows]

    def list_commits(self, limit: int = 50) -> List[CommitReceipt]:
        """List recent batch commit receipts from the WAL ledger."""
        with self._lock:
            rows = self._conn.execute("SELECT * FROM batch_commits ORDER BY rowid DESC LIMIT ?", (int(limit),)).fetchall()
            return [CommitReceipt(str(r["commit_key"]), str(r["batch_id"]), int(r["version_id"]), str(r["status"]), int(r["item_count"]), float(r["weight_sum"]), str(r["checkpoint_hash"]), False, str(r["created_at"])) for r in rows]

    def close(self) -> None:
        """Close underlying SQLite connection cleanly."""
        with self._lock:
            self._conn.close()
