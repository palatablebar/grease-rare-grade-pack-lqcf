"""Standard-library HTTP API server and pure request dispatcher for grease_sub_rank."""

from __future__ import annotations

import json
import os
from dataclasses import asdict
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, Optional, Tuple
from urllib.parse import urlparse

from grease_sub_rank.grease_fuzz_bench.service import process_batch_pipeline
from grease_sub_rank.grease_rule_wal.contracts import RuleNotFoundError, VersionConflictError
from grease_sub_rank.grease_rule_wal.service import RuleLedgerStore
from grease_sub_rank.lube_audit_check.service import AuditJournal, build_audit_overview
from grease_sub_rank.lube_query_batch.contracts import BatchValidationError
from grease_sub_rank.sample_package import run_sample_package
from grease_sub_rank.sample_package.contracts import PackageNotFoundError, SamplePackageError

ROUTE_TABLE: Tuple[Dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "summary": "Service health and active rule status"},
    {"method": "GET", "path": "/routes", "summary": "List registered HTTP endpoints"},
    {"method": "GET", "path": "/api/v1/grease/state", "summary": "Inspect active rule version, checkpoints, and frozen batches"},
    {"method": "POST", "path": "/api/v1/grease/batches", "summary": "Ingest, parity-verify, score, gate, and commit a grease substitute batch"},
    {"method": "POST", "path": "/api/v1/grease/order-board", "summary": "Load a sample package and deliver the whole-order substitute board with adjacent-grade fill adjudication"},
    {"method": "POST", "path": "/api/v1/grease/sample-package/run", "summary": "Alias of /api/v1/grease/order-board (sample package entry)"},
    {"method": "POST", "path": "/api/v1/grease/policies/rollback", "summary": "Roll back active thickener/scaling rule version and freeze stale batches"},
    {"method": "GET", "path": "/api/v1/grease/audit", "summary": "Fetch reconciliation summary and audit journal"},
)


class GreaseServiceContext:
    """Stateful application container bridging HTTP dispatch, WAL store, and audit journal."""

    def __init__(self, db_path: str = ":memory:") -> None:
        self.store = RuleLedgerStore(db_path=db_path)
        self.journal = AuditJournal(db_path=db_path)

    def handle_request(
        self,
        method: str,
        raw_path: str,
        body: bytes = b"",
    ) -> Tuple[int, Dict[str, Any]]:
        """Dispatch an HTTP method and path directly to domain handlers."""
        path = urlparse(raw_path).path
        verb = method.upper()

        if verb == "GET" and path == "/healthz":
            rule = self.store.get_active_rule()
            return HTTPStatus.OK, {
                "status": "ok",
                "service": "grease_sub_rank",
                "active_rule_version": rule.version_id,
                "active_rule_tag": rule.rule_tag,
                "db_path": self.store.db_path,
            }

        if verb == "GET" and path == "/routes":
            return HTTPStatus.OK, {"routes": list(ROUTE_TABLE)}

        if verb == "GET" and path == "/api/v1/grease/state":
            return HTTPStatus.OK, self._build_state_payload()

        if verb == "GET" and path == "/api/v1/grease/audit":
            overview = build_audit_overview(self.store, self.journal)
            payload = asdict(overview)
            payload["frozen_batch_ids"] = list(overview.frozen_batch_ids)
            payload["recent_reports"] = [
                {
                    **asdict(rep),
                    "rejection_reasons": list(rep.rejection_reasons),
                }
                for rep in overview.recent_reports
            ]
            return HTTPStatus.OK, payload

        if verb == "POST" and path == "/api/v1/grease/batches":
            return self._handle_post_batch(body)

        if verb == "POST" and path in {
            "/api/v1/grease/order-board",
            "/api/v1/grease/sample-package/run",
            "/api/v1/grease/run",
        }:
            return self._handle_post_order_board(body)

        if verb == "POST" and path == "/api/v1/grease/policies/rollback":
            return self._handle_post_rollback(body)

        return HTTPStatus.NOT_FOUND, {
            "error": "not_found",
            "method": verb,
            "path": path,
        }

    def _build_state_payload(self) -> Dict[str, Any]:
        active = self.store.get_active_rule()
        ckpt = self.store.load_latest_checkpoint(active.version_id)
        commits = self.store.list_commits(limit=20)
        return {
            "active_rule": {
                "version_id": active.version_id,
                "rule_tag": active.rule_tag,
                "decay_rate": active.decay_rate,
                "clip_norm": active.clip_norm,
                "parity_tol": active.parity_tol,
                "thickener_ban_matrix": {k: list(v) for k, v in active.thickener_ban_matrix.items()},
                "created_at": active.created_at,
            },
            "latest_checkpoint": (
                {
                    "snapshot_id": ckpt.snapshot_id,
                    "version_id": ckpt.version_id,
                    "step_index": ckpt.step_index,
                    "weights": list(ckpt.weights),
                    "accum_loss": ckpt.accum_loss,
                    "checksum": ckpt.checksum,
                }
                if ckpt is not None
                else None
            ),
            "frozen_batches": self.store.list_frozen_batches(),
            "recent_commits": [
                {
                    "commit_key": c.commit_key,
                    "batch_id": c.batch_id,
                    "version_id": c.version_id,
                    "status": c.status,
                    "item_count": c.item_count,
                    "checkpoint_hash": c.checkpoint_hash,
                }
                for c in commits
            ],
        }

    @staticmethod
    def _parse_json_body(body: bytes) -> Dict[str, Any]:
        if not body:
            raise BatchValidationError("Empty request body")
        try:
            parsed = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise BatchValidationError(f"Invalid JSON payload: {exc}") from exc
        if not isinstance(parsed, dict):
            raise BatchValidationError("JSON body must be an object")
        return parsed

    def _handle_post_batch(self, body: bytes) -> Tuple[int, Dict[str, Any]]:
        try:
            payload = self._parse_json_body(body)
            batch_id = str(payload.get("batch_id") or "").strip()
            commit_key = str(payload.get("commit_key") or f"ck-{batch_id}").strip()
            items = payload.get("items")
            if not batch_id or not isinstance(items, list) or not items:
                raise BatchValidationError("batch_id and non-empty items list are required")
            cutoff_ts = int(payload.get("cutoff_ts", 1760000000))
            micro_batch_size = int(payload.get("micro_batch_size", 7))
            expected_version_raw = payload.get("expected_version")
            expected_version = int(expected_version_raw) if expected_version_raw is not None else None
            result = process_batch_pipeline(
                store=self.store,
                journal=self.journal,
                raw_items=items,
                batch_id=batch_id,
                commit_key=commit_key,
                cutoff_ts=cutoff_ts,
                micro_batch_size=micro_batch_size,
                expected_version=expected_version,
            )
            return HTTPStatus.OK, result
        except BatchValidationError as exc:
            return HTTPStatus.BAD_REQUEST, {"error": "validation_error", "detail": str(exc)}
        except VersionConflictError as exc:
            return HTTPStatus.CONFLICT, {"error": "version_conflict", "detail": str(exc)}

    def _handle_post_order_board(self, body: bytes) -> Tuple[int, Dict[str, Any]]:
        """Run the sample-package -> whole-order board entry point."""
        try:
            payload = self._parse_json_body(body)
            package_source: Any
            if payload.get("package_path"):
                package_source = str(payload["package_path"])
            elif isinstance(payload.get("package"), (dict, list)):
                package_source = payload["package"]
            elif isinstance(payload.get("records"), list):
                package_source = payload
            else:
                raise BatchValidationError(
                    "Provide package_path (server-side path), package (inline object/list), or records list"
                )

            policy: Dict[str, Any] = {}
            for key in (
                "min_direct_samples", "adjacent_radius", "borrow_strength", "top_k",
                "extreme_scale_threshold", "strict_records",
            ):
                if key in payload and payload[key] is not None:
                    policy[key] = payload[key]
            if isinstance(payload.get("policy"), dict):
                policy.update(payload["policy"])

            output_path = payload.get("output_path")
            report = run_sample_package(
                package=package_source,
                output_path=str(output_path) if output_path else None,
                store=self.store,
                policy=policy or None,
                order_id=payload.get("order_id"),
                cutoff_ts=int(payload["cutoff_ts"]) if payload.get("cutoff_ts") is not None else None,
                top_k=int(payload["top_k"]) if payload.get("top_k") is not None else None,
                measure_perf=bool(payload.get("measure_perf", True)),
                write_csv=bool(payload.get("write_csv", True)),
                publish=bool(payload.get("publish", True)),
                strict=bool(payload["strict"]) if "strict" in payload else None,
            )
            return HTTPStatus.OK, report.to_dict()
        except PackageNotFoundError as exc:
            return HTTPStatus.NOT_FOUND, {"error": "package_not_found", "detail": str(exc)}
        except SamplePackageError as exc:
            return HTTPStatus.BAD_REQUEST, {"error": "sample_package_error", "detail": str(exc)}
        except BatchValidationError as exc:
            return HTTPStatus.BAD_REQUEST, {"error": "validation_error", "detail": str(exc)}
        except VersionConflictError as exc:
            return HTTPStatus.CONFLICT, {"error": "version_conflict", "detail": str(exc)}

    def _handle_post_rollback(self, body: bytes) -> Tuple[int, Dict[str, Any]]:
        try:
            payload = self._parse_json_body(body)
            if "target_version" not in payload:
                raise BatchValidationError("target_version is required")
            target_version = int(payload["target_version"])
            reason = str(payload.get("reason") or "api_rollback").strip()
            outcome = self.store.rollback_to_version(target_version, reason=reason)
            frozen_audit = self.journal.freeze_for_rollback(outcome)
            return HTTPStatus.OK, {
                "previous_version": outcome.previous_version,
                "active_version": outcome.active_version,
                "invalidated_checkpoints": outcome.invalidated_checkpoints,
                "frozen_batches": list(outcome.frozen_batches),
                "frozen_audit_entries": frozen_audit,
                "reason": outcome.reason,
            }
        except BatchValidationError as exc:
            return HTTPStatus.BAD_REQUEST, {"error": "validation_error", "detail": str(exc)}
        except (TypeError, ValueError) as exc:
            return HTTPStatus.BAD_REQUEST, {"error": "invalid_target_version", "detail": str(exc)}
        except RuleNotFoundError as exc:
            return HTTPStatus.NOT_FOUND, {"error": "rule_not_found", "detail": str(exc)}
        except VersionConflictError as exc:
            return HTTPStatus.CONFLICT, {"error": "version_conflict", "detail": str(exc)}

    def close(self) -> None:
        """Close storage connections."""
        self.journal.close()
        self.store.close()


def create_http_server(
    host: str = "0.0.0.0",
    port: int = 8000,
    db_path: Optional[str] = None,
    quiet: bool = False,
) -> Tuple[ThreadingHTTPServer, GreaseServiceContext]:
    """Instantiate a ThreadingHTTPServer bound to the configured GreaseServiceContext."""
    resolved_db = db_path if db_path is not None else os.environ.get("GREASE_DB_PATH", ":memory:")
    ctx = GreaseServiceContext(db_path=resolved_db)

    class _Handler(BaseHTTPRequestHandler):
        def _write_json(self, status: int, payload: Dict[str, Any]) -> None:
            raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            status, payload = ctx.handle_request("GET", self.path)
            self._write_json(status, payload)

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0") or "0")
            body = self.rfile.read(length) if length > 0 else b""
            status, payload = ctx.handle_request("POST", self.path, body)
            self._write_json(status, payload)

        def log_message(self, fmt: str, *args: Any) -> None:
            if not quiet:
                super().log_message(fmt, *args)

    server = ThreadingHTTPServer((host, port), _Handler)
    return server, ctx
