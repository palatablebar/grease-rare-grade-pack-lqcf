"""Unit tests for CLI commands and HTTP API routes (direct dispatch + ephemeral socket)."""

from __future__ import annotations

import contextlib
import io
import json
import threading
import unittest
import urllib.error
import urllib.request
from dataclasses import asdict

from grease_sub_rank.cli import main as cli_main
from grease_sub_rank.http_api import GreaseServiceContext, create_http_server
from grease_sub_rank.lube_query_batch import build_synthetic_grease_catalog


def _raw_batch_payload(batch_id: str = "http-b1", items_count: int = 15) -> dict:
    cands = build_synthetic_grease_catalog(items_count, seed=42, batch_id=batch_id)
    return {
        "batch_id": batch_id,
        "commit_key": f"ck-{batch_id}",
        "cutoff_ts": 1760000000,
        "micro_batch_size": 5,
        "items": [asdict(c) for c in cands],
    }


class TestCliHttpApi(unittest.TestCase):
    def test_http_healthz_routes_and_unknown_404(self) -> None:
        ctx = GreaseServiceContext(":memory:")
        try:
            s_health, p_health = ctx.handle_request("GET", "/healthz")
            self.assertEqual(s_health, 200)
            self.assertEqual(p_health["status"], "ok")

            s_routes, p_routes = ctx.handle_request("GET", "/routes")
            self.assertEqual(s_routes, 200)
            paths = {r["path"] for r in p_routes["routes"]}
            self.assertIn("/api/v1/grease/batches", paths)
            self.assertIn("/api/v1/grease/policies/rollback", paths)

            s_404, p_404 = ctx.handle_request("GET", "/api/v1/does-not-exist")
            self.assertEqual(s_404, 404)
            self.assertEqual(p_404["error"], "not_found")
        finally:
            ctx.close()

    def test_http_batch_commit_state_and_rollback_flow(self) -> None:
        ctx = GreaseServiceContext(":memory:")
        try:
            ctx.store.publish_rule_version("v2-http", expected_version=1)
            body = json.dumps(_raw_batch_payload("http-v2", 15)).encode("utf-8")
            status, res = ctx.handle_request("POST", "/api/v1/grease/batches", body)
            self.assertEqual(status, 200)
            self.assertTrue(res["approved"])
            self.assertEqual(res["rule_version_id"], 2)

            s_state, p_state = ctx.handle_request("GET", "/api/v1/grease/state")
            self.assertEqual(s_state, 200)
            self.assertEqual(p_state["active_rule"]["version_id"], 2)

            rb_body = json.dumps({"target_version": 1, "reason": "http_test_rb"}).encode("utf-8")
            s_rb, p_rb = ctx.handle_request("POST", "/api/v1/grease/policies/rollback", rb_body)
            self.assertEqual(s_rb, 200)
            self.assertEqual(p_rb["active_version"], 1)
            self.assertIn("http-v2", p_rb["frozen_batches"])

            s_aud, p_aud = ctx.handle_request("GET", "/api/v1/grease/audit")
            self.assertEqual(s_aud, 200)
            self.assertEqual(p_aud["frozen_count"], 1)
        finally:
            ctx.close()

    def test_http_validation_and_version_conflict_status_codes(self) -> None:
        ctx = GreaseServiceContext(":memory:")
        try:
            s_bad, _ = ctx.handle_request("POST", "/api/v1/grease/batches", b"{bad json")
            self.assertEqual(s_bad, 400)

            payload = _raw_batch_payload("http-conflict", 10)
            payload["expected_version"] = 99
            s_conf, _ = ctx.handle_request(
                "POST", "/api/v1/grease/batches", json.dumps(payload).encode("utf-8")
            )
            self.assertEqual(s_conf, 409)

            s_miss, _ = ctx.handle_request(
                "POST",
                "/api/v1/grease/policies/rollback",
                json.dumps({"target_version": 77}).encode("utf-8"),
            )
            self.assertEqual(s_miss, 404)
        finally:
            ctx.close()

    def test_ephemeral_port_http_server_smoke(self) -> None:
        server, ctx = create_http_server(host="127.0.0.1", port=0, db_path=":memory:", quiet=True)
        port = server.server_address[1]
        thread = threading.Thread(target=lambda: server.serve_forever(poll_interval=0.01), daemon=True)
        thread.start()
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz", timeout=3) as resp:
                self.assertEqual(resp.status, 200)
                data = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(data["status"], "ok")
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)
            ctx.close()

    def test_cli_demo_and_fault_replay_commands(self) -> None:
        buf_demo = io.StringIO()
        with contextlib.redirect_stdout(buf_demo):
            rc_demo = cli_main(["demo", "--items", "20", "--batch-size", "5"])
        self.assertEqual(rc_demo, 0)
        demo_out = json.loads(buf_demo.getvalue())
        self.assertEqual(demo_out["command"], "demo")
        self.assertTrue(demo_out["v1_batch"]["parity_passed"])

        buf_fuzz = io.StringIO()
        with contextlib.redirect_stdout(buf_fuzz):
            rc_fuzz = cli_main(["fault-replay", "--seed", "7"])
        self.assertEqual(rc_fuzz, 0)
        fuzz_out = json.loads(buf_fuzz.getvalue())
        self.assertTrue(fuzz_out["all_passed"])

    def test_cli_bench_command_runs_cleanly(self) -> None:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cli_main(["bench", "--items", "80", "--batch-size", "20"])
        self.assertEqual(rc, 0)
        out = json.loads(buf.getvalue())
        self.assertEqual(out["items"], 80)
        self.assertLessEqual(out["parity_max_diff"], 1e-12)


if __name__ == "__main__":
    unittest.main()
