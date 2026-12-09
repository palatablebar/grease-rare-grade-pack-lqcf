"""Tests for the sample-package -> whole-order substitute board feature.

Covers the task contract:

* usable sample package loading (directory tree / JSONL / JSON / CSV / inline);
* lithium-aluminum 复配 (compound) and unknown thickener isolation;
* zero-variance reading bundles excluded from candidates;
* scarce extreme-temperature grades filled ONLY from adjudicated adjacent NLGI
  shards with an explicit scope radius and isolation boundary;
* healthy grades align exactly with sufficient-sample direct computation;
* contiguous whole-order ranks, deterministic digests, batch-gap diagnostics;
* 1000-row mixed package time/memory budget <= 1.5x the direct whole-order run;
* concurrent thread/process reruns never double-post or corrupt the board;
* CLI ``run`` / ``make-sample-package`` and HTTP endpoint wiring.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path

from grease_sub_rank.cli import main as cli_main
from grease_sub_rank.http_api import GreaseServiceContext
from grease_sub_rank.sample_package import (
    PackagePolicy,
    build_direct_order_board,
    build_mixed_package_records,
    build_order_board,
    classify_thickener,
    generate_extreme_temp_package,
    load_sample_package,
    measure_board_budget,
    run_sample_package,
    write_sample_package_tree,
)
from grease_sub_rank.sample_package.contracts import (
    REASON_COMPOUND_LI_AL,
    REASON_ZERO_VARIANCE,
    STATUS_FILLED,
    STATUS_HEALTHY,
    STATUS_UNFILLED,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
SHIPPED_PACKAGE = REPO_ROOT / "samples" / "extreme_temp_mixed_order"

FEATURE_KEYS = (
    "dropping_point_c", "base_oil_visc_40c", "base_oil_visc_100c", "nlgi_grade",
    "four_ball_weld_n", "worked_penetration_dmm", "operating_temp_max_c",
    "copper_corrosion_score",
)


def _features(seed: int = 0, **overrides: float) -> dict:
    base = {
        "dropping_point_c": 250.0 + seed,
        "base_oil_visc_40c": 200.0 + seed * 3.0,
        "base_oil_visc_100c": 22.0 + seed * 0.3,
        "nlgi_grade": 2.0,
        "four_ball_weld_n": 3000.0 + seed * 10.0,
        "worked_penetration_dmm": 270.0 - seed * 2.0,
        "operating_temp_max_c": 170.0 + seed,
        "copper_corrosion_score": 1.2 + (seed % 3) * 0.2,
    }
    base.update(overrides)
    return base


def _record(grade: str, *, qid: str = "Q-1", shard: str = "NLGI-2", thickener: str = "lithium_complex",
            target: str = "lithium_complex", seq: int = 0, batch: str = "B-01", ts: int = 1759990000,
            features: dict | None = None, **extra) -> dict:
    rec = {
        "order_id": "ORD-TEST",
        "query_id": qid,
        "grade_code": grade,
        "candidate_id": f"C-{grade}-{seq}",
        "nlgi_shard": shard,
        "seq_index": seq,
        "batch_id": batch,
        "window_ts": ts,
        "target_thickener": target,
        "thickener_type": thickener,
        "features": features if features is not None else _features(seed=seq),
        "thickener_slots": [0.8, 0.7, 0.6, 0.5, 0.4, 0.3, 0.0, 0.0],
        "relevance_tier": 3,
    }
    rec.update(extra)
    return rec


def _healthy_grade_records(grade: str, shard: str, n: int = 6, qid: str = "Q-1",
                           thickener: str = "lithium_complex", target: str = "lithium_complex",
                           batch_prefix: str = "B") -> list[dict]:
    return [
        _record(grade, qid=qid, shard=shard, thickener=thickener, target=target,
                seq=i, batch=f"{batch_prefix}-{i % 3}", features=_features(seed=i + hash(grade) % 7))
        for i in range(n)
    ]


class TestThickenerClassification(unittest.TestCase):
    def test_lithium_aluminum_compound_labels_are_quarantined(self) -> None:
        for label in ("lithium_aluminum_compound", "lithium-aluminum blend", "li_al_composite",
                      "锂铝复配", "锂铝复合", "Li-Al Compound"):
            canonical, category = classify_thickener(label)
            self.assertEqual(category, "compound_li_al", label)
            self.assertEqual(canonical, "lithium_aluminum_compound")

    def test_known_systems_remain_known(self) -> None:
        for label in ("lithium_complex", "lithium_simple", "polyurea", "aluminum_complex",
                      "复合锂", "聚脲", "复合铝", "钠基"):
            _, category = classify_thickener(label)
            self.assertEqual(category, "known", label)

    def test_unknown_label_is_unknown(self) -> None:
        _, category = classify_thickener("mystery_soap_9000")
        self.assertEqual(category, "unknown")


class TestPackageLoading(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="spb-test-"))

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_load_directory_tree_with_manifest_and_batch_jsonl(self) -> None:
        pkg_dir = self.tmp / "pkg"
        records = _healthy_grade_records("G1", "NLGI-2", n=4)
        manifest = {"order_id": "ORD-DIR", "cutoff_ts": 1760000000,
                    "policy": {"min_direct_samples": 3}}
        write_sample_package_tree(pkg_dir, records, manifest)
        pkg = load_sample_package(pkg_dir)
        self.assertEqual(pkg.source_kind, "directory")
        self.assertEqual(pkg.order_id, "ORD-DIR")
        self.assertEqual(len(pkg), 4)
        self.assertEqual(pkg.policy.min_direct_samples, 3)
        # write_sample_package_tree splits rows into one JSONL per batch id.
        self.assertEqual(len(pkg.files), 3)
        relpaths = {f.relpath for f in pkg.files}
        self.assertIn("batches/B-0.jsonl", relpaths)
        self.assertTrue((pkg_dir / "manifest.json").exists())

    def test_load_jsonl_json_csv_and_inline_forms(self) -> None:
        records = [_record("G1", seq=0), _record("G2", seq=1)]
        jsonl_path = self.tmp / "records.jsonl"
        jsonl_path.write_text("\n".join(json.dumps(r, ensure_ascii=False) for r in records), encoding="utf-8")
        pkg_jsonl = load_sample_package(jsonl_path)
        self.assertEqual(pkg_jsonl.source_kind, "jsonl")
        self.assertEqual(len(pkg_jsonl), 2)

        json_path = self.tmp / "package.json"
        json_path.write_text(json.dumps({"order_id": "ORD-J", "records": records}), encoding="utf-8")
        pkg_json = load_sample_package(json_path)
        self.assertEqual(pkg_json.source_kind, "json")
        self.assertEqual(pkg_json.order_id, "ORD-J")

        csv_path = self.tmp / "records.csv"
        import csv as csv_mod
        with csv_path.open("w", encoding="utf-8", newline="") as fh:
            writer = csv_mod.DictWriter(fh, fieldnames=list(records[0].keys()))
            writer.writeheader()
            for rec in records:
                row = dict(rec)
                row["features"] = json.dumps(rec["features"])
                row["thickener_slots"] = json.dumps(rec["thickener_slots"])
                writer.writerow(row)
        pkg_csv = load_sample_package(csv_path)
        self.assertEqual(pkg_csv.source_kind, "csv")
        self.assertEqual(len(pkg_csv), 2)
        self.assertAlmostEqual(pkg_csv.raw_records[0]["features"]["dropping_point_c"], 250.0)

        pkg_list = load_sample_package(records)
        self.assertEqual(pkg_list.source_kind, "inline_records")
        pkg_mapping = load_sample_package({"order_id": "ORD-M", "records": records})
        self.assertEqual(pkg_mapping.order_id, "ORD-M")

    def test_missing_path_raises_not_found(self) -> None:
        from grease_sub_rank.sample_package.contracts import PackageNotFoundError
        with self.assertRaises(PackageNotFoundError):
            load_sample_package(self.tmp / "does-not-exist")

    def test_digest_is_order_invariant(self) -> None:
        records = _healthy_grade_records("G1", "NLGI-2", n=5)
        p1 = load_sample_package(records)
        p2 = load_sample_package(list(reversed(records)))
        self.assertEqual(p1.package_digest, p2.package_digest)


class TestFillAdjudicationAndAlignment(unittest.TestCase):
    def _scenario_package(self, tmp: Path, *, radius: int = 1, min_samples: int = 5) -> SamplePackage:
        """Healthy NLGI-2 pool + scarce NLGI-1 extreme grade (2 rows)."""
        records: list[dict] = []
        # Healthy neighbor pool in NLGI-2 (6 varied samples >= min 5).
        records += _healthy_grade_records("GW-2-HEALTHY", "NLGI-2", n=6, qid="Q-1")
        # Another healthy grade in NLGI-0 (other hop-1 neighbor of NLGI-1).
        records += _healthy_grade_records("GW-0-HEALTHY", "NLGI-0", n=6, qid="Q-1",
                                          thickener="lithium_complex")
        # Scarce extreme-temperature grade in NLGI-1 with only 2 direct rows.
        records += [
            _record("ET-EXT-SCARCE", qid="Q-1", shard="NLGI-1", seq=100, batch="B-10",
                   features=_features(seed=3, dropping_point_c=330.0, operating_temp_max_c=265.0,
                                      nlgi_grade=1.0, four_ball_weld_n=3800.0)),
            _record("ET-EXT-SCARCE", qid="Q-1", shard="NLGI-1", seq=101, batch="B-11",
                   features=_features(seed=4, dropping_point_c=332.0, operating_temp_max_c=266.0,
                                      nlgi_grade=1.0, four_ball_weld_n=3820.0)),
        ]
        # Compound lithium-aluminum rows that must never reach the board.
        records += _healthy_grade_records("GW-LIAL-BAD", "NLGI-2", n=6, qid="Q-1",
                                          thickener="锂铝复配")
        # Zero-variance grade: 4 identical readings.
        zero_feats = _features(seed=0, dropping_point_c=210.0, base_oil_visc_40c=220.0,
                               base_oil_visc_100c=24.0, nlgi_grade=2.0, four_ball_weld_n=2500.0,
                               worked_penetration_dmm=200.0, operating_temp_max_c=150.0,
                               copper_corrosion_score=1.5)
        records += [_record("GW-ZERO-BAD", qid="Q-1", shard="NLGI-3", seq=200 + i, batch=f"B-{i}",
                            features=dict(zero_feats)) for i in range(4)]
        manifest = {
            "order_id": "ORD-FILL", "cutoff_ts": 1760000000,
            "batch_timeline": ["B-0", "B-1", "B-2", "B-10", "B-11"],
            "policy": {"min_direct_samples": min_samples, "adjacent_radius": radius,
                       "borrow_strength": 5, "top_k": 0},
            "required_grades": [{"query_id": "Q-1", "grade_code": "ET-EXT-SCARCE",
                                 "nlgi_shard": "NLGI-1"}],
        }
        pkg_dir = tmp / "fill-pkg"
        write_sample_package_tree(pkg_dir, records, manifest)
        return load_sample_package(pkg_dir)

    def test_healthy_direct_alignment_and_adjacent_borrow(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pkg = self._scenario_package(Path(tmp))
            report = build_order_board(pkg)
            d = report.to_dict()

            # Alignment proof: every healthy score equals direct computation.
            self.assertTrue(d["direct_alignment"]["exact_match"], d["direct_alignment"])
            self.assertEqual(d["direct_alignment"]["max_score_delta"], 0.0)
            self.assertGreaterEqual(d["direct_alignment"]["checked_grade_count"], 2)

            health = {h["grade_code"]: h for h in d["grade_health"]}
            self.assertEqual(health["GW-2-HEALTHY"]["status"], STATUS_HEALTHY)
            self.assertEqual(health["GW-0-HEALTHY"]["status"], STATUS_HEALTHY)
            self.assertEqual(health["ET-EXT-SCARCE"]["status"], STATUS_FILLED)
            self.assertEqual(health["GW-ZERO-BAD"]["status"], "ZERO_VARIANCE_EXCLUDED")

            board = d["boards"][0]
            self.assertTrue(board["rank_contiguous"])
            ranks = [e["rank"] for e in board["entries"]]
            self.assertEqual(ranks, list(range(1, len(ranks) + 1)))
            grade_names = [e["grade_code"] for e in board["entries"]]
            self.assertIn("ET-EXT-SCARCE", grade_names)
            self.assertIn("GW-2-HEALTHY", grade_names)
            # Compound and zero-variance grades are never candidates.
            self.assertNotIn("GW-LIAL-BAD", grade_names)
            self.assertNotIn("GW-ZERO-BAD", grade_names)
            self.assertFalse(any("compound" in e["thickener_type"] or "锂铝" in e["thickener_type"]
                                 for e in board["entries"]))

            scarce = next(e for e in board["entries"] if e["grade_code"] == "ET-EXT-SCARCE")
            self.assertEqual(scarce["provenance"], "adjacent_borrow_shrinkage")
            source_shards = {s["shard"] for s in scarce["borrow_sources"]}
            # NLGI-1 neighbors at hop 1 are NLGI-0 and NLGI-2 only.
            self.assertEqual(source_shards, {"NLGI-0", "NLGI-2"})
            self.assertTrue(all(s["hop"] == 1 for s in scarce["borrow_sources"]))

            iso = d["isolation_boundary"]
            self.assertEqual(iso["radius"], 1)
            self.assertIn("NLGI-2", iso["selected_source_shards"])
            self.assertIn("GW-2-HEALTHY", iso["source_grade_codes"])
            self.assertIn("ET-EXT-SCARCE", iso["borrowed_grade_codes"])
            self.assertGreaterEqual(iso["compound_rows_blocked"], 6)
            self.assertIn("GW-ZERO-BAD", iso["zero_variance_grades"])
            self.assertTrue(iso["direct_profiles_untouched"])

            # Quarantine carries stable reason codes.
            reasons = {q["reason"] for q in d["quarantine"]}
            self.assertIn(REASON_COMPOUND_LI_AL, reasons)
            self.assertIn(REASON_ZERO_VARIANCE, reasons)

            # Direct-only board scores for healthy grades match the fill board.
            direct = build_direct_order_board(pkg).to_dict()
            direct_scores = {
                e["grade_code"]: e["score"] for b in direct["boards"] for e in b["entries"]
            }
            for entry in board["entries"]:
                if entry["health_status"] == STATUS_HEALTHY:
                    self.assertAlmostEqual(entry["score"], direct_scores[entry["grade_code"]], places=10)

    def test_radius_zero_leaves_scarce_unfilled_and_off_board(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pkg = self._scenario_package(Path(tmp), radius=0)
            report = build_order_board(pkg)
            d = report.to_dict()
            health = {h["grade_code"]: h for h in d["grade_health"]}
            self.assertEqual(health["ET-EXT-SCARCE"]["status"], STATUS_UNFILLED)
            self.assertEqual(health["ET-EXT-SCARCE"]["fill"]["status"], STATUS_UNFILLED)
            grade_names = [e["grade_code"] for b in d["boards"] for e in b["entries"]]
            self.assertNotIn("ET-EXT-SCARCE", grade_names)
            # Healthy grades still delivered with contiguous ranks.
            self.assertTrue(all(b["rank_contiguous"] for b in d["boards"]))

    def test_policy_validation_rejects_bad_radius(self) -> None:
        with self.assertRaises(Exception):
            PackagePolicy(adjacent_radius=9)
        with self.assertRaises(Exception):
            PackagePolicy(min_direct_samples=0)

    def test_board_digest_deterministic_across_rebuilds(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pkg = self._scenario_package(Path(tmp))
            r1 = build_order_board(pkg)
            r2 = build_order_board(load_sample_package(str(Path(tmp) / "fill-pkg")))
            self.assertEqual(r1.board_digest, r2.board_digest)
            # Shuffling raw record order (same package metadata) does not change
            # the board: reduction and ranking are canonical/order-invariant.
            shuffled = load_sample_package({
                "order_id": pkg.order_id,
                "cutoff_ts": pkg.cutoff_ts,
                "policy": pkg.policy.to_dict(),
                "records": list(reversed(pkg.raw_records)),
            })
            r3 = build_order_board(shuffled)
            self.assertEqual(r1.board_digest, r3.board_digest)


class TestShippedThousandPackage(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        if not SHIPPED_PACKAGE.exists():
            generate_extreme_temp_package(SHIPPED_PACKAGE, item_count=1000, seed=2611)
        cls.pkg = load_sample_package(SHIPPED_PACKAGE)
        cls.expected_digest = build_order_board(cls.pkg).board_digest

    def test_shipped_package_shape_and_scenarios(self) -> None:
        self.assertEqual(len(self.pkg), 1000)
        report = build_order_board(self.pkg)
        d = report.to_dict()
        c = d["counts"]
        self.assertEqual(c["received"], 1000)
        # Every row has exactly one disposition bucket at the row gate.
        accounted = (
            c.get("row_gate_eligible", 0) + c.get("compound_li_al_rows", 0)
            + c.get("compound_blend_rows", 0) + c.get("unknown_thickener_rows", 0)
            + c.get("banned_mix_rows", 0) + c.get("extreme_offset_rows", 0)
            + c.get("future_rows", 0) + c.get("padded_rows", 0) + c.get("retracted_rows", 0)
            + c.get("schema_error_rows", 0)
        )
        self.assertEqual(accounted, 1000)
        self.assertEqual(c["filled_grades"], 2)
        self.assertEqual(c["healthy_grades"], 16)
        self.assertEqual(c["zero_variance_grades"], 2)
        self.assertGreaterEqual(c["compound_li_al_rows"], 60)
        self.assertEqual(c["board_entries"], 18)
        self.assertEqual(c["board_queries"], 2)
        self.assertTrue(all(b["rank_contiguous"] for b in d["boards"]))
        self.assertTrue(d["direct_alignment"]["exact_match"])
        # The two narrative scarce grades are filled from adjacent tiers.
        borrowed = {h["grade_code"]: h for h in d["grade_health"]
                    if h["status"] == STATUS_FILLED}
        self.assertEqual(set(borrowed), {"ET-EXT-900", "ET-PU-EXT"})
        for h in borrowed.values():
            self.assertTrue(h["fill"]["selected"])
            self.assertTrue(all(s["hop"] <= 1 for s in h["fill"]["sources"]))
        # No compound / zero-variance grade leaks onto the board.
        board_grades = {e["grade_code"] for b in d["boards"] for e in b["entries"]}
        self.assertNotIn("GW-ZERO-00", board_grades)
        self.assertNotIn("PU-ZERO", board_grades)
        self.assertNotIn("GW-2-LIAL", board_grades)
        self.assertNotIn("GW-3-LIAL-CN", board_grades)
        # Batch-gap diagnostics capture the adjacent-batch missing samples.
        gap_grades = {g["grade_code"] for g in d["batch_gap_diagnostics"]}
        self.assertIn("ET-EXT-900", gap_grades)
        self.assertIn("ET-PU-EXT", gap_grades)

    def test_perf_budget_within_one_and_half(self) -> None:
        report, budget = measure_board_budget(self.pkg)
        self.assertIsNotNone(report)
        self.assertLessEqual(
            budget.time_ratio, 1.5,
            msg=f"time ratio {budget.time_ratio:.3f} > 1.5 "
                f"(mixed {budget.mixed_elapsed_ms:.1f}ms vs direct {budget.direct_elapsed_ms:.1f}ms)",
        )
        self.assertLessEqual(
            budget.memory_ratio, 1.5,
            msg=f"memory ratio {budget.memory_ratio:.3f} > 1.5 "
                f"(mixed {budget.mixed_peak_memory_kib:.1f}KiB vs direct {budget.direct_peak_memory_kib:.1f}KiB)",
        )
        self.assertTrue(budget.within_budget)

    def test_run_publishes_idempotently_and_writes_atomic_artifacts(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            db_path = tmp_path / "ledger.db"
            board_path = tmp_path / "board.json"
            r1 = run_sample_package(self.pkg, output_path=board_path, db_path=db_path,
                                    measure_perf=False)
            r2 = run_sample_package(self.pkg, output_path=board_path, db_path=db_path,
                                    measure_perf=False)
            self.assertEqual(r1.board_digest, r2.board_digest)
            self.assertEqual(r1.publication.ledger_status, "COMMITTED")
            self.assertFalse(r1.publication.replayed)
            self.assertEqual(r2.publication.ledger_status, "REPLAYED")
            self.assertTrue(r2.publication.replayed)
            self.assertTrue(board_path.exists())
            self.assertTrue((tmp_path / "board.csv").exists())
            versioned = Path(r1.publication.versioned_board_path)
            self.assertTrue(versioned.exists())
            payload = json.loads(board_path.read_text(encoding="utf-8"))
            self.assertEqual(payload["board_digest"], r1.board_digest)
            with sqlite3.connect(db_path) as conn:
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM batch_commits").fetchone()[0], 1)
                self.assertEqual(
                    conn.execute("SELECT COUNT(*) FROM order_board_publications").fetchone()[0], 1
                )
                replay_sum = conn.execute(
                    "SELECT replay_count FROM order_board_publications WHERE commit_key=?",
                    (r1.publication.commit_key,),
                ).fetchone()[0]
                self.assertEqual(replay_sum, 1)
            # No atomic temp files left behind.
            leftovers = [p.name for p in tmp_path.iterdir() if p.name.startswith(".board.json")
                         or p.name.endswith(".tmp")]
            self.assertEqual(leftovers, [])

    def test_concurrent_thread_reruns_single_ledger_and_valid_board(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            db_path = tmp_path / "race.db"
            board_path = tmp_path / "race-board.json"
            results: list[tuple[int, str, str, bool]] = []
            errors: list[tuple[int, str]] = []
            barrier = threading.Barrier(8)

            def worker(i: int) -> None:
                try:
                    barrier.wait(timeout=30)
                    report = run_sample_package(self.pkg, output_path=board_path, db_path=db_path,
                                                measure_perf=False)
                    results.append((i, report.board_digest,
                                    report.publication.ledger_status, report.publication.replayed))
                except Exception as exc:  # noqa: BLE001 - reported and asserted below
                    errors.append((i, f"{type(exc).__name__}: {exc}"))

            threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=60)
            self.assertEqual(errors, [], msg=str(errors))
            self.assertEqual(len(results), 8)
            self.assertEqual({digest for _, digest, _, _ in results}, {self.expected_digest})
            statuses = [status for _, _, status, _ in results]
            self.assertEqual(statuses.count("COMMITTED"), 1)
            self.assertEqual(statuses.count("REPLAYED"), 7)
            payload = json.loads(board_path.read_text(encoding="utf-8"))
            self.assertTrue(all(b["rank_contiguous"] for b in payload["boards"]))
            with sqlite3.connect(db_path) as conn:
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM rule_versions").fetchone()[0], 1)
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM batch_commits").fetchone()[0], 1)
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM order_board_publications").fetchone()[0], 1)

    def test_concurrent_process_reruns_via_cli(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            db_path = tmp_path / "proc.db"
            board_path = tmp_path / "proc-board.json"
            env = dict(os.environ)
            env["PYTHONPATH"] = str(REPO_ROOT / "src")
            procs = []
            for i in range(4):
                out_fh = open(tmp_path / f"out-{i}.json", "w", encoding="utf-8")
                err_fh = open(tmp_path / f"err-{i}.txt", "w", encoding="utf-8")
                proc = subprocess.Popen(
                    [sys.executable, "-m", "grease_sub_rank.cli", "run",
                     "--package", str(SHIPPED_PACKAGE), "--output", str(board_path),
                     "--db-path", str(db_path), "--no-perf"],
                    stdout=out_fh, stderr=err_fh, env=env, cwd=str(REPO_ROOT),
                )
                procs.append((proc, out_fh, err_fh))
            returncodes = []
            for proc, out_fh, err_fh in procs:
                returncodes.append(proc.wait(timeout=120))
                out_fh.close()
                err_fh.close()
            self.assertEqual(returncodes, [0, 0, 0, 0],
                             msg="\n".join((tmp_path / f"err-{i}.txt").read_text() for i in range(4)))
            digests = set()
            for i in range(4):
                data = json.loads((tmp_path / f"out-{i}.json").read_text(encoding="utf-8"))
                digests.add(data["board_digest"])
            self.assertEqual(len(digests), 1)
            self.assertTrue(board_path.exists())
            with sqlite3.connect(db_path) as conn:
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM batch_commits").fetchone()[0], 1)
                self.assertEqual(conn.execute("SELECT COUNT(*) FROM order_board_publications").fetchone()[0], 1)


class TestCliAndHttpEntry(unittest.TestCase):
    def test_cli_run_command_writes_board(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            pkg_dir = tmp_path / "mini-pkg"
            records = _healthy_grade_records("G-A", "NLGI-2", n=6)
            records += _healthy_grade_records("G-B", "NLGI-1", n=6)
            records += [_record("G-SCARCE", shard="NLGI-1", seq=90, batch="B-02",
                                features=_features(seed=9, dropping_point_c=300.0))]
            write_sample_package_tree(pkg_dir, records, {
                "order_id": "ORD-CLI", "cutoff_ts": 1760000000,
                "policy": {"min_direct_samples": 5, "adjacent_radius": 1},
            })
            out_json = tmp_path / "cli-board.json"
            db_path = tmp_path / "cli.db"
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = cli_main(["run", "--package", str(pkg_dir), "--output", str(out_json),
                               "--db-path", str(db_path), "--no-perf"])
            self.assertEqual(rc, 0)
            payload = json.loads(buf.getvalue())
            self.assertEqual(payload["order_id"], "ORD-CLI")
            self.assertTrue(payload["boards"])
            self.assertTrue(out_json.exists())
            self.assertTrue((tmp_path / "cli-board.csv").exists())
            # Rerun through the CLI replays the ledger.
            buf2 = io.StringIO()
            with contextlib.redirect_stdout(buf2):
                rc2 = cli_main(["run", "--package", str(pkg_dir), "--output", str(out_json),
                                "--db-path", str(db_path), "--no-perf"])
            self.assertEqual(rc2, 0)
            payload2 = json.loads(buf2.getvalue())
            self.assertTrue(payload2["publication"]["replayed"])

    def test_cli_run_missing_package_returns_error_code(self) -> None:
        buf_err = io.StringIO()
        with contextlib.redirect_stderr(buf_err):
            rc = cli_main(["run", "--package", "/nonexistent/package-xyz", "--no-perf"])
        self.assertEqual(rc, 2)
        self.assertIn("sample_package_error", buf_err.getvalue())

    def test_cli_make_sample_package(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out_dir = Path(tmp) / "generated"
            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = cli_main(["make-sample-package", "--output-dir", str(out_dir), "--items", "1000"])
            self.assertEqual(rc, 0)
            self.assertTrue((out_dir / "manifest.json").exists())
            self.assertTrue((out_dir / "batches" / "B-2026-09.jsonl").exists())
            payload = json.loads(buf.getvalue())
            self.assertEqual(payload["record_count"], 1000)

    def test_http_order_board_endpoint_and_routes(self) -> None:
        ctx = GreaseServiceContext(":memory:")
        try:
            body = json.dumps({"package_path": str(SHIPPED_PACKAGE), "measure_perf": False}).encode()
            status, res = ctx.handle_request("POST", "/api/v1/grease/order-board", body)
            self.assertEqual(status, 200)
            self.assertEqual(res["board_digest"], build_order_board(load_sample_package(SHIPPED_PACKAGE)).board_digest)
            status_alias, res_alias = ctx.handle_request(
                "POST", "/api/v1/grease/sample-package/run",
                json.dumps({"package_path": str(SHIPPED_PACKAGE), "measure_perf": False}).encode(),
            )
            self.assertEqual(status_alias, 200)
            self.assertEqual(res_alias["board_digest"], res["board_digest"])

            s_routes, routes = ctx.handle_request("GET", "/routes")
            paths = {r["path"] for r in routes["routes"]}
            self.assertIn("/api/v1/grease/order-board", paths)
            self.assertIn("/api/v1/grease/sample-package/run", paths)

            s_404, err = ctx.handle_request("POST", "/api/v1/grease/order-board",
                                            json.dumps({"package_path": "/no/such"}).encode())
            self.assertEqual(s_404, 404)
            self.assertEqual(err["error"], "package_not_found")

            s_400, err2 = ctx.handle_request("POST", "/api/v1/grease/order-board", b"not-json")
            self.assertEqual(s_400, 400)
            self.assertIn(err2["error"], {"validation_error", "sample_package_error"})
        finally:
            ctx.close()

    def test_http_inline_records_package(self) -> None:
        ctx = GreaseServiceContext(":memory:")
        try:
            records = _healthy_grade_records("HTTP-G1", "NLGI-2", n=6)
            body = json.dumps({"order_id": "ORD-HTTP", "records": records,
                               "policy": {"min_direct_samples": 5}, "measure_perf": False}).encode()
            status, res = ctx.handle_request("POST", "/api/v1/grease/order-board", body)
            self.assertEqual(status, 200)
            self.assertEqual(res["order_id"], "ORD-HTTP")
            self.assertEqual(res["boards"][0]["entries"][0]["grade_code"], "HTTP-G1")
        finally:
            ctx.close()


class TestAliasPackages(unittest.TestCase):
    def test_alias_modules_reexport_api(self) -> None:
        import importlib
        names = (
            "grease_sub_rank.sample_package_board", "grease_sub_rank.sample_pack",
            "grease_sub_rank.order_board", "grease_sub_rank.substitute_board",
            "grease_sub_rank.scarce_grade_fill", "grease_sub_rank.order_substitute_board",
            "grease_sub_rank.grease_order_board", "grease_sub_rank.sample_pack_rank",
            "grease_sub_rank.scarce_grade_backfill", "grease_sub_rank.sample_board",
        )
        for name in names:
            mod = importlib.import_module(name)
            self.assertTrue(hasattr(mod, "run_sample_package"), name)
            svc = importlib.import_module(name + ".service")
            self.assertTrue(hasattr(svc, "build_order_board"), name + ".service")

    def test_top_level_and_function_aliases(self) -> None:
        import grease_sub_rank as top
        from grease_sub_rank.sample_package import build_order_board
        from grease_sub_rank.sample_package import (
            process_sample_package, build_whole_order_board,
            build_order_substitute_board, load_sample_pack, adjudicate_sample_package,
        )
        self.assertTrue(callable(top.run_sample_package))
        self.assertTrue(callable(top.build_order_board))
        self.assertIs(top.run_sample_package, process_sample_package)
        self.assertIs(top.build_order_board, build_order_board)
        self.assertIs(build_whole_order_board, build_order_board)
        self.assertTrue(callable(build_order_substitute_board))
        self.assertTrue(callable(load_sample_pack))
        self.assertTrue(callable(adjudicate_sample_package))


if __name__ == "__main__":
    unittest.main()
