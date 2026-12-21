"""Automated self-tests for scripts/run_all_tests.py & scripts/phase0_readiness.py (F-01, F-06, C-01..C-04).

Covers isolation, --no-isolate refusal, incompatible flags, recursion, missing datasets,
bad dataset SHA-256, per-file zero-test discovery, broken native bindings, missing deps,
timeouts, missing mandatory harnesses, candidate vs frozen-v3 source selection, safe
candidate overlay excluding DBs/secrets, live opt-in gating on phase0_probes.py,
and all negative/positive full-readiness matrix tests.
"""

from __future__ import annotations

import copy
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest

REPO_ROOT = Path(__file__).resolve().parent.parent
RUNNER = REPO_ROOT / "scripts" / "run_all_tests.py"
PROBES = REPO_ROOT / "scripts" / "phase0_probes.py"

sys.path.insert(0, str(REPO_ROOT / "scripts"))
import phase0_probes  # noqa: E402
import phase0_readiness  # noqa: E402
import run_all_tests  # noqa: E402


def _clean_env(extra: dict[str, str] | None = None) -> dict[str, str]:
    env = dict(os.environ)
    env.pop("QB_RUNNER_ACTIVE", None)
    env.pop("LIVE_TV_TESTS", None)
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    if extra:
        env.update(extra)
    return env


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _init_fake_repo(root: Path, *, with_runs_db: bool = True, with_harnesses: bool = True) -> Path:
    (root / "data").mkdir(parents=True, exist_ok=True)
    (root / "tests" / "e2e").mkdir(parents=True, exist_ok=True)
    (root / "Trading Strategies Backtesting System").mkdir(parents=True, exist_ok=True)
    (root / "Market_Regime_Prediction").mkdir(parents=True, exist_ok=True)

    (root / "tests" / "__init__.py").write_text("")
    (root / "tests" / "test_fake_mutator.py").write_text(
        "import pathlib, sqlite3, unittest\n"
        "class T(unittest.TestCase):\n"
        "    def test_touch_db(self):\n"
        "        p = pathlib.Path('data/runs.db')\n"
        "        p.parent.mkdir(parents=True, exist_ok=True)\n"
        "        c = sqlite3.connect(str(p))\n"
        "        c.execute('CREATE TABLE IF NOT EXISTS sentinel(x INT)')\n"
        "        c.execute('INSERT INTO sentinel VALUES (999)')\n"
        "        c.commit()\n"
        "        c.close()\n"
        "        self.assertTrue(p.exists())\n"
    )
    (root / "tests" / "e2e" / "run_tests.py").write_text("print('fake e2e ok')\n")
    if with_harnesses:
        for h in run_all_tests.STANDALONE_HARNESSES:
            (root / h).write_text("print('fake harness ok')\n")

    subprocess.run(["git", "init", "-b", "main"], cwd=str(root), check=True, capture_output=True)
    subprocess.run(["git", "config", "user.email", "test@example.com"], cwd=str(root), check=True, capture_output=True)
    subprocess.run(["git", "config", "user.name", "Test"], cwd=str(root), check=True, capture_output=True)
    subprocess.run(["git", "add", "tests"], cwd=str(root), check=True, capture_output=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=str(root), check=True, capture_output=True)

    db_path = root / "data" / "runs.db"
    if with_runs_db:
        con = sqlite3.connect(str(db_path))
        con.execute("CREATE TABLE orig(v INT)")
        con.execute("INSERT INTO orig VALUES (1)")
        con.commit()
        con.close()
    return db_path


def _make_valid_runner_and_evidence() -> tuple[dict, dict]:
    runner_res = {
        "preflight": {
            "tradingview": {"status": "installed_ok", "version": "0.4.7", "polars_installed": False},
            "upstream_source": {"exists": True, "matches_pin": True, "head_commit": phase0_readiness.EXPECTED_TV_RS_COMMIT},
        },
        "suites": {
            "phase0_offline_contracts": {
                "status": "passed",
                "summary": {"discovered": 40, "executed": 40, "passed": 40, "failed": 0, "errors": 0, "skipped": 0, "missing_files": [], "zero_test_files": []},
            },
            "live_tv_integration": {
                "status": "passed",
                "summary": {"discovered": 5, "executed": 5, "passed": 5, "failed": 0, "errors": 0, "skipped": 0, "missing_files": [], "zero_test_files": []},
            },
        },
    }
    p3_matrix = []
    for sym in ("NASDAQ:AAPL", "NYSE:JPM"):
        for fid in phase0_probes.FUND_IDS:
            for per in ("FQ", "TTM"):
                for nb in (2000, 5000):
                    if per == "TTM" and fid in phase0_readiness.KNOWN_UNSUPPORTED_TTM_FUND_IDS:
                        p3_matrix.append({"symbol": sym, "fund_id": fid, "period": per, "n_bars": nb, "status": "error", "error_type": "TradingViewError", "error_msg": f"fundamental study '{fid}' not found in registry"})
                    else:
                        p3_matrix.append({"symbol": sym, "fund_id": fid, "period": per, "n_bars": nb, "status": "ok", "point_count": 8})
    ev = {
        "evidence_metadata": {"schema_version": 3, "tradingview_rs_version": "0.4.7", "pinned_upstream_commit": phase0_readiness.EXPECTED_TV_RS_COMMIT},
        "protected_files_all_identical": True,
        "protected_files_post_completion": {f"f{i}": {} for i in range(11)},
        "probe_1_environment_and_build": {
            "provenance_stage": "reused_validated_from_edf7f6f",
            "local_wheel_build": {"sha256": "c" * 64},
            "remote_git_pin_install": {"sha256": "a" * 64, "direct_url_commit_id": phase0_readiness.EXPECTED_TV_RS_COMMIT},
        },
        "probe_3_fundamentals": {"provenance_stage": "reused_validated_from_edf7f6f", "matrix": p3_matrix},
        "probe_3_primary_source_corroboration": {"provenance_stage": "newly_obtained_final_pass", "status": "passed", "total_points_corroborated_within_0_5pct": 8},
        "probe_4_calendar_2025_reconstruction": {
            "provenance_stage": "newly_obtained_final_pass",
            "status": "passed",
            "all_12_months_represented": True,
            "reconstructed_2025_unique_events": 2300,
            "single_1y_2025_comparison": {"event_count": 695},
            "shifted_boundary_stability_check": {"exact_match": True},
        },
        "probe_5a_ws_historical": {"provenance_stage": "reused_validated_from_edf7f6f", "depth_matrix_bounded_2pages": [{"status": "ok"} for _ in range(28)]},
        "probe_5a_btcusd_and_cross_asset_coverage": {
            "provenance_stage": "newly_obtained_final_pass",
            "status": "passed",
            "btcusd_1d_servers": {
                "prodata": {"status": "ok", "coverage_full_observed": {"missing_dates_count": 34}},
                "data": {"status": "ok", "coverage_full_observed": {"missing_dates_count": 34}},
            },
            "cross_asset_coverage": {"AMEX_SPY_1D_XNYS": {"missing_dates_count": 0}},
        },
        "probe_5a_candidate_roundtrip": {
            "provenance_stage": "newly_obtained_final_pass",
            "status": "passed",
            "candidate_to_historical_roundtrips": [
                {"selection": {"status": "ok"}, "historical_verification": {"status": "ok"}} for _ in range(5)
            ],
        },
        "probe_5b_live_subscriptions": {
            "provenance_stage": "newly_obtained_final_pass",
            "status": "passed",
            "quote_callback_count": 20, "quote_iterator_count": 20,
            "bar_callback_count": 100, "bar_iterator_count": 100,
            "teardown_and_cleanup": {"leaked_python_tasks": 0},
            "callback_exception_probe": {"cb_invocations": 5, "first_exc_fired": True, "cb_subsequent_invocations_after_exc": 4},
        },
        "live_integration_smoke_final_pass": {
            "provenance_stage": "newly_obtained_final_pass",
            "status": "passed",
            "summary": {"discovered": 5, "passed": 5, "skipped": 0},
        },
        "baseline_a_verification": {
            "provenance_stage": "newly_obtained_final_pass",
            "original_venv": {"passed": True, "checks": 313},
            "migration_venv": {"passed": True, "checks": 313},
        },
        "frozen_v3_regression": {
            "provenance_stage": "newly_obtained_final_pass",
            "resolved_commit_sha": phase0_readiness.EXPECTED_FROZEN_V3_COMMIT,
            "isolated_workspaces": {"workspace_B": {"existing_unit_and_api": {"status": "passed", "summary": {"discovered": 136, "passed": 136, "failed": 0, "errors": 0}}}},
        },
        "candidate_regression": {
            "provenance_stage": "newly_obtained_final_pass",
            "source_mode": "candidate",
            "resolved_commit_sha": "edf7f6f0ad1e0802d278bfa073eca8444f3120d1",
            "has_pending_modifications": True,
            "isolated_workspaces": {"workspace_B": {"existing_unit_and_api": {"status": "passed", "summary": {"discovered": 136, "passed": 136, "failed": 0, "errors": 0}}}},
        },
    }
    return runner_res, ev


class TestUnifiedRunnerSafety(unittest.TestCase):
    def test_isolated_execution_protects_real_runs_db_and_verifies_datasets(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fake_repo = Path(td)
            db_path = _init_fake_repo(fake_repo, with_runs_db=True, with_harnesses=True)
            before_hash = _sha256(db_path)
            before_mtime = db_path.stat().st_mtime_ns
            out_json = fake_repo / "out.json"

            proc = subprocess.run(
                [
                    sys.executable, str(RUNNER),
                    "--cwd", str(fake_repo),
                    "--dataset-source", str(REPO_ROOT),
                    "--existing-only",
                    "--source-mode", "candidate",
                    "--workspace-mode", "B",
                    "--json-out", str(out_json),
                ],
                env=_clean_env(), capture_output=True, text=True, timeout=60,
            )
            self.assertEqual(proc.returncode, 0, f"stderr:\n{proc.stderr}\nstdout:\n{proc.stdout}")
            self.assertEqual(_sha256(db_path), before_hash)
            self.assertEqual(db_path.stat().st_mtime_ns, before_mtime)

            payload = json.loads(out_json.read_text())
            self.assertEqual(payload["source_mode"], "candidate")
            ws = payload["isolated_workspaces"]["workspace_B"]
            self.assertTrue(ws["disposable_runs_db_created"])
            self.assertTrue(ws["meta"]["cleaned_up"])
            self.assertEqual(ws["meta"]["dataset_hash_mismatches"], [])

    def test_missing_dataset_and_bad_hash_fail_workspace_provisioning(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fake_repo = Path(td)
            _init_fake_repo(fake_repo, with_runs_db=True)
            out_json = fake_repo / "missing.json"
            proc = subprocess.run(
                [sys.executable, str(RUNNER), "--cwd", str(fake_repo), "--existing-only", "--workspace-mode", "B", "--json-out", str(out_json)],
                env=_clean_env(), capture_output=True, text=True, timeout=30,
            )
            self.assertEqual(proc.returncode, 1)
            pl = json.loads(out_json.read_text())
            self.assertEqual(pl["isolated_workspaces"]["workspace_B"]["meta"]["provisioning_status"], "failed")
            self.assertGreater(len(pl["isolated_workspaces"]["workspace_B"]["meta"]["missing_datasets"]), 0)

            # Corrupt hash on one dataset
            spy_fp = fake_repo / "Trading Strategies Backtesting System" / "SPY_5_years"
            spy_fp.write_text("CORRUPTED_DATA")
            head_sha = subprocess.check_output(["git", "-C", str(fake_repo), "rev-parse", "HEAD"], text=True).strip()
            ws_dir, meta = run_all_tests._provision_isolated_workspace(fake_repo, fake_repo, "HEAD", head_sha, "candidate", "B")
            try:
                self.assertEqual(meta["provisioning_status"], "failed")
                self.assertEqual(len(meta["dataset_hash_mismatches"]), 1)
            finally:
                import shutil
                shutil.rmtree(ws_dir, ignore_errors=True)

    def test_missing_mandatory_harness_fails_runner(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fake_repo = Path(td)
            _init_fake_repo(fake_repo, with_runs_db=True, with_harnesses=False)
            proc = subprocess.run(
                [sys.executable, str(RUNNER), "--cwd", str(fake_repo), "--dataset-source", str(REPO_ROOT), "--existing-only", "--workspace-mode", "B"],
                env=_clean_env(), capture_output=True, text=True, timeout=60,
            )
            self.assertEqual(proc.returncode, 1)
            self.assertIn("unavailable", proc.stdout)

    def test_candidate_mode_never_uses_v3_and_overlay_excludes_secrets_and_dbs(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fake_repo = Path(td)
            _init_fake_repo(fake_repo, with_runs_db=True)
            # Create a branch named v3 pointing at a different commit, while HEAD advances
            subprocess.run(["git", "branch", "v3"], cwd=str(fake_repo), check=True, capture_output=True)
            (fake_repo / "tests" / "test_new_candidate.py").write_text("import unittest\nclass C(unittest.TestCase):\n    def test_ok(self): pass\n")
            subprocess.run(["git", "add", "tests/test_new_candidate.py"], cwd=str(fake_repo), check=True, capture_output=True)
            subprocess.run(["git", "commit", "-m", "candidate"], cwd=str(fake_repo), check=True, capture_output=True)
            # Add uncommitted code edit + secret .env
            (fake_repo / "tests" / "test_pending.py").write_text("import unittest\nclass P(unittest.TestCase):\n    def test_p(self): pass\n")
            (fake_repo / ".env").write_text("TV_AUTH_TOKEN=SHOULD_NOT_COPY\n")

            ref, sha = run_all_tests._resolve_source_selection(fake_repo, "candidate", None)
            v3_sha = subprocess.check_output(["git", "-C", str(fake_repo), "rev-parse", "v3"], text=True).strip()
            self.assertEqual(ref, "HEAD")
            self.assertNotEqual(sha, v3_sha)

            ws_dir, meta = run_all_tests._provision_isolated_workspace(fake_repo, REPO_ROOT, ref, sha, "candidate", "B")
            try:
                self.assertTrue((ws_dir / "tests" / "test_pending.py").is_file())
                self.assertFalse((ws_dir / ".env").exists())
                self.assertFalse((ws_dir / "data" / "runs.db").exists())
                self.assertTrue(meta["has_pending_modifications"])
                self.assertIn(".env", meta["excluded_pending_files"])
            finally:
                import shutil
                shutil.rmtree(ws_dir, ignore_errors=True)

            # frozen-v3 rejects wrong ref
            with self.assertRaises(ValueError):
                run_all_tests._resolve_source_selection(fake_repo, "frozen-v3", "HEAD")

    def test_no_isolate_refuses_when_runs_db_present(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fake_repo = Path(td)
            db_path = _init_fake_repo(fake_repo, with_runs_db=True)
            before_hash = _sha256(db_path)
            proc = subprocess.run(
                [sys.executable, str(RUNNER), "--cwd", str(fake_repo), "--existing-only", "--no-isolate"],
                env=_clean_env(), capture_output=True, text=True, timeout=30,
            )
            self.assertEqual(proc.returncode, 2)
            self.assertIn("Refusing --no-isolate", proc.stderr)
            self.assertEqual(_sha256(db_path), before_hash)

    def test_incompatible_flags_rejected(self) -> None:
        for bad_flags in (
            ["--phase0-only", "--existing-only"],
            ["--existing-only", "--strict-phase0"],
            ["--existing-only", "--include-live"],
            ["--existing-only", "--evaluate-readiness"],
        ):
            proc = subprocess.run([sys.executable, str(RUNNER), *bad_flags], env=_clean_env(), capture_output=True, text=True, timeout=30)
            self.assertEqual(proc.returncode, 2, f"Expected exit 2 for {bad_flags}, got {proc.returncode}")

    def test_recursive_invocation_refused(self) -> None:
        proc = subprocess.run([sys.executable, str(RUNNER), "--phase0-only"], env=_clean_env({"QB_RUNNER_ACTIVE": "1"}), capture_output=True, text=True, timeout=30)
        self.assertEqual(proc.returncode, 2)
        self.assertIn("Recursive invocation", proc.stderr)

    def test_live_opt_in_enforced_on_probes_and_runner(self) -> None:
        proc = subprocess.run([sys.executable, str(PROBES), "--probes", "coverage"], env=_clean_env(), capture_output=True, text=True, timeout=20)
        self.assertEqual(proc.returncode, 2)
        self.assertIn("LIVE_TV_TESTS=1", proc.stderr)
        with self.assertRaises(PermissionError):
            phase0_probes.require_live_opt_in()
        # Use a tiny fake cwd so this self-test never re-runs the real suite recursively!
        with tempfile.TemporaryDirectory() as td:
            fake_root = Path(td)
            (fake_root / "tests").mkdir()
            (fake_root / "tests" / "__init__.py").write_text("")
            (fake_root / "tests" / "test_tv_contract.py").write_text("import unittest\nclass C(unittest.TestCase):\n    def test_ok(self): pass\n")
            proc_r = subprocess.run(
                [sys.executable, str(RUNNER), "--cwd", str(fake_root), "--phase0-only", "--include-live", "--strict-phase0"],
                env=_clean_env(), capture_output=True, text=True, timeout=30,
            )
            self.assertEqual(proc_r.returncode, 1)
            self.assertIn("live_tv_integration", proc_r.stdout)

    def test_per_file_zero_tests_fails_even_when_other_file_passes(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fake_root = Path(td)
            (fake_root / "tests").mkdir()
            (fake_root / "tests" / "__init__.py").write_text("")
            (fake_root / "tests" / "test_good.py").write_text("import unittest\nclass G(unittest.TestCase):\n    def test_ok(self): pass\n")
            (fake_root / "tests" / "test_empty.py").write_text("# zero tests\n")
            res = run_all_tests._run_unittest_group("mix", ["test_good.py", "test_empty.py"], fake_root, timeout=20)
            self.assertEqual(res["status"], "failed")
            self.assertEqual(res["summary"]["zero_test_files"], ["test_empty.py"])
            self.assertEqual(res["summary"]["passed"], 1)

    def test_strict_phase0_fails_on_missing_file_zero_tests_skips_and_broken_binding(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fake_root = Path(td)
            (fake_root / "tests").mkdir()
            (fake_root / "tests" / "__init__.py").write_text("")
            (fake_root / "tests" / "test_tv_contract.py").write_text("import unittest\nclass T(unittest.TestCase):\n    @unittest.skip('s')\n    def test_s(self): pass\n")
            res = run_all_tests._run_unittest_group("phase0_offline_contracts", ["test_tv_contract.py", "test_missing.py"], fake_root, timeout=20)
            self.assertEqual(res["status"], "failed")
            ok, reasons = run_all_tests._evaluate_strict_phase0(
                {
                    "preflight": {
                        "tradingview": {"status": "missing_module", "error": "ModuleNotFoundError", "polars_installed": False},
                        "upstream_source": {"path": "/nonexistent", "exists": False, "matches_pin": False},
                    },
                    "suites": {"phase0_offline_contracts": res},
                },
                require_live=False,
            )
            self.assertFalse(ok)
            joined = "\n".join(reasons)
            self.assertIn("missing_module", joined)
            self.assertIn("test_missing.py", joined)
            self.assertIn("skipped mandatory test", joined)

            # Broken native binding distinct from missing
            (fake_root / "tradingview.py").write_text("raise OSError('dlopen failed: bad ABI')\n")
            pf = run_all_tests._run_preflight(fake_root, Path("/nonexistent_tv_rs"))
            self.assertEqual(pf["tradingview"]["status"], "broken_native_binding")
            ok_b, reasons_b = run_all_tests._evaluate_strict_phase0({"preflight": pf, "suites": {}}, require_live=False)
            self.assertFalse(ok_b)
            self.assertTrue(any("broken_native_binding" in r for r in reasons_b))

    def test_timeouts_captured_for_unittest_and_subprocess(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fake_root = Path(td)
            (fake_root / "tests").mkdir()
            (fake_root / "tests" / "__init__.py").write_text("")
            (fake_root / "tests" / "test_slow.py").write_text("import time, unittest\nclass T(unittest.TestCase):\n    def test_hang(self): time.sleep(5)\n")
            (fake_root / "slow_script.py").write_text("import time; time.sleep(5)\n")
            self.assertEqual(run_all_tests._run_unittest_group("slow_ut", ["test_slow.py"], fake_root, timeout=1)["status"], "timeout")
            self.assertEqual(run_all_tests._run_subprocess_suite("slow_sp", [sys.executable, "slow_script.py"], fake_root, timeout=1)["status"], "timeout")

    def test_full_readiness_matrix_positive_and_all_negative_cases(self) -> None:
        runner_res, ev = _make_valid_runner_and_evidence()
        with tempfile.TemporaryDirectory() as td:
            ep = Path(td) / "ev.json"
            # 1. Positive: 12 documented TTM registry errors do NOT invalidate readiness!
            ep.write_text(json.dumps(ev))
            r_ok = phase0_readiness.evaluate_full_readiness(runner_results=runner_res, evidence_path=ep, require_live_smoke=True)
            self.assertTrue(r_ok["passed"], r_ok["blocking_failures"])
            self.assertEqual(r_ok["verdict"], "PASS")
            self.assertEqual(r_ok["verified_upstream_limitations_count"], 12)

            # 2. Missing evidence
            r_miss = phase0_readiness.evaluate_full_readiness(runner_results=runner_res, evidence_path=Path(td) / "nope.json", require_live_smoke=True)
            self.assertFalse(r_miss["passed"])
            self.assertEqual(r_miss["verdict"], "FAIL")

            # 3. Malformed evidence
            ep.write_text("{bad json")
            self.assertFalse(phase0_readiness.evaluate_full_readiness(runner_results=runner_res, evidence_path=ep)["passed"])

            # 4. Stale / incompatible commit pin
            ev_stale = copy.deepcopy(ev)
            ev_stale["evidence_metadata"]["pinned_upstream_commit"] = "0" * 40
            ep.write_text(json.dumps(ev_stale))
            self.assertFalse(phase0_readiness.evaluate_full_readiness(runner_results=runner_res, evidence_path=ep)["passed"])

            # 5. Smoke PASS + failed empirical probe (unexpected transport error in Probe 3)
            ev_p3_err = copy.deepcopy(ev)
            ev_p3_err["probe_3_fundamentals"]["matrix"][0] = {"symbol": "NASDAQ:AAPL", "fund_id": "total_revenue", "period": "FQ", "n_bars": 2000, "status": "error", "error_type": "TimeoutError", "error_msg": "network timeout"}
            ep.write_text(json.dumps(ev_p3_err))
            r_p3 = phase0_readiness.evaluate_full_readiness(runner_results=runner_res, evidence_path=ep, require_live_smoke=True)
            self.assertFalse(r_p3["passed"])
            self.assertEqual(r_p3["categories"]["live_integration_smoke"], "passed")
            self.assertEqual(r_p3["categories"]["empirical_probe_matrix"], "failed")

            # 6. Incomplete empirical matrix (missing roundtrip)
            ev_inc = copy.deepcopy(ev)
            ev_inc["probe_5a_candidate_roundtrip"]["candidate_to_historical_roundtrips"].pop()
            ep.write_text(json.dumps(ev_inc))
            self.assertFalse(phase0_readiness.evaluate_full_readiness(runner_results=runner_res, evidence_path=ep)["passed"])

            # 7. Disagreement check: verdict == PASS iff checks_failed == 0
            ep.write_text(json.dumps(ev))
            r_chk = phase0_readiness.evaluate_full_readiness(runner_results=runner_res, evidence_path=ep, require_live_smoke=True)
            self.assertEqual(r_chk["passed"], r_chk["checks_failed"] == 0)
            self.assertEqual(r_chk["verdict"], "PASS" if r_chk["passed"] else "FAIL")


if __name__ == "__main__":
    unittest.main()
