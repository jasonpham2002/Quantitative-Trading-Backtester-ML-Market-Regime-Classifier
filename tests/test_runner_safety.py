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
from typing import Any, Callable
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

    depth_matrix = []
    for srv in ("prodata", "data"):
        for sym in ("AMEX:SPY", "COINBASE:BTCUSD"):
            for iv in ("1m", "5m", "15m", "1h", "4h", "1D", "1W"):
                depth_matrix.append({
                    "server": srv, "symbol": sym, "interval": iv, "status": "ok",
                    "bars": 100, "first_utc": "2024-01-01T00:00:00+00:00", "last_utc": "2026-12-20T00:00:00+00:00",
                    "monotonic": True, "duplicate_ts": 0, "pages_fetched": 1,
                    "pagination_stop": "reached_from", "is_complete": True, "dropped_rows": 0,
                })

    roundtrips = []
    for q, canon, ccy, tp in (
        ("SPY", "AMEX:SPY", "USD", "fund"),
        ("AAPL", "NASDAQ:AAPL", "USD", "stock"),
        ("BTCUSD", "COINBASE:BTCUSD", "USD", "spot"),
        ("BTCUSDT", "BINANCE:BTCUSDT", "USDT", "spot"),
        ("EURUSD", "FX_IDC:EURUSD", "USD", "forex"),
    ):
        roundtrips.append({
            "query": q, "expected_canonical": canon,
            "selection": {"status": "ok", "selected": {"canonical_id": canon, "currency_code": ccy, "type": tp}},
            "derived_request": {"derived_canonical_id": canon},
            "historical_verification": {"status": "ok", "returned_symbol_info_id": canon, "bars_count": 5},
        })

    def _ws_block(is_a: bool) -> dict:
        fails = [phase0_readiness.KNOWN_PREEXISTING_WSA_FAILURE] if is_a else []
        m2_err = (
            '  File "/tmp/ws/tests/challenge_m2_harness.py", line 383\n'
            '    """predict must correctly handle threshold=0.0 (all 1s), threshold=1.0 (all 0s)."""\n'
            'SyntaxError: invalid decimal literal\n'
        )
        m3_err = (
            "FAIL: test_16_spy_benchmark_metrics_thresholds (__main__.Milestone3RecurrentChallengeHarness.test_16_spy_benchmark_metrics_thresholds)\n"
            "AssertionError: 0.8482743164500225 not greater than or equal to 0.85 : GRU ROC-AUC 0.8483 < 0.85\n"
            "Ran 19 tests in 2.604s\n"
            "FAILED (failures=1)\n"
        )
        return {
            "status": "executed", "cleaned_up": True, "missing_datasets": [], "dataset_hash_mismatches": [],
            "existing_unit_and_api": {
                "status": "failed" if is_a else "passed",
                "summary": {"discovered": 136, "executed": 136, "passed": 135 if is_a else 136, "failed": 1 if is_a else 0, "errors": 0, "skipped": 0, "failures": fails},
            },
            "e2e_4tier": {"status": "passed", "summary": {"discovered": 89, "executed": 89, "passed": 89, "skipped": 0, "failed": 0, "errors": 0}},
            "standalone_harnesses": {
                "tests/challenge_m1_harness.py": {"status": "passed"},
                "tests/challenge_m2_harness.py": {"status": "failed", "stderr_tail": m2_err},
                "tests/challenge_m3_harness.py": {"status": "failed", "stderr_tail": m3_err},
                "tests/challenge_m4_harness.py": {"status": "passed"},
                "tests/stress_test_challenger2.py": {"status": "passed"},
            },
        }

    ev = {
        "evidence_metadata": {
            "schema_version": 3,
            "tradingview_rs_version": "0.4.7",
            "pinned_upstream_commit": phase0_readiness.EXPECTED_TV_RS_COMMIT,
            "frozen_v3_commit": phase0_readiness.EXPECTED_FROZEN_V3_COMMIT,
            "checkpoint_0fd45694": phase0_readiness.EXPECTED_CHECKPOINT_0FD45694,
            "checkpoint_edf7f6f": phase0_readiness.EXPECTED_CHECKPOINT_EDF7F6F,
        },
        "protected_files_all_identical": True,
        "protected_files_post_completion": {p: {} for p in sorted(phase0_readiness.FROZEN_PROTECTED_FILES_11)},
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
        "probe_5a_ws_historical": {
            "provenance_stage": "reused_validated_from_edf7f6f",
            "depth_matrix_bounded_2pages": depth_matrix,
            "adjustment_price_verification": [{"symbol": "AMEX:SPY", "overlap_bars": 500, "bars_diff_div_vs_splits": 499}],
            "session_hour_verification_spy_15m": [
                {"session": s, "status": "ok", "bars": 120}
                for s in ("regular", "extended", "premarket", "postmarket")
            ],
            "early_close_verification_spy_1h": {"status": "ok", "thanksgiving_2025_11_27_bars": 0, "black_friday_2025_11_28_bars": 4},
            "drop_incomplete_last_bar_verification": [{"symbol": "COINBASE:BTCUSD", "keep_len": 5, "drop_len": 4}],
            "extended_hours_polling_probe": {"status": "ok", "bars": 10, "latency_sec": 0.274},
        },
        "probe_5a_btcusd_and_cross_asset_coverage": {
            "provenance_stage": "newly_obtained_final_pass",
            "status": "passed",
            "btcusd_1d_servers": {
                "prodata": {"status": "ok", "coverage_full_observed": {"missing_dates_count": 34}},
                "data": {"status": "ok", "coverage_full_observed": {"missing_dates_count": 34}},
            },
            "cross_asset_coverage": {
                "AMEX_SPY_1D_XNYS": {"missing_dates_count": 0},
                "AMEX_SPY_1h_thanksgiving_window": {"status": "ok"},
                "FX_IDC_EURUSD_1D_2024_2025": {"status": "ok"},
            },
        },
        "probe_5a_candidate_roundtrip": {
            "provenance_stage": "newly_obtained_final_pass",
            "status": "passed",
            "candidate_to_historical_roundtrips": roundtrips,
            "fxcm_prefix_vs_source_id_probe": {
                "found_candidate": True,
                "get_historical_attempts": {"prefix_FX": {"status": "ok"}, "source_id_FXCM": {"status": "error"}},
            },
        },
        "probe_5b_live_subscriptions": {
            "provenance_stage": "newly_obtained_final_pass",
            "status": "passed",
            "quote_callback_count": 20, "quote_iterator_count": 20,
            "bar_callback_count": 100, "bar_iterator_count": 100,
            "teardown_and_cleanup": {
                "resources_acquired": ["quote_sub", "bar_sub"],
                "stop_attempted": ["quote_sub", "bar_sub"],
                "stop_completed": ["quote_sub", "bar_sub"],
                "stop_errors": {}, "iter_errors": {},
                "setup_error": None, "runtime_error": None,
                "quote_callbacks_after_stop": 0, "bar_callbacks_after_stop": 0,
                "leaked_python_tasks": 0,
            },
            "callback_exception_probe": {
                "cb_invocations": 5, "cb_exceptions_raised": 1, "first_exc_fired": True,
                "cb_subsequent_invocations_after_exc": 4, "stop_ok": True, "iter_error": None,
                "leaked_python_tasks": 0,
            },
        },
        "live_integration_smoke_final_pass": {
            "provenance_stage": "newly_obtained_final_pass",
            "status": "passed",
            "summary": {"discovered": 5, "passed": 5, "failed": 0, "errors": 0, "skipped": 0},
        },
        "baseline_a_verification": {
            "provenance_stage": "newly_obtained_final_pass",
            "original_venv": {"passed": True, "checks": 313},
            "migration_venv": {"passed": True, "checks": 313},
        },
        "frozen_v3_regression": {
            "provenance_stage": "newly_obtained_final_pass",
            "resolved_commit_sha": phase0_readiness.EXPECTED_FROZEN_V3_COMMIT,
            "isolated_workspaces": {"workspace_A": _ws_block(True), "workspace_B": _ws_block(False)},
        },
        "candidate_regression": {
            "provenance_stage": "newly_obtained_final_pass",
            "source_mode": "candidate",
            "resolved_commit_sha": "ed33788a2bd38ca9dd885ffb09e13d4a6b0b3fdc",
            "git_tree_sha": "1" * 40,
            "modified_files": {"scripts/run_all_tests.py": "3" * 64},
            "added_files": {},
            "deleted_files": [],
            "renamed_files": [],
            "candidate_snapshot_fingerprint": hashlib.sha256(
                json.dumps(
                    {
                        "added_files": {},
                        "deleted_files": [],
                        "git_tree_sha": "1" * 40,
                        "modified_files": {"scripts/run_all_tests.py": "3" * 64},
                        "renamed_files": [],
                    },
                    sort_keys=True,
                    separators=(",", ":"),
                ).encode("utf-8")
            ).hexdigest(),
            "has_pending_modifications": True,
            "pending_file_hashes": {"scripts/run_all_tests.py": "3" * 64},
            "execution_source_fingerprint": "2" * 64,
            "regression_delta": {"has_new_regression": False},
            "isolated_workspaces": {"workspace_A": _ws_block(True), "workspace_B": _ws_block(False)},
        },
    }
    return runner_res, ev


class TestUnifiedRunnerSafety(unittest.TestCase):
    def test_default_candidate_covers_each_offline_unit_file_once(self):
        from unittest.mock import patch

        with (
            tempfile.TemporaryDirectory() as cwd,
            patch.dict(os.environ, _clean_env(), clear=True),
            patch.object(sys, "argv", [str(RUNNER), "--no-isolate", "--cwd", cwd]),
            patch.object(run_all_tests, "_run_existing_suites_in_dir", return_value={}) as existing,
            patch.object(run_all_tests, "_run_unittest_group", return_value={"status": "passed"}) as group,
        ):
            self.assertEqual(run_all_tests.main(), 0)
        existing.assert_called_once()
        actual = run_all_tests._discover_existing_unit_patterns(REPO_ROOT)
        for call in group.call_args_list:
            actual.extend(call.args[1])
        expected = [p.name for p in (REPO_ROOT / "tests").glob("test_*.py")
                    if p.name not in run_all_tests.LIVE_TESTS]
        self.assertCountEqual(actual, expected)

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
                self.assertIn(".env", [x["path"] for x in meta["excluded_pending_files"]])
                self.assertTrue(len(meta["candidate_snapshot_fingerprint"]) == 64)
                self.assertTrue(len(meta["git_tree_sha"]) == 40)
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
            ["--phase1-only", "--phase0-only"],
            ["--phase1-only", "--existing-only"],
            ["--phase1-only", "--strict-phase0"],
            ["--phase1-only", "--include-live"],
            ["--phase1-only", "--evaluate-readiness"],
            ["--existing-only", "--strict-phase0"],
            ["--existing-only", "--include-live"],
            ["--existing-only", "--evaluate-readiness"],
            ["--existing-only", "--evaluate-phase1-readiness"],
            ["--phase0-only", "--evaluate-phase1-readiness"],
            ["--phase1-only", "--evaluate-phase1-readiness"],
            ["--evaluate-readiness", "--evaluate-phase1-readiness"],
        ):
            proc = subprocess.run([sys.executable, str(RUNNER), *bad_flags], env=_clean_env(), capture_output=True, text=True, timeout=30)
            self.assertEqual(proc.returncode, 2, f"Expected exit 2 for {bad_flags}, got {proc.returncode}")
        self.assertEqual(run_all_tests._is_safe_overlay_path(".env.example"), (True, None))
        self.assertEqual(run_all_tests._is_safe_overlay_path(".env"), (False, "secret_env"))
        self.assertEqual(run_all_tests._is_safe_overlay_path(".env.local"), (False, "secret_env"))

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

    def test_readiness_rejects_non_dict_roots_schemas_duplicates_and_bad_provenance(self) -> None:
        """Phase 1A (A-01..A-06): Exhaustive negative tests for readiness evaluator false positives."""
        runner_res, ev = _make_valid_runner_and_evidence()
        with tempfile.TemporaryDirectory() as td:
            ep = Path(td) / "ev.json"

            # Non-object & empty JSON roots MUST fail safely (never skip empirical validation!)
            for raw in ("null", "[]", "[1, 2]", '"hello"', "123", "true", "false", "{}"):
                ep.write_text(raw)
                res = phase0_readiness.evaluate_full_readiness(runner_results=runner_res, evidence_path=ep, require_live_smoke=True)
                self.assertFalse(res["passed"], f"Expected FAIL for root={raw}")
                self.assertEqual(res["verdict"], "FAIL")

            # Unsupported schema versions & unknown provenance stages
            for bad_sv in (1, 2, 99, True, "", "3"):
                bad_ev = copy.deepcopy(ev)
                bad_ev["evidence_metadata"]["schema_version"] = bad_sv
                ep.write_text(json.dumps(bad_ev))
                self.assertFalse(phase0_readiness.evaluate_full_readiness(runner_results=runner_res, evidence_path=ep)["passed"])

            bad_prov = copy.deepcopy(ev)
            bad_prov["probe_1_environment_and_build"]["provenance_stage"] = "invented_stage"
            ep.write_text(json.dumps(bad_prov))
            self.assertFalse(phase0_readiness.evaluate_full_readiness(runner_results=runner_res, evidence_path=ep)["passed"])

            # Reused live smoke MUST be labeled historical_evidence_revalidated (never freshly passed)
            ep.write_text(json.dumps(ev))
            r_hist = phase0_readiness.evaluate_full_readiness(runner_results=runner_res, evidence_path=ep, require_live_smoke=False)
            self.assertTrue(r_hist["passed"], r_hist["blocking_failures"])
            self.assertEqual(r_hist["categories"]["live_integration_smoke"], "historical_evidence_revalidated")

            # Duplicate fundamental row totaling 56 MUST fail
            dup_f = copy.deepcopy(ev)
            dup_f["probe_3_fundamentals"]["matrix"][-1] = copy.deepcopy(dup_f["probe_3_fundamentals"]["matrix"][0])
            ep.write_text(json.dumps(dup_f))
            self.assertFalse(phase0_readiness.evaluate_full_readiness(runner_results=runner_res, evidence_path=ep)["passed"])

            # Previously unsupported TTM suddenly returning points flags contract change requiring review
            chg_f = copy.deepcopy(ev)
            for row in chg_f["probe_3_fundamentals"]["matrix"]:
                if row["period"] == "TTM" and row["fund_id"] == "return_on_equity":
                    row.clear()
                    row.update({"symbol": "NASDAQ:AAPL", "fund_id": "return_on_equity", "period": "TTM", "n_bars": 2000, "status": "ok", "point_count": 8})
                    break
            ep.write_text(json.dumps(chg_f))
            r_chg = phase0_readiness.evaluate_full_readiness(runner_results=runner_res, evidence_path=ep)
            self.assertFalse(r_chg["passed"])
            self.assertTrue(any("contract_change" in b for b in r_chg["blocking_failures"]))

            # Duplicate / substituted / anonymous historical depth rows totaling 28 MUST fail
            dup_d = copy.deepcopy(ev)
            dup_d["probe_5a_ws_historical"]["depth_matrix_bounded_2pages"][-1] = copy.deepcopy(dup_d["probe_5a_ws_historical"]["depth_matrix_bounded_2pages"][0])
            ep.write_text(json.dumps(dup_d))
            self.assertFalse(phase0_readiness.evaluate_full_readiness(runner_results=runner_res, evidence_path=ep)["passed"])

            anon_d = copy.deepcopy(ev)
            anon_d["probe_5a_ws_historical"]["depth_matrix_bounded_2pages"] = [{"status": "ok"} for _ in range(28)]
            ep.write_text(json.dumps(anon_d))
            self.assertFalse(phase0_readiness.evaluate_full_readiness(runner_results=runner_res, evidence_path=ep)["passed"])

            # Wrong canonical identity or empty bar count in round trips MUST fail
            bad_rt = copy.deepcopy(ev)
            bad_rt["probe_5a_candidate_roundtrip"]["candidate_to_historical_roundtrips"][0]["historical_verification"]["returned_symbol_info_id"] = "NASDAQ:QQQ"
            ep.write_text(json.dumps(bad_rt))
            self.assertFalse(phase0_readiness.evaluate_full_readiness(runner_results=runner_res, evidence_path=ep)["passed"])

            zero_rt = copy.deepcopy(ev)
            zero_rt["probe_5a_candidate_roundtrip"]["candidate_to_historical_roundtrips"][0]["historical_verification"]["bars_count"] = 0
            ep.write_text(json.dumps(zero_rt))
            self.assertFalse(phase0_readiness.evaluate_full_readiness(runner_results=runner_res, evidence_path=ep)["passed"])

            # Streaming: zero subsequent cb invocations, missing stop_completed, non-empty iter_errors
            for mut_fn in (
                lambda x: x["probe_5b_live_subscriptions"]["callback_exception_probe"].update({"cb_subsequent_invocations_after_exc": 0}),
                lambda x: x["probe_5b_live_subscriptions"]["teardown_and_cleanup"].update({"stop_completed": ["quote_sub"]}),
                lambda x: x["probe_5b_live_subscriptions"]["teardown_and_cleanup"].update({"iter_errors": {"bar_iter": "RuntimeError"}}),
            ):
                bad_s = copy.deepcopy(ev)
                mut_fn(bad_s)
                ep.write_text(json.dumps(bad_s))
                self.assertFalse(phase0_readiness.evaluate_full_readiness(runner_results=runner_res, evidence_path=ep)["passed"])

            # Candidate source missing fingerprint or failing E2E/changed m2 signature MUST fail
            no_fp = copy.deepcopy(ev)
            no_fp["candidate_regression"].pop("candidate_snapshot_fingerprint")
            ep.write_text(json.dumps(no_fp))
            self.assertFalse(phase0_readiness.evaluate_full_readiness(runner_results=runner_res, evidence_path=ep)["passed"])

            bad_e2e = copy.deepcopy(ev)
            bad_e2e["candidate_regression"]["isolated_workspaces"]["workspace_B"]["e2e_4tier"]["status"] = "failed"
            ep.write_text(json.dumps(bad_e2e))
            self.assertFalse(phase0_readiness.evaluate_full_readiness(runner_results=runner_res, evidence_path=ep)["passed"])

            bad_m2 = copy.deepcopy(ev)
            bad_m2["candidate_regression"]["isolated_workspaces"]["workspace_B"]["standalone_harnesses"]["tests/challenge_m2_harness.py"]["stderr_tail"] = "ImportError: boom"
            ep.write_text(json.dumps(bad_m2))
            self.assertFalse(phase0_readiness.evaluate_full_readiness(runner_results=runner_res, evidence_path=ep)["passed"])

    def test_phase1a_coverage_fx_and_sec_vintage_helpers(self) -> None:
        """Phase 1A (A-07..A-11): Empty coverage, consecutive sessions, DST FX, vintage-independent SEC."""
        import datetime as _dt

        # A-07: Empty response with explicit bounds reports ALL expected sessions missing
        emp_eq = phase0_probes.analyze_daily_coverage([], "XNYS", start_date="2025-11-24", end_date="2025-11-28")
        self.assertEqual(emp_eq["expected_slots"], 4)  # Mon, Tue, Wed, Fri (Thu Thanksgiving closed)
        self.assertEqual(emp_eq["missing_dates_count"], 4)
        self.assertEqual(emp_eq["longest_consecutive_gap"], 4)
        self.assertFalse(emp_eq["closure_only_window"])
        self.assertFalse(emp_eq["expected_session_coverage_complete"])

        # Closure-only holiday weekend
        emp_hol = phase0_probes.analyze_daily_coverage([], "XNYS", start_date="2025-11-27", end_date="2025-11-27")
        self.assertEqual(emp_hol["expected_slots"], 0)
        self.assertTrue(emp_hol["closure_only_window"])

        # Unknown bounds empty response
        emp_unk = phase0_probes.analyze_daily_coverage([], "CRYPTO_24_7")
        self.assertFalse(emp_unk["bounds_known"])
        self.assertIsNone(emp_unk["expected_slots"])
        self.assertFalse(emp_unk["pagination_independently_proves_gap_free"])

        # A-08: Consecutive expected sessions across weekend & Thanksgiving holiday
        def _utc_ts(y: int, m: int, d: int, hh: int = 14, mm: int = 30) -> int:
            return int(_dt.datetime(y, m, d, hh, mm, tzinfo=_dt.timezone.utc).timestamp())

        # Fri 2025-11-21 + Mon 2025-11-24 missing -> 2 consecutive equity sessions, 1 each on crypto
        wknd_bars = [_utc_ts(2025, 11, 20), _utc_ts(2025, 11, 25)]
        eq_wknd = phase0_probes.analyze_daily_coverage(wknd_bars, "XNYS", start_date="2025-11-20", end_date="2025-11-25")
        self.assertEqual(eq_wknd["longest_consecutive_gap"], 2)
        cr_bars = [_utc_ts(2025, 11, 20, 0, 0), _utc_ts(2025, 11, 22, 0, 0), _utc_ts(2025, 11, 23, 0, 0), _utc_ts(2025, 11, 25, 0, 0)]
        cr_wknd = phase0_probes.analyze_daily_coverage(cr_bars, "CRYPTO_24_7", start_date="2025-11-20", end_date="2025-11-25")
        self.assertEqual(cr_wknd["missing_dates"], ["2025-11-21", "2025-11-24"])
        self.assertEqual(cr_wknd["longest_consecutive_gap"], 1)

        # Wed 2025-11-26 + Fri 2025-11-28 missing across Thanksgiving (Thu closed) -> 2 consecutive equity sessions!
        tg_bars = [_utc_ts(2025, 11, 25), _utc_ts(2025, 12, 1)]
        eq_tg = phase0_probes.analyze_daily_coverage(tg_bars, "XNYS", start_date="2025-11-25", end_date="2025-12-01")
        self.assertEqual(eq_tg["missing_dates"], ["2025-11-26", "2025-11-28"])
        self.assertEqual(eq_tg["longest_consecutive_gap"], 2)

        # A-09: FX DST-aware 17:00 ET boundary (winter EST 22:00Z, summer EDT 21:00Z & 22:00Z)
        self.assertEqual(phase0_probes.interpret_fx_daily_session_date(_utc_ts(2025, 1, 5, 22, 0)), "2025-01-06")   # Sun EST -> Mon
        self.assertEqual(phase0_probes.interpret_fx_daily_session_date(_utc_ts(2025, 7, 6, 21, 0)), "2025-07-07")   # Sun EDT 17:00 ET -> Mon
        self.assertEqual(phase0_probes.interpret_fx_daily_session_date(_utc_ts(2025, 7, 6, 22, 0)), "2025-07-07")   # Sun EDT 18:00 ET -> Mon
        self.assertEqual(phase0_probes.interpret_fx_daily_session_date(_utc_ts(2025, 3, 9, 21, 0)), "2025-03-10")   # Spring-forward Sun -> Mon
        self.assertEqual(phase0_probes.interpret_fx_daily_session_date(_utc_ts(2025, 11, 2, 22, 0)), "2025-11-03")  # Fall-back Sun -> Mon

        # A-11: SEC vintage selection ignores numeric proximity (picks original 10-Q even if 10-Q/A matches value!)
        sec_rows = [
            {"tag": "Revenues", "end": "2024-12-28", "val": 100.0, "fp": "Q1", "fy": 2025, "form": "10-Q", "filed": "2025-01-31", "accn": "0001"},
            {"tag": "Revenues", "end": "2024-12-28", "val": 105.0, "fp": "Q1", "fy": 2025, "form": "10-Q/A", "filed": "2025-06-15", "accn": "0002"},
        ]
        picked = phase0_probes.select_sec_filing_vintage(sec_rows, _dt.date(2024, 12, 31))
        self.assertEqual(picked["original_filing"]["form"], "10-Q")
        self.assertEqual(picked["original_filing"]["val"], 100.0)
        self.assertEqual(picked["latest_reported_filing"]["form"], "10-Q/A")
        self.assertEqual(picked["latest_reported_filing"]["val"], 105.0)

    def test_h01_h02_h03_hardening_negative_regressions(self) -> None:
        """H-01, H-02, H-03: Candidate fingerprint recomputation, exact M2/M3 signatures, malformed JSON, 56-error probe."""
        runner_res, ev = _make_valid_runner_and_evidence()

        # H-03: All-56-error matrix MUST fail evaluate_fundamentals_56_results (never pass by count!)
        all_err_56 = []
        for sym in ("NASDAQ:AAPL", "NYSE:JPM"):
            for fid in phase0_probes.FUND_IDS:
                for per in ("FQ", "TTM"):
                    for nb in (2000, 5000):
                        all_err_56.append({"symbol": sym, "fund_id": fid, "period": per, "n_bars": nb, "status": "error", "error_type": "TimeoutError", "error_msg": "boom"})
        eval_bad56 = phase0_probes.evaluate_fundamentals_56_results(all_err_56)
        self.assertEqual(eval_bad56["status"], "failed")
        self.assertEqual(eval_bad56["succeeded"], 0)
        self.assertEqual(len(eval_bad56["unexpected_errors"]), 56)

        # Exact 44 ok + 12 verified unsupported TTM passes
        valid_56 = copy.deepcopy(ev["probe_3_fundamentals"]["matrix"])
        eval_ok56 = phase0_probes.evaluate_fundamentals_56_results(valid_56)
        self.assertEqual(eval_ok56["status"], "passed")
        self.assertEqual(eval_ok56["succeeded"], 44)
        self.assertEqual(eval_ok56["verified_unsupported_ttm"], 12)

        # H-02: Exact M2 & M3 signature rejection cases
        self.assertFalse(phase0_readiness.match_known_m2_signature("")[0])
        self.assertFalse(phase0_readiness.match_known_m2_signature("File tests/challenge_m2_harness.py, line 99\nSyntaxError: bad")[0])
        self.assertFalse(phase0_readiness.match_known_m2_signature("challenge_m2_harness.py line 383 SyntaxError: invalid decimal literal threshold=0.0\nSyntaxError: extra")[0])
        self.assertFalse(phase0_readiness.match_known_m3_signature("")[0])
        self.assertFalse(phase0_readiness.match_known_m3_signature("Ran 19 tests\nFAILED (failures=2)\nFAIL: test_16_spy_benchmark_metrics_thresholds\nGRU ROC-AUC 0.8483 < 0.85")[0])
        self.assertFalse(phase0_readiness.match_known_m3_signature("Ran 19 tests\nFAILED (failures=1)\nFAIL: test_01_other\nGRU ROC-AUC 0.8483 < 0.85")[0])
        self.assertFalse(phase0_readiness.match_known_m3_signature("Ran 19 tests\nFAILED (failures=1)\nFAIL: test_16_spy_benchmark_metrics_thresholds\nGRU ROC-AUC 0.5000 < 0.85")[0])

        with tempfile.TemporaryDirectory() as td:
            ep = Path(td) / "ev.json"
            # H-02: Tampered candidate_snapshot_fingerprint & tampered pending_file_hashes MUST fail!
            bad_fp = copy.deepcopy(ev)
            bad_fp["candidate_regression"]["candidate_snapshot_fingerprint"] = "f" * 64
            ep.write_text(json.dumps(bad_fp))
            r_fp = phase0_readiness.evaluate_full_readiness(runner_results=runner_res, evidence_path=ep)
            self.assertFalse(r_fp["passed"])
            self.assertTrue(any("candidate_snapshot_fingerprint mismatch" in b for b in r_fp["blocking_failures"]))

            bad_pfh = copy.deepcopy(ev)
            bad_pfh["candidate_regression"]["pending_file_hashes"]["scripts/run_all_tests.py"] = "e" * 64
            ep.write_text(json.dumps(bad_pfh))
            self.assertFalse(phase0_readiness.evaluate_full_readiness(runner_results=runner_res, evidence_path=ep)["passed"])

            # H-02: Live repo tree mismatch on valid-format unrelated commit SHA MUST fail!
            bad_git = copy.deepcopy(ev)
            bad_git["candidate_regression"]["resolved_commit_sha"] = "0" * 40
            ok_live, probs_live, _ = phase0_readiness.verify_candidate_source_provenance(bad_git["candidate_regression"], repo_root=REPO_ROOT)
            self.assertFalse(ok_live)
            self.assertTrue(any("does not exist" in p for p in probs_live))

            # H-03: Malformed nested JSON types MUST fail cleanly without raising TypeError/AttributeError!
            mal_cases = [
                lambda x: x["probe_3_fundamentals"]["matrix"].__setitem__(0, {"symbol": ["NASDAQ:AAPL"], "fund_id": "total_revenue", "period": "FQ", "n_bars": 2000, "status": "ok", "point_count": 8}),
                lambda x: x["probe_5a_ws_historical"]["session_hour_verification_spy_15m"].__setitem__(0, {"session": {"bad": 1}, "status": "ok", "bars": 10}),
                lambda x: x["probe_5a_ws_historical"]["depth_matrix_bounded_2pages"].__setitem__(0, {"server": "prodata", "symbol": "AMEX:SPY", "interval": ["1D"], "status": "ok", "bars": 10}),
                lambda x: x.__setitem__("probe_5b_live_subscriptions", None),
                lambda x: x["probe_5b_live_subscriptions"]["teardown_and_cleanup"].update({"resources_acquired": [["quote_sub"]]}),
                lambda x: x["probe_5a_candidate_roundtrip"]["candidate_to_historical_roundtrips"][0].update({"expected_canonical": ["AMEX:SPY"]}),
                lambda x: x.__setitem__("evidence_metadata", ["bad"]),
                lambda x: x["evidence_metadata"].update({"acknowledged_contract_changes": {"bad": 1}}),
            ]
            for idx, mut in enumerate(mal_cases):
                m_ev = copy.deepcopy(ev)
                mut(m_ev)
                ep.write_text(json.dumps(m_ev))
                res_m = phase0_readiness.evaluate_full_readiness(runner_results=runner_res, evidence_path=ep)
                self.assertFalse(res_m["passed"], f"Malformed case {idx} should fail cleanly")

            # H-01: Default runner MUST fail (NOT silently omit) when a mandatory Phase 1 test file is missing!
            fake_root = Path(td) / "no_p1"
            (fake_root / "tests").mkdir(parents=True)
            (fake_root / "tests" / "__init__.py").write_text("")
            (fake_root / "tests" / "test_tv_contract.py").write_text("import unittest\nclass C(unittest.TestCase):\n    def test_ok(self): pass\n")
            res_miss = run_all_tests._run_unittest_group("phase1_offline_contracts", list(run_all_tests.PHASE1_OFFLINE_TESTS), fake_root, timeout=15)
            self.assertEqual(res_miss["status"], "failed")
            self.assertTrue(res_miss["summary"]["missing_files"])

    def test_evaluate_phase1_readiness_positive_and_negative(self) -> None:
        """H-01, H-02, H-03: Direct positive & negative checks for 8-category evaluate_phase1_readiness."""
        ev0_real = REPO_ROOT / "docs" / "tradingview-rs" / "phase-0-evidence.json"
        self.assertTrue(ev0_real.is_file())
        ev0_obj = json.loads(ev0_real.read_text(encoding="utf-8"))
        head_sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=REPO_ROOT, text=True).strip()
        head_tree = subprocess.check_output(["git", "rev-parse", "HEAD^{tree}"], cwd=REPO_ROOT, text=True).strip()
        exec_fp_res = phase0_readiness.compute_execution_source_fingerprint_for_repo(REPO_ROOT, head_sha)
        self.assertTrue(exec_fp_res["ok"])
        exec_fp = exec_fp_res["execution_source_fingerprint"]
        snap_fp = hashlib.sha256(
            json.dumps(
                {
                    "git_tree_sha": head_tree,
                    "modified_files": {},
                    "added_files": {},
                    "deleted_files": [],
                    "renamed_files": [],
                },
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8")
        ).hexdigest()

        m2_err = (
            "  File \"tests/challenge_m2_harness.py\", line 383\n"
            "    threshold=0.0 (all 1s), threshold=1.0 (all 0s)\n"
            "SyntaxError: invalid decimal literal\n"
        )
        m3_err = (
            "Ran 19 tests in 1.2s\n"
            "FAILED (failures=1)\n"
            "FAIL: test_16_spy_benchmark_metrics_thresholds (__main__.Milestone3RecurrentChallengeHarness.test_16_spy_benchmark_metrics_thresholds)\n"
            "AssertionError: 0.8482743164500225 not greater than or equal to 0.85 : GRU ROC-AUC 0.8483 < 0.85\n"
        )

        def _make_ids(prefix: str, count: int, anchors: list[str] | None = None) -> list[str]:
            base = list(anchors or [])
            i = 0
            while len(base) < count:
                cand = f"{prefix}.test_case_{i:03d}"
                i += 1
                if cand not in base:
                    base.append(cand)
            return base[:count]

        def _build_per_file_ids(files_counts: dict[str, int], anchors: list[str] | None = None) -> tuple[list[str], dict[str, list[str]]]:
            pf_ids: dict[str, list[str]] = {fk: [] for fk in files_counts}
            for anch in (anchors or []):
                mod = anch.split(".")[1]
                fk = f"{mod}.py"
                if fk in pf_ids and len(pf_ids[fk]) < files_counts[fk]:
                    pf_ids[fk].append(anch)
            all_ids: list[str] = []
            for fk, cnt in files_counts.items():
                mod = fk[:-3]
                idx = 0
                while len(pf_ids[fk]) < cnt:
                    cand = f"tests.{mod}.T.test_case_{idx:03d}"
                    idx += 1
                    if cand not in pf_ids[fk]:
                        pf_ids[fk].append(cand)
                all_ids.extend(pf_ids[fk])
            return all_ids, pf_ids

        unit_file_counts = {
            "test_adversarial_m2_challenger3.py": 14,
            "test_adversarial_m2_challenger4.py": 9,
            "test_adversarial_m3_challenger.py": 11,
            "test_adversarial_m4_challenger.py": 14,
            "test_ml_ensembles_and_pure_ml.py": 5,
            "test_stress_m2_challenger2.py": 29,
            "test_stress_m3_challenger2.py": 25,
            "test_v2_features.py": 7,
            "test_v3_features.py": 9,
            "test_web_engine_and_api.py": 13,
        }
        unit_ids_136, unit_pf_ids_136 = _build_per_file_ids(unit_file_counts, [phase0_readiness.KNOWN_PREEXISTING_WSA_FAILURE_ID])
        e2e_ids_89 = _make_ids("tests.e2e.test_tier1_features.T", 89)
        p0_file_counts = {
            "test_tv_contract.py": 10,
            "test_legacy_regression_baselines.py": 10,
            "test_runner_safety.py": 20,
            "test_streaming_failure_paths.py": 23,
        }
        p0_ids_63, p0_pf_ids_63 = _build_per_file_ids(p0_file_counts, sorted(phase0_readiness.MANDATORY_PHASE0_ANCHOR_TEST_IDS))
        p1_file_counts = {
            "test_tv_provider_and_cache.py": 16,
            "test_phase1_hardening.py": 12,
        }
        p1_ids_28, p1_pf_ids_28 = _build_per_file_ids(p1_file_counts, sorted(phase0_readiness.MANDATORY_PHASE1_ANCHOR_TEST_IDS))
        live_ids_7 = sorted(phase0_readiness.MANDATORY_LIVE_TEST_IDS)
        live_pf_ids_7 = {"test_live_tv_integration.py": list(live_ids_7)}

        def _make_ws_block(sha: str, is_cand: bool) -> dict[str, Any]:
            harnesses = {
                h: ({"status": "failed", "stderr_tail": m2_err, "stdout_tail": ""} if h == "tests/challenge_m2_harness.py"
                    else {"status": "failed", "stderr_tail": m3_err, "stdout_tail": ""} if h == "tests/challenge_m3_harness.py"
                    else {"status": "passed", "stderr_tail": "", "stdout_tail": ""})
                for h in phase0_readiness.EXPECTED_STANDALONE_HARNESSES
            }
            ws_a = {
                "status": "executed",
                "meta": {"cleaned_up": True, "missing_datasets": [], "dataset_hash_mismatches": []},
                "existing_unit_and_api": {
                    "status": "failed",
                    "summary": {
                        "discovered": 136, "executed": 136, "passed": 135, "failed": 1, "errors": 0, "skipped": 0,
                        "unexpected_successes": 0,
                        "failures": [phase0_readiness.KNOWN_PREEXISTING_WSA_FAILURE_ID],
                        "failures_detail": [[phase0_readiness.KNOWN_PREEXISTING_WSA_FAILURE_ID, "AssertionError: SPY baseline"]],
                        "errors_list": [], "errors_detail": [], "skipped_list": [],
                        "per_file_discovered": dict(unit_file_counts),
                        "per_file_discovered_ids": copy.deepcopy(unit_pf_ids_136),
                        "discovered_test_ids": list(unit_ids_136),
                        "executed_test_ids": list(unit_ids_136),
                        "passed_test_ids": [x for x in unit_ids_136 if x != phase0_readiness.KNOWN_PREEXISTING_WSA_FAILURE_ID],
                        "failed_test_ids": [phase0_readiness.KNOWN_PREEXISTING_WSA_FAILURE_ID],
                        "errored_test_ids": [],
                        "skipped_test_ids": [],
                        "expected_failure_test_ids": [],
                        "unexpected_success_test_ids": [],
                        "duplicate_discovered_test_ids": [],
                        "duplicate_executed_test_ids": [],
                    },
                },
                "e2e_4tier": {
                    "status": "passed",
                    "summary": {
                        "discovered": 89, "executed": 89, "passed": 89, "skipped": 0, "failed": 0, "errors": 0,
                        "discovered_test_ids": list(e2e_ids_89),
                        "executed_test_ids": list(e2e_ids_89),
                        "duplicate_discovered_test_ids": [],
                        "duplicate_executed_test_ids": [],
                    },
                },
                "standalone_harnesses": copy.deepcopy(harnesses),
            }
            ws_b = {
                "status": "executed",
                "meta": {"cleaned_up": True, "missing_datasets": [], "dataset_hash_mismatches": []},
                "existing_unit_and_api": {
                    "status": "passed",
                    "summary": {
                        "discovered": 136, "executed": 136, "passed": 136, "failed": 0, "errors": 0, "skipped": 0,
                        "unexpected_successes": 0,
                        "failures": [], "failures_detail": [],
                        "errors_list": [], "errors_detail": [], "skipped_list": [],
                        "per_file_discovered": dict(unit_file_counts),
                        "per_file_discovered_ids": copy.deepcopy(unit_pf_ids_136),
                        "discovered_test_ids": list(unit_ids_136),
                        "executed_test_ids": list(unit_ids_136),
                        "passed_test_ids": list(unit_ids_136),
                        "failed_test_ids": [],
                        "errored_test_ids": [],
                        "skipped_test_ids": [],
                        "expected_failure_test_ids": [],
                        "unexpected_success_test_ids": [],
                        "duplicate_discovered_test_ids": [],
                        "duplicate_executed_test_ids": [],
                    },
                },
                "e2e_4tier": {
                    "status": "passed",
                    "summary": {
                        "discovered": 89, "executed": 89, "passed": 89, "skipped": 0, "failed": 0, "errors": 0,
                        "discovered_test_ids": list(e2e_ids_89),
                        "executed_test_ids": list(e2e_ids_89),
                        "duplicate_discovered_test_ids": [],
                        "duplicate_executed_test_ids": [],
                    },
                },
                "standalone_harnesses": copy.deepcopy(harnesses),
            }
            blk: dict[str, Any] = {
                "provenance_stage": "newly_obtained_final_pass",
                "resolved_commit_sha": sha,
                "regression_delta": {"has_new_regression": False},
                "isolated_workspaces": {"workspace_A": ws_a, "workspace_B": ws_b},
            }
            if is_cand:
                blk["source_mode"] = "candidate"
                blk["source_provenance"] = {
                    "source_mode": "candidate",
                    "resolved_commit_sha": sha,
                    "git_tree_sha": head_tree,
                    "has_pending_modifications": False,
                    "modified_files": {},
                    "added_files": {},
                    "deleted_files": [],
                    "renamed_files": [],
                    "candidate_snapshot_fingerprint": snap_fp,
                    "execution_source_fingerprint": exec_fp,
                }
            return blk

        pf_map: dict[str, Any] = {}
        for rel in (
            "Trading Strategies Backtesting System/SPY_5_years",
            "data/SPY.csv", "data/AAPL.csv", "data/AMZN.csv",
            "data/NVDA.csv", "data/GOOGL.csv", "data/TSLA.csv",
            "data/runs.db", "data/runs.db-wal", "data/runs.db-shm",
            ".venv/pyvenv.cfg",
        ):
            fp = REPO_ROOT / rel
            if fp.is_file():
                raw = fp.read_bytes()
                pf_map[rel] = {"sha256": hashlib.sha256(raw).hexdigest(), "size_bytes": len(raw)}
            elif rel in phase0_readiness.IDLE_WAL_SIDECAR_PATHS:
                pf_map[rel] = copy.deepcopy(ev0_obj["protected_files_pre_phase0"][rel])
            else:
                raise FileNotFoundError(str(fp))

        p0_sum = {
            "discovered": 63, "executed": 63, "passed": 63, "failed": 0, "errors": 0, "skipped": 0,
            "unexpected_successes": 0, "failures": [], "failures_detail": [],
            "errors_list": [], "errors_detail": [], "skipped_list": [],
            "missing_files": [], "zero_test_files": [], "loader_errors": [],
            "duplicate_discovered_test_ids": [], "duplicate_executed_test_ids": [],
            "discovered_test_ids": list(p0_ids_63),
            "executed_test_ids": list(p0_ids_63),
            "passed_test_ids": list(p0_ids_63),
            "failed_test_ids": [], "errored_test_ids": [], "skipped_test_ids": [],
            "expected_failure_test_ids": [], "unexpected_success_test_ids": [],
            "test_names": list(p0_ids_63),
            "per_file_discovered": dict(p0_file_counts),
            "per_file_discovered_ids": copy.deepcopy(p0_pf_ids_63),
        }
        p1_sum = {
            "discovered": 28, "executed": 28, "passed": 28, "failed": 0, "errors": 0, "skipped": 0,
            "unexpected_successes": 0, "failures": [], "failures_detail": [],
            "errors_list": [], "errors_detail": [], "skipped_list": [],
            "missing_files": [], "zero_test_files": [], "loader_errors": [],
            "duplicate_discovered_test_ids": [], "duplicate_executed_test_ids": [],
            "discovered_test_ids": list(p1_ids_28),
            "executed_test_ids": list(p1_ids_28),
            "passed_test_ids": list(p1_ids_28),
            "failed_test_ids": [], "errored_test_ids": [], "skipped_test_ids": [],
            "expected_failure_test_ids": [], "unexpected_success_test_ids": [],
            "test_names": list(p1_ids_28),
            "per_file_discovered": dict(p1_file_counts),
            "per_file_discovered_ids": copy.deepcopy(p1_pf_ids_28),
        }
        runner_results: dict[str, Any] = {
            "preflight": {
                "tradingview": {"status": "installed_ok", "version": phase0_readiness.EXPECTED_TV_RS_VERSION, "polars_installed": False},
                "upstream_source": {"exists": True, "matches_pin": True, "head_commit": phase0_readiness.EXPECTED_TV_RS_COMMIT},
            },
            "suites": {
                "phase0_offline_contracts": {"status": "passed", "summary": copy.deepcopy(p0_sum)},
                "phase1_offline_contracts": {"status": "passed", "summary": copy.deepcopy(p1_sum)},
            },
        }
        live_fp_cur = phase0_readiness.compute_live_verified_production_fingerprint(REPO_ROOT)["live_verified_production_fingerprint"]
        ev1: dict[str, Any] = {
            "evidence_metadata": {
                "schema_version": 4,
                "tradingview_rs_version": phase0_readiness.EXPECTED_TV_RS_VERSION,
                "pinned_upstream_commit": phase0_readiness.EXPECTED_TV_RS_COMMIT,
                "frozen_v3_commit": phase0_readiness.EXPECTED_FROZEN_V3_COMMIT,
                "checkpoint_0fd45694": phase0_readiness.EXPECTED_CHECKPOINT_0FD45694,
                "checkpoint_edf7f6f": phase0_readiness.EXPECTED_CHECKPOINT_EDF7F6F,
                "checkpoint_ed33788a": phase0_readiness.EXPECTED_CHECKPOINT_ED33788A,
                "phase_1a_commit": phase0_readiness.EXPECTED_CHECKPOINT_1C2DB8F,
                "live_verified_production_fingerprint": live_fp_cur,
            },
            "protected_files_pre_phase1b_original": copy.deepcopy(ev0_obj["protected_files_pre_phase0"]),
            "protected_files_post_phase1b": copy.deepcopy(ev0_obj["protected_files_pre_phase0"]),
            "protected_files_all_identical": True,
            "phase_1a_summary": {
                "sec_vintage_independent_corroboration": {
                    "status": "passed", "total_original_corroborated": 30, "total_latest_corroborated": 30,
                }
            },
            "phase_1b_offline_verification": {
                "phase0_offline_contracts": {"summary": copy.deepcopy(p0_sum)},
                "phase1_offline_contracts": {"summary": copy.deepcopy(p1_sum)},
                "baseline_a_dual_venv": {
                    "original_venv": {"passed": True, "checks": 313, "mismatches": 0},
                    "migration_venv": {"passed": True, "checks": 313, "mismatches": 0},
                    "roc_auc_values": dict(phase0_readiness.EXPECTED_BASELINE_A_AUC),
                },
            },
            "phase_1b_live_integration": {
                "unittest_live_tv_integration": {
                    "status": "passed",
                    "discovered": 7, "executed": 7, "passed": 7, "skipped": 0, "failed": 0, "errors": 0,
                    "unexpected_successes": 0, "failures": [], "failures_detail": [],
                    "errors_list": [], "errors_detail": [], "skipped_list": [],
                    "missing_files": [], "zero_test_files": [], "loader_errors": [],
                    "duplicate_discovered_test_ids": [], "duplicate_executed_test_ids": [],
                    "discovered_test_ids": list(live_ids_7),
                    "executed_test_ids": list(live_ids_7),
                    "passed_test_ids": list(live_ids_7),
                    "failed_test_ids": [], "errored_test_ids": [], "skipped_test_ids": [],
                    "expected_failure_test_ids": [], "unexpected_success_test_ids": [],
                    "per_file_discovered": {"test_live_tv_integration.py": 7},
                    "per_file_discovered_ids": copy.deepcopy(live_pf_ids_7),
                    "test_names": list(live_ids_7),
                },
                "structured_spy_and_representative_assets": {
                    "spy_5y": {
                        "canonical_symbol": "AMEX:SPY",
                        "requested_start_date": "2021-12-23", "requested_end_date": "2026-12-20",
                        "rows": 1252,
                        "requests_after_cold_miss": 1, "requests_after_subwindow_hit": 1, "requests_after_force_refresh": 2,
                        "replay_exact_match": True, "disk_sha256_matches": True,
                        "snapshot_sha256": "a" * 64, "replay_manifest_id": "b" * 64,
                        "original_provenance_preserved": True,
                        "original_fetched_at_utc": "2026-12-22T01:00:00+00:00",
                        "dataset_version_cold": 1, "dataset_version_after_refresh": 1,
                        "coverage_decision_cold": "PROCEED", "refresh_coverage_decision": "PROCEED",
                        "cross_identity_replay_rejected": True,
                        "cross_identity_rejection_details": {
                            "cross_symbol_aapl": True, "cross_adjustment_none": True,
                            "cross_session_extended": True, "cross_interval_1W": True,
                        },
                    },
                    "representative_assets": [
                        {
                            "canonical_symbol": s, "matches_expected": True, "rows": 62, "coverage_decision": "PROCEED",
                            "cache_hit_zero_extra_reqs": True, "replay_exact_match": True,
                            "effective_adjustment": ("none" if "BTC" in s else "dividends"),
                            "snapshot_sha256": "c" * 64, "replay_manifest_id": "d" * 64,
                            "original_provenance_preserved": True,
                            "original_fetched_at_utc": "2026-12-22T01:00:00+00:00",
                        }
                        for s in ("NASDAQ:AAPL", "COINBASE:BTCUSD", "BINANCE:BTCUSDT", "FX_IDC:EURUSD")
                    ],
                    "fx_completed_week_boundaries": {
                        "status": "passed", "winter_passed": True, "summer_passed": True,
                        "seasons": {
                            "winter_2025_01": {
                                "passed": True, "coverage_decision": "PROCEED", "cache_hit_zero_extra_reqs": True,
                                "full_week_bars": [{}] * 5,
                                "monday_only_sessions": ["2025-01-06"], "tuesday_only_sessions": ["2025-01-07"],
                                "friday_only_sessions": ["2025-01-10"],
                                "mon_thu_sessions": ["2025-01-06", "2025-01-07", "2025-01-08", "2025-01-09"],
                                "replay_matches": {"mon": True, "tue": True, "fri": True, "mon_thu": True, "full_week": True},
                            },
                            "summer_2025_07": {
                                "passed": True, "coverage_decision": "PROCEED", "cache_hit_zero_extra_reqs": True,
                                "full_week_bars": [{}] * 5,
                                "monday_only_sessions": ["2025-07-07"], "tuesday_only_sessions": ["2025-07-08"],
                                "friday_only_sessions": ["2025-07-11"],
                                "mon_thu_sessions": ["2025-07-07", "2025-07-08", "2025-07-09", "2025-07-10"],
                                "replay_matches": {"mon": True, "tue": True, "fri": True, "mon_thu": True, "full_week": True},
                            },
                        },
                    },
                },
            },
            "phase_1b_regression_comparison": {
                "frozen_v3": _make_ws_block(phase0_readiness.EXPECTED_FROZEN_V3_COMMIT, False),
                "candidate": _make_ws_block(head_sha, True),
            },
        }

        with tempfile.TemporaryDirectory() as td:
            ev1_p = Path(td) / "phase-1-evidence.json"
            # Positive case (if working tree has uncommitted execution files during dev, mark pending overlay cleanly)
            st_raw = subprocess.run(["git", "status", "--porcelain=v1", "-z"], cwd=REPO_ROOT, capture_output=True).stdout
            st_tokens = [t.decode("utf-8", errors="replace") for t in st_raw.split(b"\0") if t]
            dirty_exec: list[str] = []
            _ti = 0
            while _ti < len(st_tokens):
                _tok = st_tokens[_ti]
                _xy = _tok[:2]
                _rp = _tok[3:]
                if ("R" in _xy or "C" in _xy) and _ti + 1 < len(st_tokens):
                    _rp = st_tokens[_ti + 1]
                    _ti += 2
                else:
                    _ti += 1
                if _rp and _rp not in phase0_readiness.SELF_REFERENTIAL_DOC_EXCLUSIONS:
                    dirty_exec.append(_rp)
            if dirty_exec:
                mod_m: dict[str, str] = {}
                add_m: dict[str, str] = {}
                for rel in dirty_exec:
                    fp = REPO_ROOT / rel
                    if not fp.is_file():
                        continue
                    h = hashlib.sha256(fp.read_bytes()).hexdigest()
                    tracked = subprocess.run(["git", "ls-files", "--error-unmatch", rel], cwd=REPO_ROOT, capture_output=True).returncode == 0
                    if tracked:
                        mod_m[rel] = h
                    else:
                        add_m[rel] = h
                sp_c = ev1["phase_1b_regression_comparison"]["candidate"]["source_provenance"]
                sp_c["has_pending_modifications"] = True
                sp_c["modified_files"] = mod_m
                sp_c["added_files"] = add_m
                sp_c["pending_file_hashes"] = {**mod_m, **add_m}
                sp_c["candidate_snapshot_fingerprint"] = hashlib.sha256(
                    json.dumps(
                        {
                            "git_tree_sha": head_tree,
                            "modified_files": dict(sorted(mod_m.items())),
                            "added_files": dict(sorted(add_m.items())),
                            "deleted_files": [],
                            "renamed_files": [],
                        },
                        sort_keys=True,
                        separators=(",", ":"),
                    ).encode("utf-8")
                ).hexdigest()
                sp_c["execution_source_fingerprint"] = phase0_readiness.compute_execution_source_fingerprint_for_repo(
                    REPO_ROOT, head_sha, modified_files=mod_m, added_files=add_m
                )["execution_source_fingerprint"]

            ev1_p.write_text(json.dumps(ev1), encoding="utf-8")
            db_ref = REPO_ROOT / "docs" / "tradingview-rs" / "phase-2-db-integrity-reference.json"
            # Without explicit accepted DB reference, historical Phase 0 evaluator MUST still flag the 3 DB files!
            hist_res = phase0_readiness.evaluate_phase1_readiness(
                runner_results=runner_results,
                phase0_evidence_path=ev0_real,
                phase1_evidence_path=ev1_p,
                repo_root=REPO_ROOT,
            )
            self.assertEqual(hist_res["verdict"], "FAIL")
            self.assertTrue(any("data/runs.db" in b for b in hist_res["blocking_failures"]), hist_res["blocking_failures"])
            # With explicit accepted post-migration DB integrity reference, positive control passes cleanly
            ok_res = phase0_readiness.evaluate_phase1_readiness(
                runner_results=runner_results,
                phase0_evidence_path=ev0_real,
                phase1_evidence_path=ev1_p,
                repo_root=REPO_ROOT,
                db_integrity_reference_path=db_ref,
            )
            self.assertEqual(ok_res["verdict"], "PASS", f"Expected PASS, got {ok_res['blocking_failures']}")
            for cat in phase0_readiness.PHASE1_MANDATORY_CATEGORIES:
                self.assertIn(ok_res["categories"][cat], phase0_readiness.ACCEPTABLE_CATEGORY_STATUSES)

            # Negative (a): Non-dict phase1_evidence roots ([], null) -> FAIL without crashing
            for bad_raw in ("[]", "null"):
                ev1_p.write_text(bad_raw, encoding="utf-8")
                nr = phase0_readiness.evaluate_phase1_readiness(
                    runner_results=runner_results, phase0_evidence_path=ev0_real, phase1_evidence_path=ev1_p, repo_root=REPO_ROOT
                )
                self.assertEqual(nr["verdict"], "FAIL")

            # Negative (b): Missing test_phase1_hardening.py in per_file_discovered -> FAIL
            ev1_p.write_text(json.dumps(ev1), encoding="utf-8")
            rr_miss = copy.deepcopy(runner_results)
            rr_miss["suites"]["phase1_offline_contracts"]["summary"]["per_file_discovered"].pop("test_phase1_hardening.py")
            nr_b = phase0_readiness.evaluate_phase1_readiness(
                runner_results=rr_miss, phase0_evidence_path=ev0_real, phase1_evidence_path=ev1_p, repo_root=REPO_ROOT
            )
            self.assertEqual(nr_b["verdict"], "FAIL")

            # Negative (c): Tampered roc_auc_values -> FAIL
            ev1_c = copy.deepcopy(ev1)
            ev1_c["phase_1b_offline_verification"]["baseline_a_dual_venv"]["roc_auc_values"]["basic_raw"] = 0.5000
            ev1_p.write_text(json.dumps(ev1_c), encoding="utf-8")
            self.assertEqual(
                phase0_readiness.evaluate_phase1_readiness(
                    runner_results=runner_results, phase0_evidence_path=ev0_real, phase1_evidence_path=ev1_p, repo_root=REPO_ROOT
                )["verdict"],
                "FAIL",
            )

            # Negative (d): spy_5y.cross_identity_replay_rejected = False -> FAIL
            ev1_d = copy.deepcopy(ev1)
            ev1_d["phase_1b_live_integration"]["structured_spy_and_representative_assets"]["spy_5y"]["cross_identity_replay_rejected"] = False
            ev1_p.write_text(json.dumps(ev1_d), encoding="utf-8")
            self.assertEqual(
                phase0_readiness.evaluate_phase1_readiness(
                    runner_results=runner_results, phase0_evidence_path=ev0_real, phase1_evidence_path=ev1_p, repo_root=REPO_ROOT
                )["verdict"],
                "FAIL",
            )

            # Negative (e): Tampered execution_source_fingerprint against live REPO_ROOT -> FAIL
            ev1_e = copy.deepcopy(ev1)
            ev1_e["phase_1b_regression_comparison"]["candidate"]["source_provenance"]["execution_source_fingerprint"] = "a" * 64
            ev1_p.write_text(json.dumps(ev1_e), encoding="utf-8")
            self.assertEqual(
                phase0_readiness.evaluate_phase1_readiness(
                    runner_results=runner_results, phase0_evidence_path=ev0_real, phase1_evidence_path=ev1_p, repo_root=REPO_ROOT
                )["verdict"],
                "FAIL",
            )

            # ── C-01.1..C-01.7 Comprehensive Fail-Closed Negative Suite ──
            def _assert_ev1_fails(mut_fn: Any, desc: str) -> None:
                m = copy.deepcopy(ev1)
                mut_fn(m)
                ev1_p.write_text(json.dumps(m), encoding="utf-8")
                res = phase0_readiness.evaluate_phase1_readiness(
                    runner_results=runner_results, phase0_evidence_path=ev0_real, phase1_evidence_path=ev1_p, repo_root=REPO_ROOT
                )
                self.assertEqual(res["verdict"], "FAIL", f"Expected FAIL for {desc}")

            # C-01.1: Baseline A missing dict, missing key, NaN, inf, bool, wrong count, mismatch
            _assert_ev1_fails(lambda x: x["phase_1b_offline_verification"]["baseline_a_dual_venv"].pop("roc_auc_values"), "missing roc_auc_values")
            _assert_ev1_fails(lambda x: x["phase_1b_offline_verification"]["baseline_a_dual_venv"]["roc_auc_values"].pop("basic_raw"), "missing single AUC key")
            _assert_ev1_fails(lambda x: x["phase_1b_offline_verification"]["baseline_a_dual_venv"]["roc_auc_values"].update({"basic_raw": float("nan")}), "NaN AUC")
            _assert_ev1_fails(lambda x: x["phase_1b_offline_verification"]["baseline_a_dual_venv"]["roc_auc_values"].update({"basic_raw": float("inf")}), "inf AUC")
            _assert_ev1_fails(lambda x: x["phase_1b_offline_verification"]["baseline_a_dual_venv"]["roc_auc_values"].update({"basic_raw": True}), "bool AUC")
            _assert_ev1_fails(lambda x: x["phase_1b_offline_verification"]["baseline_a_dual_venv"]["original_venv"].update({"checks": 312}), "checks=312")
            _assert_ev1_fails(lambda x: x["phase_1b_offline_verification"]["baseline_a_dual_venv"]["migration_venv"].update({"mismatches": 1}), "mismatches=1")

            # C-01.2: Live completeness & production fingerprint binding
            _assert_ev1_fails(lambda x: x["phase_1b_live_integration"]["unittest_live_tv_integration"].update({"discovered": 6, "executed": 6, "passed": 6}), "live 6 tests")
            _assert_ev1_fails(lambda x: x["phase_1b_live_integration"]["unittest_live_tv_integration"].update({"skipped": 1, "passed": 6}), "live skipped=1")
            _assert_ev1_fails(lambda x: x["phase_1b_live_integration"]["unittest_live_tv_integration"]["executed_test_ids"].remove("tests.test_live_tv_integration.TestLivePhase1ProviderAndCache.test_live_fx_completed_week_boundaries"), "missing FX live test ID")
            _assert_ev1_fails(lambda x: x["phase_1b_live_integration"]["unittest_live_tv_integration"].update({"discovered_test_ids": x["phase_1b_live_integration"]["unittest_live_tv_integration"]["discovered_test_ids"][:-1] + ["tests.test_live_tv_integration.Fake.test_sub"], "executed_test_ids": x["phase_1b_live_integration"]["unittest_live_tv_integration"]["executed_test_ids"][:-1] + ["tests.test_live_tv_integration.Fake.test_sub"]}), "substituted live test ID")
            _assert_ev1_fails(lambda x: x["evidence_metadata"].update({"live_verified_production_fingerprint": "f" * 64}), "stale live prod fingerprint")
            _assert_ev1_fails(lambda x: x["phase_1b_live_integration"]["structured_spy_and_representative_assets"]["spy_5y"]["cross_identity_rejection_details"].update({"cross_interval_1W": False}), "SPY cross_interval_1W False")
            _assert_ev1_fails(lambda x: x["phase_1b_live_integration"]["structured_spy_and_representative_assets"]["fx_completed_week_boundaries"]["seasons"]["winter_2025_01"].pop("friday_only_sessions"), "FX missing friday_only_sessions")

            # C-01.3: Protected-file substitution & substring wheel
            _assert_ev1_fails(lambda x: x["protected_files_post_phase1b"].pop("data/SPY.csv"), "missing protected file")
            _assert_ev1_fails(lambda x: x["protected_files_post_phase1b"].update({"data/FAKE.csv": {"sha256": "a" * 64, "size_bytes": 1}}), "extra protected file")
            fake_wheel_root = Path(td) / "wheel_fake"
            (fake_wheel_root / "docs" / "tradingview-rs").mkdir(parents=True)
            (fake_wheel_root / "docs" / "tradingview-rs" / "approved_wheels.json").write_text(
                json.dumps({"x": phase0_readiness.EXPECTED_WHEEL_FILENAME, "y": phase0_readiness.EXPECTED_WHEEL_SHA256})
            )
            ev1_p.write_text(json.dumps(ev1), encoding="utf-8")
            rw = phase0_readiness.evaluate_phase1_readiness(
                runner_results=runner_results, phase0_evidence_path=ev0_real, phase1_evidence_path=ev1_p, repo_root=fake_wheel_root
            )
            self.assertFalse(next(c for c in rw["checks"] if c["requirement_id"] == "approved_wheel_manifest_pin")["passed"])

            # C-01.4: Depth-28 monotonic=False, inverted UTC, list pagination_stop (no TypeError!)
            ev0_bad = copy.deepcopy(ev0_obj)
            ev0_bad["probe_5a_ws_historical"]["depth_matrix_bounded_2pages"][0]["monotonic"] = False
            self.assertFalse(phase0_readiness._evaluate_probe_5a_depth_28(ev0_bad)["passed"])
            self.assertEqual(phase0_probes.evaluate_depth_28_results(ev0_bad["probe_5a_ws_historical"]["depth_matrix_bounded_2pages"])["status"], "failed")
            ev0_bad2 = copy.deepcopy(ev0_obj)
            ev0_bad2["probe_5a_ws_historical"]["depth_matrix_bounded_2pages"][0]["pagination_stop"] = ["reached_from"]
            self.assertFalse(phase0_readiness._evaluate_probe_5a_depth_28(ev0_bad2)["passed"])
            self.assertEqual(phase0_probes.evaluate_depth_28_results(ev0_bad2["probe_5a_ws_historical"]["depth_matrix_bounded_2pages"])["status"], "failed")
            ev0_bad3 = copy.deepcopy(ev0_obj)
            ev0_bad3["probe_5a_ws_historical"]["depth_matrix_bounded_2pages"][0]["first_utc"] = "2099-01-01T00:00:00+00:00"
            self.assertFalse(phase0_readiness._evaluate_probe_5a_depth_28(ev0_bad3)["passed"])
            self.assertEqual(phase0_probes.evaluate_depth_28_results(ev0_bad3["probe_5a_ws_historical"]["depth_matrix_bounded_2pages"])["status"], "failed")
            self.assertEqual(phase0_probes.evaluate_depth_28_results(ev0_obj["probe_5a_ws_historical"]["depth_matrix_bounded_2pages"])["status"], "passed")

            # C-01.6: Tight M3 AUC, missing E2E summary, extra harness, classify_regression_delta E2E check
            self.assertFalse(phase0_readiness.match_known_m3_signature("Ran 19 tests\nFAILED (failures=1)\nFAIL: test_16_spy_benchmark_metrics_thresholds\nGRU ROC-AUC 0.8410 < 0.85")[0])
            self.assertFalse(phase0_readiness.match_known_m3_signature("Ran 19 tests\nFAILED (failures=1)\nFAIL: test_16_spy_benchmark_metrics_thresholds\nGRU ROC-AUC 0.8495 < 0.85")[0])
            self.assertTrue(phase0_readiness.match_known_m3_signature("Ran 19 tests\nFAILED (failures=1)\nFAIL: test_16_spy_benchmark_metrics_thresholds\nAssertionError: 0.8482743164500225 not greater than or equal to 0.85 : GRU ROC-AUC 0.8483 < 0.85")[0])
            _assert_ev1_fails(lambda x: x["phase_1b_regression_comparison"]["candidate"]["isolated_workspaces"]["workspace_B"]["e2e_4tier"].pop("summary"), "missing E2E summary")
            _assert_ev1_fails(lambda x: x["phase_1b_regression_comparison"]["candidate"]["isolated_workspaces"]["workspace_B"]["e2e_4tier"]["summary"].update({"discovered": 88, "executed": 88, "passed": 88}), "E2E < 89")
            _assert_ev1_fails(lambda x: x["phase_1b_regression_comparison"]["candidate"]["isolated_workspaces"]["workspace_B"]["standalone_harnesses"].update({"tests/extra.py": {"status": "failed"}}), "extra harness")
            ws_no_e2e_sum = copy.deepcopy(ev1["phase_1b_regression_comparison"]["candidate"]["isolated_workspaces"])
            ws_no_e2e_sum["workspace_B"]["e2e_4tier"].pop("summary")
            self.assertTrue(run_all_tests.classify_regression_delta(ws_no_e2e_sum)["has_new_regression"])
            ws_short_e2e = copy.deepcopy(ev1["phase_1b_regression_comparison"]["candidate"]["isolated_workspaces"])
            ws_short_e2e["workspace_B"]["e2e_4tier"]["summary"].update({"discovered": 88, "executed": 88, "passed": 88})
            self.assertTrue(run_all_tests.classify_regression_delta(ws_short_e2e)["has_new_regression"])

            # C-01.7: Missing preflight fails closed!
            ev1_p.write_text(json.dumps(ev1), encoding="utf-8")
            rr_nopf = copy.deepcopy(runner_results)
            rr_nopf.pop("preflight")
            self.assertEqual(
                phase0_readiness.evaluate_phase1_readiness(
                    runner_results=rr_nopf, phase0_evidence_path=ev0_real, phase1_evidence_path=ev1_p, repo_root=REPO_ROOT
                )["verdict"],
                "FAIL",
            )

    def test_c01_5_doc_dirty_candidate_and_live_source_drift(self) -> None:
        """C-01.5 / F-02: Doc-dirty candidate stays valid after doc commit, but ANY exec drift fails!"""
        with tempfile.TemporaryDirectory(prefix="qb_c01_5_") as td:
            rdir = Path(td) / "repo"
            rdir.mkdir()
            subprocess.check_call(["git", "init", "-q", "-b", "main"], cwd=rdir)
            subprocess.check_call(["git", "config", "user.email", "t@t.local"], cwd=rdir)
            subprocess.check_call(["git", "config", "user.name", "T"], cwd=rdir)
            for mf in phase0_readiness.MANDATORY_PHASE1_FILES:
                fp = rdir / mf
                fp.parent.mkdir(parents=True, exist_ok=True)
                fp.write_text("# v1\n")
            doc = rdir / "docs" / "tradingview-rs" / "phase-1-verification-report.md"
            doc.parent.mkdir(parents=True, exist_ok=True)
            doc.write_text("# doc v1\n")
            subprocess.check_call(["git", "add", "."], cwd=rdir)
            subprocess.check_call(["git", "commit", "-q", "-m", "init"], cwd=rdir)
            sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=rdir, text=True).strip()
            tree = subprocess.check_output(["git", "rev-parse", "HEAD^{tree}"], cwd=rdir, text=True).strip()

            rel_doc = "docs/tradingview-rs/phase-1-verification-report.md"
            doc.write_text("# doc v2\n")
            dh = hashlib.sha256(doc.read_bytes()).hexdigest()
            exec_fp = phase0_readiness.compute_execution_source_fingerprint_for_repo(
                rdir, sha, modified_files={rel_doc: dh}
            )["execution_source_fingerprint"]
            snap_fp = hashlib.sha256(json.dumps({
                "git_tree_sha": tree, "modified_files": {rel_doc: dh},
                "added_files": {}, "deleted_files": [], "renamed_files": [],
            }, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
            blk = {
                "resolved_commit_sha": sha,
                "source_provenance": {
                    "resolved_commit_sha": sha, "git_tree_sha": tree,
                    "has_pending_modifications": True,
                    "modified_files": {rel_doc: dh}, "added_files": {},
                    "deleted_files": [], "renamed_files": [],
                    "pending_file_hashes": {rel_doc: dh},
                    "candidate_snapshot_fingerprint": snap_fp,
                    "execution_source_fingerprint": exec_fp,
                },
            }
            # 1. Doc-dirty candidate passes before doc commit
            ok1, probs1, _ = phase0_readiness.verify_candidate_source_provenance(blk, repo_root=rdir)
            self.assertTrue(ok1, probs1)
            # 2. Missing execution_source_fingerprint MUST fail
            blk_no_efp = copy.deepcopy(blk)
            blk_no_efp["source_provenance"].pop("execution_source_fingerprint")
            self.assertFalse(phase0_readiness.verify_candidate_source_provenance(blk_no_efp, repo_root=rdir)[0])
            # 3. Committing ONLY the self-referential doc keeps candidate valid!
            subprocess.check_call(["git", "add", rel_doc], cwd=rdir)
            subprocess.check_call(["git", "commit", "-q", "-m", "doc only"], cwd=rdir)
            ok2, probs2, _ = phase0_readiness.verify_candidate_source_provenance(blk, repo_root=rdir)
            self.assertTrue(ok2, probs2)
            # 4. Uncommitted modification to tv_provider.py MUST fail even with has_pending_modifications=True!
            tvp = rdir / "Trading Strategies Backtesting System" / "tv_provider.py"
            tvp.write_text("# TAMPERED!\n")
            ok3, probs3, _ = phase0_readiness.verify_candidate_source_provenance(blk, repo_root=rdir)
            self.assertFalse(ok3)
            self.assertTrue(any("drifted" in p for p in probs3), probs3)
            # 5. Restore tv_provider.py, add untracked execution file -> MUST fail!
            tvp.write_text("# v1\n")
            extra_py = rdir / "rogue_exec.py"
            extra_py.write_text("x = 1\n")
            self.assertFalse(phase0_readiness.verify_candidate_source_provenance(blk, repo_root=rdir)[0])
            extra_py.unlink()
            # 6. File with space + rename -> MUST fail!
            spaced = rdir / "Trading Strategies Backtesting System" / "file with space.py"
            spaced.write_text("# s\n")
            self.assertFalse(phase0_readiness.verify_candidate_source_provenance(blk, repo_root=rdir)[0])
            spaced.unlink()
            # 7. Clean again -> passes!
            self.assertTrue(phase0_readiness.verify_candidate_source_provenance(blk, repo_root=rdir)[0])

    def test_r01_test_identity_collection_all_10_scenarios(self) -> None:
        """R-01.3: Isolated tests for all 10 unittest identity collection & reconciliation scenarios."""
        def _run_loader(files: dict[str, str], patterns: list[str]) -> tuple[int, dict[str, Any]]:
            with tempfile.TemporaryDirectory(prefix="qb_r01_") as td:
                r = Path(td)
                (r / "tests").mkdir()
                (r / "tests" / "__init__.py").write_text("")
                for name, code in files.items():
                    (r / "tests" / name).write_text(code)
                env = dict(os.environ, QB_TEST_PATTERNS=json.dumps(patterns))
                proc = subprocess.run(
                    [sys.executable, "-c", run_all_tests._UNIT_LOADER_SNIPPET],
                    cwd=str(r), env=env, capture_output=True, text=True,
                )
                sm: dict[str, Any] = {}
                for line in proc.stdout.splitlines():
                    if line.startswith("JSON_SUMMARY:"):
                        sm = json.loads(line[len("JSON_SUMMARY:"):])
                return proc.returncode, sm

        # 1. Normal successful suite
        rc, sm = _run_loader(
            {"test_ok.py": "import unittest\nclass A(unittest.TestCase):\n    def test_one(self): pass\n    def test_two(self): pass\n"},
            ["test_ok.py"],
        )
        self.assertEqual(rc, 0)
        self.assertEqual(sm["discovered"], 2)
        self.assertEqual(sm["executed"], 2)
        self.assertEqual(sm["discovered_test_ids"], ["tests.test_ok.A.test_one", "tests.test_ok.A.test_two"])
        self.assertEqual(sm["executed_test_ids"], sm["discovered_test_ids"])
        self.assertEqual(sm["test_names"], sm["discovered_test_ids"])
        self.assertEqual(sm["per_file_discovered_ids"]["test_ok.py"], sm["discovered_test_ids"])

        # 2. Nested test suites via load_tests
        rc, sm = _run_loader(
            {"test_nested.py": (
                "import unittest\n"
                "class Inner(unittest.TestCase):\n"
                "    def test_x(self): pass\n"
                "    def test_y(self): pass\n"
                "def load_tests(loader, tests, pattern):\n"
                "    outer = unittest.TestSuite()\n"
                "    inner = unittest.TestSuite([loader.loadTestsFromTestCase(Inner)])\n"
                "    outer.addTest(inner)\n"
                "    return outer\n"
            )},
            ["test_nested.py"],
        )
        self.assertEqual(rc, 0)
        self.assertEqual(sm["discovered_test_ids"], ["tests.test_nested.Inner.test_x", "tests.test_nested.Inner.test_y"])
        self.assertEqual(sm["executed_test_ids"], sm["discovered_test_ids"])

        # 3. Two classes with identical method names (must NOT collapse!)
        rc, sm = _run_loader(
            {"test_same_method.py": (
                "import unittest\n"
                "class C1(unittest.TestCase):\n"
                "    def test_run(self): pass\n"
                "class C2(unittest.TestCase):\n"
                "    def test_run(self): pass\n"
            )},
            ["test_same_method.py"],
        )
        self.assertEqual(rc, 0)
        self.assertEqual(sm["discovered"], 2)
        self.assertEqual(set(sm["executed_test_ids"]), {"tests.test_same_method.C1.test_run", "tests.test_same_method.C2.test_run"})

        # 4. Duplicate discovery of same test identity -> detected & nonzero exit!
        rc, sm = _run_loader(
            {"test_dup.py": "import unittest\nclass D(unittest.TestCase):\n    def test_a(self): pass\n"},
            ["test_dup.py", "test_dup.py"],
        )
        self.assertNotEqual(rc, 0)
        self.assertEqual(sm["discovered"], 2)
        self.assertEqual(sm["duplicate_discovered_test_ids"], ["tests.test_dup.D.test_a"])
        self.assertEqual(sm["duplicate_executed_test_ids"], ["tests.test_dup.D.test_a"])

        # 5. Same-count test substitution detected by reconciler!
        sm_sub = copy.deepcopy(sm)
        sm_sub.update({
            "discovered": 2, "executed": 2, "passed": 2, "failed": 0, "errors": 0, "skipped": 0,
            "failures": [], "failures_detail": [], "errors_list": [], "errors_detail": [], "skipped_list": [],
            "discovered_test_ids": ["tests.test_ok.A.test_one", "tests.test_ok.A.test_fake"],
            "executed_test_ids": ["tests.test_ok.A.test_one", "tests.test_ok.A.test_fake"],
            "passed_test_ids": ["tests.test_ok.A.test_one", "tests.test_ok.A.test_fake"],
            "failed_test_ids": [], "errored_test_ids": [], "skipped_test_ids": [],
            "expected_failure_test_ids": [], "unexpected_success_test_ids": [],
            "duplicate_discovered_test_ids": [], "duplicate_executed_test_ids": [],
            "per_file_discovered": {"test_ok.py": 2},
            "per_file_discovered_ids": {"test_ok.py": ["tests.test_ok.A.test_one", "tests.test_ok.A.test_fake"]},
        })
        ok_sub, sub_probs, _ = phase0_readiness._reconcile_unit_summary(
            sm_sub, "passed", label="sub", min_files=("test_ok.py",),
            mandatory_ids=frozenset({"tests.test_ok.A.test_one", "tests.test_ok.A.test_two"}),
            min_discovered=2, require_identities=True,
        )
        self.assertFalse(ok_sub)
        self.assertTrue(any("missing mandatory test ID" in p for p in sub_probs), sub_probs)

        # 6. Intentionally failing test
        rc, sm = _run_loader(
            {"test_fail.py": "import unittest\nclass F(unittest.TestCase):\n    def test_bad(self): self.fail('boom')\n"},
            ["test_fail.py"],
        )
        self.assertNotEqual(rc, 0)
        self.assertEqual(sm["failed_test_ids"], ["tests.test_fail.F.test_bad"])
        self.assertEqual(sm["failures"], ["tests.test_fail.F.test_bad"])

        # 7. Intentionally skipped test
        rc, sm = _run_loader(
            {"test_skip.py": "import unittest\nclass S(unittest.TestCase):\n    @unittest.skip('reason')\n    def test_sk(self): pass\n"},
            ["test_skip.py"],
        )
        self.assertEqual(sm["skipped"], 1)
        self.assertEqual(sm["skipped_test_ids"], ["tests.test_skip.S.test_sk"])

        # 8. Intentional loader/import error
        rc, sm = _run_loader(
            {"test_broken.py": "import nonexistent_module_xyz_12345\n"},
            ["test_broken.py"],
        )
        self.assertNotEqual(rc, 0)
        self.assertTrue(len(sm["loader_errors"]) >= 1)

        # 9. Malformed identity inventory rejected cleanly
        ok_bad_id, bad_id_probs, _ = phase0_readiness._reconcile_unit_summary(
            {
                "discovered": 1, "executed": 1, "passed": 1, "failed": 0, "errors": 0, "skipped": 0,
                "discovered_test_ids": [{"not": "str"}], "executed_test_ids": ["a.b.c"],
                "per_file_discovered": {"test_ok.py": 1},
            },
            "passed", label="bad_id", min_files=("test_ok.py",), require_identities=True,
        )
        self.assertFalse(ok_bad_id)
        self.assertTrue(any("non-empty str" in p for p in bad_id_probs), bad_id_probs)

        # 10. Verify Python unittest.TestSuite._cleanup=True genuinely clears post-run slots
        class _Probe(unittest.TestCase):
            def test_p(self) -> None:
                pass
        s = unittest.TestSuite([_Probe("test_p")])
        self.assertTrue(s._cleanup)
        with open(os.devnull, "w", encoding="utf-8") as devnull:
            unittest.TextTestRunner(stream=devnull).run(s)
        self.assertEqual(list(s), [None])

    def test_r01_4_and_r02_4_fresh_live_and_18_negative_mutations(self) -> None:
        """R-01.4 (Path B fresh-live) & R-02.4 (all 18 required negative readiness mutations)."""
        ev0_real = REPO_ROOT / "docs" / "tradingview-rs" / "phase-0-evidence.json"
        ev0_obj = json.loads(ev0_real.read_text(encoding="utf-8"))
        head_sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=REPO_ROOT, text=True).strip()
        head_tree = subprocess.check_output(["git", "rev-parse", "HEAD^{tree}"], cwd=REPO_ROOT, text=True).strip()

        def _ids(prefix: str, count: int, anchors: list[str] | None = None) -> list[str]:
            out = list(anchors or [])
            i = 0
            while len(out) < count:
                c = f"{prefix}.test_{i:03d}"
                i += 1
                if c not in out:
                    out.append(c)
            return out[:count]

        def _build_pf(counts: dict[str, int], anchors: list[str] | None = None) -> tuple[list[str], dict[str, list[str]]]:
            pf_ids: dict[str, list[str]] = {fk: [] for fk in counts}
            for anch in (anchors or []):
                fk = f"{anch.split('.')[1]}.py"
                if fk in pf_ids and len(pf_ids[fk]) < counts[fk]:
                    pf_ids[fk].append(anch)
            all_out: list[str] = []
            for fk, cnt in counts.items():
                mod = fk[:-3]
                idx = 0
                while len(pf_ids[fk]) < cnt:
                    c = f"tests.{mod}.T.test_{idx:03d}"
                    idx += 1
                    if c not in pf_ids[fk]:
                        pf_ids[fk].append(c)
                all_out.extend(pf_ids[fk])
            return all_out, pf_ids

        unit_fc = {
            "test_adversarial_m2_challenger3.py": 14,
            "test_adversarial_m2_challenger4.py": 9,
            "test_adversarial_m3_challenger.py": 11,
            "test_adversarial_m4_challenger.py": 14,
            "test_ml_ensembles_and_pure_ml.py": 5,
            "test_stress_m2_challenger2.py": 29,
            "test_stress_m3_challenger2.py": 25,
            "test_v2_features.py": 7,
            "test_v3_features.py": 9,
            "test_web_engine_and_api.py": 13,
        }
        unit_ids, unit_pf_ids = _build_pf(unit_fc, [phase0_readiness.KNOWN_PREEXISTING_WSA_FAILURE_ID])
        e2e_ids = _ids("tests.e2e.test_t.T", 89)
        p0_fc = {"test_tv_contract.py": 31, "test_legacy_regression_baselines.py": 6, "test_runner_safety.py": 17, "test_streaming_failure_paths.py": 11}
        p0_ids, p0_pf_ids = _build_pf(p0_fc, sorted(phase0_readiness.MANDATORY_PHASE0_ANCHOR_TEST_IDS))
        p1_fc = {"test_tv_provider_and_cache.py": 16, "test_phase1_hardening.py": 25}
        p1_ids, p1_pf_ids = _build_pf(p1_fc, sorted(phase0_readiness.MANDATORY_PHASE1_ANCHOR_TEST_IDS))
        live_ids = sorted(phase0_readiness.MANDATORY_LIVE_TEST_IDS)
        live_pf_ids = {"test_live_tv_integration.py": list(live_ids)}

        m2_err = '  File "tests/challenge_m2_harness.py", line 383\n    threshold=0.0 (all 1s), threshold=1.0 (all 0s)\nSyntaxError: invalid decimal literal\n'
        m3_err = "Ran 19 tests in 1.2s\nFAILED (failures=1)\nFAIL: test_16_spy_benchmark_metrics_thresholds (__main__.Milestone3RecurrentChallengeHarness.test_16_spy_benchmark_metrics_thresholds)\nAssertionError: 0.8482743164500225 not greater than or equal to 0.85 : GRU ROC-AUC 0.8483 < 0.85\n"

        def _ws_pair(sha: str, is_cand: bool) -> dict[str, Any]:
            harnesses = {
                h: ({"status": "failed", "stderr_tail": m2_err, "stdout_tail": ""} if h == "tests/challenge_m2_harness.py"
                    else {"status": "failed", "stderr_tail": m3_err, "stdout_tail": ""} if h == "tests/challenge_m3_harness.py"
                    else {"status": "passed", "stderr_tail": "", "stdout_tail": ""})
                for h in phase0_readiness.EXPECTED_STANDALONE_HARNESSES
            }
            def _one(is_a: bool) -> dict[str, Any]:
                fails = [phase0_readiness.KNOWN_PREEXISTING_WSA_FAILURE_ID] if is_a else []
                f_det = [[phase0_readiness.KNOWN_PREEXISTING_WSA_FAILURE_ID, "AssertionError: SPY baseline"]] if is_a else []
                return {
                    "status": "executed",
                    "meta": {"cleaned_up": True, "missing_datasets": [], "dataset_hash_mismatches": []},
                    "existing_unit_and_api": {
                        "status": "failed" if is_a else "passed",
                        "summary": {
                            "discovered": 136, "executed": 136, "passed": 135 if is_a else 136, "failed": 1 if is_a else 0,
                            "errors": 0, "skipped": 0, "unexpected_successes": 0,
                            "failures": fails, "failures_detail": f_det,
                            "errors_list": [], "errors_detail": [], "skipped_list": [],
                            "per_file_discovered": dict(unit_fc),
                            "per_file_discovered_ids": copy.deepcopy(unit_pf_ids),
                            "discovered_test_ids": list(unit_ids), "executed_test_ids": list(unit_ids),
                            "passed_test_ids": [x for x in unit_ids if x not in fails],
                            "failed_test_ids": list(fails), "errored_test_ids": [], "skipped_test_ids": [],
                            "expected_failure_test_ids": [], "unexpected_success_test_ids": [],
                            "duplicate_discovered_test_ids": [], "duplicate_executed_test_ids": [],
                        },
                    },
                    "e2e_4tier": {
                        "status": "passed",
                        "summary": {
                            "discovered": 89, "executed": 89, "passed": 89, "skipped": 0, "failed": 0, "errors": 0,
                            "discovered_test_ids": list(e2e_ids), "executed_test_ids": list(e2e_ids),
                            "duplicate_discovered_test_ids": [], "duplicate_executed_test_ids": [],
                        },
                    },
                    "standalone_harnesses": copy.deepcopy(harnesses),
                }
            blk: dict[str, Any] = {
                "provenance_stage": "newly_obtained_final_pass",
                "resolved_commit_sha": sha,
                "regression_delta": {"has_new_regression": False},
                "isolated_workspaces": {"workspace_A": _one(True), "workspace_B": _one(False)},
            }
            if is_cand:
                st_raw = subprocess.run(["git", "status", "--porcelain=v1", "-z"], cwd=REPO_ROOT, capture_output=True).stdout
                st_tokens = [t.decode("utf-8", errors="replace") for t in st_raw.split(b"\0") if t]
                mod_m: dict[str, str] = {}
                add_m: dict[str, str] = {}
                _ti = 0
                while _ti < len(st_tokens):
                    _tok = st_tokens[_ti]
                    _xy = _tok[:2]
                    _rp = _tok[3:]
                    if ("R" in _xy or "C" in _xy) and _ti + 1 < len(st_tokens):
                        _rp = st_tokens[_ti + 1]
                        _ti += 2
                    else:
                        _ti += 1
                    if _rp and _rp not in phase0_readiness.SELF_REFERENTIAL_DOC_EXCLUSIONS:
                        fp = REPO_ROOT / _rp
                        if fp.is_file():
                            h = hashlib.sha256(fp.read_bytes()).hexdigest()
                            tracked = subprocess.run(["git", "ls-files", "--error-unmatch", _rp], cwd=REPO_ROOT, capture_output=True).returncode == 0
                            (mod_m if tracked else add_m)[_rp] = h
                exec_fp_c = phase0_readiness.compute_execution_source_fingerprint_for_repo(
                    REPO_ROOT, sha, modified_files=mod_m, added_files=add_m
                )["execution_source_fingerprint"]
                blk["source_mode"] = "candidate"
                blk["source_provenance"] = {
                    "source_mode": "candidate", "resolved_commit_sha": sha, "git_tree_sha": head_tree,
                    "has_pending_modifications": bool(mod_m or add_m),
                    "modified_files": mod_m,
                    "added_files": add_m,
                    "deleted_files": [],
                    "renamed_files": [],
                    "pending_file_hashes": {**mod_m, **add_m},
                    "candidate_snapshot_fingerprint": hashlib.sha256(json.dumps({
                        "git_tree_sha": head_tree, "modified_files": dict(sorted(mod_m.items())),
                        "added_files": dict(sorted(add_m.items())), "deleted_files": [],
                        "renamed_files": [],
                    }, sort_keys=True, separators=(",", ":")).encode()).hexdigest(),
                    "execution_source_fingerprint": exec_fp_c,
                }
            return blk

        p0_sum = {
            "discovered": 65, "executed": 65, "passed": 65, "failed": 0, "errors": 0, "skipped": 0,
            "unexpected_successes": 0, "failures": [], "failures_detail": [],
            "errors_list": [], "errors_detail": [], "skipped_list": [],
            "missing_files": [], "zero_test_files": [], "loader_errors": [],
            "duplicate_discovered_test_ids": [], "duplicate_executed_test_ids": [],
            "discovered_test_ids": list(p0_ids), "executed_test_ids": list(p0_ids),
            "passed_test_ids": list(p0_ids), "failed_test_ids": [], "errored_test_ids": [], "skipped_test_ids": [],
            "expected_failure_test_ids": [], "unexpected_success_test_ids": [],
            "per_file_discovered": dict(p0_fc),
            "per_file_discovered_ids": copy.deepcopy(p0_pf_ids),
        }
        p1_sum = {
            "discovered": 41, "executed": 41, "passed": 41, "failed": 0, "errors": 0, "skipped": 0,
            "unexpected_successes": 0, "failures": [], "failures_detail": [],
            "errors_list": [], "errors_detail": [], "skipped_list": [],
            "missing_files": [], "zero_test_files": [], "loader_errors": [],
            "duplicate_discovered_test_ids": [], "duplicate_executed_test_ids": [],
            "discovered_test_ids": list(p1_ids), "executed_test_ids": list(p1_ids),
            "passed_test_ids": list(p1_ids), "failed_test_ids": [], "errored_test_ids": [], "skipped_test_ids": [],
            "expected_failure_test_ids": [], "unexpected_success_test_ids": [],
            "per_file_discovered": dict(p1_fc),
            "per_file_discovered_ids": copy.deepcopy(p1_pf_ids),
        }
        live_sum = {
            "discovered": 7, "executed": 7, "passed": 7, "failed": 0, "errors": 0, "skipped": 0,
            "unexpected_successes": 0, "failures": [], "failures_detail": [],
            "errors_list": [], "errors_detail": [], "skipped_list": [],
            "missing_files": [], "zero_test_files": [], "loader_errors": [],
            "duplicate_discovered_test_ids": [], "duplicate_executed_test_ids": [],
            "discovered_test_ids": list(live_ids), "executed_test_ids": list(live_ids),
            "passed_test_ids": list(live_ids), "failed_test_ids": [], "errored_test_ids": [], "skipped_test_ids": [],
            "expected_failure_test_ids": [], "unexpected_success_test_ids": [],
            "per_file_discovered": {"test_live_tv_integration.py": 7},
            "per_file_discovered_ids": copy.deepcopy(live_pf_ids),
        }
        base_rr: dict[str, Any] = {
            "preflight": {
                "tradingview": {"status": "installed_ok", "version": phase0_readiness.EXPECTED_TV_RS_VERSION, "polars_installed": False},
                "upstream_source": {"exists": True, "matches_pin": True, "head_commit": phase0_readiness.EXPECTED_TV_RS_COMMIT},
            },
            "suites": {
                "phase0_offline_contracts": {"status": "passed", "summary": copy.deepcopy(p0_sum)},
                "phase1_offline_contracts": {"status": "passed", "summary": copy.deepcopy(p1_sum)},
                "live_tv_integration": {"status": "passed", "summary": copy.deepcopy(live_sum)},
            },
        }
        live_fp_cur = phase0_readiness.compute_live_verified_production_fingerprint(REPO_ROOT)["live_verified_production_fingerprint"]
        base_ev1: dict[str, Any] = {
            "evidence_metadata": {
                "schema_version": 4, "tradingview_rs_version": phase0_readiness.EXPECTED_TV_RS_VERSION,
                "pinned_upstream_commit": phase0_readiness.EXPECTED_TV_RS_COMMIT,
                "frozen_v3_commit": phase0_readiness.EXPECTED_FROZEN_V3_COMMIT,
                "checkpoint_0fd45694": phase0_readiness.EXPECTED_CHECKPOINT_0FD45694,
                "checkpoint_edf7f6f": phase0_readiness.EXPECTED_CHECKPOINT_EDF7F6F,
                "checkpoint_ed33788a": phase0_readiness.EXPECTED_CHECKPOINT_ED33788A,
                "phase_1a_commit": phase0_readiness.EXPECTED_CHECKPOINT_1C2DB8F,
                "live_verified_production_fingerprint": live_fp_cur,
            },
            "protected_files_pre_phase1b_original": copy.deepcopy(ev0_obj["protected_files_pre_phase0"]),
            "protected_files_post_phase1b": copy.deepcopy(ev0_obj["protected_files_pre_phase0"]),
            "protected_files_all_identical": True,
            "phase_1a_summary": {"sec_vintage_independent_corroboration": {"status": "passed", "total_original_corroborated": 34, "total_latest_corroborated": 34}},
            "phase_1b_offline_verification": {
                "phase0_offline_contracts": {"summary": copy.deepcopy(p0_sum)},
                "phase1_offline_contracts": {"summary": copy.deepcopy(p1_sum)},
                "baseline_a_dual_venv": {
                    "original_venv": {"passed": True, "checks": 313, "mismatches": 0},
                    "migration_venv": {"passed": True, "checks": 313, "mismatches": 0},
                    "roc_auc_values": dict(phase0_readiness.EXPECTED_BASELINE_A_AUC),
                },
            },
            "phase_1b_live_integration": {
                "unittest_live_tv_integration": {"status": "passed", **copy.deepcopy(live_sum)},
                "structured_spy_and_representative_assets": {
                    "spy_5y": {
                        "canonical_symbol": "AMEX:SPY", "requested_start_date": "2021-12-23", "requested_end_date": "2026-12-20",
                        "rows": 1252, "requests_after_cold_miss": 1, "requests_after_subwindow_hit": 1, "requests_after_force_refresh": 2,
                        "replay_exact_match": True, "disk_sha256_matches": True, "snapshot_sha256": "a" * 64, "replay_manifest_id": "b" * 64,
                        "original_provenance_preserved": True, "original_fetched_at_utc": "2026-12-22T01:00:00+00:00",
                        "dataset_version_cold": 1, "dataset_version_after_refresh": 1,
                        "coverage_decision_cold": "PROCEED", "refresh_coverage_decision": "PROCEED",
                        "cross_identity_replay_rejected": True,
                        "cross_identity_rejection_details": {"cross_symbol_aapl": True, "cross_adjustment_none": True, "cross_session_extended": True, "cross_interval_1W": True},
                    },
                    "representative_assets": [
                        {"canonical_symbol": s, "matches_expected": True, "rows": 62, "coverage_decision": "PROCEED",
                         "cache_hit_zero_extra_reqs": True, "replay_exact_match": True,
                         "effective_adjustment": ("none" if "BTC" in s else "dividends"),
                         "snapshot_sha256": "c" * 64, "replay_manifest_id": "d" * 64,
                         "original_provenance_preserved": True, "original_fetched_at_utc": "2026-12-22T01:00:00+00:00"}
                        for s in ("NASDAQ:AAPL", "COINBASE:BTCUSD", "BINANCE:BTCUSDT", "FX_IDC:EURUSD")
                    ],
                    "fx_completed_week_boundaries": {
                        "status": "passed", "winter_passed": True, "summer_passed": True,
                        "seasons": {
                            "winter_2025_01": {"passed": True, "coverage_decision": "PROCEED", "cache_hit_zero_extra_reqs": True, "full_week_bars": [{}] * 5,
                                               "monday_only_sessions": ["2025-01-06"], "tuesday_only_sessions": ["2025-01-07"], "friday_only_sessions": ["2025-01-10"],
                                               "mon_thu_sessions": ["2025-01-06", "2025-01-07", "2025-01-08", "2025-01-09"],
                                               "replay_matches": {"mon": True, "tue": True, "fri": True, "mon_thu": True, "full_week": True}},
                            "summer_2025_07": {"passed": True, "coverage_decision": "PROCEED", "cache_hit_zero_extra_reqs": True, "full_week_bars": [{}] * 5,
                                               "monday_only_sessions": ["2025-07-07"], "tuesday_only_sessions": ["2025-07-08"], "friday_only_sessions": ["2025-07-11"],
                                               "mon_thu_sessions": ["2025-07-07", "2025-07-08", "2025-07-09", "2025-07-10"],
                                               "replay_matches": {"mon": True, "tue": True, "fri": True, "mon_thu": True, "full_week": True}},
                        },
                    },
                },
            },
            "phase_1b_regression_comparison": {
                "frozen_v3": _ws_pair(phase0_readiness.EXPECTED_FROZEN_V3_COMMIT, False),
                "candidate": _ws_pair(head_sha, True),
            },
        }

        with tempfile.TemporaryDirectory(prefix="qb_r02_mut_") as td:
            ev1_p = Path(td) / "ev1.json"
            ev1_p.write_text(json.dumps(base_ev1))
            # Path B fresh-live passes and marks live_integration_smoke == 'passed' (newly obtained)!
            db_ref = REPO_ROOT / "docs" / "tradingview-rs" / "phase-2-db-integrity-reference.json"
            ok_fresh = phase0_readiness.evaluate_phase1_readiness(
                runner_results=base_rr, phase0_evidence_path=ev0_real, phase1_evidence_path=ev1_p,
                repo_root=REPO_ROOT, require_live_smoke=True, db_integrity_reference_path=db_ref,
            )
            self.assertEqual(ok_fresh["verdict"], "PASS", ok_fresh["blocking_failures"])
            self.assertEqual(ok_fresh["categories"]["live_integration_smoke"], "passed")

            mutations: list[tuple[str, Callable[[dict[str, Any], dict[str, Any]], None]]] = [
                ("01_missing_discovered_ids", lambda r, e: r["suites"]["phase0_offline_contracts"]["summary"].pop("discovered_test_ids")),
                ("02_empty_executed_ids", lambda r, e: r["suites"]["phase1_offline_contracts"]["summary"].__setitem__("executed_test_ids", [])),
                ("03_same_count_replacement", lambda r, e: e["phase_1b_regression_comparison"]["candidate"]["isolated_workspaces"]["workspace_B"]["existing_unit_and_api"]["summary"]["executed_test_ids"].__setitem__(-1, "tests.fake.Replacement.test_x")),
                ("04_duplicate_test_id", lambda r, e: r["suites"]["phase1_offline_contracts"]["summary"]["discovered_test_ids"].__setitem__(-1, r["suites"]["phase1_offline_contracts"]["summary"]["discovered_test_ids"][0])),
                ("05_bad_per_file_sum", lambda r, e: r["suites"]["phase0_offline_contracts"]["summary"]["per_file_discovered"].__setitem__("test_tv_contract.py", 30)),
                ("06_bad_executed_count", lambda r, e: r["suites"]["phase0_offline_contracts"]["summary"].__setitem__("executed", 64)),
                ("07_contradictory_suite_status", lambda r, e: r["suites"]["phase1_offline_contracts"].__setitem__("status", "failed")),
                ("08_missing_known_failure_id", lambda r, e: e["phase_1b_regression_comparison"]["candidate"]["isolated_workspaces"]["workspace_A"]["existing_unit_and_api"]["summary"].update({"failed": 0, "passed": 136, "failures": []})),
                ("09_unexpected_failure", lambda r, e: e["phase_1b_regression_comparison"]["candidate"]["isolated_workspaces"]["workspace_B"]["existing_unit_and_api"]["summary"].update({"failed": 1, "passed": 135, "failures": ["tests.bad.test_new"]})),
                ("10_list_existing_unit_and_api", lambda r, e: e["phase_1b_regression_comparison"]["frozen_v3"]["isolated_workspaces"]["workspace_A"].__setitem__("existing_unit_and_api", ["bad"])),
                ("11_dict_failure_member", lambda r, e: e["phase_1b_regression_comparison"]["frozen_v3"]["isolated_workspaces"]["workspace_A"]["existing_unit_and_api"]["summary"].__setitem__("failures", [{"bad": 1}])),
                ("12_list_failure_member", lambda r, e: e["phase_1b_regression_comparison"]["candidate"]["isolated_workspaces"]["workspace_A"]["existing_unit_and_api"]["summary"].__setitem__("failures", [["bad"]])),
                ("13_malformed_e2e_summary", lambda r, e: e["phase_1b_regression_comparison"]["candidate"]["isolated_workspaces"]["workspace_B"]["e2e_4tier"].__setitem__("summary", ["bad"])),
                ("14_malformed_harness_object", lambda r, e: e["phase_1b_regression_comparison"]["frozen_v3"]["isolated_workspaces"]["workspace_A"]["standalone_harnesses"].__setitem__("tests/challenge_m1_harness.py", ["bad"])),
                ("15_missing_mandatory_live_id", lambda r, e: r["suites"]["live_tv_integration"]["summary"]["executed_test_ids"].__setitem__(0, "tests.test_live_tv_integration.Fake.test_other")),
                ("16_duplicate_live_id", lambda r, e: r["suites"]["live_tv_integration"]["summary"]["discovered_test_ids"].__setitem__(-1, r["suites"]["live_tv_integration"]["summary"]["discovered_test_ids"][0])),
                ("17_missing_historical_workspace", lambda r, e: e["phase_1b_regression_comparison"]["frozen_v3"]["isolated_workspaces"].pop("workspace_B")),
                ("18_extra_failing_harness", lambda r, e: e["phase_1b_regression_comparison"]["candidate"]["isolated_workspaces"]["workspace_B"]["standalone_harnesses"].__setitem__("tests/rogue_harness.py", {"status": "failed"})),
            ]
            for name, mut in mutations:
                rr_m = copy.deepcopy(base_rr)
                ev_m = copy.deepcopy(base_ev1)
                mut(rr_m, ev_m)
                ev1_p.write_text(json.dumps(ev_m))
                res = phase0_readiness.evaluate_phase1_readiness(
                    runner_results=rr_m, phase0_evidence_path=ev0_real, phase1_evidence_path=ev1_p,
                    repo_root=REPO_ROOT, require_live_smoke=True,
                )
                self.assertEqual(res["verdict"], "FAIL", f"Mutation {name} unexpectedly passed!")
                self.assertTrue(res["blocking_failures"], f"Mutation {name} lacked diagnostic")
                # Also confirm classify_regression_delta never raises and catches the mutation on the affected block
                if name in ("10_list_existing_unit_and_api", "11_dict_failure_member", "13_malformed_e2e_summary", "14_malformed_harness_object"):
                    target_key = "candidate" if name == "13_malformed_e2e_summary" else "frozen_v3"
                    delta = run_all_tests.classify_regression_delta(ev_m["phase_1b_regression_comparison"][target_key]["isolated_workspaces"])
                    self.assertTrue(delta["has_new_regression"], f"classify_regression_delta missed {name}")

    def test_r02a_outcome_and_per_file_identity_reconciliation_all_18_cases(self) -> None:
        """R-02A: All 18 required outcome partition & per-file identity reconciliation cases + live/historical + CLI exit."""
        ev0_real = REPO_ROOT / "docs" / "tradingview-rs" / "phase-0-evidence.json"
        ev0_obj = json.loads(ev0_real.read_text(encoding="utf-8"))
        head_sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=REPO_ROOT, text=True).strip()
        head_tree = subprocess.check_output(["git", "rev-parse", "HEAD^{tree}"], cwd=REPO_ROOT, text=True).strip()
        known_wsa = phase0_readiness.KNOWN_PREEXISTING_WSA_FAILURE_ID

        def _build_pf(counts: dict[str, int], anchors: list[str] | None = None) -> tuple[list[str], dict[str, list[str]]]:
            pf_ids: dict[str, list[str]] = {fk: [] for fk in counts}
            for anch in (anchors or []):
                fk = f"{anch.split('.')[1]}.py"
                if fk in pf_ids and len(pf_ids[fk]) < counts[fk]:
                    pf_ids[fk].append(anch)
            all_out: list[str] = []
            for fk, cnt in counts.items():
                mod = fk[:-3]
                idx = 0
                while len(pf_ids[fk]) < cnt:
                    c = f"tests.{mod}.T.test_{idx:03d}"
                    idx += 1
                    if c not in pf_ids[fk]:
                        pf_ids[fk].append(c)
                all_out.extend(pf_ids[fk])
            return all_out, pf_ids

        def _mk_ok_summary(counts: dict[str, int], anchors: list[str] | None = None) -> dict[str, Any]:
            all_ids, pf_ids = _build_pf(counts, anchors)
            n = len(all_ids)
            return {
                "discovered": n, "executed": n, "passed": n, "failed": 0, "errors": 0, "skipped": 0,
                "unexpected_successes": 0, "failures": [], "failures_detail": [],
                "errors_list": [], "errors_detail": [], "skipped_list": [],
                "missing_files": [], "zero_test_files": [], "loader_errors": [],
                "duplicate_discovered_test_ids": [], "duplicate_executed_test_ids": [],
                "per_file_discovered": dict(counts),
                "per_file_discovered_ids": pf_ids,
                "discovered_test_ids": list(all_ids),
                "executed_test_ids": list(all_ids),
                "passed_test_ids": list(all_ids),
                "failed_test_ids": [], "errored_test_ids": [], "skipped_test_ids": [],
                "expected_failure_test_ids": [], "unexpected_success_test_ids": [],
            }

        unit_fc = {
            "test_adversarial_m2_challenger3.py": 14, "test_adversarial_m2_challenger4.py": 9,
            "test_adversarial_m3_challenger.py": 11, "test_adversarial_m4_challenger.py": 14,
            "test_ml_ensembles_and_pure_ml.py": 5, "test_stress_m2_challenger2.py": 29,
            "test_stress_m3_challenger2.py": 25, "test_v2_features.py": 7,
            "test_v3_features.py": 9, "test_web_engine_and_api.py": 13,
        }
        p0_fc = {"test_tv_contract.py": 31, "test_legacy_regression_baselines.py": 6, "test_runner_safety.py": 19, "test_streaming_failure_paths.py": 11}
        p1_fc = {"test_tv_provider_and_cache.py": 16, "test_phase1_hardening.py": 29}
        live_fc = {"test_live_tv_integration.py": 7}

        # Valid Case 17 (pure pass) & Case 18 (Workspace A known failure)
        ok_b = _mk_ok_summary(unit_fc, [known_wsa])
        ok_res_17, probs_17, _ = phase0_readiness._reconcile_unit_summary(
            ok_b, "passed", label="case17_wsb",
            min_files=phase0_readiness.EXPECTED_EXISTING_UNIT_FILES, exact_files=True,
            min_discovered=136, allow_failures=False, require_identities=True, require_per_file=True,
        )
        self.assertTrue(ok_res_17, probs_17)

        ok_a = copy.deepcopy(ok_b)
        ok_a.update({
            "passed": 135, "failed": 1,
            "failures": [known_wsa],
            "failures_detail": [[known_wsa, "AssertionError: SPY baseline"]],
            "passed_test_ids": [x for x in ok_b["executed_test_ids"] if x != known_wsa],
            "failed_test_ids": [known_wsa],
        })
        ok_res_18, probs_18, _ = phase0_readiness._reconcile_unit_summary(
            ok_a, "failed", label="case18_wsa",
            min_files=phase0_readiness.EXPECTED_EXISTING_UNIT_FILES, exact_files=True,
            min_discovered=136, allow_failures=True,
            expected_failure_set=phase0_readiness.KNOWN_PREEXISTING_WSA_FAILURE_ACCEPTED,
            require_identities=True, require_per_file=True,
        )
        self.assertTrue(ok_res_18, probs_18)

        # Cases 1–16: Every contradictory/malformed mutation MUST fail cleanly with diagnostic!
        def _swap_pf_wrong_file(s: dict[str, Any]) -> None:
            f0, f1 = "test_adversarial_m2_challenger3.py", "test_adversarial_m2_challenger4.py"
            s["per_file_discovered_ids"][f0][0], s["per_file_discovered_ids"][f1][0] = (
                s["per_file_discovered_ids"][f1][0], s["per_file_discovered_ids"][f0][0]
            )

        def _dup_across_files(s: dict[str, Any]) -> None:
            f0, f1 = "test_adversarial_m2_challenger3.py", "test_adversarial_m2_challenger4.py"
            s["per_file_discovered_ids"][f1][0] = s["per_file_discovered_ids"][f0][0]

        def _sub_pf_id_same_count(s: dict[str, Any]) -> None:
            f0 = "test_adversarial_m2_challenger3.py"
            s["per_file_discovered_ids"][f0][0] = "tests.test_adversarial_m2_challenger3.T.test_fake_sub"

        cases_1_to_16: list[tuple[str, dict[str, Any], str, bool, Callable[[dict[str, Any]], None]]] = [
            ("01_unexec_id_in_passed", ok_a, "failed", True, lambda s: s["passed_test_ids"].__setitem__(0, "tests.fake.Fake.test_unexec")),
            ("02_swap_failed_and_passed_ids", ok_a, "failed", True, lambda s: s.update({"failed_test_ids": [s["passed_test_ids"][0]], "passed_test_ids": [known_wsa] + s["passed_test_ids"][1:]})),
            ("03_overlap_passed_and_failed", ok_a, "failed", True, lambda s: s["passed_test_ids"].__setitem__(0, known_wsa)),
            ("04_omit_executed_id_from_outcomes", ok_b, "passed", False, lambda s: s["passed_test_ids"].pop(0)),
            ("05_failed_test_ids_disagree_with_failures", ok_a, "failed", True, lambda s: s.update({"failed_test_ids": [s["passed_test_ids"][0]]})),
            ("06_failures_detail_disagree_with_failed_ids", ok_a, "failed", True, lambda s: s.update({"failures_detail": [[s["passed_test_ids"][0], "boom"]]})),
            ("07_errors_detail_disagree_with_errored_ids", ok_b, "passed", False, lambda s: s.update({"errors_detail": [[s["executed_test_ids"][0], "err"]]})),
            ("08_skipped_list_disagree_with_skipped_ids", ok_b, "passed", False, lambda s: s.update({"skipped_list": [[s["executed_test_ids"][0], "skip reason"]]})),
            ("09a_remove_passed_test_ids", ok_b, "passed", False, lambda s: s.pop("passed_test_ids")),
            ("09b_remove_expected_failure_test_ids", ok_b, "passed", False, lambda s: s.pop("expected_failure_test_ids")),
            ("09c_remove_unexpected_success_test_ids", ok_b, "passed", False, lambda s: s.pop("unexpected_success_test_ids")),
            ("10_duplicate_outcome_id_same_length", ok_b, "passed", False, lambda s: s["passed_test_ids"].__setitem__(-1, s["passed_test_ids"][0])),
            ("11_substitute_per_file_id_same_count", ok_b, "passed", False, _sub_pf_id_same_count),
            ("12_move_id_to_incorrect_file", ok_b, "passed", False, _swap_pf_wrong_file),
            ("13_duplicate_id_across_files", ok_b, "passed", False, _dup_across_files),
            ("14_remove_per_file_discovered_ids", ok_b, "passed", False, lambda s: s.pop("per_file_discovered_ids")),
            ("15_per_file_id_count_mismatch", ok_b, "passed", False, lambda s: s["per_file_discovered_ids"]["test_adversarial_m2_challenger3.py"].pop()),
            ("16a_malformed_failures_detail_entry", ok_a, "failed", True, lambda s: s.update({"failures_detail": [{"bad": 1}]})),
            ("16b_malformed_skipped_list_entry", ok_b, "passed", False, lambda s: s.update({"skipped_list": [["not_fq_id", "reason"]]})),
            ("16c_malformed_per_file_ids_type", ok_b, "passed", False, lambda s: s.update({"per_file_discovered_ids": ["bad"]})),
            ("16d_extra_file_in_per_file_discovered", ok_b, "passed", False, lambda s: (s["per_file_discovered"].update({"test_extra.py": 1}), s["per_file_discovered_ids"].update({"test_extra.py": ["tests.test_extra.T.test_x"]}))),
        ]
        for label, base_sm, st, allow_f, mut in cases_1_to_16:
            sm_m = copy.deepcopy(base_sm)
            mut(sm_m)
            ok_m, probs_m, _ = phase0_readiness._reconcile_unit_summary(
                sm_m, st, label=label,
                min_files=phase0_readiness.EXPECTED_EXISTING_UNIT_FILES, exact_files=True,
                min_discovered=136, allow_failures=allow_f,
                expected_failure_set=phase0_readiness.KNOWN_PREEXISTING_WSA_FAILURE_ACCEPTED if allow_f else None,
                require_identities=True, require_per_file=True,
            )
            self.assertFalse(ok_m, f"R-02A case {label} unexpectedly passed!")
            self.assertTrue(probs_m, f"R-02A case {label} lacked diagnostic!")

        # Verify equivalent live (Path A & Path B) and offline mutations through evaluate_phase1_readiness + CLI exit!
        e2e_ids = [f"tests.e2e.test_t.T.test_{i:03d}" for i in range(89)]
        m2_err = '  File "tests/challenge_m2_harness.py", line 383\n    threshold=0.0 (all 1s), threshold=1.0 (all 0s)\nSyntaxError: invalid decimal literal\n'
        m3_err = "Ran 19 tests in 1.2s\nFAILED (failures=1)\nFAIL: test_16_spy_benchmark_metrics_thresholds (__main__.Milestone3RecurrentChallengeHarness.test_16_spy_benchmark_metrics_thresholds)\nAssertionError: 0.8482743164500225 not greater than or equal to 0.85 : GRU ROC-AUC 0.8483 < 0.85\n"
        harnesses = {
            h: ({"status": "failed", "stderr_tail": m2_err, "stdout_tail": ""} if h == "tests/challenge_m2_harness.py"
                else {"status": "failed", "stderr_tail": m3_err, "stdout_tail": ""} if h == "tests/challenge_m3_harness.py"
                else {"status": "passed", "stderr_tail": "", "stdout_tail": ""})
            for h in phase0_readiness.EXPECTED_STANDALONE_HARNESSES
        }
        p0_ok = _mk_ok_summary(p0_fc, sorted(phase0_readiness.MANDATORY_PHASE0_ANCHOR_TEST_IDS))
        p1_ok = _mk_ok_summary(p1_fc, sorted(phase0_readiness.MANDATORY_PHASE1_ANCHOR_TEST_IDS))
        live_ok = _mk_ok_summary(live_fc, sorted(phase0_readiness.MANDATORY_LIVE_TEST_IDS))
        # Ensure live_ok uses exact MANDATORY_LIVE_TEST_IDS (no extra synthetic ones)
        live_list = sorted(phase0_readiness.MANDATORY_LIVE_TEST_IDS)
        live_ok.update({
            "per_file_discovered_ids": {"test_live_tv_integration.py": list(live_list)},
            "discovered_test_ids": list(live_list),
            "executed_test_ids": list(live_list),
            "passed_test_ids": list(live_list),
        })

        def _mk_ws(sha: str, is_cand: bool) -> dict[str, Any]:
            def _w(is_a: bool) -> dict[str, Any]:
                return {
                    "status": "executed",
                    "meta": {"cleaned_up": True, "missing_datasets": [], "dataset_hash_mismatches": []},
                    "existing_unit_and_api": {"status": "failed" if is_a else "passed", "summary": copy.deepcopy(ok_a if is_a else ok_b)},
                    "e2e_4tier": {"status": "passed", "summary": {
                        "discovered": 89, "executed": 89, "passed": 89, "skipped": 0, "failed": 0, "errors": 0,
                        "discovered_test_ids": list(e2e_ids), "executed_test_ids": list(e2e_ids),
                        "duplicate_discovered_test_ids": [], "duplicate_executed_test_ids": [],
                    }},
                    "standalone_harnesses": copy.deepcopy(harnesses),
                }
            blk: dict[str, Any] = {
                "provenance_stage": "newly_obtained_final_pass",
                "resolved_commit_sha": sha,
                "regression_delta": {"has_new_regression": False},
                "isolated_workspaces": {"workspace_A": _w(True), "workspace_B": _w(False)},
            }
            if is_cand:
                st_raw = subprocess.run(["git", "status", "--porcelain=v1", "-z"], cwd=REPO_ROOT, capture_output=True).stdout
                st_tokens = [t.decode("utf-8", errors="replace") for t in st_raw.split(b"\0") if t]
                mod_m: dict[str, str] = {}
                add_m: dict[str, str] = {}
                ti = 0
                while ti < len(st_tokens):
                    tok = st_tokens[ti]
                    xy, rp = tok[:2], tok[3:]
                    if ("R" in xy or "C" in xy) and ti + 1 < len(st_tokens):
                        rp = st_tokens[ti + 1]
                        ti += 2
                    else:
                        ti += 1
                    if rp and rp not in phase0_readiness.SELF_REFERENTIAL_DOC_EXCLUSIONS:
                        fp = REPO_ROOT / rp
                        if fp.is_file():
                            h = hashlib.sha256(fp.read_bytes()).hexdigest()
                            tracked = subprocess.run(["git", "ls-files", "--error-unmatch", rp], cwd=REPO_ROOT, capture_output=True).returncode == 0
                            (mod_m if tracked else add_m)[rp] = h
                exec_fp_c = phase0_readiness.compute_execution_source_fingerprint_for_repo(
                    REPO_ROOT, sha, modified_files=mod_m, added_files=add_m
                )["execution_source_fingerprint"]
                blk["source_mode"] = "candidate"
                blk["source_provenance"] = {
                    "source_mode": "candidate", "resolved_commit_sha": sha, "git_tree_sha": head_tree,
                    "has_pending_modifications": bool(mod_m or add_m),
                    "modified_files": mod_m, "added_files": add_m, "deleted_files": [], "renamed_files": [],
                    "pending_file_hashes": {**mod_m, **add_m},
                    "candidate_snapshot_fingerprint": hashlib.sha256(json.dumps({
                        "git_tree_sha": head_tree, "modified_files": dict(sorted(mod_m.items())),
                        "added_files": dict(sorted(add_m.items())), "deleted_files": [], "renamed_files": [],
                    }, sort_keys=True, separators=(",", ":")).encode()).hexdigest(),
                    "execution_source_fingerprint": exec_fp_c,
                }
            return blk

        live_fp_cur = phase0_readiness.compute_live_verified_production_fingerprint(REPO_ROOT)["live_verified_production_fingerprint"]
        base_rr: dict[str, Any] = {
            "preflight": {
                "tradingview": {"status": "installed_ok", "version": phase0_readiness.EXPECTED_TV_RS_VERSION, "polars_installed": False},
                "upstream_source": {"exists": True, "matches_pin": True, "head_commit": phase0_readiness.EXPECTED_TV_RS_COMMIT},
            },
            "suites": {
                "phase0_offline_contracts": {"status": "passed", "summary": copy.deepcopy(p0_ok)},
                "phase1_offline_contracts": {"status": "passed", "summary": copy.deepcopy(p1_ok)},
                "live_tv_integration": {"status": "passed", "summary": copy.deepcopy(live_ok)},
            },
        }
        base_ev1: dict[str, Any] = {
            "evidence_metadata": {
                "schema_version": 4, "tradingview_rs_version": phase0_readiness.EXPECTED_TV_RS_VERSION,
                "pinned_upstream_commit": phase0_readiness.EXPECTED_TV_RS_COMMIT,
                "frozen_v3_commit": phase0_readiness.EXPECTED_FROZEN_V3_COMMIT,
                "checkpoint_0fd45694": phase0_readiness.EXPECTED_CHECKPOINT_0FD45694,
                "checkpoint_edf7f6f": phase0_readiness.EXPECTED_CHECKPOINT_EDF7F6F,
                "checkpoint_ed33788a": phase0_readiness.EXPECTED_CHECKPOINT_ED33788A,
                "phase_1a_commit": phase0_readiness.EXPECTED_CHECKPOINT_1C2DB8F,
                "live_verified_production_fingerprint": live_fp_cur,
            },
            "protected_files_pre_phase1b_original": copy.deepcopy(ev0_obj["protected_files_pre_phase0"]),
            "protected_files_post_phase1b": copy.deepcopy(ev0_obj["protected_files_pre_phase0"]),
            "protected_files_all_identical": True,
            "phase_1a_summary": {"sec_vintage_independent_corroboration": {"status": "passed", "total_original_corroborated": 34, "total_latest_corroborated": 34}},
            "phase_1b_offline_verification": {
                "phase0_offline_contracts": {"summary": copy.deepcopy(p0_ok)},
                "phase1_offline_contracts": {"summary": copy.deepcopy(p1_ok)},
                "baseline_a_dual_venv": {
                    "original_venv": {"passed": True, "checks": 313, "mismatches": 0},
                    "migration_venv": {"passed": True, "checks": 313, "mismatches": 0},
                    "roc_auc_values": dict(phase0_readiness.EXPECTED_BASELINE_A_AUC),
                },
            },
            "phase_1b_live_integration": {
                "unittest_live_tv_integration": {"status": "passed", **copy.deepcopy(live_ok)},
                "structured_spy_and_representative_assets": {
                    "spy_5y": {
                        "canonical_symbol": "AMEX:SPY", "requested_start_date": "2021-12-23", "requested_end_date": "2026-12-20",
                        "rows": 1252, "requests_after_cold_miss": 1, "requests_after_subwindow_hit": 1, "requests_after_force_refresh": 2,
                        "replay_exact_match": True, "disk_sha256_matches": True, "snapshot_sha256": "a" * 64, "replay_manifest_id": "b" * 64,
                        "original_provenance_preserved": True, "original_fetched_at_utc": "2026-12-22T01:00:00+00:00",
                        "dataset_version_cold": 1, "dataset_version_after_refresh": 1,
                        "coverage_decision_cold": "PROCEED", "refresh_coverage_decision": "PROCEED",
                        "cross_identity_replay_rejected": True,
                        "cross_identity_rejection_details": {"cross_symbol_aapl": True, "cross_adjustment_none": True, "cross_session_extended": True, "cross_interval_1W": True},
                    },
                    "representative_assets": [
                        {"canonical_symbol": s, "matches_expected": True, "rows": 62, "coverage_decision": "PROCEED",
                         "cache_hit_zero_extra_reqs": True, "replay_exact_match": True,
                         "effective_adjustment": ("none" if "BTC" in s else "dividends"),
                         "snapshot_sha256": "c" * 64, "replay_manifest_id": "d" * 64,
                         "original_provenance_preserved": True, "original_fetched_at_utc": "2026-12-22T01:00:00+00:00"}
                        for s in ("NASDAQ:AAPL", "COINBASE:BTCUSD", "BINANCE:BTCUSDT", "FX_IDC:EURUSD")
                    ],
                    "fx_completed_week_boundaries": {
                        "status": "passed", "winter_passed": True, "summer_passed": True,
                        "seasons": {
                            "winter_2025_01": {"passed": True, "coverage_decision": "PROCEED", "cache_hit_zero_extra_reqs": True, "full_week_bars": [{}] * 5,
                                               "monday_only_sessions": ["2025-01-06"], "tuesday_only_sessions": ["2025-01-07"], "friday_only_sessions": ["2025-01-10"],
                                               "mon_thu_sessions": ["2025-01-06", "2025-01-07", "2025-01-08", "2025-01-09"],
                                               "replay_matches": {"mon": True, "tue": True, "fri": True, "mon_thu": True, "full_week": True}},
                            "summer_2025_07": {"passed": True, "coverage_decision": "PROCEED", "cache_hit_zero_extra_reqs": True, "full_week_bars": [{}] * 5,
                                               "monday_only_sessions": ["2025-07-07"], "tuesday_only_sessions": ["2025-07-08"], "friday_only_sessions": ["2025-07-11"],
                                               "mon_thu_sessions": ["2025-07-07", "2025-07-08", "2025-07-09", "2025-07-10"],
                                               "replay_matches": {"mon": True, "tue": True, "fri": True, "mon_thu": True, "full_week": True}},
                        },
                    },
                },
            },
            "phase_1b_regression_comparison": {
                "frozen_v3": _mk_ws(phase0_readiness.EXPECTED_FROZEN_V3_COMMIT, False),
                "candidate": _mk_ws(head_sha, True),
            },
        }
        with tempfile.TemporaryDirectory(prefix="qb_r02a_e2e_") as td:
            ev1_p = Path(td) / "ev1.json"
            ev1_p.write_text(json.dumps(base_ev1))
            # Both Path B & Path A pass cleanly on valid complete inventories
            db_ref = REPO_ROOT / "docs" / "tradingview-rs" / "phase-2-db-integrity-reference.json"
            res_b = phase0_readiness.evaluate_phase1_readiness(
                runner_results=base_rr, phase0_evidence_path=ev0_real, phase1_evidence_path=ev1_p,
                repo_root=REPO_ROOT, require_live_smoke=True, db_integrity_reference_path=db_ref,
            )
            self.assertEqual(res_b["verdict"], "PASS", res_b["blocking_failures"])
            rr_a = copy.deepcopy(base_rr)
            rr_a["suites"].pop("live_tv_integration")
            res_a = phase0_readiness.evaluate_phase1_readiness(
                runner_results=rr_a, phase0_evidence_path=ev0_real, phase1_evidence_path=ev1_p,
                repo_root=REPO_ROOT, require_live_smoke=False, db_integrity_reference_path=db_ref,
            )
            self.assertEqual(res_a["verdict"], "PASS", res_a["blocking_failures"])

            # Path A live historical mutation: missing per_file_discovered_ids
            ev_hist_bad = copy.deepcopy(base_ev1)
            ev_hist_bad["phase_1b_live_integration"]["unittest_live_tv_integration"].pop("per_file_discovered_ids")
            ev1_p.write_text(json.dumps(ev_hist_bad))
            res_hb = phase0_readiness.evaluate_phase1_readiness(
                runner_results=rr_a, phase0_evidence_path=ev0_real, phase1_evidence_path=ev1_p,
                repo_root=REPO_ROOT, require_live_smoke=False,
            )
            self.assertEqual(res_hb["verdict"], "FAIL")
            self.assertEqual(res_hb["categories"]["live_integration_smoke"], "failed")

            # Path B live fresh mutation: swapped outcome ID
            rr_b_bad = copy.deepcopy(base_rr)
            rr_b_bad["suites"]["live_tv_integration"]["summary"]["passed_test_ids"][0] = "tests.test_live_tv_integration.Fake.test_unexec"
            ev1_p.write_text(json.dumps(base_ev1))
            res_bb = phase0_readiness.evaluate_phase1_readiness(
                runner_results=rr_b_bad, phase0_evidence_path=ev0_real, phase1_evidence_path=ev1_p,
                repo_root=REPO_ROOT, require_live_smoke=True,
            )
            self.assertEqual(res_bb["verdict"], "FAIL")
            self.assertEqual(res_bb["categories"]["live_integration_smoke"], "failed")

            # Full candidate WSA swap mutation + CLI nonzero exit check
            ev_cli_bad = copy.deepcopy(base_ev1)
            wsa_sm = ev_cli_bad["phase_1b_regression_comparison"]["candidate"]["isolated_workspaces"]["workspace_A"]["existing_unit_and_api"]["summary"]
            wsa_sm["failed_test_ids"] = [wsa_sm["passed_test_ids"][0]]
            wsa_sm["passed_test_ids"] = [known_wsa] + wsa_sm["passed_test_ids"][1:]
            ev1_p.write_text(json.dumps(ev_cli_bad))
            res_cli_m = phase0_readiness.evaluate_phase1_readiness(
                runner_results=rr_a, phase0_evidence_path=ev0_real, phase1_evidence_path=ev1_p,
                repo_root=REPO_ROOT, require_live_smoke=False,
            )
            self.assertEqual(res_cli_m["verdict"], "FAIL")
            self.assertEqual(res_cli_m["categories"]["candidate_regression"], "failed")
            # Confirm CLI returns nonzero exit on contradictory evidence (without recursive subprocess test execution)
            cli_stub = (
                "import json, sys; from pathlib import Path; "
                f"sys.path.insert(0, {str(REPO_ROOT / 'scripts')!r}); "
                "import run_all_tests; "
                f"pf = json.loads({json.dumps(base_rr['preflight'])!r}); "
                f"suites = json.loads({json.dumps(rr_a['suites'])!r}); "
                "run_all_tests._run_preflight = lambda *_a, **_kw: pf; "
                "run_all_tests._run_unittest_group = lambda label, *_a, **_kw: suites[label]; "
                f"sys.argv = ['run_all_tests.py', '--evaluate-phase1-readiness', '--evidence', {str(ev0_real)!r}, '--phase1-evidence', {str(ev1_p)!r}]; "
                "raise SystemExit(run_all_tests.main())"
            )
            clean_env = dict(os.environ)
            clean_env.pop("QB_RUNNER_ACTIVE", None)
            cli_proc = subprocess.run(
                [sys.executable, "-c", cli_stub],
                cwd=str(REPO_ROOT), env=clean_env, capture_output=True, text=True,
            )
            self.assertNotEqual(cli_proc.returncode, 0, "Expected nonzero CLI exit on contradictory R-02A evidence")
            self.assertIn("FAIL", cli_proc.stdout)


if __name__ == "__main__":
    unittest.main()
