"""Automated self-tests for scripts/run_all_tests.py safety and strictness (F-01, F-06).

Verifies:
  1. Isolated execution never touches real `data/runs.db*` while creating a disposable DB in temp workspace.
  2. `--no-isolate` refuses execution against directories holding `data/runs.db*` (exit 2).
  3. Incompatible flags (`--phase0-only --existing-only`) are rejected (exit 2).
  4. Recursive invocation (`QB_RUNNER_ACTIVE=1`) is refused (exit 2).
  5. Missing mandatory test files fail `--strict-phase0`.
  6. Zero discovered mandatory tests fail `--strict-phase0`.
  7. Skipped mandatory tests fail `--strict-phase0` (while non-strict reports skipped cleanly).
  8. Broken native `tradingview` binding (`OSError` on import) is classified as `broken_native_binding` and fails `--strict-phase0`.
  9. Timeouts are captured consistently for both unittest groups and subprocess harnesses.
"""

from __future__ import annotations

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

sys.path.insert(0, str(REPO_ROOT / "scripts"))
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


def _init_fake_repo(root: Path, *, with_runs_db: bool = True) -> Path:
    (root / "data").mkdir(parents=True, exist_ok=True)
    (root / "tests" / "e2e").mkdir(parents=True, exist_ok=True)
    (root / "Trading Strategies Backtesting System").mkdir(parents=True, exist_ok=True)
    (root / "Market_Regime_Prediction").mkdir(parents=True, exist_ok=True)

    (root / "tests" / "__init__.py").write_text("")
    # Minimal test that writes data/runs.db relative to cwd (simulating app.py import side effect)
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

    # Minimal git repo so `git archive HEAD` works cleanly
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


class TestUnifiedRunnerSafety(unittest.TestCase):
    def test_isolated_execution_protects_real_runs_db(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fake_repo = Path(td)
            db_path = _init_fake_repo(fake_repo, with_runs_db=True)
            before_hash = _sha256(db_path)
            before_mtime = db_path.stat().st_mtime_ns
            out_json = fake_repo / "out.json"

            proc = subprocess.run(
                [
                    sys.executable,
                    str(RUNNER),
                    "--cwd",
                    str(fake_repo),
                    "--existing-only",
                    "--workspace-mode",
                    "B",
                    "--existing-ref",
                    "HEAD",
                    "--json-out",
                    str(out_json),
                ],
                env=_clean_env(),
                capture_output=True,
                text=True,
                timeout=60,
            )
            self.assertEqual(proc.returncode, 0, f"stderr:\n{proc.stderr}\nstdout:\n{proc.stdout}")
            self.assertEqual(_sha256(db_path), before_hash, "Real data/runs.db was mutated!")
            self.assertEqual(db_path.stat().st_mtime_ns, before_mtime)

            payload = json.loads(out_json.read_text())
            ws = payload["isolated_workspaces"]["workspace_B"]
            self.assertTrue(ws["disposable_runs_db_created"])
            self.assertTrue(ws["meta"]["cleaned_up"])
            self.assertFalse(Path(ws["meta"]["workspace_created_at_temp"]).exists())

    def test_no_isolate_refuses_when_runs_db_present(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fake_repo = Path(td)
            db_path = _init_fake_repo(fake_repo, with_runs_db=True)
            before_hash = _sha256(db_path)

            proc = subprocess.run(
                [
                    sys.executable,
                    str(RUNNER),
                    "--cwd",
                    str(fake_repo),
                    "--existing-only",
                    "--no-isolate",
                ],
                env=_clean_env(),
                capture_output=True,
                text=True,
                timeout=30,
            )
            self.assertEqual(proc.returncode, 2)
            self.assertIn("Refusing --no-isolate", proc.stderr)
            self.assertEqual(_sha256(db_path), before_hash)

    def test_incompatible_flags_rejected(self) -> None:
        proc = subprocess.run(
            [sys.executable, str(RUNNER), "--phase0-only", "--existing-only"],
            env=_clean_env(),
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(proc.returncode, 2)
        self.assertIn("mutually exclusive", proc.stderr)

    def test_recursive_invocation_refused(self) -> None:
        proc = subprocess.run(
            [sys.executable, str(RUNNER), "--phase0-only"],
            env=_clean_env({"QB_RUNNER_ACTIVE": "1"}),
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(proc.returncode, 2)
        self.assertIn("Recursive invocation", proc.stderr)

    def test_strict_phase0_fails_on_missing_file_zero_tests_and_skips(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fake_root = Path(td)
            (fake_root / "tests").mkdir()
            (fake_root / "tests" / "__init__.py").write_text("")
            # Missing test_legacy_regression_baselines.py and test_runner_safety.py;
            # test_tv_contract.py exists with 1 skipped test.
            (fake_root / "tests" / "test_tv_contract.py").write_text(
                "import unittest\n"
                "class T(unittest.TestCase):\n"
                "    @unittest.skip('forced skip')\n"
                "    def test_s(self): pass\n"
            )
            res = run_all_tests._run_unittest_group(
                "phase0_offline_contracts",
                ["test_tv_contract.py", "test_legacy_regression_baselines.py"],
                fake_root,
                timeout=20,
            )
            self.assertEqual(res["status"], "failed")
            self.assertEqual(res["summary"]["missing_files"], ["test_legacy_regression_baselines.py"])
            self.assertEqual(res["summary"]["skipped"], 1)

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
            self.assertIn("upstream tradingview-rs source missing", joined)
            self.assertIn("Missing mandatory Phase 0 test file", joined)
            self.assertIn("skipped mandatory test", joined)

            # Zero discovered mandatory tests must fail strict evaluation
            (fake_root / "tests" / "test_empty.py").write_text("# no tests here\n")
            empty_res = run_all_tests._run_unittest_group("empty", ["test_empty.py"], fake_root, timeout=20)
            self.assertEqual(empty_res["status"], "unavailable")
            ok_empty, reasons_empty = run_all_tests._evaluate_strict_phase0(
                {
                    "preflight": {
                        "tradingview": {"status": "installed_ok", "polars_installed": False},
                        "upstream_source": {"exists": True, "matches_pin": True},
                    },
                    "suites": {"phase0_offline_contracts": empty_res},
                },
                require_live=False,
            )
            self.assertFalse(ok_empty)
            self.assertTrue(any("discovered 0 tests" in r for r in reasons_empty))

    def test_broken_native_binding_distinct_from_missing(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fake_root = Path(td)
            (fake_root / "tradingview.py").write_text("raise OSError('dlopen failed: bad ABI')\n")
            pf = run_all_tests._run_preflight(fake_root, Path("/nonexistent_tv_rs"))
            self.assertEqual(pf["tradingview"]["status"], "broken_native_binding")
            self.assertIn("dlopen failed", pf["tradingview"]["error"])
            ok, reasons = run_all_tests._evaluate_strict_phase0(
                {"preflight": pf, "suites": {}},
                require_live=False,
            )
            self.assertFalse(ok)
            self.assertTrue(any("broken_native_binding" in r for r in reasons))

    def test_timeouts_captured_for_unittest_and_subprocess(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fake_root = Path(td)
            (fake_root / "tests").mkdir()
            (fake_root / "tests" / "__init__.py").write_text("")
            (fake_root / "tests" / "test_slow.py").write_text(
                "import time, unittest\n"
                "class T(unittest.TestCase):\n"
                "    def test_hang(self):\n"
                "        time.sleep(5)\n"
            )
            (fake_root / "slow_script.py").write_text("import time; time.sleep(5)\n")

            ut_res = run_all_tests._run_unittest_group("slow_ut", ["test_slow.py"], fake_root, timeout=1)
            self.assertEqual(ut_res["status"], "timeout")
            self.assertEqual(ut_res["exit_code"], -1)

            sp_res = run_all_tests._run_subprocess_suite("slow_sp", [sys.executable, "slow_script.py"], fake_root, timeout=1)
            self.assertEqual(sp_res["status"], "timeout")
            self.assertEqual(sp_res["exit_code"], -1)


if __name__ == "__main__":
    unittest.main()
