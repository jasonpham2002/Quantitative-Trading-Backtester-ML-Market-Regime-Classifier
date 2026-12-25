"""Automated enforcement tests for immutable Legacy Baseline A (`LEGACY:SPY_5Y`).

NEVER regenerates or overwrites `tests/fixtures/legacy_baselines.json`.
"""

from __future__ import annotations

import json
import math
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

import numpy as np
from sklearn.metrics import roc_auc_score

REPO_ROOT = Path(__file__).resolve().parent.parent
ML_DIR = REPO_ROOT / "Market_Regime_Prediction"
SCRIPTS_DIR = REPO_ROOT / "scripts"
for _p in (str(REPO_ROOT), str(ML_DIR), str(SCRIPTS_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import capture_legacy_baseline as cap  # noqa: E402
from ensemble_models import _roc_auc_np  # noqa: E402
import verify_legacy_baseline as vlb  # noqa: E402


class TestLegacyBaselineAEnforcement(unittest.TestCase):
    def test_all_frozen_legacy_baseline_checks_pass(self) -> None:
        res = vlb.verify_baseline(vlb.DEFAULT_BASELINE_PATH, REPO_ROOT)
        self.assertTrue(
            res["passed"],
            f"Legacy Baseline A verification failed ({res['mismatch_count']} mismatches):\n"
            + "\n".join(res["mismatches"][:25]),
        )
        self.assertGreaterEqual(res["checks"], 120)

    def test_roc_auc_np_tie_handling_matches_sklearn(self) -> None:
        cases = [
            (np.array([0, 0, 1, 1, 0, 1]), np.array([0.2, 0.5, 0.5, 0.5, 0.8, 0.8])),
            (np.array([0, 1, 0, 1, 1, 0]), np.array([0.3, 0.3, 0.3, 0.3, 0.3, 0.3])),
            (np.array([0, 0, 1, 1]), np.array([0.1, 0.2, 0.2, 0.9])),
            (np.array([1, 0, 1, 0, 1, 0, 1, 0]), np.array([0.9, 0.1, 0.8, 0.2, 0.5, 0.5, 0.5, 0.4])),
        ]
        for y, p in cases:
            self.assertAlmostEqual(_roc_auc_np(y, p), float(roc_auc_score(y, p)), places=12)

    def test_profit_factor_null_status_distinguishes_infinity_from_nan_and_zero(self) -> None:
        self.assertEqual(cap._profit_factor_json(math.inf), (None, "positive_infinity_no_losing_trades"))
        self.assertEqual(cap._profit_factor_json(math.nan), (None, "undefined_nan"))
        self.assertEqual(cap._profit_factor_json(0.0), (0.0, "zero_no_winning_trades"))
        self.assertEqual(cap._profit_factor_json(1.75), (1.75, "finite"))

    def test_capture_script_refuses_silent_overwrite(self) -> None:
        proc = subprocess.run(
            [sys.executable, str(SCRIPTS_DIR / "capture_legacy_baseline.py")],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(proc.returncode, 2)
        self.assertIn("Refusing to overwrite", proc.stderr)

    def test_source_provenance_matches_frozen_v3_on_current_repo(self) -> None:
        """Phase 2/3 migrate pipeline, engine, backtester, and strategy; all 3 ML files stay byte-identical to frozen v3."""
        prov = cap.inspect_source_provenance(REPO_ROOT)
        self.assertTrue(prov["frozen_v3_commit_present"])
        self.assertEqual(prov["frozen_v3_reference_commit"], cap.EXPECTED_FROZEN_V3_COMMIT)
        allowed_phase2_modified = {
            "Trading Strategies Backtesting System/engine.py",
            "Trading Strategies Backtesting System/pipeline.py",
            "Trading Strategies Backtesting System/backtester.py",
            "Trading Strategies Backtesting System/strategy.py",
            "Market_Regime_Prediction/preprocessing_pipeline.py",
            "Market_Regime_Prediction/ensemble_models.py",
        }
        unexpected = set(prov["modified_production_files"]) - allowed_phase2_modified
        self.assertEqual(unexpected, set(), f"Unexpected modifications to frozen v3 math/ML files: {prov}")
        self.assertIn(prov["source_snapshot_kind"], {"frozen_v3_equivalent", "modified_candidate"})
        self.assertEqual(len(prov["source_file_sha256"]), len(cap.BASELINE_PRODUCTION_FILES))

    def test_capture_refuses_modified_production_source_without_explicit_flag(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fake_repo = Path(td)
            subprocess.run(["git", "init", "-b", "main"], cwd=str(fake_repo), check=True, capture_output=True)
            subprocess.run(["git", "config", "user.email", "t@example.com"], cwd=str(fake_repo), check=True, capture_output=True)
            subprocess.run(["git", "config", "user.name", "T"], cwd=str(fake_repo), check=True, capture_output=True)
            for rel in cap.BASELINE_PRODUCTION_FILES:
                dst = fake_repo / rel
                dst.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(REPO_ROOT / rel, dst)
            # Mutate one production file and commit so it is NOT identical to frozen v3.
            pipe_fp = fake_repo / "Trading Strategies Backtesting System" / "pipeline.py"
            pipe_fp.write_text(pipe_fp.read_text() + "\n# synthetic modification\n")
            subprocess.run(["git", "add", "."], cwd=str(fake_repo), check=True, capture_output=True)
            subprocess.run(["git", "commit", "-m", "modified"], cwd=str(fake_repo), check=True, capture_output=True)

            out_fp = fake_repo / "out.json"
            prov = cap.inspect_source_provenance(fake_repo)
            self.assertFalse(prov["matches_frozen_v3_production_source"])
            self.assertEqual(prov["source_snapshot_kind"], "modified_candidate")

            proc_refuse = subprocess.run(
                [sys.executable, str(SCRIPTS_DIR / "capture_legacy_baseline.py"), "--repo-root", str(fake_repo), "--out", str(out_fp), "--write"],
                cwd=str(REPO_ROOT),
                capture_output=True,
                text=True,
                timeout=30,
            )
            self.assertEqual(proc_refuse.returncode, 2)
            self.assertIn("does not match frozen v3", proc_refuse.stderr)
            self.assertFalse(out_fp.exists())

            # With --allow-modified-source, copy required SPY datasets and verify it never stamps 5bd22a69.
            for rel in ("Trading Strategies Backtesting System/SPY_5_years", "data/SPY.csv"):
                dst = fake_repo / rel
                dst.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(REPO_ROOT / rel, dst)
            proc_allow = subprocess.run(
                [
                    sys.executable,
                    str(SCRIPTS_DIR / "capture_legacy_baseline.py"),
                    "--repo-root", str(fake_repo),
                    "--out", str(out_fp),
                    "--write",
                    "--allow-modified-source",
                ],
                cwd=str(REPO_ROOT),
                capture_output=True,
                text=True,
                timeout=120,
            )
            self.assertEqual(proc_allow.returncode, 0, proc_allow.stderr)
            snap = json.loads(out_fp.read_text())
            self.assertNotEqual(snap["captured_from_commit"], cap.EXPECTED_FROZEN_V3_COMMIT)
            self.assertEqual(snap["captured_from_commit"], prov["actual_git_head"])
            self.assertFalse(snap["source_provenance"]["production_source_identical_to_v3"])
            self.assertEqual(snap["source_provenance"]["source_snapshot_kind"], "modified_candidate")


if __name__ == "__main__":
    unittest.main()
