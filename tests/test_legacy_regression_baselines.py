"""Automated enforcement tests for immutable Legacy Baseline A (`LEGACY:SPY_5Y`).

NEVER regenerates or overwrites `tests/fixtures/legacy_baselines.json`.
"""

from __future__ import annotations

import math
from pathlib import Path
import subprocess
import sys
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


if __name__ == "__main__":
    unittest.main()
