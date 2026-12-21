#!/usr/bin/env python3
"""Unified, non-double-counting test runner for QuantBacktester (Phase 0+).

Separately discovers and executes:
  1. Existing top-level unit & API tests (`tests/test_*.py`, excluding `tests/e2e/` and Phase 0 tests)
  2. Phase 0 offline contract & baseline tests (`tests/test_tv_contract.py`)
  3. 4-tier E2E suite (`tests/e2e/run_tests.py`)
  4. Individual standalone challenge/stress harnesses:
       - tests/challenge_m1_harness.py
       - tests/challenge_m2_harness.py
       - tests/challenge_m3_harness.py
       - tests/challenge_m4_harness.py
       - tests/stress_test_challenger2.py
  5. Opt-in live TradingView integration tests (`tests/test_live_tv_integration.py`)
     — ONLY when BOTH `--include-live` and `LIVE_TV_TESTS=1` are set.

Never invokes itself recursively. Reports discovered, executed, passed, failed,
skipped, errored, and unavailable statuses cleanly without double-counting.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
PHASE0_OFFLINE_TESTS = ("test_tv_contract.py",)
LIVE_TESTS = ("test_live_tv_integration.py",)
STANDALONE_HARNESSES = (
    "tests/challenge_m1_harness.py",
    "tests/challenge_m2_harness.py",
    "tests/challenge_m3_harness.py",
    "tests/challenge_m4_harness.py",
    "tests/stress_test_challenger2.py",
)

_UNIT_LOADER_SNIPPET = r"""
import json, os, pathlib, sys, time, unittest
patterns = json.loads(os.environ["QB_TEST_PATTERNS"])
cwd = pathlib.Path(os.getcwd())
for p in (cwd, cwd / "Trading Strategies Backtesting System", cwd / "Market_Regime_Prediction"):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))
loader = unittest.TestLoader()
suite = unittest.TestSuite()
per_file = {}
for pat in patterns:
    fp = cwd / "tests" / pat
    if not fp.exists():
        per_file[pat] = None
        continue
    s = loader.discover(start_dir=str(cwd / "tests"), pattern=pat, top_level_dir=str(cwd))
    per_file[pat] = s.countTestCases()
    suite.addTest(s)
t0 = time.perf_counter()
runner = unittest.TextTestRunner(stream=sys.stderr, verbosity=2)
res = runner.run(suite)
dt = round(time.perf_counter() - t0, 3)
summary = {
    "per_file_discovered": per_file,
    "discovered": suite.countTestCases(),
    "executed": res.testsRun,
    "passed": res.testsRun - len(res.failures) - len(res.errors) - len(res.skipped),
    "failed": len(res.failures),
    "errors": len(res.errors),
    "skipped": len(res.skipped),
    "elapsed_sec": dt,
    "failures": [str(t) for t, _ in res.failures],
    "errors_list": [str(t) for t, _ in res.errors],
    "skipped_list": [(str(t), r) for t, r in res.skipped],
}
print("JSON_SUMMARY:" + json.dumps(summary))
sys.exit(0 if res.wasSuccessful() else 1)
"""


def _base_env(cwd: Path, patterns: list[str] | None = None, live: bool = False) -> dict[str, str]:
    env = dict(os.environ)
    env.setdefault("PYTHONDONTWRITEBYTECODE", "1")
    env.setdefault("MPLBACKEND", "Agg")
    env.setdefault("KMP_DUPLICATE_LIB_OK", "TRUE")
    env.setdefault("OMP_NUM_THREADS", "1")
    env["PYTHONPATH"] = str(cwd)
    if patterns is not None:
        env["QB_TEST_PATTERNS"] = json.dumps(patterns)
    if not live:
        env.pop("LIVE_TV_TESTS", None)
    return env


def _run_unittest_group(label: str, patterns: list[str], cwd: Path, timeout: int = 420, live: bool = False) -> dict[str, Any]:
    if not patterns:
        return {"label": label, "status": "unavailable", "exit_code": 0, "summary": {}}
    t0 = time.perf_counter()
    proc = subprocess.run(
        [sys.executable, "-c", _UNIT_LOADER_SNIPPET],
        cwd=str(cwd),
        env=_base_env(cwd, patterns=patterns, live=live),
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    dt = round(time.perf_counter() - t0, 3)
    summary: dict[str, Any] = {}
    for line in proc.stdout.splitlines():
        if line.startswith("JSON_SUMMARY:"):
            summary = json.loads(line[len("JSON_SUMMARY:"):])
    status = "passed" if proc.returncode == 0 else "failed"
    return {
        "label": label,
        "status": status,
        "exit_code": proc.returncode,
        "elapsed_sec": dt,
        "summary": summary,
        "stderr_tail": proc.stderr[-2500:],
    }


def _run_subprocess_suite(label: str, cmd: list[str], cwd: Path, timeout: int = 300) -> dict[str, Any]:
    script_path = cwd / cmd[1] if len(cmd) > 1 else None
    if script_path is not None and not script_path.exists():
        return {"label": label, "status": "unavailable", "exit_code": None, "elapsed_sec": 0.0}
    t0 = time.perf_counter()
    try:
        proc = subprocess.run(
            cmd,
            cwd=str(cwd),
            env=_base_env(cwd),
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        dt = round(time.perf_counter() - t0, 3)
        return {
            "label": label,
            "status": "passed" if proc.returncode == 0 else "failed",
            "exit_code": proc.returncode,
            "elapsed_sec": dt,
            "stdout_tail": proc.stdout[-1500:],
            "stderr_tail": proc.stderr[-1500:],
        }
    except subprocess.TimeoutExpired:
        dt = round(time.perf_counter() - t0, 3)
        return {"label": label, "status": "timeout", "exit_code": -1, "elapsed_sec": dt}


def _discover_existing_unit_patterns(cwd: Path) -> list[str]:
    tests_dir = cwd / "tests"
    if not tests_dir.exists():
        return []
    excluded = set(PHASE0_OFFLINE_TESTS) | set(LIVE_TESTS)
    return sorted(
        p.name
        for p in tests_dir.glob("test_*.py")
        if p.is_file() and p.name not in excluded
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="QuantBacktester unified non-double-counting test runner")
    parser.add_argument("--cwd", type=Path, default=REPO_ROOT, help="Repository root to execute against")
    parser.add_argument("--phase0-only", action="store_true", help="Run only Phase 0 offline contract tests")
    parser.add_argument("--existing-only", action="store_true", help="Run only pre-existing unit/API, E2E, and harnesses")
    parser.add_argument("--include-live", action="store_true", help="Also run LIVE_TV_TESTS=1 integration tests (requires env LIVE_TV_TESTS=1)")
    parser.add_argument("--json-out", type=Path, default=None, help="Optional JSON summary output path")
    args = parser.parse_args()

    cwd = args.cwd.resolve()
    results: dict[str, Any] = {
        "cwd": str(cwd),
        "python": sys.executable,
        "python_version": sys.version,
        "suites": {},
    }

    run_existing = not args.phase0_only
    run_phase0 = not args.existing_only
    run_live = bool(args.include_live and os.environ.get("LIVE_TV_TESTS") == "1")

    if run_existing:
        existing_patterns = _discover_existing_unit_patterns(cwd)
        print(f"[1/4] Existing top-level unit & API tests ({len(existing_patterns)} files)...", flush=True)
        results["suites"]["existing_unit_and_api"] = _run_unittest_group(
            "existing_unit_and_api", existing_patterns, cwd
        )

        print("[2/4] 4-tier E2E suite (tests/e2e/run_tests.py)...", flush=True)
        results["suites"]["e2e_4tier"] = _run_subprocess_suite(
            "e2e_4tier", [sys.executable, "tests/e2e/run_tests.py", "--tier", "all", "-v"], cwd
        )

        print("[3/4] Standalone challenge & stress harnesses...", flush=True)
        harnesses_out = {}
        for h in STANDALONE_HARNESSES:
            harnesses_out[h] = _run_subprocess_suite(h, [sys.executable, h], cwd)
        results["suites"]["standalone_harnesses"] = harnesses_out

    if run_phase0:
        print("[Phase 0] Offline contract & legacy baseline tests (tests/test_tv_contract.py)...", flush=True)
        results["suites"]["phase0_offline_contracts"] = _run_unittest_group(
            "phase0_offline_contracts", list(PHASE0_OFFLINE_TESTS), cwd
        )

    if args.include_live:
        if run_live:
            print("[Live] Opt-in LIVE_TV_TESTS=1 integration tests...", flush=True)
            results["suites"]["live_tv_integration"] = _run_unittest_group(
                "live_tv_integration", list(LIVE_TESTS), cwd, live=True
            )
        else:
            results["suites"]["live_tv_integration"] = {
                "label": "live_tv_integration",
                "status": "skipped",
                "reason": "--include-live requires LIVE_TV_TESTS=1 in environment",
            }
    else:
        results["suites"]["live_tv_integration"] = {
            "label": "live_tv_integration",
            "status": "skipped",
            "reason": "Excluded from deterministic offline CI (pass --include-live with LIVE_TV_TESTS=1)",
        }

    if args.json_out is not None:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps(results, indent=2) + "\n")

    any_failed = False
    for name, entry in results["suites"].items():
        if name == "standalone_harnesses":
            for h_name, h_res in entry.items():
                print(f"  - {h_name}: {h_res['status']} (exit={h_res.get('exit_code')}, {h_res.get('elapsed_sec')}s)")
                if h_res["status"] not in ("passed", "skipped", "unavailable"):
                    any_failed = True
        else:
            st = entry.get("status")
            sm = entry.get("summary") or {}
            extra = (
                f" discovered={sm.get('discovered')} passed={sm.get('passed')} failed={sm.get('failed')} errors={sm.get('errors')} skipped={sm.get('skipped')}"
                if sm
                else ""
            )
            print(f"  - {name}: {st} (exit={entry.get('exit_code')}){extra}")
            if st not in ("passed", "skipped", "unavailable"):
                any_failed = True

    return 1 if any_failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
