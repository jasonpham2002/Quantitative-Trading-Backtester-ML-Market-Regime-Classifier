#!/usr/bin/env python3
"""Unified, isolation-safe, non-double-counting test runner for QuantBacktester.

Separates 6 distinct verification categories:
  1. Frozen legacy v3 regression (`--existing-only --source-mode frozen-v3`, immutable 5bd22a69).
  2. Current migration candidate regression (`--existing-only --source-mode candidate`, default!).
  3. Phase 0 deterministic offline contracts (`tests/test_tv_contract.py`,
     `tests/test_legacy_regression_baselines.py`, `tests/test_runner_safety.py`,
     `tests/test_streaming_failure_paths.py`).
  4. Opt-in live integration smoke tests (`tests/test_live_tv_integration.py`,
     requires BOTH `--include-live` and `LIVE_TV_TESTS=1`).
  5. Complete bounded empirical probe matrix (`scripts/phase0_probes.py`, evaluated via
     `scripts/phase0_readiness.py`).
  6. Final Phase 0 readiness verdict (`--evaluate-readiness --evidence <path>`).

Safety guarantees:
  - Mutation-capable suites run in disposable temp workspaces exported from Git + safe
    candidate overlay (zero symlinks/hardlinks, zero `data/runs.db*` copied, zero `.env*`
    or credentials copied).
  - Enforces known SHA-256 checksums for all 7 untracked legacy CSV datasets and fails
    loudly if any required dataset is missing or tampered.
  - Per-file zero-test detection: any requested mandatory file discovering 0 tests fails.
  - Missing mandatory E2E or standalone harnesses fail (never silently pass as unavailable).
  - `--no-isolate` refuses repo root or any dir containing `data/runs.db*` (exit 2).
  - Recursive self-invocation refused via `QB_RUNNER_ACTIVE=1` (exit 2).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import time
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
SCRIPTS_DIR = Path(__file__).resolve().parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import phase0_readiness  # noqa: E402
import phase2_readiness  # noqa: E402

DEFAULT_TV_RS_ROOT = Path("/Users/jasonpham/tradingview-rs/tradingview-rs")
EXPECTED_TV_RS_COMMIT = "5794fe4a6f0cfc94383d588f59a389b2ab193389"
EXPECTED_TV_RS_VERSION = "0.4.7"
FROZEN_V3_COMMIT = "5bd22a699ab1e949c88b849160f8eb82bbf6f612"

PHASE0_OFFLINE_TESTS: tuple[str, ...] = (
    "test_tv_contract.py",
    "test_legacy_regression_baselines.py",
    "test_runner_safety.py",
    "test_streaming_failure_paths.py",
)
PHASE1_OFFLINE_TESTS: tuple[str, ...] = (
    "test_tv_provider_and_cache.py",
    "test_phase1_hardening.py",
)
PHASE2_OFFLINE_TESTS: tuple[str, ...] = (
    "test_phase2_daily_migration.py",
    "test_phase2_hardening.py",
)
PHASE4_OFFLINE_TESTS: tuple[str, ...] = (
    "test_ml_leakage_and_quant_features.py",
    "test_phase4_astra_regressions.py",
    "test_phase4_ownership_sessions_cv.py",
    "test_phase4_observable_and_publication.py",
    "test_phase4_close_schema_inference.py",
    "test_phase4_durable_replay_diagnostics.py",
    "test_phase4_replay_settings_job_gc.py",
    "test_phase4_raw_times_and_derived_gc.py",
    "test_phase4_decay_containers_horizon.py",
    "test_phase4_release_time_ownership.py",
    "test_phase4_graph_cli_contracts.py",
    "test_phase4_versioned_contracts.py",
    "test_phase4_review_boundaries.py",
    "test_phase4_persistence_settings.py",
    "test_phase4_derived_context.py",
    "test_phase4_sealed_inference_axes_persistence.py",
)
PHASE5_OFFLINE_TESTS: tuple[str, ...] = (
    "test_live_streaming.py",
)
PHASE6_OFFLINE_TESTS: tuple[str, ...] = (
    "test_paper_trading_and_parity.py",
    "test_paper_rollover.py",
    "test_paper_accounting.py",
    "test_phase6_strategy.py",
    "test_phase6_execution.py",
    "test_phase6_api.py",
)
LIVE_TESTS: tuple[str, ...] = ("test_live_tv_integration.py",)
STANDALONE_HARNESSES: tuple[str, ...] = (
    "tests/challenge_m1_harness.py",
    "tests/challenge_m2_harness.py",
    "tests/challenge_m3_harness.py",
    "tests/challenge_m4_harness.py",
    "tests/stress_test_challenger2.py",
)

UNTRACKED_COMMON_DATASETS: tuple[str, ...] = (
    "Trading Strategies Backtesting System/SPY_5_years",
    "data/AAPL.csv",
    "data/AMZN.csv",
    "data/NVDA.csv",
    "data/GOOGL.csv",
    "data/TSLA.csv",
)
WORKSPACE_A_EXTRA_DATASETS: tuple[str, ...] = ("data/SPY.csv",)

EXPECTED_DATASET_SHA256: dict[str, str] = {
    "Trading Strategies Backtesting System/SPY_5_years": "b064ed66db2296ff6d4d8f1751c28d531bf955f110a57da26ea8821352d04237",
    "data/SPY.csv": "2adb569c1a52751aa43799cd85ca427f2943af88ceb543102e9cf92e849ea248",
    "data/AAPL.csv": "10944d1fe692f4b1dac6891ec9ef0b18966ccc35ed56060d0bc9c0119cc0e07e",
    "data/AMZN.csv": "dd0587e17eea41a3f8cc08400348cca1c1a65e7e9c0a1c9a26bc9803d776891e",
    "data/NVDA.csv": "4038960e12e1f3a89727f7830a9129f9c3573c10235eedbd1bbc8efe0a12e890",
    "data/GOOGL.csv": "f9db90a66d1a976af33d17996a427e334adf07809f8de0927a0213b10a9fe516",
    "data/TSLA.csv": "1f92ea3c65381ba8846de4eefbcc49040c50381cf03e4804f501c134fdd0daeb",
}

_EXCLUDED_OVERLAY_PARTS: frozenset[str] = frozenset(
    {".git", ".venv", ".venv-tv-migration", "venv", "env", "node_modules", "wheels", ".phase0-tmp", "__pycache__"}
)
_EXCLUDED_OVERLAY_SUFFIXES: tuple[str, ...] = (".db", ".db-wal", ".db-shm", ".csv", ".parquet", ".pt", ".pth", ".pkl", ".joblib")

_UNIT_LOADER_SNIPPET = r"""
import json, os, pathlib, sys, time, unittest
from collections import Counter

def _test_id(test):
    if hasattr(test, "id"):
        try:
            tid = test.id()
            if isinstance(tid, str) and tid:
                return tid
        except Exception:
            pass
    return str(test)

def _collect_discovered_ids(suite_obj):
    ids = []
    loader_errs = []
    for item in suite_obj:
        if isinstance(item, unittest.TestSuite):
            sub_ids, sub_errs = _collect_discovered_ids(item)
            ids.extend(sub_ids)
            loader_errs.extend(sub_errs)
        else:
            tid = _test_id(item)
            ids.append(tid)
            if type(item).__name__ == "_FailedTest" or tid.startswith("unittest.loader._FailedTest."):
                loader_errs.append(tid)
    return ids, loader_errs

class _TrackingTextTestResult(unittest.TextTestResult):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.executed_test_ids = []
        self.passed_test_ids = []
        self.failed_test_ids = []
        self.errored_test_ids = []
        self.skipped_test_ids = []
        self.expected_failure_test_ids = []
        self.unexpected_success_test_ids = []

    def startTest(self, test):
        self.executed_test_ids.append(_test_id(test))
        super().startTest(test)

    def addSuccess(self, test):
        self.passed_test_ids.append(_test_id(test))
        super().addSuccess(test)

    def addFailure(self, test, err):
        self.failed_test_ids.append(_test_id(test))
        super().addFailure(test, err)

    def addError(self, test, err):
        self.errored_test_ids.append(_test_id(test))
        super().addError(test, err)

    def addSkip(self, test, reason):
        self.skipped_test_ids.append(_test_id(test))
        super().addSkip(test, reason)

    def addExpectedFailure(self, test, err):
        self.expected_failure_test_ids.append(_test_id(test))
        super().addExpectedFailure(test, err)

    def addUnexpectedSuccess(self, test):
        self.unexpected_success_test_ids.append(_test_id(test))
        super().addUnexpectedSuccess(test)

patterns = json.loads(os.environ["QB_TEST_PATTERNS"])
cwd = pathlib.Path(os.getcwd())
for p in (cwd, cwd / "Trading Strategies Backtesting System", cwd / "Market_Regime_Prediction"):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))
loader = unittest.TestLoader()
suite = unittest.TestSuite()
per_file = {}
per_file_ids = {}
missing_files = []
zero_test_files = []
discovered_test_ids = []
loader_errors = []
for pat in patterns:
    fp = cwd / "tests" / pat
    if not fp.exists():
        per_file[pat] = None
        per_file_ids[pat] = []
        missing_files.append(pat)
        continue
    s = loader.discover(start_dir=str(cwd / "tests"), pattern=pat, top_level_dir=str(cwd))
    f_ids, f_errs = _collect_discovered_ids(s)
    cnt = len(f_ids)
    per_file[pat] = cnt
    per_file_ids[pat] = f_ids
    discovered_test_ids.extend(f_ids)
    loader_errors.extend(f_errs)
    if cnt == 0:
        zero_test_files.append(pat)
    suite.addTest(s)
if getattr(loader, "errors", None):
    loader_errors.extend(str(e) for e in loader.errors)
duplicate_discovered_test_ids = sorted(k for k, v in Counter(discovered_test_ids).items() if v > 1)
t0 = time.perf_counter()
runner = unittest.TextTestRunner(stream=sys.stderr, verbosity=2, resultclass=_TrackingTextTestResult)
res = runner.run(suite)
dt = round(time.perf_counter() - t0, 3)
duplicate_executed_test_ids = sorted(k for k, v in Counter(res.executed_test_ids).items() if v > 1)
summary = {
    "per_file_discovered": per_file,
    "per_file_discovered_ids": per_file_ids,
    "missing_files": missing_files,
    "zero_test_files": zero_test_files,
    "loader_errors": loader_errors,
    "discovered_test_ids": discovered_test_ids,
    "executed_test_ids": res.executed_test_ids,
    "passed_test_ids": res.passed_test_ids,
    "failed_test_ids": res.failed_test_ids,
    "errored_test_ids": res.errored_test_ids,
    "skipped_test_ids": res.skipped_test_ids,
    "expected_failure_test_ids": res.expected_failure_test_ids,
    "unexpected_success_test_ids": res.unexpected_success_test_ids,
    "duplicate_discovered_test_ids": duplicate_discovered_test_ids,
    "duplicate_executed_test_ids": duplicate_executed_test_ids,
    "test_names": list(discovered_test_ids),
    "discovered": len(discovered_test_ids),
    "executed": res.testsRun,
    "passed": len(res.passed_test_ids),
    "failed": len(res.failures),
    "errors": len(res.errors),
    "skipped": len(res.skipped),
    "unexpected_successes": len(res.unexpectedSuccesses),
    "elapsed_sec": dt,
    "failures": [_test_id(t) for t, _ in res.failures],
    "failures_detail": [(_test_id(t), tb) for t, tb in res.failures],
    "errors_list": [_test_id(t) for t, _ in res.errors],
    "errors_detail": [(_test_id(t), tb) for t, tb in res.errors],
    "skipped_list": [(_test_id(t), r) for t, r in res.skipped],
}
print("JSON_SUMMARY:" + json.dumps(summary))
ok_all = (
    res.wasSuccessful()
    and not missing_files
    and not zero_test_files
    and not loader_errors
    and not duplicate_discovered_test_ids
    and not duplicate_executed_test_ids
)
sys.exit(0 if ok_all else 1)
"""

_PREFLIGHT_TV_SNIPPET = r"""
import importlib.metadata, json, sys
out = {"status": "unknown", "version": None, "module_file": None, "direct_url": None, "error": None, "polars_installed": False}
try:
    import polars  # noqa: F401
    out["polars_installed"] = True
except ModuleNotFoundError:
    out["polars_installed"] = False
except Exception as exc:
    out["polars_import_error"] = f"{type(exc).__name__}: {exc}"
try:
    import tradingview as tv
except ModuleNotFoundError as exc:
    if getattr(exc, "name", None) == "tradingview":
        out["status"] = "missing_module"
    else:
        out["status"] = "broken_native_binding"
    out["error"] = f"{type(exc).__name__}: {exc}"
except Exception as exc:
    out["status"] = "broken_native_binding"
    out["error"] = f"{type(exc).__name__}: {exc}"
else:
    out["module_file"] = getattr(tv, "__file__", None)
    ext = getattr(tv, "_tradingview", None)
    out["ext_file"] = getattr(ext, "__file__", None)
    try:
        dist = importlib.metadata.distribution("tradingview-rs")
        out["version"] = dist.version
        du = dist.read_text("direct_url.json")
        if du:
            out["direct_url"] = json.loads(du)
    except importlib.metadata.PackageNotFoundError:
        out["version"] = None
    out["status"] = "installed_ok" if out["version"] == sys.argv[1] else "wrong_version"
print(json.dumps(out))
"""


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _base_env(
    cwd: Path,
    *,
    patterns: list[str] | None = None,
    live: bool = False,
    tmpdir: Path | None = None,
    extra_env: dict[str, str] | None = None,
) -> dict[str, str]:
    env = dict(os.environ)
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    env.setdefault("MPLBACKEND", "Agg")
    env.setdefault("KMP_DUPLICATE_LIB_OK", "TRUE")
    env.setdefault("OMP_NUM_THREADS", "1")
    env["PYTHONPATH"] = str(cwd)
    env["QB_RUNNER_ACTIVE"] = "1"
    env.setdefault("TV_RS_ROOT", str(DEFAULT_TV_RS_ROOT))
    if tmpdir is not None:
        env["TMPDIR"] = str(tmpdir)
    if patterns is not None:
        env["QB_TEST_PATTERNS"] = json.dumps(patterns)
    else:
        env.pop("QB_TEST_PATTERNS", None)
    if live:
        env["LIVE_TV_TESTS"] = "1"
    else:
        env.pop("LIVE_TV_TESTS", None)
    if extra_env:
        env.update(extra_env)
    return env


def _decode_partial(raw: str | bytes | None) -> str:
    if raw is None:
        return ""
    if isinstance(raw, bytes):
        return raw.decode("utf-8", errors="replace")
    return raw


def _is_safe_overlay_path(rel_posix: str) -> tuple[bool, str | None]:
    p = Path(rel_posix)
    if p.is_absolute() or ".." in p.parts:
        return False, "unsafe_path"
    if any(part in _EXCLUDED_OVERLAY_PARTS for part in p.parts):
        return False, "excluded_dir"
    name = p.name
    if name.startswith(".env") and name != ".env.example":
        return False, "secret_env"
    if name.startswith("runs.db"):
        return False, "database"
    if rel_posix.startswith("data/") and not rel_posix.endswith(".md"):
        return False, "market_data"
    if name.endswith(_EXCLUDED_OVERLAY_SUFFIXES):
        return False, "binary_or_data_artifact"
    if rel_posix.endswith("SPY_5_years"):
        return False, "market_data"
    return True, None


def collect_source_provenance(
    source_repo: Path,
    git_ref: str,
    resolved_sha: str,
    source_mode: str,
    *,
    modified_files: dict[str, str] | None = None,
    added_files: dict[str, str] | None = None,
    deleted_files: list[str] | None = None,
    renamed_files: list[dict[str, str]] | None = None,
    excluded_pending: list[dict[str, str]] | None = None,
) -> dict[str, Any]:
    """Builds a reproducible candidate source fingerprint without circular commit self-hashing."""
    br_proc = subprocess.run(
        ["git", "-C", str(source_repo), "rev-parse", "--abbrev-ref", "HEAD"],
        capture_output=True, text=True, check=False,
    )
    active_branch = br_proc.stdout.strip() if br_proc.returncode == 0 else None
    tree_proc = subprocess.run(
        ["git", "-C", str(source_repo), "rev-parse", f"{resolved_sha}^{{tree}}"],
        capture_output=True, text=True, check=False,
    )
    git_tree_sha = tree_proc.stdout.strip() if tree_proc.returncode == 0 else None

    mod_map = dict(sorted((modified_files or {}).items()))
    add_map = dict(sorted((added_files or {}).items()))
    del_list = sorted(deleted_files or [])
    ren_list = sorted(renamed_files or [], key=lambda r: (r.get("from", ""), r.get("to", "")))
    pending_combined: dict[str, str] = {}
    pending_combined.update(mod_map)
    pending_combined.update(add_map)
    for d in del_list:
        pending_combined[d] = "DELETED"
    for r in ren_list:
        pending_combined[r["to"]] = r.get("sha256", "RENAMED")
    has_pending = bool(mod_map or add_map or del_list or ren_list)

    fp_payload = {
        "git_tree_sha": git_tree_sha,
        "modified_files": mod_map,
        "added_files": add_map,
        "deleted_files": del_list,
        "renamed_files": ren_list,
    }
    snapshot_fp = hashlib.sha256(
        json.dumps(fp_payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()

    exec_fp_info = phase0_readiness.compute_execution_source_fingerprint_for_repo(
        source_repo,
        resolved_sha,
        modified_files=mod_map,
        added_files=add_map,
        deleted_files=del_list,
        renamed_files=ren_list,
    )

    return {
        "source_mode": source_mode,
        "active_branch": active_branch,
        "requested_source_ref": git_ref,
        "resolved_commit_sha": resolved_sha,
        "git_tree_sha": git_tree_sha,
        "has_pending_modifications": has_pending,
        "modified_files": mod_map,
        "added_files": add_map,
        "deleted_files": del_list,
        "renamed_files": ren_list,
        "pending_file_hashes": pending_combined,
        "excluded_pending_files": list(excluded_pending or []),
        "excluded_self_referential_docs": sorted(phase0_readiness.SELF_REFERENTIAL_DOC_EXCLUSIONS),
        "candidate_snapshot_fingerprint": snapshot_fp,
        "execution_source_fingerprint": exec_fp_info.get("execution_source_fingerprint"),
        "execution_file_count": exec_fp_info.get("execution_file_count", 0),
    }


def classify_regression_delta(ws_results: dict[str, Any]) -> dict[str, Any]:
    """Separates raw regression outcomes from known pre-existing v3 failure signatures (A-06, R-02.1)."""
    known_hits: list[str] = []
    new_regressions: list[str] = []
    changed_signatures: list[str] = []
    reduced_discovery: list[str] = []

    if not isinstance(ws_results, dict):
        return {
            "known_preexisting_failures": [],
            "new_regressions": [f"ws_results must be dict, got {type(ws_results).__name__}"],
            "changed_signatures": [],
            "reduced_discovery": [],
            "has_new_regression": True,
        }

    for ws_key, ws_entry in sorted(ws_results.items()):
        if not isinstance(ws_entry, dict):
            new_regressions.append(f"{ws_key}: malformed workspace entry ({type(ws_entry).__name__})")
            continue
        if ws_entry.get("status") != "executed":
            new_regressions.append(f"{ws_key}: did not execute (status={ws_entry.get('status')!r})")
            continue
        unit = ws_entry.get("existing_unit_and_api")
        if not isinstance(unit, dict):
            new_regressions.append(f"{ws_key}.existing_unit_and_api: must be dict, got {type(unit).__name__}")
        else:
            sm = unit.get("summary")
            if not isinstance(sm, dict):
                new_regressions.append(f"{ws_key}.existing_unit_and_api.summary: must be dict, got {type(sm).__name__}")
            else:
                disc = sm.get("discovered")
                if not isinstance(disc, int) or isinstance(disc, bool) or disc < 136:
                    reduced_discovery.append(f"{ws_key}.existing_unit_and_api: discovered {disc!r} < 136")
                errs = sm.get("errors", 0)
                if not isinstance(errs, int) or isinstance(errs, bool) or errs > 0:
                    new_regressions.append(f"{ws_key}.existing_unit_and_api: errors={errs!r}")
                fails = sm.get("failures", [])
                if not isinstance(fails, list):
                    new_regressions.append(f"{ws_key}.existing_unit_and_api.summary.failures: must be list")
                elif ws_key == "workspace_A":
                    for f in fails:
                        if isinstance(f, str) and f in phase0_readiness.KNOWN_PREEXISTING_WSA_FAILURE_ACCEPTED:
                            known_hits.append(f"workspace_A:{f}")
                        else:
                            new_regressions.append(f"workspace_A unexpected failure: {f!r}")
                else:
                    for f in fails:
                        new_regressions.append(f"{ws_key} unexpected failure: {f!r}")

        e2e = ws_entry.get("e2e_4tier")
        if not isinstance(e2e, dict):
            new_regressions.append(f"{ws_key}.e2e_4tier: must be dict, got {type(e2e).__name__}")
        elif e2e.get("status") != "passed":
            new_regressions.append(f"{ws_key}.e2e_4tier: status={e2e.get('status')!r}")
        else:
            esm = e2e.get("summary")
            if not isinstance(esm, dict):
                new_regressions.append(f"{ws_key}.e2e_4tier: missing summary counts")
            else:
                ed, ee, ep, es, ef, er = (
                    esm.get(k) for k in ("discovered", "executed", "passed", "skipped", "failed", "errors")
                )
                if not all(isinstance(x, int) and not isinstance(x, bool) for x in (ed, ee, ep, es, ef, er)):
                    new_regressions.append(f"{ws_key}.e2e_4tier: malformed summary counts {esm!r}")
                elif ed < phase0_readiness.EXPECTED_E2E_MIN_TESTS or ee != ed or ep != ed or es != 0 or ef != 0 or er != 0:
                    new_regressions.append(f"{ws_key}.e2e_4tier: summary reconciliation failed {esm!r}")

        harnesses = ws_entry.get("standalone_harnesses")
        if not isinstance(harnesses, dict):
            new_regressions.append(f"{ws_key}.standalone_harnesses: must be dict, got {type(harnesses).__name__}")
            continue
        for h_name in STANDALONE_HARNESSES:
            h_res = harnesses.get(h_name)
            if not isinstance(h_res, dict):
                new_regressions.append(f"{ws_key}.{h_name}: missing or malformed")
                continue
            hst = h_res.get("status")
            if hst == "passed":
                continue
            if h_name in phase0_readiness.KNOWN_PREEXISTING_FAILED_HARNESSES and hst == "failed":
                stderr_s = str(h_res.get("stderr_tail") or "")
                stdout_s = str(h_res.get("stdout_tail") or "")
                if h_name == "tests/challenge_m2_harness.py":
                    ok_sig, sig_msg = phase0_readiness.match_known_m2_signature(stderr_s, stdout_s)
                    if ok_sig:
                        known_hits.append(f"{ws_key}:{h_name}:line383_SyntaxError")
                    else:
                        changed_signatures.append(f"{ws_key}:{h_name}: {sig_msg}")
                elif h_name == "tests/challenge_m3_harness.py":
                    ok_sig, sig_msg = phase0_readiness.match_known_m3_signature(stderr_s, stdout_s)
                    if ok_sig:
                        known_hits.append(f"{ws_key}:{h_name}:GRU_ROC_AUC_LT_0.85")
                    else:
                        changed_signatures.append(f"{ws_key}:{h_name}: {sig_msg}")
            else:
                new_regressions.append(f"{ws_key}.{h_name}: status={hst!r}")

    return {
        "known_preexisting_failures": known_hits,
        "new_regressions": new_regressions,
        "changed_signatures": changed_signatures,
        "reduced_discovery": reduced_discovery,
        "has_new_regression": bool(new_regressions or changed_signatures or reduced_discovery),
    }


def _run_preflight(cwd: Path, tv_rs_root: Path) -> dict[str, Any]:
    tv_info: dict[str, Any]
    try:
        proc = subprocess.run(
            [sys.executable, "-c", _PREFLIGHT_TV_SNIPPET, EXPECTED_TV_RS_VERSION],
            cwd=str(cwd),
            env=_base_env(cwd),
            capture_output=True,
            text=True,
            timeout=30,
        )
        if proc.returncode == 0 and proc.stdout.strip():
            tv_info = json.loads(proc.stdout.strip().splitlines()[-1])
        else:
            tv_info = {
                "status": "broken_native_binding",
                "error": f"preflight exit={proc.returncode}: {proc.stderr[-1000:]}",
            }
    except Exception as exc:
        tv_info = {"status": "broken_native_binding", "error": f"{type(exc).__name__}: {exc}"}

    upstream: dict[str, Any] = {
        "path": str(tv_rs_root),
        "exists": tv_rs_root.exists(),
        "head_commit": None,
        "matches_pin": False,
    }
    if tv_rs_root.exists():
        try:
            gp = subprocess.run(
                ["git", "-C", str(tv_rs_root), "rev-parse", "HEAD"],
                capture_output=True,
                text=True,
                timeout=10,
            )
            if gp.returncode == 0:
                sha = gp.stdout.strip()
                upstream["head_commit"] = sha
                upstream["matches_pin"] = sha == EXPECTED_TV_RS_COMMIT
        except Exception as exc:
            upstream["error"] = f"{type(exc).__name__}: {exc}"

    return {"tradingview": tv_info, "upstream_source": upstream}


def _run_unittest_group(
    label: str,
    patterns: list[str],
    cwd: Path,
    *,
    timeout: int = 420,
    live: bool = False,
    tmpdir: Path | None = None,
) -> dict[str, Any]:
    if not patterns:
        return {
            "label": label,
            "status": "failed",
            "exit_code": None,
            "elapsed_sec": 0.0,
            "reason": "No test patterns requested or discovered",
            "summary": {
                "discovered": 0, "executed": 0, "passed": 0, "failed": 0, "errors": 0, "skipped": 0,
                "missing_files": [], "zero_test_files": [],
            },
        }
    missing_before = [p for p in patterns if not (cwd / "tests" / p).is_file()]
    t0 = time.perf_counter()
    try:
        proc = subprocess.run(
            [sys.executable, "-c", _UNIT_LOADER_SNIPPET],
            cwd=str(cwd),
            env=_base_env(cwd, patterns=patterns, live=live, tmpdir=tmpdir),
            capture_output=True,
            text=True,
            timeout=timeout,
        )
    except subprocess.TimeoutExpired as exc:
        dt = round(time.perf_counter() - t0, 3)
        return {
            "label": label,
            "status": "timeout",
            "exit_code": -1,
            "elapsed_sec": dt,
            "timeout_sec": timeout,
            "summary": {"missing_files": missing_before, "zero_test_files": []},
            "stdout_tail": _decode_partial(exc.stdout)[-2000:],
            "stderr_tail": _decode_partial(exc.stderr)[-4000:],
        }

    dt = round(time.perf_counter() - t0, 3)
    summary: dict[str, Any] = {"missing_files": missing_before, "zero_test_files": []}
    for line in proc.stdout.splitlines():
        if line.startswith("JSON_SUMMARY:"):
            summary = json.loads(line[len("JSON_SUMMARY:"):])

    zero_files = summary.get("zero_test_files") or []
    loader_errs = summary.get("loader_errors") or []
    dup_disc = summary.get("duplicate_discovered_test_ids") or []
    dup_exec = summary.get("duplicate_executed_test_ids") or []
    if missing_before or summary.get("missing_files") or zero_files or loader_errs or dup_disc or dup_exec:
        status = "failed"
    elif summary.get("discovered", 0) == 0:
        status = "unavailable"
    elif proc.returncode == 0:
        status = "passed"
    else:
        status = "failed"

    return {
        "label": label,
        "status": status,
        "exit_code": proc.returncode,
        "elapsed_sec": dt,
        "summary": summary,
        "stderr_tail": proc.stderr[-6000:],
    }


def _run_subprocess_suite(
    label: str,
    cmd: list[str],
    cwd: Path,
    *,
    timeout: int = 300,
    tmpdir: Path | None = None,
) -> dict[str, Any]:
    script_path = cwd / cmd[1] if len(cmd) > 1 else None
    if script_path is not None and not script_path.exists():
        return {
            "label": label,
            "status": "unavailable",
            "exit_code": None,
            "elapsed_sec": 0.0,
            "reason": f"Mandatory script missing: {cmd[1]}",
        }
    t0 = time.perf_counter()
    try:
        proc = subprocess.run(
            cmd,
            cwd=str(cwd),
            env=_base_env(cwd, tmpdir=tmpdir),
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        dt = round(time.perf_counter() - t0, 3)
        res_d: dict[str, Any] = {
            "label": label,
            "status": "passed" if proc.returncode == 0 else "failed",
            "exit_code": proc.returncode,
            "elapsed_sec": dt,
            "stdout_tail": proc.stdout[-4000:],
            "stderr_tail": proc.stderr[-8000:],
        }
        if label == "e2e_4tier":
            m_e2e = re.search(
                r"SUMMARY:\s*(\d+)\s+Tests\s*\|\s*(\d+)\s+Passed\s*\|\s*(\d+)\s+Skipped\s*\|\s*(\d+)\s+Failed\s*\|\s*(\d+)\s+Errors",
                proc.stdout,
            )
            if m_e2e:
                tot, pas, skp, fld, err = (int(x) for x in m_e2e.groups())
                exec_ids: list[str] = []
                for m_tid in re.finditer(r"^(test_\w+)\s+\((tests\.e2e\.[^\s)]+)\)", proc.stdout, flags=re.MULTILINE):
                    method_name, qual = m_tid.groups()
                    exec_ids.append(qual if qual.endswith(f".{method_name}") else f"{qual}.{method_name}")
                disc_ids: list[str] = []
                try:
                    list_proc = subprocess.run(
                        [sys.executable, "tests/e2e/run_tests.py", "--tier", "all", "--list"],
                        cwd=str(cwd),
                        env=_base_env(cwd, tmpdir=tmpdir),
                        capture_output=True,
                        text=True,
                        timeout=min(timeout, 60),
                    )
                    if list_proc.returncode == 0:
                        disc_ids = re.findall(r"^\s+(tests\.e2e\.\S+)\s*$", list_proc.stdout, flags=re.MULTILINE)
                except Exception:
                    disc_ids = []
                dup_d = sorted({x for x in disc_ids if disc_ids.count(x) > 1})
                dup_e = sorted({x for x in exec_ids if exec_ids.count(x) > 1})
                res_d["summary"] = {
                    "discovered": tot,
                    "executed": tot,
                    "passed": pas,
                    "skipped": skp,
                    "failed": fld,
                    "errors": err,
                    "discovered_test_ids": disc_ids,
                    "executed_test_ids": exec_ids,
                    "duplicate_discovered_test_ids": dup_d,
                    "duplicate_executed_test_ids": dup_e,
                }
        return res_d
    except subprocess.TimeoutExpired as exc:
        dt = round(time.perf_counter() - t0, 3)
        return {
            "label": label,
            "status": "timeout",
            "exit_code": -1,
            "elapsed_sec": dt,
            "timeout_sec": timeout,
            "stdout_tail": _decode_partial(exc.stdout)[-2000:],
            "stderr_tail": _decode_partial(exc.stderr)[-4000:],
        }


def _discover_existing_unit_patterns(cwd: Path) -> list[str]:
    tests_dir = cwd / "tests"
    if not tests_dir.exists():
        return []
    excluded = (
        set(PHASE0_OFFLINE_TESTS)
        | set(PHASE1_OFFLINE_TESTS)
        | set(PHASE2_OFFLINE_TESTS)
        | set(PHASE5_OFFLINE_TESTS)
        | set(PHASE6_OFFLINE_TESTS)
        | set(LIVE_TESTS)
    )
    return sorted(
        p.name
        for p in tests_dir.glob("test_*.py")
        if p.is_file() and p.name not in excluded
    )


def _has_runs_db_artifacts(target: Path) -> bool:
    return any(
        (target / "data" / name).exists()
        for name in ("runs.db", "runs.db-wal", "runs.db-shm")
    )


def _resolve_source_selection(
    source_repo: Path,
    source_mode: str,
    requested_ref: str | None,
) -> tuple[str, str]:
    """Resolves (git_ref_label, full_commit_sha) strictly respecting --source-mode (C-02)."""
    if source_mode == "frozen-v3":
        if requested_ref and requested_ref not in ("v3", FROZEN_V3_COMMIT):
            raise ValueError(
                f"Incompatible --source-mode frozen-v3 with --existing-ref {requested_ref!r}; "
                f"frozen-v3 strictly requires {FROZEN_V3_COMMIT}."
            )
        ref = requested_ref or FROZEN_V3_COMMIT
    else:
        # candidate mode NEVER silently substitutes v3!
        ref = requested_ref or "HEAD"

    chk = subprocess.run(
        ["git", "-C", str(source_repo), "rev-parse", "--verify", f"{ref}^{{commit}}"],
        capture_output=True,
        text=True,
        check=False,
    )
    if chk.returncode != 0:
        raise RuntimeError(f"Could not resolve git commit for {ref!r} in {source_repo}: {chk.stderr.strip()}")
    sha = chk.stdout.strip()
    if source_mode == "frozen-v3" and sha != FROZEN_V3_COMMIT:
        raise ValueError(
            f"frozen-v3 resolved commit {sha} != immutable baseline commit {FROZEN_V3_COMMIT}"
        )
    return ref, sha


def _provision_isolated_workspace(
    source_repo: Path,
    dataset_source_root: Path,
    git_ref: str,
    resolved_sha: str,
    source_mode: str,
    mode: str,
    *,
    enforce_expected_hashes: bool = True,
) -> tuple[Path, dict[str, Any]]:
    """Exports `resolved_sha` (plus safe candidate overlay if dirty) and verifies dataset SHA-256s."""
    ws_dir = Path(tempfile.mkdtemp(prefix=f"qb_iso_ws_{source_mode}_{mode}_"))
    iso_tmp = ws_dir / ".iso_tmp"
    iso_tmp.mkdir(parents=True, exist_ok=True)
    archive = subprocess.run(
        ["git", "-C", str(source_repo), "archive", "--format=tar", resolved_sha],
        capture_output=True,
        check=False,
    )
    if archive.returncode != 0:
        shutil.rmtree(ws_dir, ignore_errors=True)
        raise RuntimeError(
            f"git archive {resolved_sha!r} failed in {source_repo}: "
            f"{archive.stderr.decode('utf-8', errors='replace')}"
        )
    unpack = subprocess.run(
        ["tar", "-x", "-C", str(ws_dir)],
        input=archive.stdout,
        capture_output=True,
        check=False,
    )
    if unpack.returncode != 0:
        shutil.rmtree(ws_dir, ignore_errors=True)
        raise RuntimeError(f"tar extract failed: {unpack.stderr.decode('utf-8', errors='replace')}")

    # For candidate mode at HEAD, safely overlay uncommitted tracked/code modifications while
    # strictly excluding DBs, credentials, CSVs, venvs, node_modules, wheels, and model artifacts.
    modified_files: dict[str, str] = {}
    added_files: dict[str, str] = {}
    deleted_files: list[str] = []
    renamed_files: list[dict[str, str]] = []
    excluded_pending: list[dict[str, str]] = []
    if source_mode == "candidate" and git_ref == "HEAD":
        st = subprocess.run(
            ["git", "-C", str(source_repo), "status", "--porcelain=v1", "-z", "--untracked-files=all"],
            capture_output=True,
            check=False,
        )
        if st.returncode == 0 and st.stdout:
            tokens = [t.decode("utf-8", errors="replace") for t in st.stdout.split(b"\0") if t]
            i = 0
            while i < len(tokens):
                entry = tokens[i]
                i += 1
                if len(entry) < 4:
                    continue
                xy = entry[:2]
                rel = entry[3:]
                orig_rel: str | None = None
                if ("R" in xy or "C" in xy) and i < len(tokens):
                    orig_rel = tokens[i]
                    i += 1
                ok, reason = _is_safe_overlay_path(rel)
                if not ok:
                    excluded_pending.append({"path": rel, "reason": reason or "excluded"})
                    continue
                src_fp = source_repo / rel
                dst_fp = ws_dir / rel
                if orig_rel and _is_safe_overlay_path(orig_rel)[0]:
                    old_dst = ws_dir / orig_rel
                    if xy[0] == "R" and old_dst.is_file():
                        old_dst.unlink()
                if not src_fp.exists() and ("D" in xy):
                    if dst_fp.is_file():
                        dst_fp.unlink()
                    deleted_files.append(rel)
                    continue
                if src_fp.is_file() and not src_fp.is_symlink():
                    dst_fp.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copyfile(src_fp, dst_fp)
                    digest = _sha256_file(dst_fp)
                    if xy == "??" or "A" in xy:
                        added_files[rel] = digest
                    elif orig_rel:
                        renamed_files.append({"from": orig_rel, "to": rel, "sha256": digest})
                    else:
                        modified_files[rel] = digest

    src_prov = collect_source_provenance(
        source_repo, git_ref, resolved_sha, source_mode,
        modified_files=modified_files,
        added_files=added_files,
        deleted_files=deleted_files,
        renamed_files=renamed_files,
        excluded_pending=excluded_pending,
    )

    rel_list = list(UNTRACKED_COMMON_DATASETS)
    if mode == "A":
        rel_list.extend(WORKSPACE_A_EXTRA_DATASETS)

    copied: dict[str, Any] = {}
    missing_datasets: list[str] = []
    hash_mismatches: list[dict[str, str]] = []
    for rel in rel_list:
        src = dataset_source_root / rel
        if not src.is_file():
            missing_datasets.append(rel)
            continue
        dst = ws_dir / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(src, dst)
        src_hash = _sha256_file(src)
        dst_hash = _sha256_file(dst)
        if src_hash != dst_hash:
            shutil.rmtree(ws_dir, ignore_errors=True)
            raise RuntimeError(f"Dataset copy SHA-256 mismatch for {rel}: {src_hash} != {dst_hash}")
        expected_hash = EXPECTED_DATASET_SHA256.get(rel)
        matches_exp = (dst_hash == expected_hash) if expected_hash else None
        if enforce_expected_hashes and expected_hash and dst_hash != expected_hash:
            hash_mismatches.append({"dataset": rel, "actual_sha256": dst_hash, "expected_sha256": expected_hash})
        copied[rel] = {
            "bytes": dst.stat().st_size,
            "sha256": dst_hash,
            "is_symlink": dst.is_symlink(),
            "same_inode_as_source": os.stat(src).st_ino == os.stat(dst).st_ino,
            "matches_expected_sha256": matches_exp,
        }

    for db_name in ("runs.db", "runs.db-wal", "runs.db-shm"):
        if (ws_dir / "data" / db_name).exists():
            shutil.rmtree(ws_dir, ignore_errors=True)
            raise RuntimeError(f"Isolation violation: {db_name} unexpectedly present in {ws_dir}")

    meta = {
        "mode": mode,
        "source_mode": source_mode,
        "requested_source_ref": git_ref,
        "resolved_commit_sha": resolved_sha,
        "active_branch": src_prov["active_branch"],
        "git_tree_sha": src_prov["git_tree_sha"],
        "candidate_snapshot_fingerprint": src_prov["candidate_snapshot_fingerprint"],
        "has_pending_modifications": src_prov["has_pending_modifications"],
        "modified_files": src_prov["modified_files"],
        "added_files": src_prov["added_files"],
        "deleted_files": src_prov["deleted_files"],
        "renamed_files": src_prov["renamed_files"],
        "pending_file_hashes": src_prov["pending_file_hashes"],
        "excluded_pending_files": src_prov["excluded_pending_files"],
        "source_provenance": src_prov,
        "isolation_mode": "disposable_git_archive_plus_safe_copy",
        "workspace_created_at_temp": str(ws_dir),
        "copied_datasets": copied,
        "missing_datasets": missing_datasets,
        "dataset_hash_mismatches": hash_mismatches,
        "provisioning_status": "failed" if (missing_datasets or hash_mismatches) else "ok",
    }
    return ws_dir, meta


def _run_existing_suites_in_dir(
    ws_dir: Path,
    *,
    timeout_unit: int,
    timeout_harness: int,
    tmpdir: Path | None,
) -> dict[str, Any]:
    existing_patterns = _discover_existing_unit_patterns(ws_dir)
    out: dict[str, Any] = {}
    out["existing_unit_and_api"] = _run_unittest_group(
        "existing_unit_and_api",
        existing_patterns,
        ws_dir,
        timeout=timeout_unit,
        tmpdir=tmpdir,
    )
    out["e2e_4tier"] = _run_subprocess_suite(
        "e2e_4tier",
        [sys.executable, "tests/e2e/run_tests.py", "--tier", "all", "-v"],
        ws_dir,
        timeout=timeout_harness,
        tmpdir=tmpdir,
    )
    harnesses_out: dict[str, Any] = {}
    for h in STANDALONE_HARNESSES:
        harnesses_out[h] = _run_subprocess_suite(
            h,
            [sys.executable, h],
            ws_dir,
            timeout=timeout_harness,
            tmpdir=tmpdir,
        )
    out["standalone_harnesses"] = harnesses_out
    out["disposable_runs_db_created"] = (ws_dir / "data" / "runs.db").exists()
    return out


def _evaluate_strict_phase0(
    results: dict[str, Any],
    *,
    require_live: bool,
) -> tuple[bool, list[str]]:
    """Strict evaluator for offline contract suite (and optional live smoke — NOT full empirical matrix)."""
    reasons: list[str] = []
    preflight = results.get("preflight") or {}
    tv_info = preflight.get("tradingview") or {}
    upstream = preflight.get("upstream_source") or {}

    if tv_info.get("status") != "installed_ok":
        reasons.append(f"tradingview binding status is {tv_info.get('status')!r} (expected 'installed_ok' {EXPECTED_TV_RS_VERSION}): {tv_info.get('error')}")
    if tv_info.get("polars_installed") is True:
        reasons.append("polars must NOT be installed in migration environment")
    if not upstream.get("exists"):
        reasons.append(f"upstream tradingview-rs source missing at {upstream.get('path')}")
    elif not upstream.get("matches_pin"):
        reasons.append(f"upstream tradingview-rs HEAD {upstream.get('head_commit')} != {EXPECTED_TV_RS_COMMIT}")

    suites = results.get("suites") or {}
    p0 = suites.get("phase0_offline_contracts")
    if not p0:
        reasons.append("phase0_offline_contracts suite did not execute")
    else:
        sm = p0.get("summary") or {}
        if sm.get("missing_files"):
            reasons.append(f"Missing mandatory Phase 0 test file(s): {sm.get('missing_files')}")
        if sm.get("zero_test_files"):
            reasons.append(f"Zero tests discovered in mandatory file(s): {sm.get('zero_test_files')}")
        if sm.get("discovered", 0) <= 0:
            reasons.append("phase0_offline_contracts discovered 0 tests")
        if p0.get("status") != "passed":
            reasons.append(f"phase0_offline_contracts status={p0.get('status')!r}")
        if sm.get("skipped", 0) > 0:
            reasons.append(f"phase0_offline_contracts has {sm.get('skipped')} skipped mandatory test(s)")
        if sm.get("failed", 0) > 0 or sm.get("errors", 0) > 0:
            reasons.append(f"phase0_offline_contracts has failed={sm.get('failed')} errors={sm.get('errors')}")

    if require_live:
        live = suites.get("live_tv_integration")
        if not live or live.get("status") != "passed":
            reasons.append(f"live_tv_integration status={None if not live else live.get('status')!r} (required with --include-live --strict-phase0)")
        else:
            lsm = live.get("summary") or {}
            if lsm.get("missing_files"):
                reasons.append(f"Missing live test file(s): {lsm.get('missing_files')}")
            if lsm.get("zero_test_files"):
                reasons.append(f"Zero tests discovered in live file(s): {lsm.get('zero_test_files')}")
            if lsm.get("discovered", 0) <= 0:
                reasons.append("live_tv_integration discovered 0 tests")
            if lsm.get("skipped", 0) > 0:
                reasons.append(f"live_tv_integration has {lsm.get('skipped')} skipped mandatory probe(s)")

    return (len(reasons) == 0), reasons


def _print_suite_summary(name: str, entry: dict[str, Any]) -> bool:
    failed = False
    if name == "standalone_harnesses":
        for h_name, h_res in entry.items():
            print(f"  - {h_name}: {h_res['status']} (exit={h_res.get('exit_code')}, {h_res.get('elapsed_sec')}s)")
            if h_res["status"] != "passed":
                failed = True
        return failed
    st = entry.get("status")
    sm = entry.get("summary") or {}
    extra = (
        f" discovered={sm.get('discovered')} executed={sm.get('executed')} passed={sm.get('passed')}"
        f" failed={sm.get('failed')} errors={sm.get('errors')} skipped={sm.get('skipped')}"
        if "discovered" in sm
        else ""
    )
    print(f"  - {name}: {st} (exit={entry.get('exit_code')}){extra}")
    # Only intentionally skipped live suites avoid failing offline runs; unavailable/missing MUST fail!
    if st not in ("passed", "skipped"):
        failed = True
    return failed


def main() -> int:
    if os.environ.get("QB_RUNNER_ACTIVE") == "1":
        print("ERROR: Recursive invocation of scripts/run_all_tests.py refused (QB_RUNNER_ACTIVE=1).", file=sys.stderr)
        return 2

    parser = argparse.ArgumentParser(description="QuantBacktester unified isolation-safe test runner")
    parser.add_argument("--cwd", type=Path, default=REPO_ROOT, help="Repository root containing source/tests")
    parser.add_argument("--phase2-only", action="store_true", help="Run only Phase 2 offline daily migration & SQLite tests")
    parser.add_argument("--phase4-only", action="store_true", help="Run only Phase 4 offline ML leakage, quant features & replay tests")
    parser.add_argument("--phase6-only", action="store_true", help="Run only Phase 6 offline paper and execution tests")
    parser.add_argument("--phase5-only", action="store_true", help="Run only Phase 5 offline live streaming tests")
    parser.add_argument("--phase1-only", action="store_true", help="Run only Phase 1 offline provider/cache/calendar/concurrency tests")
    parser.add_argument("--phase0-only", action="store_true", help="Run only Phase 0 offline contract & baseline suites")
    parser.add_argument("--live-only", action="store_true", help="Run only opt-in LIVE_TV_TESTS=1 integration tests")
    parser.add_argument("--existing-only", action="store_true", help="Run only pre-existing unit/API, E2E, and harnesses")
    parser.add_argument("--include-live", action="store_true", help="Also run LIVE_TV_TESTS=1 integration smoke tests")
    parser.add_argument("--strict-phase0", action="store_true", help="Enforce strict Phase 0 verdict")
    parser.add_argument("--evaluate-readiness", action="store_true", help="Evaluate full Phase 0 readiness against empirical evidence manifest")
    parser.add_argument("--evaluate-phase1-readiness", action="store_true", help="Evaluate complete 8-category Phase 1 readiness gate against committed manifests and live repo")
    parser.add_argument("--evaluate-phase2-readiness", action="store_true", help="Evaluate fail-closed Phase 2 readiness gate against committed phase-2-evidence.json")
    parser.add_argument("--evidence", type=Path, default=None, help="Path to phase-0-evidence.json for readiness evaluation")
    parser.add_argument("--phase1-evidence", type=Path, default=None, help="Path to phase-1-evidence.json for --evaluate-phase1-readiness")
    parser.add_argument("--phase2-evidence", type=Path, default=None, help="Path to phase-2-evidence.json for --evaluate-phase2-readiness")
    parser.add_argument("--db-integrity-reference", type=Path, default=None, help="Optional explicit accepted post-migration DB integrity reference JSON (P2-01)")
    parser.add_argument("--source-mode", choices=["candidate", "frozen-v3"], default="candidate", help="Source revision mode for isolated existing suites (default: candidate)")
    parser.add_argument("--workspace-mode", choices=["A", "B", "both"], default="B", help="Isolated dataset mode for existing suites")
    parser.add_argument("--existing-ref", type=str, default=None, help="Explicit git ref for isolated suites (candidate defaults to HEAD; frozen-v3 strictly requires 5bd22a69)")
    parser.add_argument("--dataset-source", type=Path, default=None, help="Directory holding untracked CSVs copied into isolated workspaces (default: --cwd)")
    parser.add_argument("--timeout", type=int, default=420, help="Per-suite timeout in seconds")
    parser.add_argument("--no-isolate", action="store_true", help="Run existing suites directly in --cwd (REFUSED if data/runs.db exists)")
    parser.add_argument("--json-out", type=Path, default=None, help="Optional JSON summary output path")
    args = parser.parse_args()

    # Reject incompatible flag combinations (exit 2)
    if args.phase0_only and args.existing_only:
        print("ERROR: --phase0-only and --existing-only are mutually exclusive (would execute 0 suites).", file=sys.stderr)
        return 2
    if args.phase1_only and (args.phase0_only or args.existing_only):
        print("ERROR: --phase1-only is mutually exclusive with --phase0-only and --existing-only.", file=sys.stderr)
        return 2
    if args.phase1_only and (args.strict_phase0 or args.include_live or args.evaluate_readiness or args.evaluate_phase1_readiness):
        print("ERROR: --phase1-only cannot be combined with --strict-phase0, --include-live, --evaluate-readiness, or --evaluate-phase1-readiness.", file=sys.stderr)
        return 2
    if args.existing_only and (args.strict_phase0 or args.include_live or args.evaluate_readiness or args.evaluate_phase1_readiness):
        print("ERROR: --existing-only cannot be combined with --strict-phase0, --include-live, --evaluate-readiness, or --evaluate-phase1-readiness.", file=sys.stderr)
        return 2
    if args.phase0_only and args.evaluate_phase1_readiness:
        print("ERROR: --phase0-only cannot be combined with --evaluate-phase1-readiness.", file=sys.stderr)
        return 2
    if args.phase6_only and (args.phase5_only or args.phase0_only or args.phase1_only or args.phase2_only or args.phase4_only or args.existing_only or args.live_only):
        print("ERROR: --phase6-only is mutually exclusive with other --phase*-only, --existing-only, and --live-only flags.", file=sys.stderr)
        return 2
    if args.phase6_only and (args.strict_phase0 or args.include_live or args.evaluate_readiness or args.evaluate_phase1_readiness or args.evaluate_phase2_readiness):
        print("ERROR: --phase6-only cannot be combined with --strict-phase0, --include-live, or readiness flags.", file=sys.stderr)
        return 2
    if args.phase5_only and (args.phase0_only or args.phase1_only or args.phase2_only or args.phase4_only or args.existing_only or args.live_only):
        print("ERROR: --phase5-only is mutually exclusive with other --phase*-only, --existing-only, and --live-only flags.", file=sys.stderr)
        return 2
    if args.phase5_only and (args.strict_phase0 or args.include_live or args.evaluate_readiness or args.evaluate_phase1_readiness or args.evaluate_phase2_readiness):
        print("ERROR: --phase5-only cannot be combined with --strict-phase0, --include-live, or readiness flags.", file=sys.stderr)
        return 2
    if args.evaluate_readiness and args.evaluate_phase1_readiness:
        print("ERROR: --evaluate-readiness and --evaluate-phase1-readiness are mutually exclusive.", file=sys.stderr)
        return 2
    if args.evaluate_phase2_readiness:
        cwd = args.cwd.resolve()
        ev2_path = args.phase2_evidence or (cwd / "docs" / "tradingview-rs" / "phase-2-evidence.json")
        ev0_path = args.evidence or (cwd / "docs" / "tradingview-rs" / "phase-0-evidence.json")
        readiness_p2 = phase2_readiness.evaluate_phase2_readiness(
            phase2_evidence_path=ev2_path,
            repo_root=cwd,
            phase0_evidence_path=ev0_path,
            db_integrity_reference_path=args.db_integrity_reference,
        )
        print(
            f" Full Phase 2 Readiness Verdict: {readiness_p2['verdict']} "
            f"({readiness_p2['checks_passed']}/{readiness_p2['checks_total']} checks)",
            flush=True,
        )
        for chk in readiness_p2["checks"]:
            mark = "PASS" if chk["passed"] else "FAIL"
            print(f"   * [{mark}] {chk['check']}: {chk['detail']}", flush=True)
        if args.json_out is not None:
            args.json_out.parent.mkdir(parents=True, exist_ok=True)
            args.json_out.write_text(json.dumps({"full_phase2_readiness": readiness_p2}, indent=2) + "\n")
        return 0 if readiness_p2["passed"] else 1

    cwd = args.cwd.resolve()
    dataset_source = (args.dataset_source or cwd).resolve()
    tv_rs_root = Path(os.environ.get("TV_RS_ROOT", str(DEFAULT_TV_RS_ROOT)))

    # --evaluate-phase1-readiness runs Phase 0 + Phase 1 deterministic offline suites fresh
    # while skipping the ~120s isolated existing regression suites (verified via manifest).
    eval_p1_standalone = bool(args.evaluate_phase1_readiness)
    run_existing = not args.phase0_only and not args.phase1_only and not args.phase2_only and not args.phase4_only and not args.phase5_only and not args.phase6_only and not args.live_only and not eval_p1_standalone
    run_phase0 = not args.existing_only and not args.phase1_only and not args.phase2_only and not args.phase4_only and not args.phase5_only and not args.phase6_only and not args.live_only
    run_phase1 = args.phase1_only
    run_phase2 = args.phase2_only
    run_phase4 = args.phase4_only
    run_phase5 = args.phase5_only
    live_env_enabled = os.environ.get("LIVE_TV_TESTS") == "1"
    run_live = bool(args.include_live and live_env_enabled)

    resolved_ref = None
    resolved_sha = None
    if run_existing and not args.no_isolate:
        try:
            resolved_ref, resolved_sha = _resolve_source_selection(cwd, args.source_mode, args.existing_ref)
        except (ValueError, RuntimeError) as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 2

    if run_existing and args.no_isolate:
        if cwd == REPO_ROOT.resolve() or _has_runs_db_artifacts(cwd):
            print(
                f"ERROR: Refusing --no-isolate against {cwd} because it is the repository root "
                "or contains data/runs.db* artifacts (importing web/backend/app.py mutates data/runs.db).",
                file=sys.stderr,
            )
            return 2

    results: dict[str, Any] = {
        "cwd": str(cwd),
        "python": sys.executable,
        "python_version": sys.version,
        "source_mode": args.source_mode,
        "requested_source_ref": resolved_ref,
        "resolved_commit_sha": resolved_sha,
        "flags": {
            "phase1_only": args.phase1_only,
            "phase0_only": args.phase0_only,
            "phase6_only": args.phase6_only,
            "phase5_only": args.phase5_only,
            "existing_only": args.existing_only,
            "include_live": args.include_live,
            "strict_phase0": args.strict_phase0,
            "evaluate_readiness": args.evaluate_readiness,
            "evaluate_phase1_readiness": args.evaluate_phase1_readiness,
            "source_mode": args.source_mode,
            "workspace_mode": args.workspace_mode,
            "no_isolate": args.no_isolate,
            "live_env_enabled": live_env_enabled,
        },
        "preflight": _run_preflight(cwd, tv_rs_root),
        "isolated_workspaces": {},
        "suites": {},
    }

    any_failed = False

    if run_existing:
        if args.no_isolate:
            print(f"[Existing] Running directly in pre-isolated dir {cwd}...", flush=True)
            ex_res = _run_existing_suites_in_dir(
                cwd,
                timeout_unit=args.timeout,
                timeout_harness=args.timeout,
                tmpdir=None,
            )
            results["suites"].update(ex_res)
        else:
            modes = ["A", "B"] if args.workspace_mode == "both" else [args.workspace_mode]
            ws_results: dict[str, Any] = {}
            for mode in modes:
                print(f"[Existing {args.source_mode} WS-{mode}] Provisioning isolated workspace from {resolved_sha}...", flush=True)
                assert resolved_ref is not None and resolved_sha is not None
                ws_dir, ws_meta = _provision_isolated_workspace(
                    cwd, dataset_source, resolved_ref, resolved_sha, args.source_mode, mode
                )
                try:
                    if ws_meta["provisioning_status"] != "ok":
                        any_failed = True
                        ws_results[f"workspace_{mode}"] = {
                            "meta": ws_meta,
                            "status": "failed",
                            "reason": (
                                f"Dataset provisioning failed: missing={ws_meta['missing_datasets']}, "
                                f"hash_mismatches={ws_meta['dataset_hash_mismatches']}"
                            ),
                            "disposable_runs_db_created": False,
                        }
                    else:
                        iso_tmp = ws_dir / ".iso_tmp"
                        res_m = _run_existing_suites_in_dir(
                            ws_dir,
                            timeout_unit=args.timeout,
                            timeout_harness=args.timeout,
                            tmpdir=iso_tmp,
                        )
                        ws_results[f"workspace_{mode}"] = {"meta": ws_meta, "status": "executed", **res_m}
                finally:
                    shutil.rmtree(ws_dir, ignore_errors=True)
                    ws_meta["cleaned_up"] = not ws_dir.exists()
            results["isolated_workspaces"] = ws_results
            first_meta = next(iter(ws_results.values()), {}).get("meta") or {}
            results["source_provenance"] = first_meta.get("source_provenance")
            results["candidate_snapshot_fingerprint"] = first_meta.get("candidate_snapshot_fingerprint")
            results["git_tree_sha"] = first_meta.get("git_tree_sha")
            results["has_pending_modifications"] = first_meta.get("has_pending_modifications")
            results["regression_delta"] = classify_regression_delta(ws_results)
            if len(modes) == 1:
                only = ws_results[f"workspace_{modes[0]}"]
                if only.get("status") == "executed":
                    for k in ("existing_unit_and_api", "e2e_4tier", "standalone_harnesses"):
                        results["suites"][k] = only[k]
                else:
                    results["suites"]["workspace_provisioning"] = {
                        "label": f"workspace_{modes[0]}_provisioning",
                        "status": "failed",
                        "exit_code": None,
                        "reason": only.get("reason"),
                    }

    if run_phase0:
        print(f"[Phase 0] Offline contracts, Baseline A, runner safety, streaming failures ({len(PHASE0_OFFLINE_TESTS)} files)...", flush=True)
        with tempfile.TemporaryDirectory(prefix="qb_phase0_tmp_") as tmp_s:
            results["suites"]["phase0_offline_contracts"] = _run_unittest_group(
                "phase0_offline_contracts",
                list(PHASE0_OFFLINE_TESTS),
                cwd,
                timeout=args.timeout,
                tmpdir=Path(tmp_s),
            )
        if not args.phase0_only:
            print(f"[Phase 1] Provider, calendar, symbol, concurrency, cache & hardening suites ({len(PHASE1_OFFLINE_TESTS)} files)...", flush=True)
            with tempfile.TemporaryDirectory(prefix="qb_phase1_tmp_") as tmp_s:
                results["suites"]["phase1_offline_contracts"] = _run_unittest_group(
                    "phase1_offline_contracts",
                    list(PHASE1_OFFLINE_TESTS),
                    cwd,
                    timeout=args.timeout,
                    tmpdir=Path(tmp_s),
                )

    if run_phase1:
        print(f"[Phase 1] Provider, calendar, symbol, concurrency & cache suite ({len(PHASE1_OFFLINE_TESTS)} file)...", flush=True)
        with tempfile.TemporaryDirectory(prefix="qb_phase1_tmp_") as tmp_s:
            results["suites"]["phase1_offline_contracts"] = _run_unittest_group(
                "phase1_offline_contracts",
                list(PHASE1_OFFLINE_TESTS),
                cwd,
                timeout=args.timeout,
                tmpdir=Path(tmp_s),
            )

    if run_phase2:
        print(f"[Phase 2] Daily migration, SQLite v1, replay, API, Baseline B & CLI suite ({len(PHASE2_OFFLINE_TESTS)} file)...", flush=True)
        with tempfile.TemporaryDirectory(prefix="qb_phase2_tmp_") as tmp_s:
            results["suites"]["phase2_offline_contracts"] = _run_unittest_group(
                "phase2_offline_contracts",
                list(PHASE2_OFFLINE_TESTS),
                cwd,
                timeout=args.timeout,
                tmpdir=Path(tmp_s),
            )

    if run_phase4:
        print(f"[Phase 4] ML leakage, purged_v2, lookbacks, macro/fund features & replay ({len(PHASE4_OFFLINE_TESTS)} file)...", flush=True)
        with tempfile.TemporaryDirectory(prefix="qb_phase4_tmp_") as tmp_s:
            results["suites"]["phase4_offline_contracts"] = _run_unittest_group(
                "phase4_offline_contracts",
                list(PHASE4_OFFLINE_TESTS),
                cwd,
                timeout=args.timeout,
                tmpdir=Path(tmp_s),
            )

    if run_phase5:
        print(f"[Phase 5] Live streaming hub, channel drain, confirmation & reconnect ({len(PHASE5_OFFLINE_TESTS)} file)...", flush=True)
        with tempfile.TemporaryDirectory(prefix="qb_phase5_tmp_") as tmp_s:
            results["suites"]["phase5_offline_contracts"] = _run_unittest_group(
                "phase5_offline_contracts",
                list(PHASE5_OFFLINE_TESTS),
                cwd,
                timeout=args.timeout,
                tmpdir=Path(tmp_s),
            )

    if args.phase6_only:
        print(f"[Phase 6] Paper trading and execution parity ({len(PHASE6_OFFLINE_TESTS)} file)...", flush=True)
        with tempfile.TemporaryDirectory(prefix="qb_phase6_tmp_") as tmp_s:
            results["suites"]["phase6_offline_contracts"] = _run_unittest_group(
                "phase6_offline_contracts",
                list(PHASE6_OFFLINE_TESTS),
                cwd,
                timeout=args.timeout,
                tmpdir=Path(tmp_s),
            )

    if args.include_live:
        if run_live:
            print("[Live] Opt-in LIVE_TV_TESTS=1 integration smoke tests...", flush=True)
            with tempfile.TemporaryDirectory(prefix="qb_live_tmp_") as tmp_s:
                results["suites"]["live_tv_integration"] = _run_unittest_group(
                    "live_tv_integration",
                    list(LIVE_TESTS),
                    cwd,
                    timeout=max(args.timeout, 600),
                    live=True,
                    tmpdir=Path(tmp_s),
                )
        else:
            results["suites"]["live_tv_integration"] = {
                "label": "live_tv_integration",
                "status": "failed" if (args.strict_phase0 or args.evaluate_phase1_readiness) else "skipped",
                "exit_code": None,
                "reason": "--include-live requires LIVE_TV_TESTS=1 in environment",
            }
    else:
        results["suites"]["live_tv_integration"] = {
            "label": "live_tv_integration",
            "status": "skipped",
            "exit_code": None,
            "reason": "Excluded from deterministic offline CI (pass --include-live with LIVE_TV_TESTS=1)",
        }

    print("=== Test Runner Summary ===", flush=True)
    if results["isolated_workspaces"] and args.workspace_mode == "both":
        for ws_key, ws_entry in results["isolated_workspaces"].items():
            print(f" [{ws_key}] (status={ws_entry.get('status')}, disposable_runs_db_created={ws_entry['disposable_runs_db_created']}, cleaned_up={ws_entry['meta']['cleaned_up']})")
            if ws_entry.get("status") != "executed":
                print(f"   ! {ws_entry.get('reason')}", flush=True)
                any_failed = True
                continue
            for sname in ("existing_unit_and_api", "e2e_4tier", "standalone_harnesses"):
                if _print_suite_summary(sname, ws_entry[sname]):
                    any_failed = True
        for name, entry in results["suites"].items():
            if _print_suite_summary(name, entry):
                any_failed = True
    else:
        for name, entry in results["suites"].items():
            if name == "disposable_runs_db_created":
                continue
            if _print_suite_summary(name, entry):
                any_failed = True

    if args.strict_phase0 and not args.evaluate_readiness:
        strict_ok, strict_reasons = _evaluate_strict_phase0(results, require_live=args.include_live)
        scope = "offline_and_live_smoke_only" if args.include_live else "offline_contracts_only"
        results["strict_phase0_verdict"] = {
            "verdict_scope": scope,
            "passed": strict_ok,
            "verdict": "PASS" if strict_ok else "FAIL",
            "reasons": strict_reasons,
            "note": "Does NOT evaluate full empirical probe matrix unless --evaluate-readiness --evidence <path> is passed.",
        }
        print(f" Strict Phase 0 Verdict ({scope}): {'PASS' if strict_ok else 'FAIL'}", flush=True)
        for r in strict_reasons:
            print(f"   ! {r}", flush=True)
        if not strict_ok:
            any_failed = True

    if args.evaluate_readiness:
        ev_path = (args.evidence or (cwd / "docs" / "tradingview-rs" / "phase-0-evidence.json"))
        readiness = phase0_readiness.evaluate_full_readiness(
            runner_results=results,
            evidence_path=ev_path,
            require_live_smoke=args.include_live,
        )
        results["full_phase0_readiness"] = readiness
        results["strict_phase0_verdict"] = {
            "verdict_scope": "full_phase0_readiness",
            "passed": readiness["passed"],
            "verdict": readiness["verdict"],
            "reasons": readiness["blocking_failures"],
        }
        print(f" Full Phase 0 Readiness Verdict: {readiness['verdict']} ({readiness['checks_passed']}/{readiness['checks_total']} checks)", flush=True)
        for cat, cst in readiness["categories"].items():
            print(f"   * {cat}: {cst}", flush=True)
        for r in readiness["blocking_failures"]:
            print(f"   ! {r}", flush=True)
        if not readiness["passed"]:
            any_failed = True

    if args.evaluate_phase1_readiness:
        ev0_path = args.evidence or (cwd / "docs" / "tradingview-rs" / "phase-0-evidence.json")
        ev1_path = args.phase1_evidence or (cwd / "docs" / "tradingview-rs" / "phase-1-evidence.json")
        readiness_p1 = phase0_readiness.evaluate_phase1_readiness(
            runner_results=results,
            phase0_evidence_path=ev0_path,
            phase1_evidence_path=ev1_path,
            repo_root=cwd,
            require_live_smoke=args.include_live,
        )
        results["full_phase1_readiness"] = readiness_p1
        print(
            f" Full Phase 1 Readiness Verdict: {readiness_p1['verdict']} "
            f"({readiness_p1['checks_passed']}/{readiness_p1['checks_total']} checks)",
            flush=True,
        )
        for cat, cst in readiness_p1["categories"].items():
            print(f"   * {cat}: {cst}", flush=True)
        for r in readiness_p1["blocking_failures"]:
            print(f"   ! {r}", flush=True)
        if not readiness_p1["passed"]:
            any_failed = True

    if args.json_out is not None:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps(results, indent=2) + "\n")

    return 1 if any_failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
