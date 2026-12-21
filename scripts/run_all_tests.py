#!/usr/bin/env python3
"""Unified, isolation-safe, non-double-counting test runner for QuantBacktester.

Separately discovers and executes:
  1. Existing top-level unit & API tests (`tests/test_*.py`, excluding `tests/e2e/`,
     Phase 0 suites, and opt-in live suites) — ALWAYS in disposable isolated
     workspaces by default so real `data/runs.db*` and original CSVs are never touched.
  2. 4-tier E2E suite (`tests/e2e/run_tests.py`) — in the same isolated workspace.
  3. Individual standalone challenge/stress harnesses:
       - tests/challenge_m1_harness.py
       - tests/challenge_m2_harness.py
       - tests/challenge_m3_harness.py
       - tests/challenge_m4_harness.py
       - tests/stress_test_challenger2.py
  4. Phase 0 offline verification suites (NOT behind `LIVE_TV_TESTS=1`):
       - tests/test_tv_contract.py
       - tests/test_legacy_regression_baselines.py
       - tests/test_runner_safety.py
  5. Opt-in live TradingView integration tests (`tests/test_live_tv_integration.py`)
     — ONLY when BOTH `--include-live` and `LIVE_TV_TESTS=1` are set.

Safety safeguards:
  - Mutation-capable existing suites run inside disposable temp workspaces created
    from `git archive <existing_ref>` with explicitly copied untracked datasets
    verified by SHA-256 (zero symlinks, zero hardlinks, zero `data/runs.db*` copied).
  - `--no-isolate` refuses to run against any directory containing `data/runs.db*`
    or the real repository root (exit code 2).
  - Recursive self-invocation is refused via `QB_RUNNER_ACTIVE=1` (exit code 2).
  - `--strict-phase0` derives its pass/fail verdict from mandatory requirement
    checks (missing files, zero discovered tests, broken native binding, missing
    upstream source, timeouts, failures, errors, skipped mandatory checks).
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.metadata
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_TV_RS_ROOT = Path("/Users/jasonpham/tradingview-rs/tradingview-rs")
EXPECTED_TV_RS_COMMIT = "5794fe4a6f0cfc94383d588f59a389b2ab193389"
EXPECTED_TV_RS_VERSION = "0.4.7"

PHASE0_OFFLINE_TESTS: tuple[str, ...] = (
    "test_tv_contract.py",
    "test_legacy_regression_baselines.py",
    "test_runner_safety.py",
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
    "Trading Strategies Backtesting System/SPY_5_years": (
        "b064ed66db2296ff6d4d8f1751c28d531bf955f110a57da26ea8821352d04237"
    ),
    "data/SPY.csv": (
        "2adb569c1a52751aa43799cd85ca427f2943af88ceb543102e9cf92e849ea248"
    ),
}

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
missing_files = []
for pat in patterns:
    fp = cwd / "tests" / pat
    if not fp.exists():
        per_file[pat] = None
        missing_files.append(pat)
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
    "missing_files": missing_files,
    "discovered": suite.countTestCases(),
    "executed": res.testsRun,
    "passed": res.testsRun - len(res.failures) - len(res.errors) - len(res.skipped),
    "failed": len(res.failures),
    "errors": len(res.errors),
    "skipped": len(res.skipped),
    "elapsed_sec": dt,
    "failures": [str(t) for t, _ in res.failures],
    "failures_detail": [(str(t), tb) for t, tb in res.failures],
    "errors_list": [str(t) for t, _ in res.errors],
    "errors_detail": [(str(t), tb) for t, tb in res.errors],
    "skipped_list": [(str(t), r) for t, r in res.skipped],
}
print("JSON_SUMMARY:" + json.dumps(summary))
sys.exit(0 if res.wasSuccessful() and not missing_files else 1)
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
except (ImportError, OSError) as exc:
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
            "status": "unavailable",
            "exit_code": None,
            "elapsed_sec": 0.0,
            "reason": "No test patterns requested or discovered",
            "summary": {"discovered": 0, "executed": 0, "passed": 0, "failed": 0, "errors": 0, "skipped": 0, "missing_files": []},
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
            "summary": {"missing_files": missing_before},
            "stdout_tail": _decode_partial(exc.stdout)[-2000:],
            "stderr_tail": _decode_partial(exc.stderr)[-4000:],
        }

    dt = round(time.perf_counter() - t0, 3)
    summary: dict[str, Any] = {"missing_files": missing_before}
    for line in proc.stdout.splitlines():
        if line.startswith("JSON_SUMMARY:"):
            summary = json.loads(line[len("JSON_SUMMARY:"):])

    if missing_before or summary.get("missing_files"):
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
            "reason": f"Script missing: {cmd[1]}",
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
        return {
            "label": label,
            "status": "passed" if proc.returncode == 0 else "failed",
            "exit_code": proc.returncode,
            "elapsed_sec": dt,
            "stdout_tail": proc.stdout[-4000:],
            "stderr_tail": proc.stderr[-8000:],
        }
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
    excluded = set(PHASE0_OFFLINE_TESTS) | set(LIVE_TESTS)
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


def _resolve_existing_ref(source_repo: Path, requested_ref: str | None) -> str:
    if requested_ref:
        return requested_ref
    check = subprocess.run(
        ["git", "-C", str(source_repo), "rev-parse", "--verify", "refs/heads/v3"],
        capture_output=True,
        text=True,
    )
    if check.returncode == 0:
        return "v3"
    return "HEAD"


def _provision_isolated_workspace(
    source_repo: Path,
    dataset_source_root: Path,
    git_ref: str,
    mode: str,
) -> tuple[Path, dict[str, Any]]:
    """Exports `git_ref` into a fresh temp workspace and copies required untracked CSVs."""
    ws_dir = Path(tempfile.mkdtemp(prefix=f"qb_iso_ws_{mode}_"))
    iso_tmp = ws_dir / ".iso_tmp"
    iso_tmp.mkdir(parents=True, exist_ok=True)
    archive = subprocess.run(
        ["git", "-C", str(source_repo), "archive", "--format=tar", git_ref],
        capture_output=True,
        check=False,
    )
    if archive.returncode != 0:
        shutil.rmtree(ws_dir, ignore_errors=True)
        raise RuntimeError(
            f"git archive {git_ref!r} failed in {source_repo}: "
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
        raise RuntimeError(
            f"tar extract failed: {unpack.stderr.decode('utf-8', errors='replace')}"
        )

    rel_list = list(UNTRACKED_COMMON_DATASETS)
    if mode == "A":
        rel_list.extend(WORKSPACE_A_EXTRA_DATASETS)

    copied: dict[str, Any] = {}
    missing_datasets: list[str] = []
    for rel in rel_list:
        src = dataset_source_root / rel
        if not src.is_file():
            missing_datasets.append(rel)
            continue
        dst = ws_dir / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        # Copy bytes strictly — never symlink or hardlink original mutable files.
        shutil.copyfile(src, dst)
        src_hash = _sha256_file(src)
        dst_hash = _sha256_file(dst)
        if src_hash != dst_hash:
            shutil.rmtree(ws_dir, ignore_errors=True)
            raise RuntimeError(f"Dataset copy SHA-256 mismatch for {rel}: {src_hash} != {dst_hash}")
        expected_hash = EXPECTED_DATASET_SHA256.get(rel)
        copied[rel] = {
            "bytes": dst.stat().st_size,
            "sha256": dst_hash,
            "is_symlink": dst.is_symlink(),
            "same_inode_as_source": os.stat(src).st_ino == os.stat(dst).st_ino,
            "matches_expected_sha256": (dst_hash == expected_hash) if expected_hash else None,
        }

    # Ensure zero real DB files leaked from git archive or source copy.
    for db_name in ("runs.db", "runs.db-wal", "runs.db-shm"):
        p = ws_dir / "data" / db_name
        if p.exists():
            shutil.rmtree(ws_dir, ignore_errors=True)
            raise RuntimeError(f"Isolation violation: {db_name} unexpectedly present in {ws_dir}")

    meta = {
        "mode": mode,
        "git_ref": git_ref,
        "workspace_created_at_temp": str(ws_dir),
        "copied_datasets": copied,
        "missing_datasets": missing_datasets,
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
    """Derives strict Phase 0 verdict from individual mandatory requirements."""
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
        missing = sm.get("missing_files") or []
        if missing:
            reasons.append(f"Missing mandatory Phase 0 test file(s): {missing}")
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
            if h_res["status"] not in ("passed", "skipped", "unavailable"):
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
    if st not in ("passed", "skipped", "unavailable"):
        failed = True
    return failed


def main() -> int:
    if os.environ.get("QB_RUNNER_ACTIVE") == "1":
        print("ERROR: Recursive invocation of scripts/run_all_tests.py refused (QB_RUNNER_ACTIVE=1).", file=sys.stderr)
        return 2

    parser = argparse.ArgumentParser(description="QuantBacktester unified isolation-safe test runner")
    parser.add_argument("--cwd", type=Path, default=REPO_ROOT, help="Repository root containing source/tests")
    parser.add_argument("--phase0-only", action="store_true", help="Run only Phase 0 offline contract & baseline suites")
    parser.add_argument("--existing-only", action="store_true", help="Run only pre-existing unit/API, E2E, and harnesses")
    parser.add_argument("--include-live", action="store_true", help="Also run LIVE_TV_TESTS=1 integration tests")
    parser.add_argument("--strict-phase0", action="store_true", help="Enforce strict Phase 0 readiness verdict")
    parser.add_argument("--workspace-mode", choices=["A", "B", "both"], default="B", help="Isolated dataset mode for existing suites")
    parser.add_argument("--existing-ref", type=str, default=None, help="Git ref archived for isolated existing suites (default: v3 if present else HEAD)")
    parser.add_argument("--dataset-source", type=Path, default=None, help="Directory holding untracked CSVs copied into isolated workspaces (default: --cwd)")
    parser.add_argument("--timeout", type=int, default=420, help="Per-suite timeout in seconds")
    parser.add_argument("--no-isolate", action="store_true", help="Run existing suites directly in --cwd (REFUSED if data/runs.db exists)")
    parser.add_argument("--json-out", type=Path, default=None, help="Optional JSON summary output path")
    args = parser.parse_args()

    if args.phase0_only and args.existing_only:
        print("ERROR: --phase0-only and --existing-only are mutually exclusive (would execute 0 suites).", file=sys.stderr)
        return 2

    cwd = args.cwd.resolve()
    dataset_source = (args.dataset_source or cwd).resolve()
    tv_rs_root = Path(os.environ.get("TV_RS_ROOT", str(DEFAULT_TV_RS_ROOT)))

    run_existing = not args.phase0_only
    run_phase0 = not args.existing_only
    live_env_enabled = os.environ.get("LIVE_TV_TESTS") == "1"
    run_live = bool(args.include_live and live_env_enabled)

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
        "flags": {
            "phase0_only": args.phase0_only,
            "existing_only": args.existing_only,
            "include_live": args.include_live,
            "strict_phase0": args.strict_phase0,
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
            git_ref = _resolve_existing_ref(cwd, args.existing_ref)
            modes = ["A", "B"] if args.workspace_mode == "both" else [args.workspace_mode]
            ws_results: dict[str, Any] = {}
            for mode in modes:
                print(f"[Existing WS-{mode}] Provisioning isolated workspace from {git_ref}...", flush=True)
                ws_dir, ws_meta = _provision_isolated_workspace(cwd, dataset_source, git_ref, mode)
                try:
                    iso_tmp = ws_dir / ".iso_tmp"
                    res_m = _run_existing_suites_in_dir(
                        ws_dir,
                        timeout_unit=args.timeout,
                        timeout_harness=args.timeout,
                        tmpdir=iso_tmp,
                    )
                    ws_results[f"workspace_{mode}"] = {"meta": ws_meta, **res_m}
                finally:
                    shutil.rmtree(ws_dir, ignore_errors=True)
                    ws_meta["cleaned_up"] = not ws_dir.exists()
            results["isolated_workspaces"] = ws_results
            if len(modes) == 1:
                only = ws_results[f"workspace_{modes[0]}"]
                for k in ("existing_unit_and_api", "e2e_4tier", "standalone_harnesses"):
                    results["suites"][k] = only[k]

    if run_phase0:
        print(f"[Phase 0] Offline contracts, Baseline A, runner safety ({len(PHASE0_OFFLINE_TESTS)} files)...", flush=True)
        with tempfile.TemporaryDirectory(prefix="qb_phase0_tmp_") as tmp_s:
            results["suites"]["phase0_offline_contracts"] = _run_unittest_group(
                "phase0_offline_contracts",
                list(PHASE0_OFFLINE_TESTS),
                cwd,
                timeout=args.timeout,
                tmpdir=Path(tmp_s),
            )

    if args.include_live:
        if run_live:
            print("[Live] Opt-in LIVE_TV_TESTS=1 integration tests...", flush=True)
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
                "status": "skipped",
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

    # Print summary consistently without double-counting.
    print("=== Test Runner Summary ===", flush=True)
    if results["isolated_workspaces"] and args.workspace_mode == "both":
        for ws_key, ws_entry in results["isolated_workspaces"].items():
            print(f" [{ws_key}] (disposable_runs_db_created={ws_entry['disposable_runs_db_created']}, cleaned_up={ws_entry['meta']['cleaned_up']})")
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

    if args.strict_phase0:
        strict_ok, strict_reasons = _evaluate_strict_phase0(results, require_live=args.include_live)
        results["strict_phase0_verdict"] = {
            "passed": strict_ok,
            "reasons": strict_reasons,
        }
        print(f" Strict Phase 0 Verdict: {'PASS' if strict_ok else 'FAIL'}", flush=True)
        for r in strict_reasons:
            print(f"   ! {r}", flush=True)
        if not strict_ok:
            any_failed = True

    if args.json_out is not None:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps(results, indent=2) + "\n")

    return 1 if any_failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
