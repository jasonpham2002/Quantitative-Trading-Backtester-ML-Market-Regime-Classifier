#!/usr/bin/env python3
"""Fail-closed Phase 2 readiness evaluator (reusing Phase 0/1 helpers without modifying them).

Excludes ONLY the two Phase 2 self-referential documentation/evidence artifacts:
  - docs/tradingview-rs/phase-2-evidence.json
  - docs/tradingview-rs/phase-2-verification-report.md

Every check result is derived from actual validated evidence, exact fingerprints,
real subprocess/suite identities, and live protected-file checksums.
"""

from __future__ import annotations

import hashlib
import json
import math
from pathlib import Path
import subprocess
from typing import Any

EXPECTED_D01_COMMIT = "2ff7411afb61d141db0dae476dddb41daa28dd38"
EXPECTED_FROZEN_V3_COMMIT = "5bd22a699ab1e949c88b849160f8eb82bbf6f612"
EXPECTED_TV_RS_COMMIT = "5794fe4a6f0cfc94383d588f59a389b2ab193389"
EXPECTED_TV_RS_VERSION = "0.4.7"
EXPECTED_WHEEL_FILENAME = "tradingview_rs-0.4.7-cp310-abi3-macosx_11_0_arm64.whl"
EXPECTED_WHEEL_SHA256 = "c37a21875c9a7be235e905b357581b7b30425b15bd68f9367d20d288d61562ec"

EXPECTED_BASELINE_A_AUC: dict[str, float] = {
    "basic_raw": 0.8564545047064097,
    "basic_smoothed": 0.8443523083818916,
    "extended_raw": 0.8759524876736889,
    "extended_smoothed": 0.8676602420439266,
}

PHASE2_SELF_REFERENTIAL_EXCLUSIONS: frozenset[str] = frozenset(
    {
        "docs/tradingview-rs/phase-2-evidence.json",
        "docs/tradingview-rs/phase-2-verification-report.md",
    }
)

PHASE2_PRODUCTION_MODULES: tuple[str, ...] = (
    "Trading Strategies Backtesting System/market_calendar.py",
    "Trading Strategies Backtesting System/tv_symbols.py",
    "Trading Strategies Backtesting System/tv_provider.py",
    "Trading Strategies Backtesting System/tv_cache.py",
    "Trading Strategies Backtesting System/pipeline.py",
    "Trading Strategies Backtesting System/engine.py",
    "Trading Strategies Backtesting System/sweep.py",
    "Trading Strategies Backtesting System/walk_forward.py",
    "scripts/fetch_data.py",
    "web/backend/history.py",
    "web/backend/schemas.py",
    "web/backend/jobs.py",
    "web/backend/app.py",
)

MANDATORY_PHASE2_ANCHOR_TEST_IDS: frozenset[str] = frozenset(
    {
        "tests.test_phase2_daily_migration.TestPhase2DataRoutingAndCompatibility.test_distinct_legacy_and_tv_identities_no_shadowing",
        "tests.test_phase2_daily_migration.TestPhase2DataRoutingAndCompatibility.test_offline_cache_miss_and_replay_safety",
        "tests.test_phase2_daily_migration.TestPhase2SQLiteMigrationAndRetention.test_01_fresh_initialization",
        "tests.test_phase2_daily_migration.TestPhase2SQLiteMigrationAndRetention.test_02_to_06_09_10_prev1_migration_wal_backup_integrity_restore_idempotency",
        "tests.test_phase2_daily_migration.TestPhase2SQLiteMigrationAndRetention.test_07_concurrent_startup_serialization",
        "tests.test_phase2_daily_migration.TestPhase2SQLiteMigrationAndRetention.test_08_rollback_after_injected_migration_failure",
        "tests.test_phase2_daily_migration.TestPhase2SQLiteMigrationAndRetention.test_11_to_14_atomic_snapshot_refs_rollback_gc_race_and_delete",
        "tests.test_phase2_daily_migration.TestPhase2SQLiteMigrationAndRetention.test_15_production_protected_files_intact",
        "tests.test_phase2_daily_migration.TestPhase2FastApiAndSpaContainment.test_health_symbol_search_validation_and_spa_containment",
        "tests.test_phase2_daily_migration.TestPhase2BaselinesCliAndNotebook.test_baseline_b_offline_deterministic_reproduction",
        "tests.test_phase2_daily_migration.TestPhase2BaselinesCliAndNotebook.test_matched_input_numerical_parity",
        "tests.test_phase2_daily_migration.TestPhase2BaselinesCliAndNotebook.test_concurrent_refresh_mid_execution_no_snapshot_mixing",
    }
)


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _is_finite_num(val: Any) -> bool:
    return not isinstance(val, bool) and isinstance(val, (int, float)) and math.isfinite(float(val))


def _is_sha40(val: Any) -> bool:
    return isinstance(val, str) and len(val) == 40 and all(c in "0123456789abcdef" for c in val)


def _is_sha64(val: Any) -> bool:
    return isinstance(val, str) and len(val) == 64 and all(c in "0123456789abcdef" for c in val)


def compute_phase2_execution_fingerprint(repo_root: Path, git_ref: str = "HEAD") -> dict[str, Any]:
    """Computes deterministic SHA-256 over all tracked files in ``git_ref`` excluding Phase 2 self-ref docs."""
    try:
        proc = subprocess.run(
            ["git", "-C", str(repo_root), "ls-tree", "-r", "--full-tree", git_ref],
            capture_output=True,
            text=True,
            check=True,
        )
    except Exception as exc:
        return {"ok": False, "error": f"git ls-tree failed for {git_ref}: {exc}"}

    entries: list[tuple[str, str]] = []
    for line in proc.stdout.splitlines():
        if not line.strip():
            continue
        meta, rel = line.split("\t", 1)
        parts = meta.split()
        if len(parts) < 3:
            continue
        blob_sha = parts[2]
        if rel in PHASE2_SELF_REFERENTIAL_EXCLUSIONS:
            continue
        entries.append((rel, blob_sha))
    entries.sort(key=lambda x: x[0])
    digest = hashlib.sha256()
    for rel, blob_sha in entries:
        digest.update(f"{rel}\0{blob_sha}\n".encode("utf-8"))
    return {
        "ok": True,
        "execution_source_fingerprint": digest.hexdigest(),
        "execution_file_count": len(entries),
        "excluded_self_referential_docs": sorted(PHASE2_SELF_REFERENTIAL_EXCLUSIONS),
    }


def compute_phase2_production_fingerprint(repo_root: Path) -> dict[str, Any]:
    """Computes deterministic SHA-256 over the Phase 2 production modules on disk."""
    digest = hashlib.sha256()
    missing: list[str] = []
    for rel in sorted(PHASE2_PRODUCTION_MODULES):
        fp = repo_root / rel
        if not fp.exists() or not fp.is_file():
            missing.append(rel)
            continue
        digest.update(f"{rel}\0{_sha256_bytes(fp.read_bytes())}\n".encode("utf-8"))
    if missing:
        return {"ok": False, "error": f"Missing Phase 2 production modules: {missing}"}
    return {
        "ok": True,
        "production_module_fingerprint": digest.hexdigest(),
        "production_module_count": len(PHASE2_PRODUCTION_MODULES),
        "production_modules": sorted(PHASE2_PRODUCTION_MODULES),
    }


def _check_unittest_block(
    block: Any,
    *,
    label: str,
    min_passed: int,
    required_ids: frozenset[str] = frozenset(),
) -> tuple[bool, str]:
    if not isinstance(block, dict):
        return False, f"{label}: missing or non-dict summary"
    if block.get("status") != "passed" or block.get("exit_code") != 0:
        return False, f"{label}: status={block.get('status')!r}, exit_code={block.get('exit_code')!r}"
    inner = block.get("summary") if isinstance(block.get("summary"), dict) else block
    disc = inner.get("discovered")
    exec_n = inner.get("executed")
    pass_n = inner.get("passed")
    fail_n = inner.get("failed", 0)
    err_n = inner.get("errors", 0)
    skip_n = inner.get("skipped", 0)
    if not all(isinstance(v, int) and not isinstance(v, bool) for v in (disc, exec_n, pass_n, fail_n, err_n, skip_n)):
        return False, f"{label}: non-integer counts"
    if fail_n != 0 or err_n != 0 or skip_n != 0:
        return False, f"{label}: failed={fail_n}, errors={err_n}, skipped={skip_n}"
    if disc != exec_n or exec_n != pass_n or pass_n < min_passed:
        return False, f"{label}: count mismatch discovered={disc} executed={exec_n} passed={pass_n} (min={min_passed})"
    if inner.get("missing_files") or inner.get("zero_test_files") or inner.get("loader_errors"):
        return False, f"{label}: discovery errors present"
    if required_ids:
        passed_ids = set(inner.get("passed_test_ids") or [])
        missing_ids = sorted(required_ids - passed_ids)
        if missing_ids:
            return False, f"{label}: missing mandatory anchor test IDs: {missing_ids[:3]}"
    return True, f"{label}: {pass_n}/{exec_n} passed"


def evaluate_phase2_readiness(
    *,
    phase2_evidence_path: Path,
    repo_root: Path,
    phase0_evidence_path: Path | None = None,
) -> dict[str, Any]:
    """Evaluates all mandatory Phase 2 exit checks fail-closed."""
    checks: list[dict[str, Any]] = []
    blocking_failures: list[str] = []

    def _rec(name: str, ok: bool, detail: str) -> None:
        checks.append({"check": name, "passed": bool(ok), "detail": detail})
        if not ok:
            blocking_failures.append(f"{name}: {detail}")

    if not phase2_evidence_path.exists():
        _rec("evidence_file_present", False, f"Missing {phase2_evidence_path}")
        return {
            "passed": False,
            "verdict": "FAIL",
            "checks_passed": 0,
            "checks_total": len(checks),
            "checks": checks,
            "blocking_failures": blocking_failures,
        }

    try:
        ev = json.loads(phase2_evidence_path.read_text(encoding="utf-8"))
    except Exception as exc:
        _rec("evidence_json_valid", False, f"Invalid JSON: {exc}")
        return {
            "passed": False,
            "verdict": "FAIL",
            "checks_passed": 0,
            "checks_total": len(checks),
            "checks": checks,
            "blocking_failures": blocking_failures,
        }

    if not isinstance(ev, dict):
        _rec("evidence_json_object", False, "Evidence root must be a JSON object")
        return {
            "passed": False,
            "verdict": "FAIL",
            "checks_passed": 0,
            "checks_total": len(checks),
            "checks": checks,
            "blocking_failures": blocking_failures,
        }

    meta = ev.get("evidence_metadata") if isinstance(ev.get("evidence_metadata"), dict) else {}

    # 1. Candidate commit, tree, and source fingerprints
    cand_sha = meta.get("candidate_execution_commit")
    cand_tree = meta.get("candidate_git_tree_sha")
    rec_exec_fp = meta.get("execution_source_fingerprint")
    rec_exec_cnt = meta.get("execution_file_count")
    rec_prod_fp = meta.get("production_module_fingerprint")

    _rec(
        "candidate_commit_sha_format",
        _is_sha40(cand_sha) and _is_sha40(cand_tree),
        f"candidate={cand_sha}, tree={cand_tree}",
    )

    live_exec = compute_phase2_execution_fingerprint(repo_root, "HEAD")
    cand_exec = compute_phase2_execution_fingerprint(repo_root, cand_sha) if _is_sha40(cand_sha) else {"ok": False, "error": "invalid sha"}
    exec_ok = (
        live_exec.get("ok")
        and cand_exec.get("ok")
        and _is_sha64(rec_exec_fp)
        and live_exec["execution_source_fingerprint"] == rec_exec_fp
        and cand_exec["execution_source_fingerprint"] == rec_exec_fp
        and live_exec["execution_file_count"] == rec_exec_cnt
    )
    _rec(
        "execution_source_fingerprint_match",
        bool(exec_ok),
        f"recorded={rec_exec_fp} ({rec_exec_cnt}) vs head={live_exec.get('execution_source_fingerprint')} ({live_exec.get('execution_file_count')})",
    )

    prod_fp = compute_phase2_production_fingerprint(repo_root)
    _rec(
        "production_module_fingerprint_match",
        bool(prod_fp.get("ok") and _is_sha64(rec_prod_fp) and prod_fp["production_module_fingerprint"] == rec_prod_fp),
        f"recorded={rec_prod_fp} vs disk={prod_fp.get('production_module_fingerprint')}",
    )

    # 2. Upstream binding, wheel, and environment
    env_b = ev.get("environment_and_binding") if isinstance(ev.get("environment_and_binding"), dict) else {}
    _rec(
        "upstream_binding_and_wheel_pinned",
        (
            meta.get("pinned_upstream_commit") == EXPECTED_TV_RS_COMMIT
            and env_b.get("tradingview_rs") == EXPECTED_TV_RS_VERSION
            and env_b.get("polars_installed") is False
            and meta.get("wheel_filename") == EXPECTED_WHEEL_FILENAME
            and meta.get("wheel_sha256") == EXPECTED_WHEEL_SHA256
        ),
        f"tv_rs={env_b.get('tradingview_rs')}, polars={env_b.get('polars_installed')}, pin={meta.get('pinned_upstream_commit')}",
    )

    # 3. Phase 2A D-01 gate
    p2a = ev.get("phase_2a_d01_gate") if isinstance(ev.get("phase_2a_d01_gate"), dict) else {}
    _rec(
        "phase_2a_d01_gate_passed",
        (
            p2a.get("d01_commit_sha") == EXPECTED_D01_COMMIT
            and p2a.get("passed") is True
            and p2a.get("checks_passed") == 27
            and p2a.get("checks_total") == 27
            and p2a.get("exit_code") == 0
        ),
        f"commit={p2a.get('d01_commit_sha')}, {p2a.get('checks_passed')}/{p2a.get('checks_total')}",
    )

    # 4. Offline test suites (Phase 0, Phase 1, Phase 2)
    off = ev.get("offline_verification") if isinstance(ev.get("offline_verification"), dict) else {}
    ok0, d0 = _check_unittest_block(off.get("phase0_offline_contracts"), label="phase0", min_passed=68)
    _rec("phase0_offline_suite", ok0, d0)
    ok1, d1 = _check_unittest_block(off.get("phase1_offline_contracts"), label="phase1", min_passed=47)
    _rec("phase1_offline_suite", ok1, d1)
    ok2, d2 = _check_unittest_block(
        off.get("phase2_offline_contracts"),
        label="phase2",
        min_passed=10,
        required_ids=MANDATORY_PHASE2_ANCHOR_TEST_IDS,
    )
    _rec("phase2_offline_suite_and_anchors", ok2, d2)

    # 5. Dual Baseline A (313/313 + 4 exact AUCs in both venvs)
    ba = ev.get("baseline_a_dual_venv") if isinstance(ev.get("baseline_a_dual_venv"), dict) else {}
    for env_key in ("legacy_venv", "migration_venv"):
        b_item = ba.get(env_key) if isinstance(ba.get(env_key), dict) else {}
        aucs = b_item.get("roc_aucs") if isinstance(b_item.get("roc_aucs"), dict) else {}
        aucs_ok = all(
            k in aucs and _is_finite_num(aucs[k]) and abs(float(aucs[k]) - exp) <= 1e-12
            for k, exp in EXPECTED_BASELINE_A_AUC.items()
        )
        ok_ba = (
            b_item.get("exit_code") == 0
            and b_item.get("total_checks") == 313
            and b_item.get("mismatches") == 0
            and aucs_ok
        )
        _rec(
            f"baseline_a_{env_key}",
            ok_ba,
            f"checks={b_item.get('total_checks')}, mismatches={b_item.get('mismatches')}, aucs_ok={aucs_ok}",
        )

    # 6. Baseline B fixture + deterministic reproduction
    bb = ev.get("baseline_b_tradingview_daily") if isinstance(ev.get("baseline_b_tradingview_daily"), dict) else {}
    bb_path = repo_root / "tests" / "fixtures" / "tv_daily_baseline_b.json"
    bb_ok = (
        bb_path.exists()
        and bb.get("canonical_symbol") == "AMEX:SPY"
        and bb.get("split_policy") == "legacy_v1_phase2_pre_purged_v2"
        and bb.get("coverage_decision") == "PROCEED"
        and isinstance(bb.get("row_count"), int)
        and bb.get("row_count", 0) >= 1200
        and _is_sha64(bb.get("content_sha256"))
        and bb.get("offline_reproduction_passed") is True
    )
    _rec(
        "baseline_b_tv_daily_verified",
        bb_ok,
        f"symbol={bb.get('canonical_symbol')}, rows={bb.get('row_count')}, cov={bb.get('coverage_decision')}, policy={bb.get('split_policy')}",
    )

    # 7. Frozen-v3 vs candidate regression matrix
    reg = ev.get("regression_comparison") if isinstance(ev.get("regression_comparison"), dict) else {}
    _rec(
        "regression_no_new_regressions",
        (
            reg.get("frozen_v3_commit") == EXPECTED_FROZEN_V3_COMMIT
            and reg.get("candidate_commit") == cand_sha
            and reg.get("has_new_regression") is False
            and reg.get("frozen_v3_ws_a_passed") == 135
            and reg.get("frozen_v3_ws_b_passed") == 136
            and isinstance(reg.get("candidate_ws_a_passed"), int)
            and reg.get("candidate_ws_a_passed", 0) >= 135
            and isinstance(reg.get("candidate_ws_b_passed"), int)
            and reg.get("candidate_ws_b_passed", 0) >= 136
            and reg.get("candidate_e2e_ws_a_passed") == 89
            and reg.get("candidate_e2e_ws_b_passed") == 89
        ),
        f"has_new_regression={reg.get('has_new_regression')}, cand_ws_a={reg.get('candidate_ws_a_passed')}, cand_ws_b={reg.get('candidate_ws_b_passed')}",
    )

    # 8. Frontend production build
    fe = ev.get("frontend_build") if isinstance(ev.get("frontend_build"), dict) else {}
    _rec(
        "frontend_tsc_and_vite_build",
        fe.get("tsc_exit_code") == 0 and fe.get("vite_build_exit_code") == 0,
        f"tsc_exit={fe.get('tsc_exit_code')}, build_exit={fe.get('vite_build_exit_code')}",
    )

    # 9. Isolated Playwright browser smoke test
    br = ev.get("browser_smoke_test") if isinstance(ev.get("browser_smoke_test"), dict) else {}
    required_br_scenarios = {
        "health_ok",
        "symbol_search_autocomplete",
        "backtest_and_provenance",
        "history_replay_snapshot",
        "history_rerun_latest",
        "missing_snapshot_error",
        "legacy_unknown_explicit_dataset_prompt",
    }
    br_scen = set(br.get("scenarios_passed") or [])
    _rec(
        "isolated_browser_smoke_test",
        br.get("passed") is True and required_br_scenarios.issubset(br_scen),
        f"passed={br.get('passed')}, missing={sorted(required_br_scenarios - br_scen)}",
    )

    # 10. Live integration verification
    li = ev.get("live_integration") if isinstance(ev.get("live_integration"), dict) else {}
    ok_live, d_live = _check_unittest_block(
        li.get("unittest_live_tv_integration"),
        label="live_tv",
        min_passed=7,
    )
    _rec("live_tv_integration_7_of_7", ok_live and li.get("live_verification_commit") == cand_sha, d_live)

    # 11. Protected 11 files verified LIVE against Phase 0 immutable inventory
    p0_path = phase0_evidence_path or (repo_root / "docs" / "tradingview-rs" / "phase-0-evidence.json")
    prot_ok = False
    prot_detail = "phase-0-evidence.json missing"
    if p0_path.exists():
        p0_data = json.loads(p0_path.read_text(encoding="utf-8"))
        prot_ref = p0_data.get("protected_files_pre_phase0") or {}
        mismatches = []
        for rel, info in prot_ref.items():
            fp = repo_root / rel
            if not fp.exists():
                mismatches.append(f"{rel}:missing")
                continue
            actual = _sha256_bytes(fp.read_bytes())
            if actual != info["sha256"]:
                mismatches.append(f"{rel}:sha_mismatch")
        prot_ok = len(prot_ref) == 11 and not mismatches and ev.get("protected_files_all_identical") is True
        prot_detail = f"checked={len(prot_ref)}, mismatches={mismatches}"
    _rec("protected_files_11_unchanged", prot_ok, prot_detail)

    # 12. Upstream repo unchanged
    up = ev.get("upstream_repo_verification") if isinstance(ev.get("upstream_repo_verification"), dict) else {}
    _rec(
        "upstream_repo_read_only_clean",
        (
            up.get("commit") == EXPECTED_TV_RS_COMMIT
            and up.get("branch") == "main"
            and up.get("clean") is True
        ),
        f"commit={up.get('commit')}, branch={up.get('branch')}, clean={up.get('clean')}",
    )

    # 13. Phase 3 strictly not started
    _rec("phase_3_not_started", ev.get("phase3_started") is False, f"phase3_started={ev.get('phase3_started')!r}")

    passed_n = sum(1 for c in checks if c["passed"])
    total_n = len(checks)
    all_ok = passed_n == total_n and not blocking_failures
    return {
        "passed": all_ok,
        "verdict": "PASS" if all_ok else "FAIL",
        "checks_passed": passed_n,
        "checks_total": total_n,
        "checks": checks,
        "blocking_failures": blocking_failures,
    }
