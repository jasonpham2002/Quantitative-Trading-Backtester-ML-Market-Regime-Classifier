#!/usr/bin/env python3
"""Hardened fail-closed Phase 2 readiness evaluator (P2-06).

Reuses Phase 0/1 readiness helpers (including R-02A outcome & per-file identity
reconciliation and P2-01 explicit accepted post-migration DB integrity validation).

Excludes ONLY the two Phase 2 self-referential documentation/evidence artifacts:
  - docs/tradingview-rs/phase-2-evidence.json
  - docs/tradingview-rs/phase-2-verification-report.md
"""

from __future__ import annotations

import hashlib
import json
import math
from pathlib import Path
import subprocess
import sys
from typing import Any

SCRIPTS_DIR = Path(__file__).resolve().parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import phase0_readiness  # noqa: E402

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

ALLOWED_UNTRACKED_BACKUP_FILES: frozenset[str] = frozenset(
    {
        "data/runs.db.pre_v1.20261222T071633978371Z.bak",
        "data/runs.db.pre_v1.20261222T071633978371Z.bak-wal",
        "data/runs.db.pre_v1.20261222T071633978371Z.bak-shm",
        "data/locks/db_migration.lock",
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

REQUIRED_PHASE0_FILES: tuple[str, ...] = (
    "test_tv_contract.py",
    "test_legacy_regression_baselines.py",
    "test_runner_safety.py",
    "test_streaming_failure_paths.py",
)
REQUIRED_PHASE1_FILES: tuple[str, ...] = (
    "test_tv_provider_and_cache.py",
    "test_phase1_hardening.py",
)
REQUIRED_PHASE2_FILES: tuple[str, ...] = (
    "test_phase2_daily_migration.py",
    "test_phase2_hardening.py",
)
REQUIRED_LIVE_FILES: tuple[str, ...] = ("test_live_tv_integration.py",)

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
        "tests.test_phase2_daily_migration.TestPhase2BaselinesCliAndNotebook.test_notebook_chapter1_cells_execute_in_isolation",
    }
)

REQUIRED_BROWSER_SCENARIOS: frozenset[str] = frozenset(
    {
        "health_ok",
        "cold_cache_tv_default",
        "warm_cache_tv_default",
        "provider_unavailable_no_legacy_fallback",
        "explicit_offline_cache_only_miss",
        "symbol_search_autocomplete",
        "backtest_and_provenance",
        "history_replay_snapshot",
        "history_rerun_latest",
        "missing_snapshot_error",
        "legacy_unknown_explicit_dataset_prompt",
        "legacy_unknown_load_no_silent_execution",
        "replay_pin_cleared_on_config_change",
        "explicit_legacy_spy_5y_and_csv_routing",
        "return_from_legacy_to_tradingview",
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


def _git_cmd(repo_root: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", "-C", str(repo_root), *args],
        capture_output=True,
        text=True,
        check=False,
    )


def compute_phase2_execution_fingerprint(repo_root: Path, git_ref: str = "HEAD") -> dict[str, Any]:
    """Computes deterministic SHA-256 + sorted inventory over all tracked files in ``git_ref`` excluding Phase 2 docs."""
    proc = _git_cmd(repo_root, "ls-tree", "-r", "--full-tree", git_ref)
    if proc.returncode != 0:
        return {"ok": False, "error": f"git ls-tree failed for {git_ref}: {proc.stderr.strip()}"}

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
        "execution_file_inventory": [rel for rel, _ in entries],
        "excluded_self_referential_docs": sorted(PHASE2_SELF_REFERENTIAL_EXCLUSIONS),
    }


def compute_phase2_production_fingerprint(repo_root: Path) -> dict[str, Any]:
    """Computes deterministic SHA-256 and per-file hashes over the 13 Phase 2 production modules on disk."""
    digest = hashlib.sha256()
    missing: list[str] = []
    file_hashes: dict[str, str] = {}
    for rel in sorted(PHASE2_PRODUCTION_MODULES):
        fp = repo_root / rel
        if not fp.exists() or not fp.is_file():
            missing.append(rel)
            continue
        h = _sha256_bytes(fp.read_bytes())
        file_hashes[rel] = h
        digest.update(f"{rel}\0{h}\n".encode("utf-8"))
    if missing:
        return {"ok": False, "error": f"Missing Phase 2 production modules: {missing}"}
    return {
        "ok": True,
        "production_module_fingerprint": digest.hexdigest(),
        "production_module_count": len(PHASE2_PRODUCTION_MODULES),
        "production_modules": sorted(PHASE2_PRODUCTION_MODULES),
        "production_module_hashes": file_hashes,
    }


def _reconcile_suite_strict(
    block: Any,
    *,
    label: str,
    required_files: tuple[str, ...],
    min_passed: int,
    required_anchor_ids: frozenset[str] = frozenset(),
) -> tuple[bool, str]:
    """Full R-02A style outcome partition + per-file test identity reconciliation."""
    if not isinstance(block, dict):
        return False, f"{label}: missing or non-dict summary"
    if block.get("status") != "passed" or block.get("exit_code") != 0:
        return False, f"{label}: status={block.get('status')!r}, exit_code={block.get('exit_code')!r}"
    inner = block.get("summary") if isinstance(block.get("summary"), dict) else block
    ok_r, probs, _ids_out = phase0_readiness._reconcile_unit_summary(
        inner,
        block.get("status"),
        label=label,
        min_files=required_files,
        min_discovered=min_passed,
        allow_failures=False,
    )
    if not ok_r:
        return False, "; ".join(probs[:4])
    if inner.get("skipped", 0) != 0:
        return False, f"{label}: skipped={inner.get('skipped')} != 0"
    if required_anchor_ids:
        passed_ids = set(inner.get("passed_test_ids") or [])
        missing_anch = sorted(required_anchor_ids - passed_ids)
        if missing_anch:
            return False, f"{label}: missing mandatory anchor test IDs: {missing_anch[:3]}"
    return True, f"{label}: {inner.get('passed')}/{inner.get('executed')} passed (reconciled)"


def _recompute_baseline_b_content_sha(bars_utc: list[dict[str, Any]]) -> str:
    import datetime as _dt
    from zoneinfo import ZoneInfo

    ny = ZoneInfo("America/New_York")
    payload = []
    for b in bars_utc:
        d_s = _dt.datetime.fromtimestamp(b["timestamp"], tz=_dt.timezone.utc).astimezone(ny).strftime("%Y-%m-%d")
        payload.append(
            {
                "date": d_s,
                "Open": round(float(b["open"]), 10),
                "High": round(float(b["high"]), 10),
                "Low": round(float(b["low"]), 10),
                "Close": round(float(b["close"]), 10),
                "Volume": None if b.get("volume") is None else float(b["volume"]),
            }
        )
    return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()


def evaluate_phase2_readiness(
    *,
    phase2_evidence_path: Path,
    repo_root: Path,
    phase0_evidence_path: Path | None = None,
    db_integrity_reference_path: Path | None = None,
) -> dict[str, Any]:
    """Evaluates all mandatory Phase 2 exit checks fail-closed (P2-06)."""
    checks: list[dict[str, Any]] = []
    blocking_failures: list[str] = []

    def _rec(name: str, ok: bool, detail: str) -> None:
        checks.append({"check": name, "passed": bool(ok), "detail": detail})
        if not ok:
            blocking_failures.append(f"{name}: {detail}")

    if not phase2_evidence_path.exists():
        _rec("evidence_file_present", False, f"Missing {phase2_evidence_path}")
        return {"passed": False, "verdict": "FAIL", "checks_passed": 0, "checks_total": len(checks), "checks": checks, "blocking_failures": blocking_failures}
    try:
        ev = json.loads(phase2_evidence_path.read_text(encoding="utf-8"))
    except Exception as exc:
        _rec("evidence_json_valid", False, f"Invalid JSON: {exc}")
        return {"passed": False, "verdict": "FAIL", "checks_passed": 0, "checks_total": len(checks), "checks": checks, "blocking_failures": blocking_failures}
    if not isinstance(ev, dict):
        _rec("evidence_json_object", False, "Evidence root must be a JSON object")
        return {"passed": False, "verdict": "FAIL", "checks_passed": 0, "checks_total": len(checks), "checks": checks, "blocking_failures": blocking_failures}

    meta = ev.get("evidence_metadata") if isinstance(ev.get("evidence_metadata"), dict) else {}
    cand_sha = meta.get("candidate_execution_commit")
    cand_tree = meta.get("candidate_git_tree_sha")
    rec_exec_fp = meta.get("execution_source_fingerprint")
    rec_exec_cnt = meta.get("execution_file_count")
    rec_exec_inv = meta.get("execution_file_inventory")
    rec_prod_fp = meta.get("production_module_fingerprint")
    rec_prod_hashes = meta.get("production_module_hashes")

    # 1. Exact Git commit existence, exact tree SHA, and required ancestry
    git_probs: list[str] = []
    if not (_is_sha40(cand_sha) and _is_sha40(cand_tree)):
        git_probs.append(f"invalid SHA format cand={cand_sha!r} tree={cand_tree!r}")
    else:
        cat_p = _git_cmd(repo_root, "cat-file", "-e", f"{cand_sha}^{{commit}}")
        if cat_p.returncode != 0:
            git_probs.append(f"candidate commit does not exist in git: {cand_sha}")
        else:
            actual_tree = _git_cmd(repo_root, "rev-parse", f"{cand_sha}^{{tree}}").stdout.strip()
            if actual_tree != cand_tree:
                git_probs.append(f"candidate tree mismatch: recorded={cand_tree} actual={actual_tree}")
            for anc_label, anc_sha in (("frozen_v3", EXPECTED_FROZEN_V3_COMMIT), ("d01", EXPECTED_D01_COMMIT)):
                anc_p = _git_cmd(repo_root, "merge-base", "--is-ancestor", anc_sha, cand_sha)
                if anc_p.returncode != 0:
                    git_probs.append(f"ancestry missing: {anc_label} ({anc_sha}) not ancestor of {cand_sha}")
            head_anc = _git_cmd(repo_root, "merge-base", "--is-ancestor", cand_sha, "HEAD")
            if head_anc.returncode != 0:
                git_probs.append(f"candidate {cand_sha} is not an ancestor of HEAD")
    _rec("candidate_commit_tree_and_ancestry", not git_probs, "ok" if not git_probs else "; ".join(git_probs))

    # 2. Execution source fingerprint + exact inventory + working tree cleanliness
    live_exec = compute_phase2_execution_fingerprint(repo_root, "HEAD")
    cand_exec = compute_phase2_execution_fingerprint(repo_root, cand_sha) if _is_sha40(cand_sha) else {"ok": False, "error": "invalid sha"}
    exec_probs: list[str] = []
    if not live_exec.get("ok"):
        exec_probs.append(str(live_exec.get("error")))
    if not cand_exec.get("ok"):
        exec_probs.append(str(cand_exec.get("error")))
    if not _is_sha64(rec_exec_fp):
        exec_probs.append(f"invalid execution_source_fingerprint: {rec_exec_fp!r}")
    if live_exec.get("ok") and cand_exec.get("ok"):
        if live_exec["execution_source_fingerprint"] != rec_exec_fp:
            exec_probs.append("HEAD execution fingerprint != recorded")
        if cand_exec["execution_source_fingerprint"] != rec_exec_fp:
            exec_probs.append("candidate execution fingerprint != recorded")
        if live_exec["execution_file_count"] != rec_exec_cnt or cand_exec["execution_file_count"] != rec_exec_cnt:
            exec_probs.append(f"execution file count mismatch: recorded={rec_exec_cnt} head={live_exec['execution_file_count']}")
        if not isinstance(rec_exec_inv, list) or sorted(rec_exec_inv) != live_exec["execution_file_inventory"] or len(rec_exec_inv) != len(set(rec_exec_inv)):
            exec_probs.append("execution_file_inventory mismatch or duplicates")
        if "docs/tradingview-rs/phase-2-db-integrity-reference.json" not in live_exec["execution_file_inventory"]:
            exec_probs.append("phase-2-db-integrity-reference.json missing from execution inventory")
    # Check working-tree cleanliness allowing ONLY the known retained backup files
    st_p = _git_cmd(repo_root, "status", "--porcelain=v1", "-z")
    dirty_unexpected: list[str] = []
    if st_p.returncode == 0:
        for entry in st_p.stdout.split("\0"):
            if not entry:
                continue
            code = entry[:2]
            rel_p = entry[3:]
            if code == "??" and rel_p in ALLOWED_UNTRACKED_BACKUP_FILES:
                continue
            if rel_p in PHASE2_SELF_REFERENTIAL_EXCLUSIONS:
                dirty_unexpected.append(f"uncommitted_doc:{rel_p}")
                continue
            dirty_unexpected.append(f"{code}:{rel_p}")
    if dirty_unexpected:
        exec_probs.append(f"unexpected working tree changes: {dirty_unexpected[:5]}")
    _rec("execution_source_fingerprint_and_inventory", not exec_probs, "ok" if not exec_probs else "; ".join(exec_probs))

    # 3. Production module fingerprint & per-file hashes
    prod_fp = compute_phase2_production_fingerprint(repo_root)
    prod_probs: list[str] = []
    if not prod_fp.get("ok"):
        prod_probs.append(str(prod_fp.get("error")))
    else:
        if not _is_sha64(rec_prod_fp) or prod_fp["production_module_fingerprint"] != rec_prod_fp:
            prod_probs.append(f"fingerprint mismatch: recorded={rec_prod_fp} disk={prod_fp['production_module_fingerprint']}")
        if not isinstance(rec_prod_hashes, dict) or rec_prod_hashes != prod_fp["production_module_hashes"]:
            prod_probs.append("production_module_hashes mismatch vs disk")
    _rec("production_module_fingerprint_match", not prod_probs, "ok" if not prod_probs else "; ".join(prod_probs))

    # 4. Upstream binding, wheel & environment
    env_b = ev.get("environment_and_binding") if isinstance(ev.get("environment_and_binding"), dict) else {}
    wp = repo_root / "docs" / "tradingview-rs" / "approved_wheels.json"
    wheel_manifest_ok = False
    if wp.is_file():
        try:
            w_obj = json.loads(wp.read_text(encoding="utf-8"))
            wheel_manifest_ok = any(
                isinstance(b, dict)
                and b.get("wheel_filename") == EXPECTED_WHEEL_FILENAME
                and b.get("wheel_sha256") == EXPECTED_WHEEL_SHA256
                and b.get("source_commit") == EXPECTED_TV_RS_COMMIT
                for b in (w_obj.get("approved_builds") or [])
            )
        except Exception:
            wheel_manifest_ok = False
    _rec(
        "upstream_binding_and_wheel_pinned",
        (
            meta.get("pinned_upstream_commit") == EXPECTED_TV_RS_COMMIT
            and env_b.get("tradingview_rs") == EXPECTED_TV_RS_VERSION
            and env_b.get("polars_installed") is False
            and meta.get("wheel_filename") == EXPECTED_WHEEL_FILENAME
            and meta.get("wheel_sha256") == EXPECTED_WHEEL_SHA256
            and wheel_manifest_ok
        ),
        f"tv_rs={env_b.get('tradingview_rs')}, polars={env_b.get('polars_installed')}, manifest_ok={wheel_manifest_ok}",
    )

    # 5. Phase 2A D-01 gate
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

    # 6. Strict R-02A offline suites reconciliation
    off = ev.get("offline_verification") if isinstance(ev.get("offline_verification"), dict) else {}
    ok0, d0 = _reconcile_suite_strict(off.get("phase0_offline_contracts"), label="phase0", required_files=REQUIRED_PHASE0_FILES, min_passed=68)
    _rec("phase0_offline_suite", ok0, d0)
    ok1, d1 = _reconcile_suite_strict(off.get("phase1_offline_contracts"), label="phase1", required_files=REQUIRED_PHASE1_FILES, min_passed=47)
    _rec("phase1_offline_suite", ok1, d1)
    ok2, d2 = _reconcile_suite_strict(
        off.get("phase2_offline_contracts"),
        label="phase2",
        required_files=REQUIRED_PHASE2_FILES,
        min_passed=20,
        required_anchor_ids=MANDATORY_PHASE2_ANCHOR_TEST_IDS,
    )
    _rec("phase2_offline_suite_and_anchors", ok2, d2)

    # 7. Dual Baseline A (313/313 + 4 exact AUCs in both venvs)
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
        _rec(f"baseline_a_{env_key}", ok_ba, f"checks={b_item.get('total_checks')}, mismatches={b_item.get('mismatches')}, aucs_ok={aucs_ok}")

    # 8. Baseline B direct fixture validation (SHA, content_sha256, 1254 rows, ALL 37 frozen values!)
    bb = ev.get("baseline_b_tradingview_daily") if isinstance(ev.get("baseline_b_tradingview_daily"), dict) else {}
    bb_path = repo_root / "tests" / "fixtures" / "tv_daily_baseline_b.json"
    bb_probs: list[str] = []
    if not bb_path.is_file():
        bb_probs.append("tv_daily_baseline_b.json missing")
    else:
        raw_bb = bb_path.read_bytes()
        disk_bb_sha = _sha256_bytes(raw_bb)
        if bb.get("fixture_file_sha256") != disk_bb_sha:
            bb_probs.append(f"fixture_file_sha256 mismatch: rec={bb.get('fixture_file_sha256')} disk={disk_bb_sha}")
        fix_obj = json.loads(raw_bb.decode("utf-8"))
        bars = fix_obj.get("bars_utc") or []
        if len(bars) != 1254 or bb.get("row_count") != 1254:
            bb_probs.append(f"row_count mismatch: bars={len(bars)} rec={bb.get('row_count')}")
        recomputed_content = _recompute_baseline_b_content_sha(bars)
        exp_content = fix_obj["returned_summary"]["content_sha256"]
        if bb.get("content_sha256") != exp_content or recomputed_content != exp_content:
            bb_probs.append(f"content_sha256 mismatch: rec={bb.get('content_sha256')} disk={exp_content} recomputed={recomputed_content}")
        if bb.get("snapshot_sha256") != fix_obj["returned_summary"]["snapshot_sha256"]:
            bb_probs.append("snapshot_sha256 mismatch vs fixture")
        if bb.get("replay_manifest_id") != fix_obj["returned_summary"]["replay_manifest_id"]:
            bb_probs.append("replay_manifest_id mismatch vs fixture")
        if bb.get("canonical_symbol") != "AMEX:SPY" or fix_obj["returned_summary"]["canonical_symbol"] != "AMEX:SPY":
            bb_probs.append("canonical_symbol != AMEX:SPY")
        if bb.get("split_policy") != "legacy_v1_phase2_pre_purged_v2" or fix_obj.get("split_policy") != "legacy_v1_phase2_pre_purged_v2":
            bb_probs.append("split_policy mismatch")
        if bb.get("coverage_decision") != "PROCEED" or fix_obj["returned_summary"]["coverage_decision"] != "PROCEED":
            bb_probs.append("coverage_decision != PROCEED")
        if bb.get("expected_strategies") != fix_obj.get("expected_strategies"):
            bb_probs.append("expected_strategies altered vs fixture")
        if bb.get("expected_ml_logreg") != fix_obj.get("expected_ml_logreg"):
            bb_probs.append("expected_ml_logreg altered vs fixture")
        if bb.get("offline_reproduction_passed") is not True or bb.get("values_verified_count") != 37:
            bb_probs.append(f"values_verified_count={bb.get('values_verified_count')!r} (expected 37)")
    _rec("baseline_b_tv_daily_verified", not bb_probs, "ok (37/37 values & fixture SHA verified)" if not bb_probs else "; ".join(bb_probs[:4]))

    # 9. Independently derived regression comparison
    reg = ev.get("regression_comparison") if isinstance(ev.get("regression_comparison"), dict) else {}
    reg_probs: list[str] = []
    if reg.get("frozen_v3_commit") != EXPECTED_FROZEN_V3_COMMIT:
        reg_probs.append("frozen_v3_commit mismatch")
    if reg.get("candidate_commit") != cand_sha:
        reg_probs.append(f"candidate_commit mismatch: {reg.get('candidate_commit')!r} != {cand_sha!r}")
    if reg.get("has_new_regression") is not False:
        reg_probs.append(f"has_new_regression={reg.get('has_new_regression')!r}")
    v3_ws = reg.get("frozen_v3_isolated_workspaces")
    cand_ws = reg.get("candidate_isolated_workspaces")
    if not (isinstance(v3_ws, dict) and isinstance(cand_ws, dict)):
        reg_probs.append("missing full embedded isolated_workspaces for independent regression derivation")
    else:
        import run_all_tests
        d_v3 = run_all_tests.classify_regression_delta(v3_ws)
        d_cand = run_all_tests.classify_regression_delta(cand_ws)
        if d_v3["has_new_regression"] is not False:
            reg_probs.append(f"derived frozen_v3 has_new_regression=True: {d_v3['new_regressions'][:2]}")
        if d_cand["has_new_regression"] is not False:
            reg_probs.append(f"derived candidate has_new_regression=True: {d_cand['new_regressions'][:2]}")
        if reg.get("candidate_regression_delta") != d_cand:
            reg_probs.append("recorded candidate_regression_delta contradicts independently derived delta")
        for ws_k, exp_min in (("workspace_A", 137), ("workspace_B", 137)):
            sm = ((cand_ws.get(ws_k) or {}).get("existing_unit_and_api") or {}).get("summary") or {}
            if sm.get("passed", 0) < exp_min or sm.get("failed", 1) != 0 or sm.get("errors", 1) != 0:
                reg_probs.append(f"candidate {ws_k} unit mismatch: {sm.get('passed')}/{sm.get('executed')}")
            e2e = ((cand_ws.get(ws_k) or {}).get("e2e_4tier") or {}).get("summary") or {}
            if e2e.get("passed") != 89 or e2e.get("failed", 1) != 0:
                reg_probs.append(f"candidate {ws_k} e2e mismatch: {e2e.get('passed')}")
    _rec("regression_no_new_regressions", not reg_probs, "ok (independently derived)" if not reg_probs else "; ".join(reg_probs[:4]))

    # 10. Frontend production build
    fe = ev.get("frontend_build") if isinstance(ev.get("frontend_build"), dict) else {}
    _rec(
        "frontend_tsc_and_vite_build",
        fe.get("tsc_exit_code") == 0 and fe.get("vite_build_exit_code") == 0 and bool(fe.get("command")),
        f"tsc_exit={fe.get('tsc_exit_code')}, build_exit={fe.get('vite_build_exit_code')}",
    )

    # 11. Structured 15-scenario browser smoke validation
    br = ev.get("browser_smoke_test") if isinstance(ev.get("browser_smoke_test"), dict) else {}
    br_probs: list[str] = []
    if br.get("passed") is not True:
        br_probs.append(f"passed={br.get('passed')!r}")
    if br.get("candidate_commit") != cand_sha:
        br_probs.append(f"candidate_commit={br.get('candidate_commit')!r} != {cand_sha!r}")
    if br.get("page_errors"):
        br_probs.append(f"page_errors={br.get('page_errors')[:2]}")
    sc_list = br.get("scenarios_passed")
    sc_map = br.get("scenarios")
    if not isinstance(sc_list, list) or len(sc_list) != len(set(sc_list)):
        br_probs.append("scenarios_passed missing or contains duplicates")
    elif not isinstance(sc_map, dict):
        br_probs.append("scenarios detail map missing")
    else:
        missing_sc = sorted(REQUIRED_BROWSER_SCENARIOS - set(sc_list))
        if missing_sc:
            br_probs.append(f"missing browser scenarios: {missing_sc[:4]}")
        for sname in REQUIRED_BROWSER_SCENARIOS:
            entry = sc_map.get(sname)
            if not isinstance(entry, dict) or entry.get("passed") is not True:
                br_probs.append(f"scenario {sname} missing or not passed in detail map")
    _rec("isolated_browser_smoke_test", not br_probs, "ok (15/15 scenarios, 0 page errors)" if not br_probs else "; ".join(br_probs[:4]))

    # 12. Strict live integration reconciliation + bounded live smoke
    li = ev.get("live_integration") if isinstance(ev.get("live_integration"), dict) else {}
    li_ok, li_det = _reconcile_suite_strict(
        li.get("unittest_live_tv_integration"),
        label="live_tv",
        required_files=REQUIRED_LIVE_FILES,
        min_passed=7,
    )
    bsm = li.get("bounded_live_engine_smoke") if isinstance(li.get("bounded_live_engine_smoke"), dict) else {}
    bsm_ok = (
        bsm.get("passed") is True
        and bsm.get("commit") == cand_sha
        and bsm.get("backtest_resolved_symbol") == "AMEX:SPY"
        and bsm.get("backtest_provider") == "tradingview"
        and _is_sha64(bsm.get("backtest_snapshot_sha256"))
        and _is_sha64(bsm.get("backtest_replay_manifest_id"))
        and bsm.get("offline_replay_matched") is True
    )
    _rec(
        "live_tv_integration_7_of_7",
        li_ok and li.get("live_verification_commit") == cand_sha and bsm_ok,
        f"{li_det}; commit_match={li.get('live_verification_commit') == cand_sha}; bounded_smoke={bsm_ok}",
    )

    # 13. Protected files (strict P2-01 explicit accepted post-migration DB integrity context)
    p0_path = phase0_evidence_path or (repo_root / "docs" / "tradingview-rs" / "phase-0-evidence.json")
    prot_probs: list[str] = []
    if not p0_path.exists():
        prot_probs.append("phase-0-evidence.json missing")
    else:
        p0_data = json.loads(p0_path.read_text(encoding="utf-8"))
        prot_ref = p0_data.get("protected_files_pre_phase0") or {}
        if db_integrity_reference_path is not None:
            ok_db, db_probs, _ = phase0_readiness.validate_accepted_db_integrity_reference(
                db_integrity_reference_path, prot_ref, repo_root
            )
            if not ok_db:
                prot_probs.extend(db_probs)
            if ev.get("accepted_db_integrity_verified") is not True:
                prot_probs.append("evidence.accepted_db_integrity_verified != True")
            if ev.get("db_integrity_reference_path") != "docs/tradingview-rs/phase-2-db-integrity-reference.json":
                prot_probs.append(f"unexpected db_integrity_reference_path: {ev.get('db_integrity_reference_path')!r}")
        else:
            for rel, info in sorted(prot_ref.items()):
                fp = repo_root / rel
                if not fp.exists():
                    prot_probs.append(f"{rel}:missing")
                    continue
                if _sha256_bytes(fp.read_bytes()) != info["sha256"]:
                    prot_probs.append(f"{rel}:sha_mismatch")
            if ev.get("protected_files_all_identical") is not True:
                prot_probs.append("protected_files_all_identical != True")
    _rec(
        "protected_files_11_unchanged",
        not prot_probs,
        (
            "ok (explicit accepted DB integrity ref: 8 untouched + 3 accepted DB + 3 backups)"
            if (not prot_probs and db_integrity_reference_path is not None)
            else ("ok (11/11 Phase 0 identical)" if not prot_probs else "; ".join(prot_probs[:4]))
        ),
    )

    # 14. Upstream repo unchanged
    up = ev.get("upstream_repo_verification") if isinstance(ev.get("upstream_repo_verification"), dict) else {}
    _rec(
        "upstream_repo_read_only_clean",
        up.get("commit") == EXPECTED_TV_RS_COMMIT and up.get("branch") == "main" and up.get("clean") is True,
        f"commit={up.get('commit')}, branch={up.get('branch')}, clean={up.get('clean')}",
    )

    # 15. Phase 3 strictly not started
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
