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
        "tests.test_phase2_daily_migration.TestPhase2BaselinesCliAndNotebook.test_notebook_chapter6_workflows_legacy_and_tradingview",
    }
)

_DERIVED_LAUNCH_EXPECTATIONS = {
    "offline_cache_only_propagates_to_sweep_and_wfa_miss": {
        "sweep_dataset_id": 'NASDAQ:AAPL',
        "sweep_cache_only": True,
        "sweep_status": 'failed',
        "sweep_provider_fetch_delta": 0,
        "wfa_dataset_id": 'NASDAQ:AAPL',
        "wfa_cache_only": True,
        "wfa_status": 'failed',
        "wfa_provider_fetch_delta": 0,
    },
    "replay_pin_cache_only_not_propagated_to_sweep_or_wfa": {
        "sweep_cache_only_checked": False,
        "wfa_cache_only_checked": False,
        "backtest_replay_pin_preserved": True,
    },
    "sweep_and_wfa_preserve_data_source_settings": {
        "sweep_adjustment": 'splits',
        "sweep_session_type": 'extended',
        "cell_adjustment": 'splits',
        "cell_session_type": 'extended',
        "wfa_adjustment": 'splits',
        "wfa_session_type": 'extended',
        "fold_adjustment": 'splits',
        "fold_session_type": 'extended',
        "replay_pin_cleared": True,
    },
    "offline_cache_only_hit_sweep_wfa_and_derived_launches": {
        "sweep_cache_only": True,
        "cell_cache_only": True,
        "cell_served_from": 'cache',
        "wfa_cache_only": True,
        "fold_cache_only": True,
        "fold_served_from": 'cache',
        "provider_fetch_delta": 0,
    },
}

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
        "legacy_unknown_blocks_sweep_and_wfa_views",
        "view_navigation_preserves_unknown_block_zero_posts",
        "replay_pin_cleared_on_config_change",
        "explicit_legacy_spy_5y_and_csv_routing",
        "return_from_legacy_to_tradingview",
        *_DERIVED_LAUNCH_EXPECTATIONS,
    }
)

_REQUIRED_BROWSER_FIELDS: dict[str, tuple[str, ...]] = {
    "health_ok": ("provider", "version"),
    "cold_cache_tv_default": ("selected_dataset_id", "provider", "canonical_symbol"),
    "warm_cache_tv_default": ("served_from", "provider_fetches"),
    "provider_unavailable_no_legacy_fallback": ("status", "selected_dataset_id", "error"),
    "explicit_offline_cache_only_miss": ("status", "error"),
    "symbol_search_autocomplete": ("selected",),
    "backtest_and_provenance": ("run_id", "snapshot_sha256", "canonical_symbol"),
    "history_replay_snapshot": ("served_from", "snapshot_sha256"),
    "history_rerun_latest": ("new_snapshot_sha256", "differs"),
    "missing_snapshot_error": ("status", "error"),
    "legacy_unknown_explicit_dataset_prompt": ("runs_after",),
    "legacy_unknown_load_no_silent_execution": ("no_auto_exec", "cancel_stays_blocked"),
    "legacy_unknown_blocks_sweep_and_wfa_views": ("sweep_disabled", "wfa_disabled", "sweep_dataset_value", "wfa_dataset_value"),
    "view_navigation_preserves_unknown_block_zero_posts": ("forbidden_post_count", "block_persisted_across_views"),
    "replay_pin_cleared_on_config_change": ("served_from_after_change", "effective_adjustment"),
    "explicit_legacy_spy_5y_and_csv_routing": ("spy_5y_provider", "csv_spy_provider"),
    "return_from_legacy_to_tradingview": ("provider",),
    "sweep_and_wfa_preserve_data_source_settings": ("sweep_adjustment", "sweep_session_type", "cell_adjustment", "cell_session_type", "replay_pin_cleared"),
}

_DISCOVERY_CACHE: dict[tuple[str, str, tuple[str, ...]], dict[str, list[str]]] = {}


def _discover_candidate_test_ids(repo_root: Path, files: tuple[str, ...]) -> dict[str, list[str]]:
    """Network-free, DB-isolated unittest discovery establishing actual candidate per-file test IDs."""
    tree_p = _git_cmd(repo_root, "rev-parse", "HEAD^{tree}")
    tree_sha = tree_p.stdout.strip() if tree_p.returncode == 0 else "unknown"
    cache_key = (str(repo_root.resolve()), tree_sha, tuple(files))
    if cache_key in _DISCOVERY_CACHE:
        return {k: list(v) for k, v in _DISCOVERY_CACHE[cache_key].items()}

    import os
    import tempfile

    script = (
        "import json, sys, unittest\n"
        "from pathlib import Path\n"
        "root = Path(sys.argv[1])\n"
        "files = sys.argv[2:]\n"
        "for sub in ('', 'Trading Strategies Backtesting System', 'Market_Regime_Prediction', 'web/backend', 'scripts'):\n"
        "    p = str(root / sub) if sub else str(root)\n"
        "    if p not in sys.path: sys.path.insert(0, p)\n"
        "def _flatten(suite):\n"
        "    out = []\n"
        "    for item in suite:\n"
        "        if isinstance(item, unittest.TestSuite):\n"
        "            out.extend(_flatten(item))\n"
        "        else:\n"
        "            out.append(item.id())\n"
        "    return out\n"
        "res = {}\n"
        "loader = unittest.TestLoader()\n"
        "for f in files:\n"
        "    s = loader.discover(str(root / 'tests'), pattern=f, top_level_dir=str(root))\n"
        "    res[f] = sorted(_flatten(s))\n"
        "print(json.dumps(res))\n"
    )
    with tempfile.TemporaryDirectory(prefix="qb_p2_disc_") as td:
        env = dict(os.environ)
        env["QUANT_RUNS_DB_PATH"] = str(Path(td) / "sentinel_disc.db")
        env["QUANT_TV_CACHE_ROOT"] = str(Path(td) / "sentinel_disc_cache")
        env["LIVE_TV_TESTS"] = "0"
        env.setdefault("MPLCONFIGDIR", "/tmp")
        proc = subprocess.run(
            [sys.executable, "-c", script, str(repo_root.resolve()), *files],
            cwd=str(repo_root.resolve()),
            env=env,
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"Candidate test discovery failed (rc={proc.returncode}): {proc.stderr[-600:]}")
        parsed: dict[str, list[str]] = json.loads(proc.stdout.strip().splitlines()[-1])
    _DISCOVERY_CACHE[cache_key] = parsed
    return {k: list(v) for k, v in parsed.items()}


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _is_finite_num(val: Any) -> bool:
    return not isinstance(val, bool) and isinstance(val, (int, float)) and math.isfinite(float(val))


def _is_nonempty_str(val: Any) -> bool:
    return isinstance(val, str) and bool(val.strip())


def _is_exact_int(val: Any) -> bool:
    return not isinstance(val, bool) and isinstance(val, int)


def _is_sha40(val: Any) -> bool:
    return isinstance(val, str) and len(val) == 40 and all(c in "0123456789abcdef" for c in val)


def _is_sha64(val: Any) -> bool:
    return isinstance(val, str) and len(val) == 64 and all(c in "0123456789abcdef" for c in val)


def _validate_browser_smoke_scenarios(sc_map: dict[str, Any]) -> list[str]:
    """Semantically validates all 21 required browser smoke scenarios fail-closed (P2-06C)."""
    probs: list[str] = []
    for sname in sorted(REQUIRED_BROWSER_SCENARIOS):
        entry = sc_map.get(sname)
        if not isinstance(entry, dict) or entry.get("passed") is not True:
            probs.append(f"scenario {sname} missing or not passed in detail map")
            continue
        for req_f in _REQUIRED_BROWSER_FIELDS.get(sname, ()):
            if req_f not in entry or entry[req_f] is None:
                probs.append(f"scenario {sname} missing behavioral field {req_f!r}")

    def _entry(name: str) -> dict[str, Any] | None:
        val = sc_map.get(name)
        return val if isinstance(val, dict) and val.get("passed") is True else None

    health = _entry("health_ok")
    if health is not None:
        if health.get("provider") != "tradingview-rs":
            probs.append("health_ok provider != tradingview-rs")
        if health.get("version") != EXPECTED_TV_RS_VERSION:
            probs.append(f"health_ok version != {EXPECTED_TV_RS_VERSION}")

    cold = _entry("cold_cache_tv_default")
    if cold is not None:
        if cold.get("selected_dataset_id") != "AMEX:SPY":
            probs.append("cold_cache_tv_default selected_dataset_id != AMEX:SPY")
        if cold.get("provider") != "tradingview":
            probs.append("cold_cache_tv_default provider != tradingview")
        if cold.get("canonical_symbol") != "AMEX:SPY":
            probs.append("cold_cache_tv_default canonical_symbol != AMEX:SPY")

    warm = _entry("warm_cache_tv_default")
    if warm is not None:
        if warm.get("served_from") != "cache":
            probs.append("warm_cache_tv_default served_from != cache")
        pf = warm.get("provider_fetches")
        if not (_is_exact_int(pf) and pf == 0):
            probs.append("warm_cache_tv_default provider_fetches != 0")

    prov_down = _entry("provider_unavailable_no_legacy_fallback")
    if prov_down is not None:
        if prov_down.get("status") != "failed":
            probs.append("provider_unavailable_no_legacy_fallback status != failed")
        if prov_down.get("selected_dataset_id") != "AMEX:SPY":
            probs.append("provider_unavailable_no_legacy_fallback selected_dataset_id != AMEX:SPY")
        if not _is_nonempty_str(prov_down.get("error")):
            probs.append("provider_unavailable_no_legacy_fallback error must be non-empty string")

    off_miss = _entry("explicit_offline_cache_only_miss")
    if off_miss is not None:
        if off_miss.get("status") != "failed":
            probs.append("explicit_offline_cache_only_miss status != failed")
        err = off_miss.get("error")
        if not (_is_nonempty_str(err) and "cache" in err.lower()):
            probs.append("explicit_offline_cache_only_miss error must be non-empty and mention cache")

    sym_search = _entry("symbol_search_autocomplete")
    if sym_search is not None:
        sel = sym_search.get("selected")
        if not (_is_nonempty_str(sel) and "AMEX:SPY" in sel):
            probs.append("symbol_search_autocomplete selected must reference AMEX:SPY")

    bt = _entry("backtest_and_provenance")
    orig_snap_sha: str | None = None
    if bt is not None:
        if not _is_nonempty_str(bt.get("run_id")):
            probs.append("backtest_and_provenance run_id must be non-empty string")
        bt_sha = bt.get("snapshot_sha256")
        if not _is_sha64(bt_sha):
            probs.append("backtest_and_provenance snapshot_sha256 must be valid 64-hex sha256")
        else:
            orig_snap_sha = bt_sha
        if bt.get("canonical_symbol") != "AMEX:SPY":
            probs.append("backtest_and_provenance canonical_symbol != AMEX:SPY")

    replay = _entry("history_replay_snapshot")
    if replay is not None:
        if replay.get("served_from") != "manifest_replay":
            probs.append("history_replay_snapshot served_from != manifest_replay")
        rep_sha = replay.get("snapshot_sha256")
        if not _is_sha64(rep_sha):
            probs.append("history_replay_snapshot snapshot_sha256 must be valid 64-hex sha256")
        elif orig_snap_sha is not None and rep_sha != orig_snap_sha:
            probs.append("history_replay_snapshot snapshot_sha256 != backtest_and_provenance snapshot_sha256")

    rerun = _entry("history_rerun_latest")
    if rerun is not None:
        new_sha = rerun.get("new_snapshot_sha256")
        if not _is_sha64(new_sha):
            probs.append("history_rerun_latest new_snapshot_sha256 must be valid 64-hex sha256")
        elif orig_snap_sha is not None and new_sha == orig_snap_sha:
            probs.append("history_rerun_latest new_snapshot_sha256 must differ from original snapshot_sha256")
        if rerun.get("differs") is not True:
            probs.append("history_rerun_latest differs != True")

    miss_snap = _entry("missing_snapshot_error")
    if miss_snap is not None:
        if miss_snap.get("status") != "failed":
            probs.append("missing_snapshot_error status != failed")
        err = miss_snap.get("error")
        if not (_is_nonempty_str(err) and "snapshot" in err.lower()):
            probs.append("missing_snapshot_error error must be non-empty and mention snapshot")

    leg_prompt = _entry("legacy_unknown_explicit_dataset_prompt")
    if leg_prompt is not None:
        runs_after = leg_prompt.get("runs_after")
        if not (_is_exact_int(runs_after) and runs_after >= 1):
            probs.append("legacy_unknown_explicit_dataset_prompt runs_after must be int >= 1")

    leg_load = _entry("legacy_unknown_load_no_silent_execution")
    if leg_load is not None:
        if leg_load.get("no_auto_exec") is not True:
            probs.append("legacy_unknown_load_no_silent_execution no_auto_exec != True")
        if leg_load.get("cancel_stays_blocked") is not True:
            probs.append("legacy_unknown_load_no_silent_execution cancel_stays_blocked != True")

    leg_block = _entry("legacy_unknown_blocks_sweep_and_wfa_views")
    if leg_block is not None:
        if leg_block.get("sweep_disabled") is not True:
            probs.append("legacy_unknown_blocks_sweep_and_wfa_views sweep_disabled != True")
        if leg_block.get("wfa_disabled") is not True:
            probs.append("legacy_unknown_blocks_sweep_and_wfa_views wfa_disabled != True")
        if leg_block.get("sweep_dataset_value") != "":
            probs.append("legacy_unknown_blocks_sweep_and_wfa_views sweep_dataset_value != ''")
        if leg_block.get("wfa_dataset_value") != "":
            probs.append("legacy_unknown_blocks_sweep_and_wfa_views wfa_dataset_value != ''")

    nav_block = _entry("view_navigation_preserves_unknown_block_zero_posts")
    if nav_block is not None:
        fpc = nav_block.get("forbidden_post_count")
        if not (_is_exact_int(fpc) and fpc == 0):
            probs.append("view_navigation_preserves_unknown_block_zero_posts forbidden_post_count != 0")
        if nav_block.get("block_persisted_across_views") is not True:
            probs.append("view_navigation_preserves_unknown_block_zero_posts block_persisted_across_views != True")

    pin_clr = _entry("replay_pin_cleared_on_config_change")
    if pin_clr is not None:
        sfac = pin_clr.get("served_from_after_change")
        if not (_is_nonempty_str(sfac) and sfac != "manifest_replay"):
            probs.append("replay_pin_cleared_on_config_change served_from_after_change invalid or still manifest_replay")
        if pin_clr.get("effective_adjustment") != "splits":
            probs.append("replay_pin_cleared_on_config_change effective_adjustment != splits")

    leg_route = _entry("explicit_legacy_spy_5y_and_csv_routing")
    if leg_route is not None:
        if leg_route.get("spy_5y_provider") != "legacy_csv":
            probs.append("explicit_legacy_spy_5y_and_csv_routing spy_5y_provider != legacy_csv")
        if leg_route.get("csv_spy_provider") != "legacy_csv_local":
            probs.append("explicit_legacy_spy_5y_and_csv_routing csv_spy_provider != legacy_csv_local")

    ret_tv = _entry("return_from_legacy_to_tradingview")
    if ret_tv is not None:
        if ret_tv.get("provider") != "tradingview":
            probs.append("return_from_legacy_to_tradingview provider != tradingview")

    for scenario, expected in _DERIVED_LAUNCH_EXPECTATIONS.items():
        entry = _entry(scenario)
        if entry is not None:
            for field, want in expected.items():
                actual = entry.get(field)
                if type(actual) is not type(want) or actual != want:
                    probs.append(f"{scenario} {field} != {want!r}")

    return probs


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
    repo_root: Path | None = None,
) -> tuple[bool, str]:
    """Full R-02A outcome partition + per-file + candidate-derived test identity reconciliation (P2-06A)."""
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
    if repo_root is not None:
        try:
            actual_per_file = _discover_candidate_test_ids(repo_root, required_files)
        except Exception as exc:
            return False, f"{label}: candidate test discovery error: {exc}"
        ev_pf = inner.get("per_file_discovered_ids")
        if not isinstance(ev_pf, dict) or set(ev_pf.keys()) != set(actual_per_file.keys()):
            return False, f"{label}: per_file_discovered_ids keys mismatch vs candidate discovery"
        for fk, expected_ids in actual_per_file.items():
            got_ids = ev_pf.get(fk)
            if not isinstance(got_ids, list) or sorted(got_ids) != expected_ids:
                return False, f"{label}: fabricated or mismatched test IDs in {fk} vs candidate discovery"
        expected_all = sorted(tid for ids in actual_per_file.values() for tid in ids)
        for field_name in ("discovered_test_ids", "executed_test_ids", "passed_test_ids"):
            ev_list = inner.get(field_name)
            if not isinstance(ev_list, list) or sorted(ev_list) != expected_all:
                return False, f"{label}: {field_name} mismatch vs candidate-discovered inventory"
    if required_anchor_ids:
        passed_ids = set(inner.get("passed_test_ids") or [])
        missing_anch = sorted(required_anchor_ids - passed_ids)
        if missing_anch:
            return False, f"{label}: missing mandatory anchor test IDs: {missing_anch[:3]}"
    return True, f"{label}: {inner.get('passed')}/{inner.get('executed')} passed (candidate-reconciled)"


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

    # 6. Strict R-02A + candidate-derived offline suites reconciliation (P2-06A)
    off = ev.get("offline_verification") if isinstance(ev.get("offline_verification"), dict) else {}
    ok0, d0 = _reconcile_suite_strict(off.get("phase0_offline_contracts"), label="phase0", required_files=REQUIRED_PHASE0_FILES, min_passed=68, repo_root=repo_root)
    _rec("phase0_offline_suite", ok0, d0)
    ok1, d1 = _reconcile_suite_strict(off.get("phase1_offline_contracts"), label="phase1", required_files=REQUIRED_PHASE1_FILES, min_passed=47, repo_root=repo_root)
    _rec("phase1_offline_suite", ok1, d1)
    ok2, d2 = _reconcile_suite_strict(
        off.get("phase2_offline_contracts"),
        label="phase2",
        required_files=REQUIRED_PHASE2_FILES,
        min_passed=20,
        required_anchor_ids=MANDATORY_PHASE2_ANCHOR_TEST_IDS,
        repo_root=repo_root,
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

    # 10. Frontend production build (strict command, cwd, commit, exit codes & dist artifact SHAs!)
    fe = ev.get("frontend_build") if isinstance(ev.get("frontend_build"), dict) else {}
    fe_probs: list[str] = []
    fe_cmd = str(fe.get("command") or "")
    fe_cwd = str(fe.get("cwd") or "")
    if "tsc --noEmit" not in fe_cmd or "vite build" not in fe_cmd or any(bad_tok in fe_cmd for bad_tok in ("echo ", "skip", ";", "||")):
        fe_probs.append(f"invalid frontend build command: {fe_cmd!r}")
    if not fe_cwd.endswith("web/frontend"):
        fe_probs.append(f"invalid frontend build cwd: {fe_cwd!r}")
    if fe.get("candidate_commit") != cand_sha:
        fe_probs.append(f"frontend candidate_commit mismatch: {fe.get('candidate_commit')!r} != {cand_sha!r}")
    if any(not _is_exact_int(fe.get(k)) or fe[k] != 0 for k in ("tsc_exit_code", "vite_build_exit_code")):
        fe_probs.append(f"nonzero exit: tsc={fe.get('tsc_exit_code')}, vite={fe.get('vite_build_exit_code')}")
    dist_art = fe.get("dist_artifacts")
    dist_root = repo_root / "web" / "frontend" / "dist"
    if not isinstance(dist_art, dict) or "index.html" not in dist_art:
        fe_probs.append("missing dist_artifacts (index.html + assets)")
    else:
        has_css = any(k.startswith("assets/") and k.endswith(".css") for k in dist_art)
        has_js = any(k.startswith("assets/") and k.endswith(".js") for k in dist_art)
        if not (has_css and has_js):
            fe_probs.append("dist_artifacts missing css or js bundle")
        for rel_a, rec_sha in dist_art.items():
            fp_a = dist_root / rel_a
            if not fp_a.resolve().is_relative_to(dist_root.resolve()) or not _is_sha64(rec_sha) or not fp_a.is_file():
                fe_probs.append(f"dist artifact missing or invalid sha: {rel_a}")
                continue
            disk_sha = _sha256_bytes(fp_a.read_bytes())
            if disk_sha != rec_sha:
                fe_probs.append(f"dist artifact sha mismatch: {rel_a}")
    _rec("frontend_tsc_and_vite_build", not fe_probs, "ok (command, cwd & dist artifact SHAs verified)" if not fe_probs else "; ".join(fe_probs[:4]))

    # 11. Structured 21-scenario semantic browser smoke validation (P2-06A/C)
    br = ev.get("browser_smoke_test") if isinstance(ev.get("browser_smoke_test"), dict) else {}
    br_probs: list[str] = []
    if br.get("passed") is not True:
        br_probs.append(f"passed={br.get('passed')!r}")
    if br.get("candidate_commit") != cand_sha:
        br_probs.append(f"candidate_commit={br.get('candidate_commit')!r} != {cand_sha!r}")
    br_exit = br.get("exit_code")
    if not (_is_exact_int(br_exit) and br_exit == 0) or not str(br.get("command") or "").startswith("scripts/run_phase2_browser_smoke.py --json-out "):
        br_probs.append(f"invalid browser command/exit_code: cmd={br.get('command')!r}, exit={br_exit!r}")
    page_errs = br.get("page_errors")
    if not isinstance(page_errs, list) or page_errs:
        br_probs.append(f"page_errors={page_errs!r}")
    console_errs = br.get("console_errors")
    if not isinstance(console_errs, list) or console_errs:
        br_probs.append(f"console_errors={console_errs!r}")
    sc_list = br.get("scenarios_passed")
    sc_count = br.get("scenarios_count")
    sc_map = br.get("scenarios")
    if (
        not isinstance(sc_list, list)
        or not all(isinstance(x, str) for x in sc_list)
        or len(sc_list) != len(set(sc_list))
        or not (_is_exact_int(sc_count) and sc_count == len(REQUIRED_BROWSER_SCENARIOS))
    ):
        br_probs.append("scenarios_passed/count missing, wrong, or contains duplicates")
    elif not isinstance(sc_map, dict) or set(sc_map.keys()) != REQUIRED_BROWSER_SCENARIOS:
        br_probs.append("scenarios detail map keys mismatch vs required 21 scenarios")
    else:
        missing_sc = sorted(REQUIRED_BROWSER_SCENARIOS - set(sc_list))
        extra_sc = sorted(set(sc_list) - REQUIRED_BROWSER_SCENARIOS)
        if missing_sc or extra_sc:
            br_probs.append(f"scenarios_passed mismatch: missing={missing_sc[:4]} extra={extra_sc[:4]}")
        br_probs.extend(_validate_browser_smoke_scenarios(sc_map))
    _rec("isolated_browser_smoke_test", not br_probs, "ok (21/21 semantic browser scenarios, 0 page/console errors)" if not br_probs else "; ".join(br_probs[:4]))

    # 12. Strict live integration reconciliation (candidate-derived IDs!) + strict bounded live smoke validation (P2-06B)
    li = ev.get("live_integration") if isinstance(ev.get("live_integration"), dict) else {}
    li_ok, li_det = _reconcile_suite_strict(
        li.get("unittest_live_tv_integration"),
        label="live_tv",
        required_files=REQUIRED_LIVE_FILES,
        min_passed=7,
        repo_root=repo_root,
    )
    bsm = li.get("bounded_live_engine_smoke") if isinstance(li.get("bounded_live_engine_smoke"), dict) else {}
    bsm_probs: list[str] = []
    if bsm.get("passed") is not True or bsm.get("assertions_passed") is not True:
        bsm_probs.append("passed/assertions_passed != True")
    if bsm.get("process_completed") is not True or bsm.get("cleanup_ok") is not True or bsm.get("cleanup_error") is not None:
        bsm_probs.append(f"process/cleanup failure: completed={bsm.get('process_completed')}, cleanup_ok={bsm.get('cleanup_ok')}, err={bsm.get('cleanup_error')}")
    for key in ("exit_code", "snapshot_refs_persisted", "backtest_dataset_version",
                "persisted_ref_dataset_version", "offline_replay_provider_calls", "search_hits_count"):
        if not _is_exact_int(bsm.get(key)):
            bsm_probs.append(f"{key} must be an integer")
    if not (_is_exact_int(bsm.get("search_hits_count")) and bsm["search_hits_count"] > 0
            and bsm.get("search_top_symbol") == "AMEX:SPY"):
        bsm_probs.append("SPY search did not return AMEX:SPY first")
    if bsm.get("exit_code") != 0 or not str(bsm.get("command") or "").startswith("scripts/run_phase2_live_smoke.py --include-live --json-out "):
        bsm_probs.append(f"invalid live smoke command/exit: exit={bsm.get('exit_code')}")
    if bsm.get("commit") != cand_sha:
        bsm_probs.append("live smoke commit mismatch")
    if bsm.get("backtest_resolved_symbol") != "AMEX:SPY" or bsm.get("backtest_provider") != "tradingview":
        bsm_probs.append("live smoke symbol/provider mismatch")
    if not _is_sha64(bsm.get("backtest_snapshot_sha256")) or not _is_sha64(bsm.get("backtest_replay_manifest_id")):
        bsm_probs.append("live smoke invalid snapshot/manifest SHA")
    if bsm.get("snapshot_refs_persisted") != 1:
        bsm_probs.append(f"snapshot_refs_persisted={bsm.get('snapshot_refs_persisted')!r} != 1")
    if bsm.get("persisted_ref_snapshot_sha256") != bsm.get("backtest_snapshot_sha256") or bsm.get("persisted_ref_replay_manifest_id") != bsm.get("backtest_replay_manifest_id"):
        bsm_probs.append("persisted ref identity mismatch vs backtest provenance")
    if not isinstance(bsm.get("backtest_dataset_version"), int) or bsm.get("backtest_dataset_version", 0) < 1 or bsm.get("persisted_ref_dataset_version") != bsm.get("backtest_dataset_version"):
        bsm_probs.append("dataset_version invalid or mismatch")
    if bsm.get("offline_replay_served_from") != "manifest_replay" or bsm.get("offline_replay_provider_calls") != 0:
        bsm_probs.append(f"invalid replay mode/calls: served={bsm.get('offline_replay_served_from')!r}, calls={bsm.get('offline_replay_provider_calls')!r}")
    if bsm.get("offline_replay_snapshot_sha256") != bsm.get("backtest_snapshot_sha256") or bsm.get("offline_replay_replay_manifest_id") != bsm.get("backtest_replay_manifest_id"):
        bsm_probs.append("replay snapshot/manifest mismatch")
    ltr, rtr, diff = bsm.get("backtest_total_return"), bsm.get("offline_replay_total_return"), bsm.get("replay_total_return_diff")
    if not (_is_finite_num(ltr) and _is_finite_num(rtr) and _is_finite_num(diff)):
        bsm_probs.append("non-finite live/replay total return or diff")
    else:
        actual_diff = abs(float(ltr) - float(rtr))
        if not 0 <= float(diff) <= 1e-12 or actual_diff > 1e-12 or abs(actual_diff - float(diff)) > 1e-12:
            bsm_probs.append(f"replay diff exceeded tolerance or inconsistent: reported={diff}, actual={actual_diff}")
    if bsm.get("offline_replay_matched") is not True:
        bsm_probs.append("offline_replay_matched != True")
    bsm_ok = not bsm_probs
    _rec(
        "live_tv_integration_7_of_7",
        li_ok and li.get("live_verification_commit") == cand_sha and bsm_ok,
        f"{li_det}; commit_match={li.get('live_verification_commit') == cand_sha}; bounded_smoke={'ok' if bsm_ok else '; '.join(bsm_probs[:3])}",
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
