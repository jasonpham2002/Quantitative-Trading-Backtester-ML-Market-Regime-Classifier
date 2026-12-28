from __future__ import annotations

import datetime as dt
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shutil
import sqlite3
import threading
import time
from typing import Any, Callable
import uuid

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
DEFAULT_DB_PATH = REPO_ROOT / "data" / "runs.db"

CURRENT_SCHEMA_VERSION = 1
_SHA64_RE = re.compile(r"\A[0-9a-f]{64}\Z", re.ASCII)
_SAFE_DB_NAME_RE = re.compile(r"[^A-Za-z0-9._-]+")

_RUNS_PROVENANCE_COLUMNS: tuple[tuple[str, str], ...] = (
    ("provider", "TEXT NOT NULL DEFAULT 'legacy_unknown'"),
    ("canonical_symbol", "TEXT"),
    ("interval", "TEXT NOT NULL DEFAULT '1D'"),
    ("adjustment", "TEXT"),
    ("session_type", "TEXT"),
    ("snapshot_sha256", "TEXT"),
    ("replay_manifest_id", "TEXT"),
    ("dataset_version", "INTEGER"),
    ("fetched_at_utc", "TEXT"),
    ("provenance_json", "TEXT"),
)


def get_default_db_path() -> Path:
    """Resolves the SQLite DB path dynamically from QUANT_RUNS_DB_PATH (zero writes)."""
    env_path = os.environ.get("QUANT_RUNS_DB_PATH", "").strip()
    if env_path:
        return Path(env_path).expanduser().resolve()
    return DEFAULT_DB_PATH


def _utc_now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def _utc_backup_stamp() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")


def _fsync_path(path: Path) -> None:
    try:
        fd = os.open(str(path), os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass


def _is_sha64(val: Any) -> bool:
    return isinstance(val, str) and bool(_SHA64_RE.fullmatch(val))


def _is_pos_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool) and val >= 1


class PersistenceInvariantError(ValueError):
    """Raised when a TradingView run violates durable replayable persistence invariants (P2-03)."""


class PersistenceCancelledError(RuntimeError):
    """Raised when job cancellation wins the boundary immediately prior to SQLite commit (P2-09)."""


def _canon_tv_adj(raw: Any) -> str:
    s = str(raw or "dividends").strip().lower()
    if s in ("none", "unadjusted"):
        return "none"
    if s in ("split", "splits"):
        return "splits"
    if s in ("dividend", "dividends"):
        return "dividends"
    raise PersistenceInvariantError(f"Invalid TradingView adjustment for persistence: {raw!r}")


def _canon_tv_sess(raw: Any) -> str:
    s = str(raw or "regular").strip().lower().replace("_", "")
    if s in ("regular", "rth"):
        return "regular"
    if s in ("extended", "ext"):
        return "extended"
    if s in ("premarket", "pre"):
        return "premarket"
    if s in ("postmarket", "post"):
        return "postmarket"
    raise PersistenceInvariantError(f"Invalid TradingView session_type for persistence: {raw!r}")


_ALLOWED_RUN_PROVIDERS = frozenset({"tradingview", "legacy_csv", "legacy_csv_local"})


def _strict_float(val: Any, label: str) -> float:
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        raise PersistenceInvariantError(f"Invalid numeric setting for {label}: {val!r}")
    out = float(val)
    if not math.isfinite(out):
        raise PersistenceInvariantError(f"Non-finite numeric setting for {label}: {val!r}")
    return out


def _strict_int(val: Any, label: str) -> int:
    if isinstance(val, bool) or not isinstance(val, int):
        raise PersistenceInvariantError(f"Invalid integer setting for {label}: {val!r}")
    return val


def _validate_persisted_phase4_settings(
    config: dict[str, Any],
    provenance: dict[str, Any],
    cache: Any,
    *,
    kind: str = "backtest",
    result: dict[str, Any] | None = None,
) -> None:
    result = result or {}
    meta = result.get("metadata") or {}
    summary = provenance.get("fitted_transforms_summary") or {}
    if provenance.get("provider") != "tradingview" or cache is None:
        return
    from engine import HPO_CAPABLE_MODELS, VAL_SPLIT_MODELS, _resolve_input_manifest_pins, resolve_effective_ml_params
    from pipeline import (
        normalize_supported_interval,
        resolve_and_validate_phase4_options,
        sync_phase4_options_into_config,
    )
    from preprocessing_pipeline import FEATURE_SCHEMA_VERSION, SUPPORTED_TRANSFORM_VERSIONS
    from sweep import validate_sweep_axes
    from tv_cache import SUPPORTED_FEATURE_SCHEMA_VERSIONS, SUPPORTED_INPUT_MANIFEST_SCHEMA_VERSIONS
    import pandas as pd

    def _assert_param_match(expected: Any, actual: Any, label: str) -> None:
        if isinstance(expected, bool):
            if not isinstance(actual, bool) or expected != actual:
                raise PersistenceInvariantError(f"Effective saved {label} contradicts its result")
        elif isinstance(expected, int):
            if _strict_int(actual, label) != expected:
                raise PersistenceInvariantError(f"Effective saved {label} contradicts its result")
        elif isinstance(expected, float):
            if not math.isclose(expected, _strict_float(actual, label), rel_tol=0.0, abs_tol=1e-9):
                raise PersistenceInvariantError(f"Effective saved {label} contradicts its result")
        elif isinstance(expected, list):
            if not isinstance(actual, list) or expected != actual:
                raise PersistenceInvariantError(f"Effective saved {label} contradicts its result")
        elif expected != actual:
            raise PersistenceInvariantError(f"Effective saved {label} contradicts its result")

    def _validate_param_dict(
        expected_map: dict[str, Any],
        recorded: dict[str, Any],
        prefix: str,
        *,
        require_all: bool = False,
    ) -> None:
        for k, exp_val in expected_map.items():
            if k not in recorded:
                if require_all:
                    raise PersistenceInvariantError(f"Missing required recorded setting {prefix}.{k}")
                continue
            if exp_val is None:
                if recorded[k] is not None:
                    raise PersistenceInvariantError(f"Effective saved {prefix}.{k} contradicts its result")
                continue
            if recorded[k] is None:
                raise PersistenceInvariantError(f"Effective saved {prefix}.{k} contradicts its result")
            _assert_param_match(exp_val, recorded[k], f"{prefix}.{k}")

    try:
        options = resolve_and_validate_phase4_options(config, is_sweep=kind == "sweep", is_wfa=kind == "wfa")
        pins = _resolve_input_manifest_pins(config=config, phase4_opts=options, cache=cache)
        options["fundamental_lag_days"] = pins["fundamental_lag_days"]
        effective = sync_phase4_options_into_config(config, options, is_sweep=kind == "sweep")
        resolve_and_validate_phase4_options(effective, is_sweep=kind == "sweep", is_wfa=kind == "wfa")

        eff_strategy = str(config.get("strategy") or "MACrossover")
        if meta.get("strategy") is not None and eff_strategy != meta["strategy"]:
            raise PersistenceInvariantError("Effective saved strategy contradicts its result")

        eff_exec = str(config.get("execution_mode", "same_bar_close_legacy"))
        if meta.get("execution_mode") is not None and eff_exec != meta["execution_mode"]:
            raise PersistenceInvariantError("Effective saved execution_mode contradicts its result")
        if provenance.get("execution_mode") is not None and eff_exec != provenance["execution_mode"]:
            raise PersistenceInvariantError("Effective saved execution_mode contradicts its result provenance")

        if provenance.get("requested_adjustment") is not None:
            if _canon_tv_adj(pins["adjustment"]) != _canon_tv_adj(provenance["requested_adjustment"]):
                raise PersistenceInvariantError("Effective saved requested adjustment contradicts its result provenance")
        if provenance.get("interval") is not None:
            if pins["interval"] != normalize_supported_interval(provenance["interval"]):
                raise PersistenceInvariantError("Effective saved interval contradicts its result provenance")
        res_sess = provenance.get("requested_session_type") or provenance.get("effective_session_type")
        if res_sess and _canon_tv_sess(pins["session_type"]) != _canon_tv_sess(res_sess):
            raise PersistenceInvariantError("Effective saved session_type contradicts its result provenance")

        for field, default in (
            ("starting_capital", 100_000.0),
            ("commission_pct", 0.0),
            ("slippage_bps", 0.0),
            ("qty_step", 1.0),
            ("min_order_notional", 0.0),
            ("fallback_half_spread_bps", 0.0),
        ):
            if field in meta and meta[field] is not None:
                if not math.isclose(_strict_float(config.get(field, default), field), _strict_float(meta[field], f"metadata.{field}"), rel_tol=0.0, abs_tol=1e-9):
                    raise PersistenceInvariantError(f"Effective saved {field} contradicts its result")
        if "fractional_qty_allowed" in meta and meta["fractional_qty_allowed"] is not None:
            if bool(config.get("fractional_qty_allowed", False)) != bool(meta["fractional_qty_allowed"]):
                raise PersistenceInvariantError("Effective saved fractional_qty_allowed contradicts its result")

        prm = config.get("params") or {}
        is_ml = eff_strategy in {"PureMLStrategy", "MLHybridStrategy"}

        if kind == "wfa":
            eff_mode = str(config.get("mode", "rolling")).lower()
            if meta.get("mode") is not None and eff_mode != str(meta["mode"]).lower():
                raise PersistenceInvariantError("Effective saved WFA mode contradicts its result")
            eff_folds = _strict_int(config.get("n_folds", 5), "n_folds")
            if meta.get("n_folds") is not None and eff_folds != meta["n_folds"]:
                raise PersistenceInvariantError("Effective saved WFA n_folds contradicts its result")
            if isinstance(result.get("folds"), list) and eff_folds != len(result["folds"]):
                raise PersistenceInvariantError("Effective saved WFA n_folds contradicts result fold count")
            eff_tr = _strict_float(config.get("train_ratio", 0.55), "train_ratio")
            if meta.get("train_ratio") is not None and not math.isclose(eff_tr, _strict_float(meta["train_ratio"], "metadata.train_ratio"), rel_tol=0.0, abs_tol=1e-9):
                raise PersistenceInvariantError("Effective saved WFA train_ratio contradicts its result")
            eff_purge = _strict_int(config.get("purge_gap", 5), "purge_gap")
            if meta.get("purge_gap") is not None and eff_purge != meta["purge_gap"]:
                raise PersistenceInvariantError("Effective saved WFA purge_gap contradicts its result")
            eff_opt = str(config.get("optimize_metric", "sharpe_ratio")).lower()
            if meta.get("optimize_metric") is not None and eff_opt != str(meta["optimize_metric"]).lower():
                raise PersistenceInvariantError("Effective saved WFA optimize_metric contradicts its result")
            if is_ml:
                eff_ml = resolve_effective_ml_params(eff_strategy, prm, kind="wfa")
                if not isinstance(meta.get("base_params"), dict):
                    raise PersistenceInvariantError("Missing required recorded WFA base_params")
                _validate_param_dict(eff_ml, meta["base_params"], "base_params", require_all=True)
                folds = result.get("folds")
                if not isinstance(folds, list) or len(folds) != eff_folds:
                    raise PersistenceInvariantError("Effective saved WFA n_folds contradicts result fold count")
                fixed_fold_extra: dict[str, Any] = {"smooth_window": eff_ml["smooth_window"]}
                if eff_strategy == "PureMLStrategy":
                    fixed_fold_extra["entry_threshold"] = eff_ml["entry_threshold"]
                    fixed_fold_extra["exit_threshold"] = eff_ml["exit_threshold"]
                else:
                    fixed_fold_extra["base_strategy"] = eff_ml["base_strategy"]
                    fixed_fold_extra["threshold"] = eff_ml["threshold"]
                for fi, fold in enumerate(folds):
                    if not isinstance(fold, dict) or not isinstance(fold.get("best_params"), dict):
                        raise PersistenceInvariantError(f"Missing required best_params on WFA fold {fi + 1}")
                    f_bp = fold["best_params"]
                    f_mt = f_bp.get("model_type")
                    if not isinstance(f_mt, str) or not f_mt.strip():
                        raise PersistenceInvariantError(f"Missing or invalid model_type on WFA fold {fi + 1}")
                    if eff_ml["model_type"] != f_mt.strip().lower():
                        raise PersistenceInvariantError(f"Effective saved WFA model_type contradicts result fold {fi + 1}")
                    _validate_param_dict(fixed_fold_extra, f_bp, f"folds[{fi}].best_params", require_all=True)

        elif kind == "sweep":
            if is_ml and options["sweep_eval_split"] != meta.get("sweep_eval_split"):
                raise PersistenceInvariantError("Saved sweep selection split contradicts its result")
            has_x = config.get("x_axis") is not None
            has_y = config.get("y_axis") is not None
            if has_x != has_y:
                raise PersistenceInvariantError("Sweep persistence requires both x_axis and y_axis or neither")
            if has_x and has_y:
                cfg_x, cfg_y = config["x_axis"], config["y_axis"]
                if not isinstance(cfg_x, dict) or not isinstance(cfg_y, dict):
                    raise PersistenceInvariantError("Effective saved sweep x_axis and y_axis must be JSON objects")
                x_vals, y_vals = validate_sweep_axes(eff_strategy, cfg_x, cfg_y, prm)
                for axis_key, cfg_ax, exp_vals in (("x_axis", cfg_x, x_vals), ("y_axis", cfg_y, y_vals)):
                    if isinstance(result.get(axis_key), dict):
                        res_ax = result[axis_key]
                        if cfg_ax.get("name") != res_ax.get("name") or exp_vals != res_ax.get("values"):
                            raise PersistenceInvariantError(f"Effective saved sweep {axis_key} contradicts its result")
                swept_axes = (cfg_x["name"], cfg_y["name"])
            else:
                swept_axes = tuple(
                    ax["name"] for ax in (result.get("x_axis"), result.get("y_axis"))
                    if isinstance(ax, dict) and isinstance(ax.get("name"), str)
                )
            if is_ml:
                if not isinstance(meta.get("base_params"), dict):
                    raise PersistenceInvariantError("Missing required recorded sweep base_params")
                eff_ml = resolve_effective_ml_params(
                    eff_strategy,
                    prm,
                    kind="sweep",
                    sweep_eval_split=options["sweep_eval_split"],
                    swept_axes=swept_axes,
                )
                _validate_param_dict(eff_ml, meta["base_params"], "base_params", require_all=True)
            elif isinstance(meta.get("base_params"), dict):
                bp = meta["base_params"]
                if eff_strategy == "MACrossover":
                    exp_tech = {
                        k: _strict_int(prm.get(k, d), k)
                        for k, d in (("short_window", 20), ("long_window", 50))
                        if k not in swept_axes
                    }
                    _validate_param_dict(exp_tech, bp, "base_params")
                elif eff_strategy == "RSIMeanReversion":
                    exp_tech = {}
                    for k, d in (("time_window", 14), ("oversold", 30.0), ("overbought", 70.0)):
                        if k not in swept_axes:
                            exp_tech[k] = _strict_int(prm.get(k, d), k) if k == "time_window" else _strict_float(prm.get(k, d), k)
                    _validate_param_dict(exp_tech, bp, "base_params")

        elif kind == "backtest" and is_ml:
            res_params = meta.get("params")
            if not isinstance(res_params, dict):
                raise PersistenceInvariantError("Missing required recorded ML backtest metadata.params")
            ml_diag = result.get("ml_diagnostics") or {}
            eff_ml = resolve_effective_ml_params(eff_strategy, prm, kind="backtest")
            _validate_param_dict(eff_ml, res_params, "params", require_all=True)
            eff_model = eff_ml["model_type"]
            eff_hpo = eff_ml["enable_hpo"]
            if ml_diag.get("model_type") is not None and eff_model != str(ml_diag["model_type"]).lower():
                raise PersistenceInvariantError("Effective saved model_type contradicts ml_diagnostics")
            if ml_diag and eff_hpo != bool((ml_diag.get("hpo") or {}).get("enabled", False)):
                raise PersistenceInvariantError("Effective saved enable_hpo contradicts ml_diagnostics")
            if eff_hpo and isinstance(ml_diag.get("hpo"), dict):
                hpo_obj = ml_diag["hpo"]
                if hpo_obj.get("budget") is not None and str(prm.get("hpo_budget", "quick")).lower() != str(hpo_obj["budget"]).lower():
                    raise PersistenceInvariantError("Effective saved hpo_budget contradicts ml_diagnostics")
                if hpo_obj.get("metric") is not None and str(prm.get("hpo_metric", "roc_auc")).lower() != str(hpo_obj["metric"]).lower():
                    raise PersistenceInvariantError("Effective saved hpo_metric contradicts ml_diagnostics")
            eff_cv = bool(prm.get("enable_cv", False))
            if "enable_cv" in res_params and eff_cv != bool(res_params["enable_cv"]):
                raise PersistenceInvariantError("Effective saved enable_cv contradicts its result")
            if ml_diag and eff_cv != bool(ml_diag.get("cross_validation")):
                raise PersistenceInvariantError("Effective saved enable_cv contradicts ml_diagnostics")
            if summary and "cross_validation" in summary and eff_cv != bool(summary.get("cross_validation")):
                raise PersistenceInvariantError("Effective saved enable_cv contradicts fitted_transforms_summary")
            if eff_cv:
                eff_cv_mode = str(prm.get("cv_mode", "expanding")).lower()
                eff_cv_folds = _strict_int(prm.get("cv_folds", 4), "cv_folds")
                raw_cv_purge = _strict_int(prm.get("cv_purge_gap", 5), "cv_purge_gap")
                eff_policy = options.get("split_policy") or "purged_v2"
                eff_lookback = str(options.get("lookback_mode") or "bar_native").lower()
                eff_horizon = int(options["prediction_horizon_bars"]) if options.get("prediction_horizon_bars") is not None else 5
                eff_cv_purge = raw_cv_purge if eff_policy == "legacy_v1" else max(raw_cv_purge, eff_horizon)
                cv_containers = [
                    c for c in (ml_diag.get("cross_validation"), summary.get("cross_validation"))
                    if isinstance(c, dict) and c
                ]
                if res_params.get("cv_mode") is not None and eff_cv_mode != str(res_params["cv_mode"]).lower():
                    raise PersistenceInvariantError("Effective saved cv_mode contradicts its result")
                if res_params.get("cv_folds") is not None and eff_cv_folds != res_params["cv_folds"]:
                    raise PersistenceInvariantError("Effective saved cv_folds contradicts its result")
                req_gaps: list[int] = []
                min_gaps: list[int] = []
                realized_gaps: list[int] = []
                fold_gap_sequences: list[tuple[int, ...]] = []
                has_req_or_min = False
                if res_params.get("cv_requested_purge_gap") is not None:
                    has_req_or_min = True
                    rec_req = _strict_int(res_params["cv_requested_purge_gap"], "params.cv_requested_purge_gap")
                    if rec_req != raw_cv_purge:
                        raise PersistenceInvariantError("Effective saved cv_requested_purge_gap contradicts its result")
                    req_gaps.append(rec_req)
                if res_params.get("cv_min_purge_gap") is not None:
                    has_req_or_min = True
                    rec_min = _strict_int(res_params["cv_min_purge_gap"], "params.cv_min_purge_gap")
                    if rec_min != eff_cv_purge:
                        raise PersistenceInvariantError("Effective saved cv_min_purge_gap contradicts its result")
                    min_gaps.append(rec_min)
                if res_params.get("cv_purge_gap") is not None:
                    realized_gaps.append(_strict_int(res_params["cv_purge_gap"], "params.cv_purge_gap"))
                for cv_obj in cv_containers:
                    if cv_obj.get("mode") is not None and eff_cv_mode != str(cv_obj["mode"]).lower():
                        raise PersistenceInvariantError("Effective saved cv_mode contradicts cross_validation")
                    if cv_obj.get("n_folds") is not None and eff_cv_folds != cv_obj["n_folds"]:
                        raise PersistenceInvariantError("Effective saved cv_folds contradicts cross_validation")
                    if cv_obj.get("requested_purge_gap") is not None:
                        has_req_or_min = True
                        rec_cv_req = _strict_int(cv_obj["requested_purge_gap"], "cross_validation.requested_purge_gap")
                        if rec_cv_req != raw_cv_purge:
                            raise PersistenceInvariantError("Effective saved cv_purge_gap contradicts cross_validation requested_purge_gap")
                        req_gaps.append(rec_cv_req)
                    if cv_obj.get("min_purge_gap") is not None:
                        has_req_or_min = True
                        rec_cv_min = _strict_int(cv_obj["min_purge_gap"], "cross_validation.min_purge_gap")
                        if rec_cv_min != eff_cv_purge:
                            raise PersistenceInvariantError("Effective saved cv_min_purge_gap contradicts cross_validation min_purge_gap")
                        min_gaps.append(rec_cv_min)
                    if cv_obj.get("purge_gap") is not None:
                        realized_gaps.append(_strict_int(cv_obj["purge_gap"], "cross_validation.purge_gap"))
                    cv_folds_list = cv_obj.get("folds")
                    if isinstance(cv_folds_list, list):
                        if len(cv_folds_list) != eff_cv_folds:
                            raise PersistenceInvariantError("Effective saved cv_folds contradicts cross_validation fold count")
                        fold_gaps: list[int] = []
                        for fi, f_obj in enumerate(cv_folds_list):
                            if not isinstance(f_obj, dict) or f_obj.get("purge_gap") is None:
                                raise PersistenceInvariantError(f"Missing required CV fold purge_gap on fold {fi + 1}")
                            fg = _strict_int(f_obj["purge_gap"], f"cross_validation.folds[{fi}].purge_gap")
                            if fg < eff_cv_purge:
                                raise PersistenceInvariantError("Recorded CV fold purge_gap is below effective minimum")
                            fold_gaps.append(fg)
                        expected_max = max([eff_cv_purge] + fold_gaps)
                        realized_gaps.append(expected_max)
                        if cv_obj.get("purge_gap") is None or _strict_int(cv_obj["purge_gap"], "cross_validation.purge_gap") != expected_max:
                            raise PersistenceInvariantError("Effective saved cv_purge_gap contradicts max CV fold purge_gap")
                        fold_gap_sequences.append(tuple(fold_gaps))
                allow_ge = has_req_or_min or (eff_policy != "legacy_v1" and eff_lookback != "bar_native")
                for rg in realized_gaps:
                    if (rg < eff_cv_purge) if allow_ge else (rg != eff_cv_purge):
                        raise PersistenceInvariantError("Effective saved cv_purge_gap contradicts its result")
                if len(set(fold_gap_sequences)) > 1:
                    raise PersistenceInvariantError("Conflicting CV fold purge_gap sequences across result containers")
                if len(set(realized_gaps)) > 1:
                    raise PersistenceInvariantError("Conflicting realized cv_purge_gap values across result records")
                if len(set(req_gaps)) > 1:
                    raise PersistenceInvariantError("Conflicting requested cv_purge_gap values across result records")
                if len(set(min_gaps)) > 1:
                    raise PersistenceInvariantError("Conflicting minimum cv_purge_gap values across result records")

        elif kind == "backtest" and "params" in config and isinstance(meta.get("params"), dict):
            res_params = meta["params"]
            if eff_strategy == "MACrossover":
                exp_tech = {
                    k: _strict_int(prm.get(k, d), k)
                    for k, d in (("short_window", 20), ("long_window", 50))
                }
                _validate_param_dict(exp_tech, res_params, "params")
            elif eff_strategy == "RSIMeanReversion":
                exp_tech = {
                    "time_window": _strict_int(prm.get("time_window", 14), "time_window"),
                    "oversold": _strict_float(prm.get("oversold", 30.0), "oversold"),
                    "overbought": _strict_float(prm.get("overbought", 70.0), "overbought"),
                }
                _validate_param_dict(exp_tech, res_params, "params")

        ml_diag_ver = result.get("ml_diagnostics") or {}
        all_states: list[dict[str, Any]] = []
        if isinstance(summary, dict) and summary:
            all_states.append(summary)
            if isinstance(summary.get("folds"), list):
                all_states.extend(f for f in summary["folds"] if isinstance(f, dict))
        for cv_src in (
            summary.get("cross_validation") if isinstance(summary, dict) else None,
            ml_diag_ver.get("cross_validation") if isinstance(ml_diag_ver, dict) else None,
        ):
            if isinstance(cv_src, dict) and isinstance(cv_src.get("folds"), list):
                for f_obj in cv_src["folds"]:
                    if isinstance(f_obj, dict) and isinstance(f_obj.get("fitted_transforms_summary"), dict):
                        all_states.append(f_obj["fitted_transforms_summary"])

        observed_fsv: list[Any] = []
        observed_tv: list[Any] = []
        for container in (provenance, ml_diag_ver if isinstance(ml_diag_ver, dict) else {}):
            if "feature_schema_version" in container and container["feature_schema_version"] is not None:
                observed_fsv.append(container["feature_schema_version"])
            if "schema_version" in container and container["schema_version"] is not None:
                observed_fsv.append(container["schema_version"])
            if "transform_version" in container and container["transform_version"] is not None:
                observed_tv.append(container["transform_version"])
        for st in all_states:
            if "feature_schema_version" in st and st["feature_schema_version"] is not None:
                observed_fsv.append(st["feature_schema_version"])
            if "schema_version" in st and st["schema_version"] is not None:
                observed_fsv.append(st["schema_version"])
            if "transform_version" in st and st["transform_version"] is not None:
                observed_tv.append(st["transform_version"])
        for v in observed_fsv:
            if v not in SUPPORTED_FEATURE_SCHEMA_VERSIONS:
                raise PersistenceInvariantError("Unsupported result feature_schema_version")
        if len(set(observed_fsv)) > 1:
            raise PersistenceInvariantError("Conflicting feature_schema_version values across result provenance, diagnostics, and fitted states")
        for v in observed_tv:
            if v not in SUPPORTED_TRANSFORM_VERSIONS:
                raise PersistenceInvariantError("Unsupported result transform_version")
        if len(set(observed_tv)) > 1:
            raise PersistenceInvariantError("Conflicting transform_version values across result provenance, diagnostics, and fitted states")

        for key, field in (("snapshot_sha256", "snapshot_sha256"), ("replay_manifest_id", "replay_manifest_id"), ("expected_dataset_version", "dataset_version")):
            if pins[key] is not None and pins[key] != provenance.get(field):
                raise PersistenceInvariantError("Effective saved primary pin contradicts its result")
        observed = cache.get_ohlcv(pins["dataset_id"], interval=pins["interval"], adjustment=pins["adjustment"],
                                  session_type=pins["session_type"], start_date=pins["start_date"], end_date=pins["end_date"],
                                  snapshot_sha256=provenance["snapshot_sha256"], replay_manifest_id=provenance["replay_manifest_id"],
                                  cache_only=True, allow_partial_history=bool(config.get("allow_partial_history", False)),
                                  drop_incomplete_last_bar=bool(config.get("drop_incomplete_last_bar", True))).df
        for actual, field in ((observed.index.min(), "effective_first_utc"), (observed.index.max(), "effective_last_utc")):
            if observed.empty or provenance.get(field) is None or pd.to_datetime(actual, utc=True) != pd.to_datetime(provenance[field], utc=True):
                raise PersistenceInvariantError("Effective saved date window contradicts observed result bounds")

        if not (provenance.get("input_manifest_id") or summary) and not (is_ml and (options["input_manifest_id"] or options["feature_set"] in {"macro", "full_quant"})):
            return
        if options["feature_set"] is None:
            model = str(prm.get("model_type", "xgboost" if eff_strategy == "PureMLStrategy" else "logistic_regression")).lower()
            options["feature_set"] = "basic" if model == "logistic_regression" else "extended"
        if options["feature_set"] in {"macro", "full_quant"} and not provenance.get("input_manifest_id"):
            raise PersistenceInvariantError("Effective rich feature requirements require a durable input_manifest_id result input manifest")
        eff_fs = options["feature_set"]
        for ref_field in ("input_manifest_id", "calendar_snapshot_sha256", "fundamentals_snapshot_sha256"):
            prov_val = provenance.get(ref_field)
            for c_name, c_obj in (("metadata", meta), ("ml_diagnostics", ml_diag_ver if isinstance(ml_diag_ver, dict) else {})):
                if isinstance(c_obj, dict) and ref_field in c_obj and c_obj[ref_field] != prov_val:
                    raise PersistenceInvariantError(f"Contradictory {ref_field} between provenance and {c_name}")

        p4_keys = ("feature_set", "split_policy", "lookback_mode", "prediction_horizon_bars", "fundamental_lag_days", "include_missing_flags", "non_equity_fallback")
        body = cache.read_input_manifest(provenance["input_manifest_id"]) if provenance.get("input_manifest_id") else None
        source = pins.get("manifest_body")
        if source:
            if source.get("schema_version") not in SUPPORTED_INPUT_MANIFEST_SCHEMA_VERSIONS:
                raise PersistenceInvariantError("Unsupported source input manifest schema_version")
            if source.get("feature_schema_version", FEATURE_SCHEMA_VERSION) not in SUPPORTED_FEATURE_SCHEMA_VERSIONS:
                raise PersistenceInvariantError("Unsupported source feature_schema_version")
        if provenance.get("input_manifest_id"):
            if body.get("schema_version") not in SUPPORTED_INPUT_MANIFEST_SCHEMA_VERSIONS:
                raise PersistenceInvariantError("Unsupported result input manifest schema_version")
            manifest_fsv = body.get("feature_schema_version", FEATURE_SCHEMA_VERSION)
            if manifest_fsv not in SUPPORTED_FEATURE_SCHEMA_VERSIONS:
                raise PersistenceInvariantError("Unsupported result feature_schema_version")
            if provenance.get("feature_schema_version", FEATURE_SCHEMA_VERSION) != manifest_fsv or any(v != manifest_fsv for v in observed_fsv):
                raise PersistenceInvariantError("Result provenance, manifest and fitted feature_schema_version contradict")
            req_adj = (body.get("primary_ohlcv") or {}).get("requested_adjustment")
            if req_adj is not None and _canon_tv_adj(req_adj) != _canon_tv_adj(pins["adjustment"]):
                raise PersistenceInvariantError("Effective saved requested adjustment contradicts its result input manifest")
            version = body.get("transform_version", "train_only_zscore_winsor_v1")
            if version not in SUPPORTED_TRANSFORM_VERSIONS:
                raise PersistenceInvariantError("Unsupported result manifest transform_version")
            if version != provenance.get("transform_version") or any(v != version for v in observed_tv):
                raise PersistenceInvariantError("Result manifest, provenance and fitted transform versions contradict")
            for key in p4_keys:
                recorded = body.get("requested_feature_set" if key == "feature_set" else key)
                if recorded is None or options[key] != recorded:
                    raise PersistenceInvariantError(f"Effective saved config {key} contradicts its result input manifest")

        def _check_container_p4(c_obj: dict[str, Any], c_name: str, keys: tuple[str, ...], *, check_plain_fs: bool = False) -> None:
            for key in keys:
                rec_key = "requested_feature_set" if key == "feature_set" else key
                if rec_key in c_obj and c_obj[rec_key] is not None and options[key] != c_obj[rec_key]:
                    raise PersistenceInvariantError(f"Effective saved config {key} contradicts {c_name}.{rec_key}")
            if check_plain_fs and "feature_set" in c_obj and c_obj["feature_set"] is not None and options["feature_set"] != c_obj["feature_set"]:
                raise PersistenceInvariantError(f"Effective saved config feature_set contradicts {c_name}.feature_set")

        _check_container_p4(meta, "metadata", p4_keys, check_plain_fs=True)
        meta_prm_obj = meta.get("params") if kind == "backtest" else meta.get("base_params")
        if isinstance(meta_prm_obj, dict):
            _check_container_p4(meta_prm_obj, "metadata.params" if kind == "backtest" else "metadata.base_params", p4_keys, check_plain_fs=True)
        if isinstance(ml_diag_ver, dict) and ml_diag_ver:
            _check_container_p4(ml_diag_ver, "ml_diagnostics", p4_keys, check_plain_fs=False)
            if "feature_set" in ml_diag_ver and ml_diag_ver["feature_set"] is not None:
                if ml_diag_ver.get("effective_feature_set") is not None and ml_diag_ver["feature_set"] != ml_diag_ver["effective_feature_set"]:
                    raise PersistenceInvariantError("ml_diagnostics feature_set contradicts effective_feature_set")
                if ml_diag_ver.get("feature_fallback_reason") is None and ml_diag_ver["feature_set"] != eff_fs:
                    raise PersistenceInvariantError("Effective saved config feature_set contradicts ml_diagnostics.feature_set")
        _check_container_p4(provenance, "data_provenance", ("feature_set", "split_policy"), check_plain_fs=False)
        for si, st in enumerate(all_states):
            _check_container_p4(st, f"fitted_transforms[{si}]", ("feature_set", "include_missing_flags", "non_equity_fallback"), check_plain_fs=False)

        if source and source.get("transform_version", "train_only_zscore_winsor_v1") != provenance.get("transform_version"):
            raise PersistenceInvariantError("Source and result transform versions contradict")
    except ValueError as exc:
        raise PersistenceInvariantError(str(exc)) from exc


def _classify_dataset_source(raw: Any) -> tuple[str, str]:
    """Maps a requested dataset id to (expected provider kind, normalized id)."""
    if not isinstance(raw, str) or not raw.strip():
        raise PersistenceInvariantError(f"Invalid dataset identity: {raw!r}")
    s = raw.strip().upper()
    if s == "LEGACY:SPY_5Y":
        return "legacy_csv", s
    if s.startswith("LEGACY_CSV:"):
        return "legacy_csv_local", s
    if s.startswith("LEGACY:"):
        raise PersistenceInvariantError(f"Unknown legacy dataset identity: {raw!r}")
    return "tradingview", s


def _check_tv_identity_consistency(candidates: list[Any], canon_sym: str, cache: Any) -> None:
    """Requested / metadata / provenance identities must all resolve to the verified canonical symbol."""
    if not isinstance(canon_sym, str) or ":" not in canon_sym or not all(part.strip() for part in canon_sym.split(":", 1)):
        raise PersistenceInvariantError(f"Invalid or missing TradingView canonical_symbol: {canon_sym!r}")
    for cand in candidates:
        if cand in (None, ""):
            continue
        s = str(cand).strip().upper()
        if s.startswith("LEGACY"):
            raise PersistenceInvariantError(f"Legacy identity {cand!r} contradicts TradingView instrument {canon_sym}.")
        if ":" in s:
            if s != canon_sym:
                raise PersistenceInvariantError(
                    f"Requested/recorded instrument {s} contradicts resolved instrument {canon_sym}."
                )
            continue
        if canon_sym.split(":", 1)[1] == s:
            continue
        resolver = getattr(getattr(cache, "provider", None), "resolver", None)
        resolved = None
        try:
            if resolver is not None:
                fn = getattr(resolver, "resolve_offline", None) or resolver.resolve
                resolved = getattr(fn(s), "canonical_symbol", None)
        except Exception:
            resolved = None
        if resolved != canon_sym:
            raise PersistenceInvariantError(
                f"Bare symbol {s} does not resolve to verified instrument {canon_sym} (resolved={resolved!r})."
            )


def create_wal_safe_backup(db_path: Path, target_ver: int) -> Path:
    """Creates an online WAL-safe SQLite backup and verifies PRAGMA integrity_check == 'ok'."""
    safe_name = _SAFE_DB_NAME_RE.sub("_", db_path.name)
    backup_path = db_path.parent / f"{safe_name}.pre_v{int(target_ver)}.{_utc_backup_stamp()}.bak"
    if backup_path.exists():
        # Extremely rare same-microsecond collision guard
        time.sleep(0.001)
        backup_path = db_path.parent / f"{safe_name}.pre_v{int(target_ver)}.{_utc_backup_stamp()}.bak"

    src = sqlite3.connect(str(db_path), timeout=10.0)
    dst = sqlite3.connect(str(backup_path), timeout=10.0)
    try:
        src.backup(dst)
        dst.commit()
    finally:
        dst.close()
        src.close()

    _fsync_path(backup_path)
    _fsync_path(backup_path.parent)

    chk = sqlite3.connect(f"file:{backup_path}?mode=ro", uri=True, timeout=10.0)
    try:
        row = chk.execute("PRAGMA integrity_check").fetchone()
    finally:
        chk.close()
    if row is None or str(row[0]).lower() != "ok":
        raise RuntimeError(f"SQLite backup integrity check failed for {backup_path}: {row!r}")
    return backup_path


_REQUIRED_BASE_RUNS_COLS: frozenset[str] = frozenset(
    {
        "run_id",
        "created_at",
        "label",
        "ticker",
        "dataset_id",
        "strategy",
        "strategy_label",
        "effective_start",
        "effective_end",
        "simulated_days",
        "config_json",
        "metrics_json",
        "metadata_json",
        "ml_summary_json",
        "equity_series_json",
    }
)
_REQUIRED_V1_INDEXES: frozenset[str] = frozenset(
    {"idx_snapshot_refs_sha", "idx_snapshot_refs_run"}
)


def _restore_state_path(tp: Path) -> Path:
    safe_name = _SAFE_DB_NAME_RE.sub("_", tp.name)
    return tp.parent / f".{safe_name}.restore_state.json"


def _write_restore_state(state_path: Path, payload: dict[str, Any]) -> None:
    tmp_p = state_path.parent / f"{state_path.name}.{uuid.uuid4().hex[:8]}.tmp"
    data = (json.dumps(payload, sort_keys=True, indent=2) + "\n").encode("utf-8")
    with tmp_p.open("wb") as fh:
        fh.write(data)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp_p, state_path)
    _fsync_path(state_path.parent)


def _strict_unlink_sidecars(tp: Path, *, _unlink_fn: Callable[[Path], None] | None = None) -> None:
    """Removes WAL/SHM sidecars strictly; raises RuntimeError on failure so callers roll back."""
    unlinker = _unlink_fn or (lambda p: p.unlink())
    for suffix in ("-wal", "-shm"):
        sp = Path(f"{tp}{suffix}")
        if sp.exists() or sp.is_symlink():
            try:
                unlinker(sp)
            except OSError as exc:
                raise RuntimeError(f"Failed to remove SQLite sidecar {sp}: {exc}") from exc


def _atomic_copy_replace(src: Path, dst: Path) -> None:
    """Copies src onto a sibling temp file, fsyncs, and atomically replaces dst (preserving src)."""
    tmp_p = dst.parent / f".{dst.name}.copy.{uuid.uuid4().hex[:8]}.tmp"
    try:
        shutil.copyfile(src, tmp_p)
        _fsync_path(tmp_p)
        os.replace(tmp_p, dst)
        _fsync_path(dst)
        _fsync_path(dst.parent)
    except Exception:
        try:
            if tmp_p.exists():
                tmp_p.unlink()
        except OSError:
            pass
        raise


def _compute_db_logical_digest(conn: sqlite3.Connection, label: str) -> tuple[dict[str, Any], str]:
    """Validates SQLite integrity, required schema/indexes, and hashes ALL table schemas + row contents."""
    row = conn.execute("PRAGMA integrity_check").fetchone()
    if row is None or str(row[0]).lower() != "ok":
        raise RuntimeError(f"SQLite integrity check failed for {label}: {row!r}")

    schema_rows = conn.execute(
        "SELECT type, name, tbl_name, sql FROM sqlite_master "
        "WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name"
    ).fetchall()
    tables = sorted(str(r[1]) for r in schema_rows if str(r[0]) == "table")
    indexes = {str(r[1]) for r in schema_rows if str(r[0]) == "index"}
    if "runs" not in tables:
        raise RuntimeError(f"{label} missing required 'runs' table: {tables}")

    runs_cols = {str(r[1]) for r in conn.execute("PRAGMA table_info(runs)").fetchall()}
    missing_base = sorted(_REQUIRED_BASE_RUNS_COLS - runs_cols)
    if missing_base:
        raise RuntimeError(f"{label} 'runs' table missing required base columns: {missing_base}")

    schema_ver = 0
    if "schema_migrations" in tables:
        v_row = conn.execute("SELECT MAX(version) FROM schema_migrations").fetchone()
        schema_ver = int(v_row[0]) if v_row and v_row[0] is not None else 0
        if schema_ver >= 1:
            req_prov = {c for c, _ in _RUNS_PROVENANCE_COLUMNS}
            missing_prov = sorted(req_prov - runs_cols)
            if missing_prov:
                raise RuntimeError(f"{label} claims schema v{schema_ver} but lacks columns: {missing_prov}")
            if "snapshot_refs" not in tables:
                raise RuntimeError(f"{label} claims schema v{schema_ver} but lacks 'snapshot_refs' table")
            missing_idx = sorted(_REQUIRED_V1_INDEXES - indexes)
            if missing_idx:
                raise RuntimeError(f"{label} claims schema v{schema_ver} but lacks indexes: {missing_idx}")

    hasher = hashlib.sha256()
    hasher.update(b"SCHEMA\0")
    hasher.update(
        json.dumps(
            [[str(r[0]), str(r[1]), str(r[2]), str(r[3] or "")] for r in schema_rows],
            separators=(",", ":"),
        ).encode("utf-8")
    )
    table_counts: dict[str, int] = {}
    for tbl in tables:
        hasher.update(f"\nTABLE:{tbl}\0".encode("utf-8"))
        q_tbl = '"' + tbl.replace('"', '""') + '"'
        col_info = conn.execute(f"PRAGMA table_info({q_tbl})").fetchall()
        col_names = [str(c[1]) for c in col_info]
        # Canonical row serialization sorted lexicographically for order-independent exact content parity
        encoded_rows: list[str] = []
        for r in conn.execute(f"SELECT * FROM {q_tbl}").fetchall():
            vals: list[Any] = []
            for v in r:
                if isinstance(v, bytes):
                    vals.append({"__bytes__": v.hex()})
                else:
                    vals.append(v)
            encoded_rows.append(json.dumps(vals, separators=(",", ":"), ensure_ascii=False))
        encoded_rows.sort()
        table_counts[tbl] = len(encoded_rows)
        hasher.update(json.dumps(col_names, separators=(",", ":")).encode("utf-8"))
        for er in encoded_rows:
            hasher.update(b"\n")
            hasher.update(er.encode("utf-8"))

    meta = {
        "tables": tables,
        "runs_count": table_counts.get("runs", 0),
        "table_counts": table_counts,
        "schema_version": schema_ver,
    }
    return meta, hasher.hexdigest()


def _inspect_sqlite_digest_ro(db_fp: Path, label: str) -> tuple[dict[str, Any], str]:
    chk = sqlite3.connect(f"file:{db_fp}?mode=ro", uri=True, timeout=5.0)
    try:
        return _compute_db_logical_digest(chk, label)
    finally:
        chk.close()


def _acquire_exclusive_target_conn(tp: Path) -> sqlite3.Connection:
    """Opens ``tp`` and acquires a continuous kernel SQLite EXCLUSIVE lock until closed."""
    conn = sqlite3.connect(str(tp), isolation_level=None, timeout=0.05)
    try:
        conn.execute("PRAGMA busy_timeout=50")
        # Closing a separate fsync fd releases POSIX locks on this inode. Let SQLite sync it.
        conn.execute("PRAGMA synchronous=FULL")
        conn.execute("PRAGMA locking_mode=EXCLUSIVE")
        conn.execute("BEGIN EXCLUSIVE")
        conn.execute("COMMIT")
    except sqlite3.Error as exc:
        try:
            conn.close()
        except Exception:
            pass
        raise RuntimeError(
            f"Target database is actively locked/in use or unreadable; aborting offline operation: {exc}"
        ) from exc
    return conn


def _backup_file_into_exclusive_conn(src_path: Path, dst_conn: sqlite3.Connection) -> None:
    """Copies ``src_path`` into ``dst_conn`` via SQLite Connection.backup() keeping destination inode unchanged."""
    src = sqlite3.connect(f"file:{src_path}?mode=ro", uri=True, timeout=10.0)
    try:
        src.backup(dst_conn)
    finally:
        src.close()


def _safe_unlink_quiet(p: Path | None) -> None:
    if p is None:
        return
    try:
        if p.exists() or p.is_symlink():
            p.unlink()
    except OSError:
        pass


def recover_interrupted_restore(
    target_db_path: Path | str,
    *,
    _hook: Callable[[str, dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    """Recovers deterministically after a crash/SIGKILL during restore_from_backup() (P2-10C/D).

    Locks the target database with PRAGMA locking_mode=EXCLUSIVE before inspecting it or
    touching any sidecar. Never overwrites a changed/newly written target or unlinks a live
    WAL if its logical digest diverges from both original and candidate; fails closed while
    preserving state and rollback artifacts when ambiguous.

    Idempotent: calling again after recovery returns ``{'status': 'clean'}``.
    """
    tp = Path(target_db_path).resolve()
    state_p = _restore_state_path(tp)
    if not state_p.exists():
        return {"status": "clean", "target_path": str(tp)}

    locks_dir = tp.parent / "locks"
    locks_dir.mkdir(parents=True, exist_ok=True)
    lock_path = locks_dir / "db_migration.lock"
    lock_fh = lock_path.open("a+", encoding="utf-8")
    excl_conn: sqlite3.Connection | None = None
    try:
        try:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError(
                f"Another migration or restoration already holds {lock_path}; aborting recovery."
            ) from exc

        if not state_p.exists():
            return {"status": "clean", "target_path": str(tp)}

        st = json.loads(state_p.read_text(encoding="utf-8"))
        phase = str(st.get("state") or "")
        rb_raw = st.get("rollback_bundle")
        rb_path = Path(rb_raw) if rb_raw else None
        tmp_raw = st.get("tmp_candidate")
        tmp_path = Path(tmp_raw) if tmp_raw else None
        backup_digest = st.get("backup_digest")
        rollback_digest = st.get("rollback_digest")

        if _hook is not None:
            _hook("before_recover", {"state": phase, "target_path": tp, "rollback_bundle": rb_path})

        # Lock target BEFORE inspecting its contents or unlinking any WAL/SHM sidecar.
        cur_dig: str | None = None
        if tp.exists():
            excl_conn = _acquire_exclusive_target_conn(tp)
            try:
                _, cur_dig = _compute_db_logical_digest(excl_conn, "existing target under EXCLUSIVE lock")
            except Exception:
                cur_dig = None

        if phase == "verified":
            if not tp.exists() or excl_conn is None or cur_dig is None:
                raise RuntimeError(
                    f"Interrupted verified target is missing or unreadable; retaining rollback artifacts at {rb_path} and {state_p}."
                )
            if backup_digest and cur_dig != backup_digest:
                raise RuntimeError(
                    f"Interrupted verified target digest {cur_dig} != backup_digest {backup_digest}; "
                    f"refusing to overwrite or unlink live sidecars; retaining rollback artifacts."
                )
            excl_conn.execute("PRAGMA journal_mode=DELETE")
            _strict_unlink_sidecars(tp)
            _fsync_path(tp.parent)
            meta, dig = _compute_db_logical_digest(excl_conn, "recovered target (verified)")
            if backup_digest and dig != backup_digest:
                raise RuntimeError(
                    f"Interrupted verified target digest {dig} != backup_digest {backup_digest}; retaining rollback artifacts."
                )
            excl_conn.close()
            excl_conn = None
            _safe_unlink_quiet(rb_path)
            _safe_unlink_quiet(tmp_path)
            _safe_unlink_quiet(state_p)
            return {"status": "recovered_forward", "target_path": str(tp), "runs_count": meta["runs_count"], "digest": dig}

        if rollback_digest and (rb_path is None or not rb_path.exists()):
            raise RuntimeError(
                f"Restore journal references rollback_digest {rollback_digest} but rollback bundle is missing; "
                f"preserving state at {state_p}."
            )

        # Incomplete/interrupted before verification: preserve original target records!
        if rb_path is not None and rb_path.exists():
            _, rb_dig = _inspect_sqlite_digest_ro(rb_path, "rollback bundle")
            if rollback_digest and rb_dig != rollback_digest:
                raise RuntimeError(
                    f"Rollback bundle digest {rb_dig} != expected {rollback_digest}; aborting recovery."
                )

            if tp.exists():
                if excl_conn is None or cur_dig is None:
                    raise RuntimeError(
                        f"Target database is unreadable or ambiguous during recovery; "
                        f"refusing to overwrite or unlink live sidecars; preserving {rb_path} and {state_p}."
                    )
                matches_original = cur_dig == rb_dig
                matches_candidate = bool(backup_digest and cur_dig == backup_digest)
                if not matches_original and not matches_candidate:
                    raise RuntimeError(
                        f"Target database digest {cur_dig} diverges from both rollback ({rb_dig}) and "
                        f"candidate ({backup_digest}); refusing to overwrite or unlink live WAL; "
                        f"preserving state at {state_p} and rollback bundle at {rb_path}."
                    )
                # Fold WAL into main DB while holding EXCLUSIVE lock.
                excl_conn.execute("PRAGMA journal_mode=DELETE")
                if not matches_original:
                    _backup_file_into_exclusive_conn(rb_path, excl_conn)
            else:
                _atomic_copy_replace(rb_path, tp)
                excl_conn = _acquire_exclusive_target_conn(tp)
                excl_conn.execute("PRAGMA journal_mode=DELETE")

            _strict_unlink_sidecars(tp)
            _fsync_path(tp.parent)
            chk_meta, chk_dig = _compute_db_logical_digest(excl_conn, "rolled-back target")
            if chk_dig != rb_dig:
                raise RuntimeError(
                    f"Post-recovery digest mismatch ({chk_dig} != {rb_dig}); retaining rollback bundle {rb_path}."
                )
            excl_conn.close()
            excl_conn = None
            _safe_unlink_quiet(rb_path)
            _safe_unlink_quiet(tmp_path)
            _safe_unlink_quiet(state_p)
            return {"status": "recovered_rollback", "target_path": str(tp), "runs_count": chk_meta["runs_count"], "digest": chk_dig}

        # No rollback bundle existed (crash before rollback capture or empty destination)
        if phase == "replacing" and not rollback_digest and tp.exists():
            if cur_dig is None:
                raise RuntimeError(
                    f"Empty-destination restore target is unreadable/ambiguous; preserving state at {state_p}."
                )
            if backup_digest and cur_dig != backup_digest:
                raise RuntimeError(
                    f"Target database digest {cur_dig} diverges from restore candidate {backup_digest}; "
                    f"refusing to overwrite/delete newly written target; preserving state at {state_p}."
                )
        if excl_conn is not None:
            excl_conn.close()
            excl_conn = None
        _safe_unlink_quiet(tmp_path)
        _safe_unlink_quiet(state_p)
        return {"status": "recovered_pre_replace", "target_path": str(tp)}
    finally:
        if excl_conn is not None:
            try:
                excl_conn.close()
            except Exception:
                pass
        try:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        lock_fh.close()


def restore_from_backup(
    backup_path: Path | str,
    target_db_path: Path | str,
    *,
    _hook: Callable[[str, dict[str, Any]], None] | None = None,
    _unlink_sidecar_fn: Callable[[Path], None] | None = None,
) -> dict[str, Any]:
    """Failure-safe offline SQLite restoration with continuous EXCLUSIVE locking (P2-10A/B/C/D).

    Holds a kernel SQLite ``PRAGMA locking_mode=EXCLUSIVE`` lock on the destination inode across
    rollback capture, WAL folding, SQLite-native ``Connection.backup()`` replacement, sidecar
    cleanup, verification, and rollback. Keeping the inode unchanged ensures no external writer
    can commit a late row during the critical interval. Uses a durable state journal for crash
    recovery via ``recover_interrupted_restore()``.
    """
    bp = Path(backup_path).resolve()
    tp = Path(target_db_path).resolve()
    if not bp.exists() or not bp.is_file():
        raise FileNotFoundError(f"Backup file not found: {bp}")

    tp.parent.mkdir(parents=True, exist_ok=True)
    locks_dir = tp.parent / "locks"
    locks_dir.mkdir(parents=True, exist_ok=True)
    lock_path = locks_dir / "db_migration.lock"
    state_p = _restore_state_path(tp)

    def _fire(stage: str, ctx: dict[str, Any]) -> None:
        if _hook is not None:
            _hook(stage, ctx)

    lock_fh = lock_path.open("a+", encoding="utf-8")
    excl_conn: sqlite3.Connection | None = None
    tmp_candidate: Path | None = None
    rollback_bundle: Path | None = None
    rb_digest: str | None = None
    target_replaced = False
    target_created_empty = False
    preserve_recovery_artifacts = False
    owns_state_journal = False
    try:
        try:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError(
                f"Another migration or restoration already holds {lock_path}; aborting."
            ) from exc

        if state_p.exists():
            raise RuntimeError(
                f"Unresolved interrupted restore state found at {state_p}; run recover_interrupted_restore() first."
            )

        ctx: dict[str, Any] = {"backup_path": bp, "target_path": tp, "state_path": state_p}
        _fire("after_lock", ctx)

        # Validate source backup read-only (integrity + required schema/indexes + full logical digest)
        src_meta, src_digest = _inspect_sqlite_digest_ro(bp, "source backup")
        _fire("after_backup_read", ctx)

        # Build isolated candidate DB in the same directory so it is verified before touching target
        nonce = uuid.uuid4().hex[:12]
        safe_name = _SAFE_DB_NAME_RE.sub("_", tp.name)
        tmp_candidate = tp.parent / f".{safe_name}.restore.{nonce}.tmp"
        ctx["tmp_candidate"] = tmp_candidate
        _write_restore_state(
            state_p,
            {
                "state": "preparing",
                "target_path": str(tp),
                "backup_path": str(bp),
                "tmp_candidate": str(tmp_candidate),
                "rollback_bundle": None,
                "backup_digest": src_digest,
                "rollback_digest": None,
            },
        )
        owns_state_journal = True
        _fire("after_tmp_create", ctx)

        src = sqlite3.connect(f"file:{bp}?mode=ro", uri=True, timeout=10.0)
        dst = sqlite3.connect(str(tmp_candidate), timeout=10.0)
        try:
            src.backup(dst)
            dst.execute("PRAGMA journal_mode=DELETE")
            dst.commit()
        finally:
            dst.close()
            src.close()
        _fsync_path(tmp_candidate)
        _fire("after_backup_exec", ctx)

        cand_meta, cand_digest = _inspect_sqlite_digest_ro(tmp_candidate, "restored candidate")
        if cand_digest != src_digest:
            raise RuntimeError(
                f"Candidate logical content parity mismatch vs backup: {cand_digest} != {src_digest}"
            )
        _fire("after_candidate_integrity", ctx)

        _fire("before_rollback_capture", ctx)

        if tp.exists():
            # Acquire a CONTINUOUS SQLite EXCLUSIVE OS lock on the target inode (held through verify/rollback!)
            excl_conn = _acquire_exclusive_target_conn(tp)
            _, live_digest = _compute_db_logical_digest(excl_conn, "live target under EXCLUSIVE lock")

            rollback_bundle = tp.parent / f".{safe_name}.rollback.{nonce}.bak"
            ctx["rollback_bundle"] = rollback_bundle
            t_dst = sqlite3.connect(str(rollback_bundle), timeout=10.0)
            try:
                excl_conn.backup(t_dst)
                t_dst.execute("PRAGMA journal_mode=DELETE")
                t_dst.commit()
            finally:
                t_dst.close()
            _fsync_path(rollback_bundle)

            _, rb_digest = _inspect_sqlite_digest_ro(rollback_bundle, "target rollback snapshot")
            if rb_digest != live_digest:
                raise RuntimeError(
                    f"Rollback snapshot logical digest mismatch ({rb_digest} != {live_digest}); aborting before replace."
                )

            _write_restore_state(
                state_p,
                {
                    "state": "rollback_captured",
                    "target_path": str(tp),
                    "backup_path": str(bp),
                    "tmp_candidate": str(tmp_candidate),
                    "rollback_bundle": str(rollback_bundle),
                    "backup_digest": src_digest,
                    "rollback_digest": rb_digest,
                },
            )
            _fire("after_rollback_capture", ctx)

            # Fold WAL into main DB file while STILL holding PRAGMA locking_mode=EXCLUSIVE (no lock gap!)
            excl_conn.execute("PRAGMA journal_mode=DELETE")
            _write_restore_state(
                state_p,
                {
                    "state": "replacing",
                    "target_path": str(tp),
                    "backup_path": str(bp),
                    "tmp_candidate": str(tmp_candidate),
                    "rollback_bundle": str(rollback_bundle),
                    "backup_digest": src_digest,
                    "rollback_digest": rb_digest,
                },
            )
        else:
            _write_restore_state(
                state_p,
                {
                    "state": "replacing",
                    "target_path": str(tp),
                    "backup_path": str(bp),
                    "tmp_candidate": str(tmp_candidate),
                    "rollback_bundle": None,
                    "backup_digest": src_digest,
                    "rollback_digest": None,
                },
            )

        _fire("before_replace", ctx)

        # Replace target contents IN-PLACE via SQLite Connection.backup() while excl_conn keeps EXCLUSIVE
        # lock on the original inode (no os.replace lock gap!).
        if excl_conn is None:
            try:
                empty_fd = os.open(str(tp), os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o644)
                os.close(empty_fd)
            except FileExistsError as exc:
                raise RuntimeError(
                    f"Target database appeared concurrently at {tp}; refusing to overwrite."
                ) from exc
            excl_conn = _acquire_exclusive_target_conn(tp)
            target_created_empty = True
            existing_tbls = excl_conn.execute(
                "SELECT count(*) FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
            ).fetchone()
            if existing_tbls and int(existing_tbls[0]) > 0:
                target_created_empty = False
                raise RuntimeError(
                    f"Newly created target {tp} already contains user tables; refusing to overwrite."
                )

        _backup_file_into_exclusive_conn(tmp_candidate, excl_conn)
        target_replaced = True
        _fire("during_replace", ctx)

        _strict_unlink_sidecars(tp, _unlink_fn=_unlink_sidecar_fn)
        _fire("after_sidecar_cleanup", ctx)

        _fsync_path(tp.parent)

        # Verify strictly through the same exclusive connection (no independent open of locked target).
        final_meta, final_digest = _compute_db_logical_digest(excl_conn, "restored target")
        if final_digest != src_digest:
            raise RuntimeError(
                f"Restored target logical digest mismatch: {final_digest} != {src_digest}"
            )
        _fire("after_replace", ctx)

        _write_restore_state(
            state_p,
            {
                "state": "verified",
                "target_path": str(tp),
                "backup_path": str(bp),
                "tmp_candidate": str(tmp_candidate),
                "rollback_bundle": str(rollback_bundle) if rollback_bundle else None,
                "backup_digest": src_digest,
                "rollback_digest": rb_digest,
            },
        )
        _fire("before_rollback_cleanup", ctx)

        excl_conn.close()
        excl_conn = None

        _safe_unlink_quiet(tmp_candidate)
        tmp_candidate = None
        _safe_unlink_quiet(rollback_bundle)
        rollback_bundle = None
        _safe_unlink_quiet(state_p)
        return {
            "status": "restored",
            "backup_path": str(bp),
            "target_path": str(tp),
            "tables": final_meta["tables"],
            "runs_count": final_meta["runs_count"],
            "digest": final_digest,
        }
    except Exception as orig_exc:
        if target_replaced and rollback_bundle is not None and rollback_bundle.exists():
            try:
                if excl_conn is None:
                    excl_conn = _acquire_exclusive_target_conn(tp)
                excl_conn.execute("PRAGMA journal_mode=DELETE")
                _backup_file_into_exclusive_conn(rollback_bundle, excl_conn)
                _strict_unlink_sidecars(tp)
                _fsync_path(tp.parent)
                _, chk_dig = _compute_db_logical_digest(excl_conn, "rolled-back target")
                if rb_digest is not None and chk_dig != rb_digest:
                    raise RuntimeError(f"rollback digest mismatch: {chk_dig} != {rb_digest}")
                excl_conn.close()
                excl_conn = None
            except Exception as rec_exc:
                # Retain rollback_bundle and state journal for manual/restart recovery!
                preserve_recovery_artifacts = True
                if excl_conn is not None:
                    try:
                        excl_conn.close()
                    except Exception:
                        pass
                    excl_conn = None
                raise RuntimeError(
                    f"Restore failed ({orig_exc}) AND automatic rollback failed ({rec_exc}); "
                    f"recovery artifacts preserved at {rollback_bundle} and {state_p}."
                ) from orig_exc
        else:
            if target_created_empty and rollback_bundle is None:
                _safe_unlink_quiet(tp)
                _safe_unlink_quiet(Path(f"{tp}-wal"))
                _safe_unlink_quiet(Path(f"{tp}-shm"))
            if excl_conn is not None:
                try:
                    excl_conn.close()
                except Exception:
                    pass
                excl_conn = None
        if not preserve_recovery_artifacts:
            _safe_unlink_quiet(tmp_candidate)
            _safe_unlink_quiet(rollback_bundle)
            if owns_state_journal:
                _safe_unlink_quiet(state_p)
        raise
    finally:
        if excl_conn is not None:
            try:
                excl_conn.close()
            except Exception:
                pass
        try:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        lock_fh.close()


def _create_base_tables(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS runs (
            run_id TEXT PRIMARY KEY,
            created_at REAL NOT NULL,
            label TEXT NOT NULL,
            ticker TEXT NOT NULL,
            dataset_id TEXT NOT NULL,
            strategy TEXT NOT NULL,
            strategy_label TEXT NOT NULL,
            effective_start TEXT NOT NULL,
            effective_end TEXT NOT NULL,
            simulated_days INTEGER NOT NULL,
            config_json TEXT NOT NULL,
            metrics_json TEXT NOT NULL,
            metadata_json TEXT NOT NULL,
            ml_summary_json TEXT,
            equity_series_json TEXT NOT NULL,
            provider TEXT NOT NULL DEFAULT 'legacy_unknown',
            canonical_symbol TEXT,
            interval TEXT NOT NULL DEFAULT '1D',
            adjustment TEXT,
            session_type TEXT,
            snapshot_sha256 TEXT,
            replay_manifest_id TEXT,
            dataset_version INTEGER,
            fetched_at_utc TEXT,
            provenance_json TEXT
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS jobs (
            job_id TEXT PRIMARY KEY,
            kind TEXT NOT NULL,
            label TEXT NOT NULL,
            status TEXT NOT NULL,
            created_at REAL NOT NULL,
            started_at REAL,
            finished_at REAL,
            progress_pct INTEGER NOT NULL DEFAULT 0,
            message TEXT NOT NULL DEFAULT '',
            error TEXT,
            config_json TEXT NOT NULL,
            result_json TEXT
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS snapshot_refs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id TEXT NOT NULL,
            kind TEXT NOT NULL DEFAULT 'ohlcv',
            snapshot_sha256 TEXT NOT NULL,
            replay_manifest_id TEXT,
            logical_key_json TEXT,
            dataset_version INTEGER,
            created_at_utc TEXT NOT NULL,
            FOREIGN KEY (run_id) REFERENCES runs(run_id) ON DELETE CASCADE
        )
        """
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_snapshot_refs_sha ON snapshot_refs(kind, snapshot_sha256)"
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_snapshot_refs_run ON snapshot_refs(run_id)"
    )


def _table_exists(conn: sqlite3.Connection, table_name: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
        (table_name,),
    ).fetchone()
    return row is not None


def _existing_columns(conn: sqlite3.Connection, table_name: str) -> set[str]:
    return {str(r[1]) for r in conn.execute(f"PRAGMA table_info({table_name})").fetchall()}


class RunHistoryStore:
    """Thread-safe SQLite store with WAL-safe v1 migrations and atomic snapshot_refs coordination."""

    def __init__(
        self,
        db_path: Path | str | None = None,
        *,
        migration_hook: Callable[[sqlite3.Connection, str], None] | None = None,
    ):
        self.db_path = Path(db_path).resolve() if db_path is not None else get_default_db_path()
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.locks_dir = self.db_path.parent / "locks"
        self.migration_lock_path = self.locks_dir / "db_migration.lock"
        self.last_backup_path: Path | None = None
        self._lock = threading.Lock()
        self._closed = False
        self._migration_hook = migration_hook

        self._run_startup_migrations()

        self._conn = sqlite3.connect(
            str(self.db_path),
            check_same_thread=False,
            isolation_level=None,
            timeout=10.0,
        )
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA foreign_keys=ON")
            self._conn.execute("PRAGMA busy_timeout=5000")
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    """
                    UPDATE jobs
                    SET status = 'cancelled',
                        error = COALESCE(error, 'Interrupted by server restart'),
                        finished_at = COALESCE(finished_at, ?)
                    WHERE status IN ('queued', 'running')
                    """,
                    (time.time(),),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def _run_startup_migrations(self) -> None:
        self.locks_dir.mkdir(parents=True, exist_ok=True)
        lock_fh = self.migration_lock_path.open("a+", encoding="utf-8")
        try:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
            state_p = _restore_state_path(self.db_path)
            if state_p.exists():
                raise RuntimeError(
                    f"Unresolved interrupted restore state found at {state_p}; "
                    "run recover_interrupted_restore() before starting RunHistoryStore."
                )
            db_existed_before = self.db_path.exists() and self.db_path.stat().st_size > 0

            # Inspect existing schema under exclusive migration lock
            conn = sqlite3.connect(
                str(self.db_path),
                isolation_level=None,
                timeout=10.0,
            )
            try:
                conn.execute("PRAGMA busy_timeout=5000")
                conn.execute("PRAGMA foreign_keys=ON")
                conn.execute("PRAGMA journal_mode=WAL")

                has_runs = _table_exists(conn, "runs")
                has_ledger = _table_exists(conn, "schema_migrations")
                applied_versions: set[int] = set()
                if has_ledger:
                    applied_versions = {
                        int(r[0]) for r in conn.execute("SELECT version FROM schema_migrations").fetchall()
                    }

                if CURRENT_SCHEMA_VERSION in applied_versions:
                    # Already migrated: strict no-op (no duplicate backup)
                    return

                if db_existed_before and has_runs:
                    # Pre-v1 existing DB: WAL-safe online backup + integrity check BEFORE altering schema
                    conn.close()
                    conn = None
                    backup_path = create_wal_safe_backup(self.db_path, CURRENT_SCHEMA_VERSION)
                    self.last_backup_path = backup_path

                    conn = sqlite3.connect(
                        str(self.db_path),
                        isolation_level=None,
                        timeout=10.0,
                    )
                    conn.execute("PRAGMA busy_timeout=5000")
                    conn.execute("PRAGMA foreign_keys=ON")
                    conn.execute("PRAGMA journal_mode=WAL")

                # Explicit transactional migration: BEGIN IMMEDIATE -> DDL/ledger -> COMMIT
                conn.execute("BEGIN IMMEDIATE")
                try:
                    conn.execute(
                        """
                        CREATE TABLE IF NOT EXISTS schema_migrations (
                            version INTEGER PRIMARY KEY,
                            name TEXT NOT NULL,
                            applied_at_utc TEXT NOT NULL
                        )
                        """
                    )
                    if not has_runs:
                        _create_base_tables(conn)
                    else:
                        existing_cols = _existing_columns(conn, "runs")
                        for col_name, col_def in _RUNS_PROVENANCE_COLUMNS:
                            if col_name not in existing_cols:
                                conn.execute(f"ALTER TABLE runs ADD COLUMN {col_name} {col_def}")
                        if not _table_exists(conn, "jobs"):
                            conn.execute(
                                """
                                CREATE TABLE IF NOT EXISTS jobs (
                                    job_id TEXT PRIMARY KEY,
                                    kind TEXT NOT NULL,
                                    label TEXT NOT NULL,
                                    status TEXT NOT NULL,
                                    created_at REAL NOT NULL,
                                    started_at REAL,
                                    finished_at REAL,
                                    progress_pct INTEGER NOT NULL DEFAULT 0,
                                    message TEXT NOT NULL DEFAULT '',
                                    error TEXT,
                                    config_json TEXT NOT NULL,
                                    result_json TEXT
                                )
                                """
                            )
                        conn.execute(
                            """
                            CREATE TABLE IF NOT EXISTS snapshot_refs (
                                id INTEGER PRIMARY KEY AUTOINCREMENT,
                                run_id TEXT NOT NULL,
                                kind TEXT NOT NULL DEFAULT 'ohlcv',
                                snapshot_sha256 TEXT NOT NULL,
                                replay_manifest_id TEXT,
                                logical_key_json TEXT,
                                dataset_version INTEGER,
                                created_at_utc TEXT NOT NULL,
                                FOREIGN KEY (run_id) REFERENCES runs(run_id) ON DELETE CASCADE
                            )
                            """
                        )
                        conn.execute(
                            "CREATE INDEX IF NOT EXISTS idx_snapshot_refs_sha ON snapshot_refs(kind, snapshot_sha256)"
                        )
                        conn.execute(
                            "CREATE INDEX IF NOT EXISTS idx_snapshot_refs_run ON snapshot_refs(run_id)"
                        )

                    if self._migration_hook is not None:
                        self._migration_hook(conn, "before_ledger_commit")

                    conn.execute(
                        "INSERT INTO schema_migrations (version, name, applied_at_utc) VALUES (?, ?, ?)",
                        (CURRENT_SCHEMA_VERSION, "v1_provenance_and_snapshot_refs", _utc_now_iso()),
                    )
                    conn.execute("COMMIT")
                except Exception:
                    try:
                        conn.execute("ROLLBACK")
                    except Exception:
                        pass
                    raise
            finally:
                if conn is not None:
                    conn.close()
        finally:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
            lock_fh.close()

    @property
    def is_closed(self) -> bool:
        return self._closed

    def close(self) -> None:
        with self._lock:
            self._closed = True
            try:
                self._conn.close()
            except Exception:
                pass

    def get_schema_version(self) -> int:
        with self._lock:
            row = self._conn.execute("SELECT MAX(version) FROM schema_migrations").fetchone()
            return int(row[0]) if row and row[0] is not None else 0

    def get_referenced_snapshot_shas(self, kind: str = "ohlcv") -> set[str]:
        """Implements SnapshotReferenceProvider using a separate read-only WAL connection.

        Zero lock inversion: safe to invoke while GC holds Level 2 ``_snapshots_gc.lock (LOCK_EX)``.
        """
        if not self.db_path.exists():
            return set()
        ro_conn = sqlite3.connect(f"file:{self.db_path}?mode=ro", uri=True, timeout=10.0)
        try:
            ro_conn.execute("PRAGMA busy_timeout=5000")
            if not _table_exists(ro_conn, "snapshot_refs"):
                return set()
            rows = ro_conn.execute(
                "SELECT snapshot_sha256, replay_manifest_id FROM snapshot_refs WHERE kind = ?",
                (str(kind),),
            ).fetchall()
            if kind == "input_manifest":
                configs = ro_conn.execute("SELECT config_json FROM runs").fetchall()
                if _table_exists(ro_conn, "jobs"):
                    configs += ro_conn.execute("SELECT config_json FROM jobs WHERE status = 'completed'").fetchall()
                for (payload,) in configs:
                    cfg = json.loads(payload or "{}")
                    for owner in (cfg, cfg.get("params") or {}):
                        if owner.get("input_manifest_id"):
                            rows.append((owner["input_manifest_id"], None))
            if _table_exists(ro_conn, "jobs"):
                for (payload,) in ro_conn.execute("SELECT result_json FROM jobs WHERE status = 'completed' AND result_json IS NOT NULL"):
                    prov = (json.loads(payload).get("metadata") or {}).get("data_provenance") or {}
                    if kind == "input_manifest" and prov.get("input_manifest_id"):
                        rows.append((prov["input_manifest_id"], None))
                    if kind == "ohlcv" and prov.get("snapshot_sha256"):
                        rows.append((prov["snapshot_sha256"], prov.get("replay_manifest_id")))
                    for ref in prov.get("snapshot_refs") or []:
                        if ref.get("kind") == kind:
                            rows.append((ref.get("snapshot_sha256"), ref.get("replay_manifest_id")))
        finally:
            ro_conn.close()
        refs: set[str] = set()
        for snap_sha, manifest_id in rows:
            if _is_sha64(snap_sha):
                refs.add(snap_sha)
            if _is_sha64(manifest_id):
                refs.add(manifest_id)
        return refs

    def _insert_run_and_refs_atomic(
        self,
        *,
        run_id: str,
        created_at: float,
        auto_label: str,
        ticker: str,
        dataset_id: str,
        strategy: str,
        strat_label: str,
        effective_start: str,
        effective_end: str,
        simulated_days: int,
        config: dict[str, Any],
        metrics: dict[str, Any],
        meta: dict[str, Any],
        ml_summary: dict[str, Any] | None,
        compact_eq: list[dict[str, Any]],
        prov: dict[str, Any] | None,
        ref_snap_sha: str | None,
        ref_manifest_id: str | None,
        logical_key: dict[str, str] | None,
        verified_dataset_version: int | None = None,
        on_after_run_insert: Callable[[], None] | None = None,
        on_after_ref_insert: Callable[[], None] | None = None,
        cancel_event: threading.Event | None = None,
        commit_lock: threading.Lock | None = None,
        on_committed: Callable[[], None] | None = None,
    ) -> None:
        provider = str(prov.get("provider") or "legacy_unknown") if prov else "legacy_unknown"
        canonical_symbol = prov.get("canonical_symbol") if prov else None
        interval = str(prov.get("interval") or meta.get("interval") or "1D") if prov else "1D"
        adjustment = (
            prov.get("effective_adjustment_public")
            or prov.get("effective_adjustment")
            or prov.get("requested_adjustment")
        ) if prov else None
        session_type = (
            prov.get("effective_session_type")
            or prov.get("requested_session_type")
        ) if prov else None
        snap_sha = prov.get("snapshot_sha256") if prov else None
        manifest_id = prov.get("replay_manifest_id") if prov else None
        ds_ver = verified_dataset_version if verified_dataset_version is not None else (prov.get("dataset_version") if prov else None)
        fetched_at = prov.get("fetched_at_utc") if prov else None
        prov_json = json.dumps(prov, allow_nan=False) if prov is not None else None

        with self._lock:
            if cancel_event is not None and cancel_event.is_set():
                raise PersistenceCancelledError("Cancelled before persistence commit.")
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    """
                    INSERT OR REPLACE INTO runs (
                        run_id, created_at, label, ticker, dataset_id, strategy, strategy_label,
                        effective_start, effective_end, simulated_days,
                        config_json, metrics_json, metadata_json, ml_summary_json, equity_series_json,
                        provider, canonical_symbol, interval, adjustment, session_type,
                        snapshot_sha256, replay_manifest_id, dataset_version, fetched_at_utc, provenance_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        run_id,
                        created_at,
                        auto_label,
                        ticker,
                        dataset_id,
                        strategy,
                        strat_label,
                        effective_start,
                        effective_end,
                        simulated_days,
                        json.dumps(config, allow_nan=False),
                        json.dumps(metrics, allow_nan=False),
                        json.dumps(meta, allow_nan=False),
                        json.dumps(ml_summary, allow_nan=False) if ml_summary is not None else None,
                        json.dumps(compact_eq, allow_nan=False),
                        provider,
                        canonical_symbol,
                        interval,
                        adjustment,
                        session_type,
                        snap_sha,
                        manifest_id,
                        int(ds_ver) if ds_ver is not None else None,
                        fetched_at,
                        prov_json,
                    ),
                )
                # Replace any previous snapshot refs for this run_id atomically
                self._conn.execute("DELETE FROM snapshot_refs WHERE run_id = ?", (run_id,))
                if on_after_run_insert is not None:
                    on_after_run_insert()
                if _is_sha64(ref_snap_sha):
                    self._conn.execute(
                        """
                        INSERT INTO snapshot_refs (
                            run_id, kind, snapshot_sha256, replay_manifest_id,
                            logical_key_json, dataset_version, created_at_utc
                        ) VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            run_id,
                            "ohlcv",
                            ref_snap_sha,
                            ref_manifest_id if _is_sha64(ref_manifest_id) else None,
                            json.dumps(logical_key, sort_keys=True) if logical_key is not None else None,
                            int(ds_ver) if ds_ver is not None else None,
                            _utc_now_iso(),
                        ),
                    )
                    if on_after_ref_insert is not None:
                        on_after_ref_insert()
                # Phase 4: Atomically persist ALL additional multi-input snapshot refs
                # (ohlcv_splits, fundamentals, calendar, input_manifest) in the same BEGIN IMMEDIATE transaction!
                extra_refs = (prov.get("snapshot_refs") if isinstance(prov, dict) else None) or []
                seen_refs: set[tuple[str, str]] = {("ohlcv", ref_snap_sha)} if _is_sha64(ref_snap_sha) else set()
                in_mid = prov.get("input_manifest_id") if isinstance(prov, dict) else None
                if _is_sha64(in_mid) and ("input_manifest", in_mid) not in seen_refs:
                    seen_refs.add(("input_manifest", in_mid))
                    self._conn.execute(
                        """
                        INSERT INTO snapshot_refs (
                            run_id, kind, snapshot_sha256, replay_manifest_id,
                            logical_key_json, dataset_version, created_at_utc
                        ) VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            run_id,
                            "input_manifest",
                            in_mid,
                            in_mid,
                            json.dumps(
                                {
                                    "role": "input_manifest",
                                    "canonical_symbol": canonical_symbol,
                                    "interval": interval,
                                },
                                sort_keys=True,
                            ),
                            int(ds_ver) if ds_ver is not None else None,
                            _utc_now_iso(),
                        ),
                    )
                for er in extra_refs:
                    if not isinstance(er, dict):
                        continue
                    ekind = str(er.get("kind") or "").strip()
                    esha = er.get("snapshot_sha256")
                    if ekind not in {"ohlcv", "ohlcv_splits", "fundamentals", "calendar", "input_manifest"} or not _is_sha64(esha):
                        continue
                    if (ekind, esha) in seen_refs:
                        continue
                    seen_refs.add((ekind, esha))
                    emid = er.get("replay_manifest_id")
                    self._conn.execute(
                        """
                        INSERT INTO snapshot_refs (
                            run_id, kind, snapshot_sha256, replay_manifest_id,
                            logical_key_json, dataset_version, created_at_utc
                        ) VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            run_id,
                            ekind,
                            esha,
                            emid if _is_sha64(emid) else None,
                            json.dumps(
                                {
                                    "role": er.get("role"),
                                    "canonical_symbol": er.get("canonical_symbol"),
                                    "interval": er.get("interval"),
                                },
                                sort_keys=True,
                            ),
                            int(ds_ver) if (ekind == "ohlcv" and ds_ver is not None) else None,
                            _utc_now_iso(),
                        ),
                    )
                if commit_lock is not None:
                    with commit_lock:
                        if cancel_event is not None and cancel_event.is_set():
                            raise PersistenceCancelledError("Cancelled immediately prior to SQLite COMMIT.")
                        self._conn.execute("COMMIT")
                        if on_committed is not None:
                            on_committed()
                else:
                    if cancel_event is not None and cancel_event.is_set():
                        raise PersistenceCancelledError("Cancelled immediately prior to SQLite COMMIT.")
                    self._conn.execute("COMMIT")
                    if on_committed is not None:
                        on_committed()
            except Exception:
                try:
                    self._conn.execute("ROLLBACK")
                except Exception:
                    pass
                raise

    def save_run(
        self,
        run_id: str,
        config: dict[str, Any],
        result_dict: dict[str, Any],
        label: str | None = None,
        *,
        cache: Any = None,
        cancel_event: threading.Event | None = None,
        commit_lock: threading.Lock | None = None,
        on_committed: Callable[[], None] | None = None,
        _on_before_metadata_prep: Callable[[], None] | None = None,
        _on_after_run_insert: Callable[[], None] | None = None,
        _on_after_ref_insert: Callable[[], None] | None = None,
    ) -> str:
        if _on_before_metadata_prep is not None:
            _on_before_metadata_prep()
        meta = result_dict.get("metadata") or {}
        metrics = result_dict.get("metrics") or {}
        ml_diag = result_dict.get("ml_diagnostics")
        prov = meta.get("data_provenance") if isinstance(meta.get("data_provenance"), dict) else None

        ml_summary = None
        if ml_diag:
            cls = ml_diag.get("classification") or {}
            cv = ml_diag.get("cross_validation") or {}
            hpo = ml_diag.get("hpo") or {}
            ml_summary = {
                "model_label": ml_diag.get("model_label"),
                "model_type": ml_diag.get("model_type"),
                "accuracy": cls.get("accuracy"),
                "f1_score": cls.get("f1_score"),
                "roc_auc": cls.get("roc_auc"),
                "cv_enabled": bool(cv),
                "cv_mean_sharpe": ((cv.get("summary") or {}).get("sharpe_ratio") or {}).get("mean") if cv else None,
                "hpo_enabled": bool(hpo),
                "hpo_best_score": hpo.get("best_score") if hpo else None,
            }

        compact_eq = [
            {
                "date": pt["date"],
                **({"timestamp": pt["timestamp"]} if pt.get("timestamp") is not None else {}),
                **({"exchange_date": pt["exchange_date"]} if pt.get("exchange_date") is not None else {}),
                "equity": pt["equity"],
                "drawdown": pt["drawdown"],
                "benchmark_equity": pt["benchmark_equity"],
                **({"open": pt["open"]} if pt.get("open") is not None else {}),
                "close": pt.get("close"),
                "signal": pt.get("signal"),
            }
            for pt in (result_dict.get("equity_curve") or [])
        ]

        ticker = str(meta.get("ticker") or config.get("dataset_id", "SPY"))
        dataset_id = str(meta.get("dataset_id") or config.get("dataset_id", ticker))
        strategy = str(meta.get("strategy") or config.get("strategy", ""))
        strat_label = str(meta.get("strategy_label") or strategy)
        auto_label = label.strip() if label and label.strip() else f"{ticker} · {strat_label}"
        created_at = time.time()
        effective_start = str(meta.get("effective_start_date") or "")
        effective_end = str(meta.get("effective_end_date") or "")
        simulated_days = int(meta.get("simulated_days") or 0)

        # P2-03A: authoritative source classification from requested dataset identity, then
        # cross-checked against provenance. No fallback to 'legacy_unknown' for new executions.
        id_candidates = [x for x in (config.get("dataset_id"), meta.get("dataset_id")) if x not in (None, "")]
        if not id_candidates:
            raise PersistenceInvariantError("Run has no requested dataset identity (config/metadata dataset_id).")
        classified = [_classify_dataset_source(x) for x in id_candidates]
        kinds = {k for k, _ in classified}
        if len(kinds) != 1:
            raise PersistenceInvariantError(
                f"Contradictory dataset identities between config and result metadata: {id_candidates!r}"
            )
        expected_kind = kinds.pop()
        if not isinstance(prov, dict) or not prov:
            raise PersistenceInvariantError("Missing or empty data provenance; refusing to persist run.")
        prov_provider = prov.get("provider")
        if prov_provider not in _ALLOWED_RUN_PROVIDERS:
            raise PersistenceInvariantError(f"Unknown or missing provenance provider: {prov_provider!r}")
        if prov_provider != expected_kind:
            raise PersistenceInvariantError(
                f"Provenance provider {prov_provider!r} contradicts dataset identity {id_candidates!r} "
                f"(expected {expected_kind!r})."
            )
        req_snap_sha = config.get("snapshot_sha256")
        req_manifest_id = config.get("replay_manifest_id")
        req_expected_ver = config.get("expected_dataset_version")
        if expected_kind != "tradingview":
            if req_snap_sha is not None:
                raise PersistenceInvariantError(
                    f"Legacy dataset run cannot specify TradingView snapshot_sha256 pin: {req_snap_sha!r}"
                )
            if req_manifest_id is not None:
                raise PersistenceInvariantError(
                    f"Legacy dataset run cannot specify TradingView replay_manifest_id pin: {req_manifest_id!r}"
                )
            if req_expected_ver is not None:
                raise PersistenceInvariantError(
                    f"Legacy dataset run cannot specify TradingView expected_dataset_version pin: {req_expected_ver!r}"
                )
            if prov.get("canonical_symbol"):
                raise PersistenceInvariantError("Legacy dataset provenance must not carry a TradingView canonical_symbol.")
            legacy_ids = {v for _, v in classified}
            if len(legacy_ids) != 1:
                raise PersistenceInvariantError(
                    f"Contradictory legacy dataset identities between config and result metadata: {sorted(legacy_ids)!r}."
                )
            prov_ds = prov.get("dataset_id")
            if prov_ds is not None and str(prov_ds).strip().upper() not in legacy_ids:
                raise PersistenceInvariantError(
                    f"Legacy provenance dataset_id {prov_ds!r} contradicts requested {sorted(legacy_ids)!r}."
                )
        is_tv = expected_kind == "tradingview"
        if is_tv:
            feature_set = config.get("feature_set") or (config.get("params") or {}).get("feature_set")
            needs_inputs = feature_set in {"macro", "full_quant"} or prov.get("requested_feature_set") in {"macro", "full_quant"} or bool(prov.get("calendar_snapshot_sha256") or prov.get("fundamentals_snapshot_sha256"))
            if strategy in {"MLHybridStrategy", "PureMLStrategy"} and needs_inputs and not _is_sha64(prov.get("input_manifest_id")):
                raise PersistenceInvariantError("Multi-input history requires a durable input_manifest_id; refusing to persist incomplete replay provenance.")
            if prov.get("cache_status") == "bypass" or prov.get("ephemeral_bypass") is True:
                raise PersistenceInvariantError(
                    "Unpinned TradingView bypass results are ephemeral and cannot be persisted as durable history. "
                    "Use save_to_history=False or acquire a full validated snapshot first."
                )
            canon_sym = prov.get("canonical_symbol")
            if not isinstance(canon_sym, str) or ":" not in canon_sym or not canon_sym.strip():
                raise PersistenceInvariantError(
                    f"TradingView run missing valid canonical_symbol: {canon_sym!r}"
                )
            snap_sha = prov.get("snapshot_sha256")
            if not _is_sha64(snap_sha):
                raise PersistenceInvariantError(
                    f"TradingView run missing valid 64-hex snapshot_sha256: {snap_sha!r}"
                )
            manifest_id = prov.get("replay_manifest_id")
            if not _is_sha64(manifest_id):
                raise PersistenceInvariantError(
                    f"TradingView run missing valid 64-hex replay_manifest_id: {manifest_id!r}"
                )
            ds_ver = prov.get("dataset_version")
            if not _is_pos_int(ds_ver):
                raise PersistenceInvariantError(
                    f"TradingView run missing valid positive integer dataset_version: {ds_ver!r}"
                )
            if req_snap_sha is not None:
                if not _is_sha64(req_snap_sha):
                    raise PersistenceInvariantError(
                        f"Requested snapshot_sha256 must be a valid 64-hex string: {req_snap_sha!r}"
                    )
                if req_snap_sha != snap_sha:
                    raise PersistenceInvariantError(
                        f"Requested snapshot_sha256 {req_snap_sha!r} contradicts provenance snapshot_sha256 {snap_sha!r}."
                    )
            if req_manifest_id is not None:
                if not _is_sha64(req_manifest_id):
                    raise PersistenceInvariantError(
                        f"Requested replay_manifest_id must be a valid 64-hex string: {req_manifest_id!r}"
                    )
                if req_manifest_id != manifest_id:
                    raise PersistenceInvariantError(
                        f"Requested replay_manifest_id {req_manifest_id!r} contradicts provenance replay_manifest_id {manifest_id!r}."
                    )
            if req_expected_ver is not None:
                if not _is_pos_int(req_expected_ver):
                    raise PersistenceInvariantError(
                        f"Requested expected_dataset_version must be a strict positive integer: {req_expected_ver!r}"
                    )
                if req_expected_ver != ds_ver:
                    raise PersistenceInvariantError(
                        f"Requested expected_dataset_version {req_expected_ver!r} contradicts provenance dataset_version {ds_ver!r}."
                    )
            if cache is None:
                raise PersistenceInvariantError(
                    "Persisting a TradingView run requires a MarketDataCache instance to verify snapshot & manifest integrity."
                )
            _check_tv_identity_consistency(
                [config.get("dataset_id"), meta.get("dataset_id"), prov.get("requested_symbol"), prov.get("dataset_id")],
                canon_sym.strip().upper(),
                cache,
            )
            _validate_persisted_phase4_settings(config, prov, cache, kind="backtest", result=result_dict)
            expected_lk = {
                "provider": "tradingview",
                "canonical_symbol": canon_sym.strip().upper(),
                "interval": str(prov.get("interval") or meta.get("interval") or "1D").strip(),
                "adjustment": _canon_tv_adj(prov.get("effective_adjustment") or prov.get("requested_adjustment")),
                "session_type": _canon_tv_sess(prov.get("effective_session_type") or prov.get("requested_session_type")),
            }

            def _reg_cb(verified_sha: str, verified_mid: str, verified_meta: dict[str, Any]) -> str:
                verified_ver = int(verified_meta["dataset_version"])
                if req_snap_sha is not None and req_snap_sha != verified_sha:
                    raise PersistenceInvariantError(
                        f"Requested snapshot_sha256 {req_snap_sha!r} contradicts verified snapshot {verified_sha!r}."
                    )
                if req_manifest_id is not None and req_manifest_id != verified_mid:
                    raise PersistenceInvariantError(
                        f"Requested replay_manifest_id {req_manifest_id!r} contradicts verified manifest {verified_mid!r}."
                    )
                if req_expected_ver is not None and req_expected_ver != verified_ver:
                    raise PersistenceInvariantError(
                        f"Requested expected_dataset_version {req_expected_ver!r} contradicts verified dataset_version {verified_ver!r}."
                    )
                self._insert_run_and_refs_atomic(
                    run_id=run_id,
                    created_at=created_at,
                    auto_label=auto_label,
                    ticker=ticker,
                    dataset_id=dataset_id,
                    strategy=strategy,
                    strat_label=strat_label,
                    effective_start=effective_start,
                    effective_end=effective_end,
                    simulated_days=simulated_days,
                    config=config,
                    metrics=metrics,
                    meta=meta,
                    ml_summary=ml_summary,
                    compact_eq=compact_eq,
                    prov=prov,
                    ref_snap_sha=verified_sha,
                    ref_manifest_id=verified_mid,
                    logical_key=verified_meta.get("logical_key"),
                    verified_dataset_version=verified_ver,
                    on_after_run_insert=_on_after_run_insert,
                    on_after_ref_insert=_on_after_ref_insert,
                    cancel_event=cancel_event,
                    commit_lock=commit_lock,
                    on_committed=on_committed,
                )
                return run_id

            # Hold Level 2 _snapshots_gc.lock LOCK_SH across ALL primary/secondary/manifest validation + SINGLE atomic SQLite transaction
            cache.register_snapshot_reference(
                snapshot_sha256=snap_sha,
                replay_manifest_id=manifest_id,
                logical_key=expected_lk,
                expected_dataset_version=int(ds_ver),
                extra_refs=prov.get("snapshot_refs") or (),
                input_manifest_id=prov.get("input_manifest_id"),
                fitted_transforms_summary=prov.get("fitted_transforms_summary"),
                expected_composites={key: prov.get(key) for key in ("calendar_snapshot_sha256", "fundamentals_snapshot_sha256")},
                source_input_manifest_id=config.get("input_manifest_id") or (config.get("params") or {}).get("input_manifest_id"),
                register_with_meta_fn=_reg_cb,
            )
            return run_id

        # Non-TradingView (explicit legacy CSV or synthetic legacy tests)
        self._insert_run_and_refs_atomic(
            run_id=run_id,
            created_at=created_at,
            auto_label=auto_label,
            ticker=ticker,
            dataset_id=dataset_id,
            strategy=strategy,
            strat_label=strat_label,
            effective_start=effective_start,
            effective_end=effective_end,
            simulated_days=simulated_days,
            config=config,
            metrics=metrics,
            meta=meta,
            ml_summary=ml_summary,
            compact_eq=compact_eq,
            prov=prov,
            ref_snap_sha=None,
            ref_manifest_id=None,
            logical_key=None,
            on_after_run_insert=_on_after_run_insert,
            on_after_ref_insert=_on_after_ref_insert,
            cancel_event=cancel_event,
            commit_lock=commit_lock,
            on_committed=on_committed,
        )
        return run_id

    @staticmethod
    def _row_to_summary(r: sqlite3.Row, *, include_equity: bool = False) -> dict[str, Any]:
        keys = set(r.keys())
        meta = json.loads(r["metadata_json"])
        prov = None
        if "provenance_json" in keys and r["provenance_json"]:
            prov = json.loads(r["provenance_json"])
        elif isinstance(meta.get("data_provenance"), dict):
            prov = meta["data_provenance"]
        provider = r["provider"] if ("provider" in keys and r["provider"]) else (prov.get("provider") if prov else "legacy_unknown")
        item: dict[str, Any] = {
            "run_id": r["run_id"],
            "created_at": r["created_at"],
            "label": r["label"],
            "ticker": r["ticker"],
            "dataset_id": r["dataset_id"],
            "strategy": r["strategy"],
            "strategy_label": r["strategy_label"],
            "effective_start": r["effective_start"],
            "effective_end": r["effective_end"],
            "simulated_days": r["simulated_days"],
            "config": json.loads(r["config_json"]),
            "metrics": json.loads(r["metrics_json"]),
            "metadata": meta,
            "ml_summary": json.loads(r["ml_summary_json"]) if r["ml_summary_json"] else None,
            "provider": provider,
            "canonical_symbol": r["canonical_symbol"] if "canonical_symbol" in keys else None,
            "interval": r["interval"] if "interval" in keys else "1D",
            "adjustment": r["adjustment"] if "adjustment" in keys else None,
            "session_type": r["session_type"] if "session_type" in keys else None,
            "snapshot_sha256": r["snapshot_sha256"] if "snapshot_sha256" in keys else None,
            "replay_manifest_id": r["replay_manifest_id"] if "replay_manifest_id" in keys else None,
            "dataset_version": r["dataset_version"] if "dataset_version" in keys else None,
            "fetched_at_utc": r["fetched_at_utc"] if "fetched_at_utc" in keys else None,
            "data_provenance": prov,
            "input_manifest_id": prov.get("input_manifest_id") if isinstance(prov, dict) else None,
            "fundamentals_snapshot_sha256": prov.get("fundamentals_snapshot_sha256") if isinstance(prov, dict) else None,
            "calendar_snapshot_sha256": prov.get("calendar_snapshot_sha256") if isinstance(prov, dict) else None,
            "feature_schema_version": prov.get("feature_schema_version") if isinstance(prov, dict) else None,
            "split_policy": (prov.get("split_policy") if isinstance(prov, dict) else None) or (meta.get("params") or {}).get("split_policy"),
        }
        if include_equity:
            item["equity_series"] = json.loads(r["equity_series_json"])
        return item

    def list_runs(self, limit: int = 100) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT run_id, created_at, label, ticker, dataset_id, strategy, strategy_label,
                       effective_start, effective_end, simulated_days,
                       config_json, metrics_json, metadata_json, ml_summary_json,
                       provider, canonical_symbol, interval, adjustment, session_type,
                       snapshot_sha256, replay_manifest_id, dataset_version, fetched_at_utc, provenance_json
                FROM runs
                ORDER BY created_at DESC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()
        return [self._row_to_summary(r) for r in rows]

    def get_run(self, run_id: str) -> dict[str, Any] | None:
        with self._lock:
            r = self._conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
        if r is None:
            return None
        return self._row_to_summary(r, include_equity=True)

    def get_runs_for_comparison(self, run_ids: list[str]) -> dict[str, Any]:
        runs = []
        for rid in run_ids:
            item = self.get_run(rid)
            if item is None:
                raise KeyError(rid)
            eq = item["equity_series"]
            start_cap = float(item["metrics"].get("starting_capital") or (eq[0]["equity"] if eq else 100_000.0))
            item["normalized_series"] = [
                {
                    "date": pt["date"],
                    **({"timestamp": pt["timestamp"]} if pt.get("timestamp") is not None else {}),
                    **({"exchange_date": pt["exchange_date"]} if pt.get("exchange_date") is not None else {}),
                    "equity": pt["equity"],
                    "return_pct": ((pt["equity"] - start_cap) / start_cap) * 100.0 if start_cap > 0 else 0.0,
                    "drawdown_pct": pt["drawdown"] * 100.0,
                }
                for pt in eq
            ]
            runs.append(item)

        param_keys: list[str] = []
        seen: set[str] = set()
        for r in runs:
            for k in (r["metadata"].get("params") or {}).keys():
                if k not in seen:
                    seen.add(k)
                    param_keys.append(k)

        param_rows = []
        for k in param_keys:
            vals = [(r["metadata"].get("params") or {}).get(k) for r in runs]
            differs = len({json.dumps(v, sort_keys=True) for v in vals}) > 1
            param_rows.append({"key": k, "values": vals, "differs": differs})

        return {"runs": runs, "param_diff": param_rows}

    def update_label(self, run_id: str, label: str) -> bool:
        cleaned = label.strip()
        if not cleaned:
            raise ValueError("Run label cannot be empty.")
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                cur = self._conn.execute("UPDATE runs SET label = ? WHERE run_id = ?", (cleaned, run_id))
                self._conn.execute("COMMIT")
                return cur.rowcount > 0
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def delete_run(self, run_id: str) -> bool:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute("DELETE FROM snapshot_refs WHERE run_id = ?", (run_id,))
                cur = self._conn.execute("DELETE FROM runs WHERE run_id = ?", (run_id,))
                self._conn.execute("COMMIT")
                return cur.rowcount > 0
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def list_snapshot_refs(self, run_id: str | None = None) -> list[dict[str, Any]]:
        with self._lock:
            if run_id is not None:
                rows = self._conn.execute(
                    "SELECT * FROM snapshot_refs WHERE run_id = ? ORDER BY id",
                    (run_id,),
                ).fetchall()
            else:
                rows = self._conn.execute("SELECT * FROM snapshot_refs ORDER BY id").fetchall()
        return [dict(r) for r in rows]

    def upsert_job(self, *, cache: Any = None, **record: Any) -> None:
        if record.get("status") == "completed" and record.get("kind", "backtest") in {"backtest", "sweep", "wfa"}:
            cfg = record.get("config")
            res = record.get("result")
            if cfg is None and res is None:
                self._upsert_job_record(**record)
                return
            if not isinstance(res, dict):
                raise PersistenceInvariantError("Completed job result must be a JSON object")
            meta = res.get("metadata")
            if not isinstance(meta, dict):
                raise PersistenceInvariantError("Completed job result metadata must be a JSON object")
            prov = meta.get("data_provenance")
            if not isinstance(prov, dict) or not prov:
                raise PersistenceInvariantError("Missing or empty data provenance; refusing to persist completed job")
            cfg_dict = cfg if isinstance(cfg, dict) else {}
            id_candidates = [x for x in (cfg_dict.get("dataset_id"), meta.get("dataset_id")) if x not in (None, "")]
            if id_candidates:
                classified = [_classify_dataset_source(x) for x in id_candidates]
                kinds = {k for k, _ in classified}
                if len(kinds) != 1:
                    raise PersistenceInvariantError(
                        f"Contradictory dataset identities between config and job result metadata: {id_candidates!r}"
                    )
                expected_kind = kinds.pop()
            elif (
                cfg_dict.get("input_manifest_id")
                or (cfg_dict.get("params") or {}).get("input_manifest_id")
                or prov.get("input_manifest_id")
            ):
                classified = []
                expected_kind = "tradingview"
            else:
                raise PersistenceInvariantError("Completed job has no dataset identity (config/metadata dataset_id).")

            prov_provider = prov.get("provider")
            if prov_provider not in _ALLOWED_RUN_PROVIDERS:
                raise PersistenceInvariantError(f"Unknown or missing completed job provenance provider: {prov_provider!r}")
            if prov_provider != expected_kind:
                raise PersistenceInvariantError(
                    f"Completed job provenance provider {prov_provider!r} contradicts dataset identity {id_candidates!r} (expected {expected_kind!r})."
                )

            if expected_kind != "tradingview":
                cfg_params = cfg_dict.get("params") if isinstance(cfg_dict.get("params"), dict) else {}
                for pin_key in ("snapshot_sha256", "replay_manifest_id", "expected_dataset_version", "input_manifest_id"):
                    if cfg_dict.get(pin_key) is not None or cfg_params.get(pin_key) is not None:
                        raise PersistenceInvariantError(f"Legacy job cannot specify TradingView pin {pin_key}")
                if prov.get("canonical_symbol"):
                    raise PersistenceInvariantError("Legacy job provenance must not carry a TradingView canonical_symbol.")
                if prov.get("input_manifest_id"):
                    raise PersistenceInvariantError("Legacy job provenance must not carry a TradingView input_manifest_id.")
                legacy_ids = {v for _, v in classified}
                if len(legacy_ids) != 1:
                    raise PersistenceInvariantError(
                        f"Contradictory legacy dataset identities between config and job result metadata: {sorted(legacy_ids)!r}."
                    )
                prov_ds = prov.get("dataset_id")
                if prov_ds is not None and str(prov_ds).strip().upper() not in legacy_ids:
                    raise PersistenceInvariantError(
                        f"Legacy job provenance dataset_id {prov_ds!r} contradicts requested {sorted(legacy_ids)!r}."
                    )
                self._upsert_job_record(**record)
                return

            canon_sym = prov.get("canonical_symbol")
            if not isinstance(canon_sym, str) or ":" not in canon_sym or not all(part.strip() for part in canon_sym.split(":", 1)):
                raise PersistenceInvariantError(f"Invalid or missing TradingView canonical_symbol: {canon_sym!r}")
            if prov.get("cache_status") == "bypass" or prov.get("ephemeral_bypass") is True:
                raise PersistenceInvariantError("Ephemeral/bypass TradingView job cannot be persisted as completed")
            if cache is None:
                raise PersistenceInvariantError("Persisting a TradingView job requires a cache to validate durable replay inputs")
            if prov.get("requested_feature_set") in {"macro", "full_quant"} and not _is_sha64(prov.get("input_manifest_id")):
                raise PersistenceInvariantError("Persisting a multi-input job requires a durable input_manifest_id")
            _check_tv_identity_consistency(
                [cfg_dict.get("dataset_id"), meta.get("dataset_id"), prov.get("requested_symbol"), prov.get("dataset_id")],
                canon_sym.strip().upper(),
                cache,
            )
            def persist_verified(*_):
                _validate_persisted_phase4_settings(cfg_dict, prov, cache, kind=record.get("kind", "backtest"), result=res)
                self._upsert_job_record(**record)

            cache.register_snapshot_reference(
                snapshot_sha256=prov.get("snapshot_sha256"), replay_manifest_id=prov.get("replay_manifest_id"),
                expected_dataset_version=prov.get("dataset_version"), extra_refs=prov.get("snapshot_refs") or (),
                input_manifest_id=prov.get("input_manifest_id"), fitted_transforms_summary=prov.get("fitted_transforms_summary"),
                expected_composites={key: prov.get(key) for key in ("calendar_snapshot_sha256", "fundamentals_snapshot_sha256")},
                source_input_manifest_id=cfg_dict.get("input_manifest_id") or (cfg_dict.get("params") or {}).get("input_manifest_id"),
                register_fn=persist_verified,
            )
            return
        self._upsert_job_record(**record)

    def _upsert_job_record(
        self,
        *,
        job_id: str,
        kind: str,
        label: str,
        status: str,
        created_at: float,
        started_at: float | None = None,
        finished_at: float | None = None,
        progress_pct: int = 0,
        message: str = "",
        error: str | None = None,
        config: dict[str, Any] | None = None,
        result: dict[str, Any] | None = None,
    ) -> None:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    """
                    INSERT INTO jobs (
                        job_id, kind, label, status, created_at, started_at, finished_at,
                        progress_pct, message, error, config_json, result_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(job_id) DO UPDATE SET
                        status = excluded.status,
                        started_at = COALESCE(excluded.started_at, jobs.started_at),
                        finished_at = COALESCE(excluded.finished_at, jobs.finished_at),
                        progress_pct = excluded.progress_pct,
                        message = excluded.message,
                        error = excluded.error,
                        result_json = COALESCE(excluded.result_json, jobs.result_json)
                    """,
                    (
                        job_id,
                        kind,
                        label,
                        status,
                        created_at,
                        started_at,
                        finished_at,
                        int(progress_pct),
                        str(message or ""),
                        error,
                        json.dumps(config or {}, allow_nan=False),
                        json.dumps(result, allow_nan=False) if result is not None else None,
                    ),
                )
                self._conn.execute(
                    """
                    DELETE FROM jobs
                    WHERE job_id IN (
                        SELECT job_id FROM jobs
                        WHERE status IN ('completed', 'failed', 'cancelled')
                        ORDER BY created_at DESC
                        LIMIT -1 OFFSET 50
                    )
                    """
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def list_jobs(self, limit: int = 40) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT job_id, kind, label, status, created_at, started_at, finished_at,
                       progress_pct, message, error
                FROM jobs
                ORDER BY created_at DESC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()
        return [
            {
                "job_id": r["job_id"],
                "run_id": r["job_id"],
                "kind": r["kind"],
                "label": r["label"],
                "status": r["status"],
                "created_at": r["created_at"],
                "started_at": r["started_at"],
                "finished_at": r["finished_at"],
                "progress_pct": r["progress_pct"],
                "message": r["message"],
                "error": r["error"],
            }
            for r in rows
        ]

    def get_job_record(self, job_id: str) -> dict[str, Any] | None:
        with self._lock:
            r = self._conn.execute("SELECT * FROM jobs WHERE job_id = ?", (job_id,)).fetchone()
        if r is None:
            return None
        return {
            "run_id": r["job_id"],
            "job_id": r["job_id"],
            "kind": r["kind"],
            "label": r["label"],
            "status": r["status"],
            "created_at": r["created_at"],
            "started_at": r["started_at"],
            "finished_at": r["finished_at"],
            "progress_pct": r["progress_pct"],
            "message": r["message"],
            "latest_event": {"stage": r["status"], "percent": r["progress_pct"], "message": r["message"]},
            "config": json.loads(r["config_json"]) if r["config_json"] else {},
            "result": json.loads(r["result_json"]) if r["result_json"] else None,
            "error": r["error"],
        }
