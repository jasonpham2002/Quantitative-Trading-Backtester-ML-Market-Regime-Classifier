from __future__ import annotations

from contextlib import contextmanager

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


def _safe_val_summary(val: Any) -> str:
    if isinstance(val, int) and not isinstance(val, bool):
        if val.bit_length() > 256:
            return f"<int bit_length={val.bit_length()}>"
        return repr(val)
    try:
        s = repr(val)
    except ValueError:
        return f"<{type(val).__name__}>"
    return s if len(s) <= 120 else s[:117] + "..."


def _validate_json_values(obj: Any, label: str) -> None:
    active: set[int] = set()
    stack: list[tuple[Any, bool]] = [(obj, False)]
    min_i64 = -(1 << 63)
    max_i64 = (1 << 63) - 1
    while stack:
        cur, exiting = stack.pop()
        if exiting:
            active.discard(id(cur))
            continue
        if cur is None or isinstance(cur, (bool, str)):
            continue
        if isinstance(cur, int):
            if cur < min_i64 or cur > max_i64:
                raise PersistenceInvariantError(f"Out-of-range integer in {label}: {_safe_val_summary(cur)}")
            continue
        if isinstance(cur, float):
            if not math.isfinite(cur):
                raise PersistenceInvariantError(f"Non-finite float in {label}: {_safe_val_summary(cur)}")
            continue
        if isinstance(cur, dict):
            oid = id(cur)
            if oid in active:
                raise PersistenceInvariantError(f"Circular reference in {label}")
            active.add(oid)
            stack.append((cur, True))
            for k, v in cur.items():
                if k is None or isinstance(k, (bool, str)):
                    pass
                elif isinstance(k, int):
                    if k < min_i64 or k > max_i64:
                        raise PersistenceInvariantError(f"Out-of-range integer key in {label}: {_safe_val_summary(k)}")
                elif isinstance(k, float):
                    if not math.isfinite(k):
                        raise PersistenceInvariantError(f"Non-finite float key in {label}: {_safe_val_summary(k)}")
                else:
                    raise PersistenceInvariantError(f"Unsupported dict key type in {label}: <{type(k).__name__}>")
                stack.append((v, False))
            continue
        if isinstance(cur, (list, tuple)):
            oid = id(cur)
            if oid in active:
                raise PersistenceInvariantError(f"Circular reference in {label}")
            active.add(oid)
            stack.append((cur, True))
            for item in cur:
                stack.append((item, False))
            continue
        raise PersistenceInvariantError(f"Unsupported non-JSON value in {label}: <{type(cur).__name__}>")


def _safe_json_dumps(obj: Any, label: str, *, sort_keys: bool = False) -> str:
    _validate_json_values(obj, label)
    try:
        return json.dumps(obj, allow_nan=False, sort_keys=sort_keys)
    except (OverflowError, TypeError, ValueError) as exc:
        raise PersistenceInvariantError(f"Failed to serialize {label}: {exc}") from exc


def _strict_float(val: Any, label: str) -> float:
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        raise PersistenceInvariantError(f"Invalid numeric setting for {label}: {_safe_val_summary(val)}")
    try:
        out = float(val)
    except (OverflowError, TypeError, ValueError) as exc:
        raise PersistenceInvariantError(f"Invalid or out-of-range numeric value for {label}: {_safe_val_summary(val)}") from exc
    if not math.isfinite(out):
        raise PersistenceInvariantError(f"Non-finite numeric setting for {label}: {_safe_val_summary(val)}")
    return out


_CURVE_OPTIONAL_FLOAT_KEYS = (
    "open",
    "close",
    "high",
    "low",
    "volume",
    "benchmark_drawdown",
    "position",
    "short_ma",
    "long_ma",
    "rsi",
    "ml_prob",
    "ml_pred",
)
_CURVE_OPTIONAL_INT_OR_FLOAT_KEYS = ("signal", "timestamp")


def _validate_curve_points(
    raw_curve: Any,
    *,
    field_name: str = "equity_curve",
    required: bool = False,
    starting_capital: float | None = None,
) -> list[dict[str, Any]]:
    if raw_curve is None:
        if required:
            raise PersistenceInvariantError(f"Persisted result {field_name} is required.")
        return []
    if not isinstance(raw_curve, list) or (required and not raw_curve):
        raise PersistenceInvariantError(f"Persisted result {field_name} must be a non-empty list." if required else f"Run result {field_name} must be a list or null.")
    for idx, pt in enumerate(raw_curve):
        if not isinstance(pt, dict):
            raise PersistenceInvariantError(f"Persisted result {field_name}[{idx}] must be a JSON object.")
        if "date" not in pt or not isinstance(pt["date"], str) or not pt["date"].strip():
            raise PersistenceInvariantError(f"Persisted result {field_name}[{idx}].date must be a non-empty string.")
        if "exchange_date" in pt and pt["exchange_date"] is not None:
            if not isinstance(pt["exchange_date"], str) or not pt["exchange_date"].strip():
                raise PersistenceInvariantError(f"Persisted result {field_name}[{idx}].exchange_date must be a non-empty string.")
        vals: dict[str, float] = {}
        for rk in ("equity", "drawdown", "benchmark_equity"):
            if rk not in pt:
                raise PersistenceInvariantError(f"Persisted result {field_name}[{idx}] missing required field '{rk}'.")
            vals[rk] = _strict_float(pt[rk], f"{field_name}[{idx}].{rk}")
        if not math.isfinite(vals["drawdown"] * 100.0):
            raise PersistenceInvariantError(f"Derived drawdown percentage overflows for {field_name}[{idx}].drawdown")
        if starting_capital is not None and starting_capital > 0.0:
            try:
                ret_pct = ((vals["equity"] - starting_capital) / starting_capital) * 100.0
            except (OverflowError, ZeroDivisionError, TypeError, ValueError) as exc:
                raise PersistenceInvariantError(f"Derived return percentage overflows for {field_name}[{idx}].equity") from exc
            if not math.isfinite(ret_pct):
                raise PersistenceInvariantError(f"Derived return percentage overflows for {field_name}[{idx}].equity")
        for ok in _CURVE_OPTIONAL_FLOAT_KEYS:
            if pt.get(ok) is not None:
                _strict_float(pt[ok], f"{field_name}[{idx}].{ok}")
        for nk in _CURVE_OPTIONAL_INT_OR_FLOAT_KEYS:
            if pt.get(nk) is not None:
                nv = pt[nk]
                if isinstance(nv, int) and not isinstance(nv, bool):
                    _strict_int(nv, f"{field_name}[{idx}].{nk}")
                else:
                    _strict_float(nv, f"{field_name}[{idx}].{nk}")
    return raw_curve


_BACKTEST_METRICS_REQUIRED_FLOAT_KEYS = (
    "total_return",
    "sharpe_ratio",
    "max_drawdown",
    "win_rate",
    "starting_capital",
    "final_equity",
    "net_profit",
    "total_fees",
    "benchmark_return",
    "benchmark_sharpe",
    "benchmark_max_drawdown",
    "alpha",
    "avg_trade_pnl",
    "best_trade_pnl",
    "worst_trade_pnl",
)
_BACKTEST_METRICS_REQUIRED_INT_KEYS = (
    "total_trades",
    "closed_trades",
    "open_positions",
    "winning_trades",
    "losing_trades",
)
_BACKTEST_METRICS_BOOL_KEYS = frozenset({"profit_factor_infinite"})
_WFA_STITCHED_REQUIRED_FLOAT_KEYS = (
    "total_return",
    "sharpe_ratio",
    "max_drawdown",
    "win_rate",
    "benchmark_return",
    "benchmark_sharpe",
    "alpha",
    "is_mean_sharpe",
    "oos_mean_sharpe",
    "final_equity",
)
_WFA_STITCHED_REQUIRED_INT_KEYS = ("total_trades",)
_WFA_STITCHED_NULLABLE_FLOAT_KEYS = ("wfe_sharpe", "wfe_return")
_ML_CLASSIFICATION_REQUIRED_FLOAT_KEYS = (
    "accuracy",
    "baseline_accuracy",
    "precision",
    "recall",
    "f1_score",
    "roc_auc",
)
_ML_CLASSIFICATION_REQUIRED_INT_KEYS = (
    "bullish_predictions",
    "bearish_predictions",
)
_ML_CONFUSION_MATRIX_KEYS = ("tn", "fp", "fn", "tp")


def _validate_metrics_dict(raw_metrics: Any, *, required: bool = False) -> dict[str, Any]:
    if raw_metrics is None:
        if required:
            raise PersistenceInvariantError("Persisted result metrics is required.")
        return {}
    if not isinstance(raw_metrics, dict):
        raise PersistenceInvariantError("Persisted result metrics must be a JSON object or null.")
    if required:
        for mk in _BACKTEST_METRICS_REQUIRED_FLOAT_KEYS:
            if mk not in raw_metrics or raw_metrics[mk] is None:
                raise PersistenceInvariantError(f"Persisted result metrics missing required numeric field '{mk}'.")
            _strict_float(raw_metrics[mk], f"metrics.{mk}")
        for mk in _BACKTEST_METRICS_REQUIRED_INT_KEYS:
            if mk not in raw_metrics or raw_metrics[mk] is None:
                raise PersistenceInvariantError(f"Persisted result metrics missing required integer field '{mk}'.")
            if _strict_int(raw_metrics[mk], f"metrics.{mk}") < 0:
                raise PersistenceInvariantError(f"Persisted result metrics.{mk} must be non-negative.")
        if "profit_factor_infinite" not in raw_metrics or not isinstance(raw_metrics["profit_factor_infinite"], bool):
            raise PersistenceInvariantError("Persisted result metrics.profit_factor_infinite must be a boolean.")
        if "profit_factor" not in raw_metrics:
            raise PersistenceInvariantError("Persisted result metrics missing required field 'profit_factor'.")
        if raw_metrics["profit_factor_infinite"]:
            if raw_metrics["profit_factor"] is not None:
                raise PersistenceInvariantError("Persisted result metrics.profit_factor must be null when profit_factor_infinite is true.")
        else:
            if raw_metrics["profit_factor"] is None:
                raise PersistenceInvariantError("Persisted result metrics.profit_factor must be numeric when profit_factor_infinite is false.")
            _strict_float(raw_metrics["profit_factor"], "metrics.profit_factor")
    for mk, mv in raw_metrics.items():
        if not isinstance(mk, str) or not mk.strip():
            raise PersistenceInvariantError("Persisted result metrics keys must be non-empty strings.")
        if mk in _BACKTEST_METRICS_BOOL_KEYS:
            if not isinstance(mv, bool):
                raise PersistenceInvariantError(f"Persisted result metrics.{mk} must be a boolean.")
        elif mv is not None:
            if mk in _BACKTEST_METRICS_REQUIRED_INT_KEYS:
                if _strict_int(mv, f"metrics.{mk}") < 0:
                    raise PersistenceInvariantError(f"Persisted result metrics.{mk} must be non-negative.")
            else:
                _strict_float(mv, f"metrics.{mk}")
    return raw_metrics


def _validate_stitched_metrics_dict(raw_stitched: Any) -> dict[str, Any]:
    if not isinstance(raw_stitched, dict) or not raw_stitched:
        raise PersistenceInvariantError("WFA result stitched_metrics must be a non-empty JSON object.")
    for mk in _WFA_STITCHED_REQUIRED_FLOAT_KEYS:
        if mk not in raw_stitched or raw_stitched[mk] is None:
            raise PersistenceInvariantError(f"WFA result stitched_metrics missing required numeric field '{mk}'.")
        _strict_float(raw_stitched[mk], f"stitched_metrics.{mk}")
    for mk in _WFA_STITCHED_REQUIRED_INT_KEYS:
        if mk not in raw_stitched or raw_stitched[mk] is None:
            raise PersistenceInvariantError(f"WFA result stitched_metrics missing required integer field '{mk}'.")
        if _strict_int(raw_stitched[mk], f"stitched_metrics.{mk}") < 0:
            raise PersistenceInvariantError(f"WFA result stitched_metrics.{mk} must be non-negative.")
    for mk in _WFA_STITCHED_NULLABLE_FLOAT_KEYS:
        if mk not in raw_stitched:
            raise PersistenceInvariantError(f"WFA result stitched_metrics missing required field '{mk}'.")
        if raw_stitched[mk] is not None:
            _strict_float(raw_stitched[mk], f"stitched_metrics.{mk}")
    for mk, mv in raw_stitched.items():
        if not isinstance(mk, str) or not mk.strip():
            raise PersistenceInvariantError("WFA result stitched_metrics keys must be non-empty strings.")
        if mv is not None:
            if mk in _WFA_STITCHED_REQUIRED_INT_KEYS:
                if _strict_int(mv, f"stitched_metrics.{mk}") < 0:
                    raise PersistenceInvariantError(f"WFA result stitched_metrics.{mk} must be non-negative.")
            else:
                _strict_float(mv, f"stitched_metrics.{mk}")
    return raw_stitched


class PersistenceInvariantError(ValueError):
    """Raised when a TradingView run violates durable replayable persistence invariants (P2-03)."""


class PersistenceCancelledError(RuntimeError):
    """Raised when job cancellation wins the boundary immediately prior to SQLite commit (P2-09)."""


def _canon_tv_adj(raw: Any) -> str:
    if raw is None:
        return "dividends"
    if not isinstance(raw, str) or not raw.strip():
        raise PersistenceInvariantError(f"Invalid TradingView adjustment for persistence: {raw!r}")
    s = raw.strip().lower()
    if s in ("none", "unadjusted"):
        return "none"
    if s in ("split", "splits"):
        return "splits"
    if s in ("dividend", "dividends"):
        return "dividends"
    raise PersistenceInvariantError(f"Invalid TradingView adjustment for persistence: {raw!r}")


def _canon_tv_sess(raw: Any) -> str:
    if raw is None:
        return "regular"
    if not isinstance(raw, str) or not raw.strip():
        raise PersistenceInvariantError(f"Invalid TradingView session_type for persistence: {raw!r}")
    s = raw.strip().lower().replace("_", "")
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
_ALLOWED_JOB_STATUSES = frozenset({"queued", "running", "completed", "failed", "cancelled"})


def _strict_eq(a: Any, b: Any) -> bool:
    if isinstance(a, (bool, int, float)) or isinstance(b, (bool, int, float)):
        return type(a) is type(b) and a == b
    return a == b


def _strict_int(val: Any, label: str) -> int:
    if isinstance(val, bool) or not isinstance(val, int):
        raise PersistenceInvariantError(f"Invalid integer setting for {label}: {_safe_val_summary(val)}")
    if val < -(1 << 63) or val > (1 << 63) - 1:
        raise PersistenceInvariantError(f"Out-of-range integer setting for {label}: {_safe_val_summary(val)}")
    return val


def _validate_persistence_identity_and_provenance(
    cfg_dict: dict[str, Any],
    meta: dict[str, Any],
    prov: Any,
    *,
    cache: Any,
    ml_diag: Any = None,
    allow_manifest_inferred_tv: bool = False,
    subject: str = "run",
) -> tuple[str, dict[str, Any] | None]:
    """Shared authoritative identity, provider, legacy-pin, and TV logical_key verification."""
    if not isinstance(cfg_dict, dict):
        raise PersistenceInvariantError(f"Persisted {subject} config must be a JSON object.")
    if not isinstance(meta, dict):
        raise PersistenceInvariantError(f"Persisted {subject} metadata must be a JSON object.")
    if not isinstance(prov, dict) or not prov:
        raise PersistenceInvariantError(f"Missing or empty data provenance; refusing to persist {subject}.")
    raw_cfg_params = cfg_dict.get("params")
    if raw_cfg_params is not None and not isinstance(raw_cfg_params, dict):
        raise PersistenceInvariantError(f"Persisted {subject} config.params must be a JSON object.")
    cfg_params = raw_cfg_params or {}
    if ml_diag is not None and not isinstance(ml_diag, dict):
        raise PersistenceInvariantError(f"Persisted {subject} ml_diagnostics must be a JSON object.")

    id_candidates = [x for x in (cfg_dict.get("dataset_id"), meta.get("dataset_id")) if x not in (None, "")]
    if id_candidates:
        classified = [_classify_dataset_source(x) for x in id_candidates]
        kinds = {k for k, _ in classified}
        if len(kinds) != 1:
            raise PersistenceInvariantError(
                f"Contradictory dataset identities between config and {subject} metadata: {id_candidates!r}"
            )
        expected_kind = kinds.pop()
    elif allow_manifest_inferred_tv and (
        cfg_dict.get("input_manifest_id")
        or cfg_params.get("input_manifest_id")
        or prov.get("input_manifest_id")
    ):
        classified = []
        expected_kind = "tradingview"
    else:
        raise PersistenceInvariantError(f"Persisted {subject} has no requested dataset identity (config/metadata dataset_id).")

    prov_provider = prov.get("provider")
    if not isinstance(prov_provider, str) or prov_provider not in _ALLOWED_RUN_PROVIDERS:
        raise PersistenceInvariantError(f"Unknown or missing {subject} provenance provider: {prov_provider!r}")
    if prov_provider != expected_kind:
        raise PersistenceInvariantError(
            f"Provenance provider {prov_provider!r} contradicts dataset identity {id_candidates!r} "
            f"(expected {expected_kind!r})."
        )

    if expected_kind != "tradingview":
        for pin_key in (
            "snapshot_sha256",
            "replay_manifest_id",
            "expected_dataset_version",
            "input_manifest_id",
            "dataset_version",
            "calendar_snapshot_sha256",
            "fundamentals_snapshot_sha256",
            "canonical_symbol",
        ):
            if (pin_key in cfg_dict and cfg_dict[pin_key] is not None) or (
                pin_key in cfg_params and cfg_params[pin_key] is not None
            ):
                raise PersistenceInvariantError(
                    f"Legacy dataset {subject} cannot specify TradingView pin {pin_key}."
                )
        if cfg_dict.get("snapshot_refs") or cfg_params.get("snapshot_refs"):
            raise PersistenceInvariantError(
                f"Legacy dataset {subject} config cannot specify TradingView snapshot_refs."
            )
        if prov.get("canonical_symbol") is not None:
            raise PersistenceInvariantError(
                f"Legacy dataset {subject} provenance must not carry a TradingView canonical_symbol."
            )
        for tv_prov_key in (
            "input_manifest_id",
            "replay_manifest_id",
            "dataset_version",
            "expected_dataset_version",
            "calendar_snapshot_sha256",
            "fundamentals_snapshot_sha256",
        ):
            if prov.get(tv_prov_key) is not None:
                raise PersistenceInvariantError(
                    f"Legacy dataset {subject} provenance must not carry TradingView field {tv_prov_key}."
                )
        if prov.get("snapshot_refs"):
            raise PersistenceInvariantError(
                f"Legacy dataset {subject} provenance must not carry TradingView snapshot_refs."
            )
        res_owners: list[tuple[str, Any]] = [
            ("metadata", meta),
            ("ml_diagnostics", ml_diag),
            ("metadata.params", meta.get("params")),
            ("metadata.base_params", meta.get("base_params")),
        ]
        for res_owner_name, res_owner in res_owners:
            if not isinstance(res_owner, dict):
                continue
            for tv_res_key in (
                "snapshot_sha256",
                "input_manifest_id",
                "replay_manifest_id",
                "dataset_version",
                "expected_dataset_version",
                "calendar_snapshot_sha256",
                "fundamentals_snapshot_sha256",
                "canonical_symbol",
            ):
                if res_owner.get(tv_res_key) is not None:
                    raise PersistenceInvariantError(
                        f"Legacy dataset {subject} {res_owner_name} must not carry TradingView field {tv_res_key}."
                    )
            if res_owner.get("snapshot_refs"):
                raise PersistenceInvariantError(
                    f"Legacy dataset {subject} {res_owner_name} must not carry TradingView snapshot_refs."
                )
        legacy_ids = {v for _, v in classified}
        if len(legacy_ids) != 1:
            raise PersistenceInvariantError(
                f"Contradictory legacy dataset identities between config and {subject} metadata: {sorted(legacy_ids)!r}."
            )
        prov_ds = prov.get("dataset_id")
        if prov_ds is not None and str(prov_ds).strip().upper() not in legacy_ids:
            raise PersistenceInvariantError(
                f"Legacy {subject} provenance dataset_id {prov_ds!r} contradicts requested {sorted(legacy_ids)!r}."
            )
        return expected_kind, None

    strategy = str(meta.get("strategy") or cfg_dict.get("strategy") or "")
    feature_set = cfg_dict.get("feature_set") if cfg_dict.get("feature_set") is not None else cfg_params.get("feature_set")
    if feature_set is not None and not isinstance(feature_set, str):
        raise PersistenceInvariantError(f"Invalid feature_set in {subject} config: {feature_set!r}")
    prov_req_fs = prov.get("requested_feature_set")
    if prov_req_fs is not None and not isinstance(prov_req_fs, str):
        raise PersistenceInvariantError(f"Invalid requested_feature_set in {subject} provenance: {prov_req_fs!r}")
    needs_inputs = (
        feature_set in {"macro", "full_quant"}
        or prov_req_fs in {"macro", "full_quant"}
        or bool(prov.get("calendar_snapshot_sha256") or prov.get("fundamentals_snapshot_sha256"))
    )
    if strategy in {"MLHybridStrategy", "PureMLStrategy"} and needs_inputs and not _is_sha64(prov.get("input_manifest_id")):
        raise PersistenceInvariantError(
            f"Multi-input {subject} requires a durable input_manifest_id; refusing to persist incomplete replay provenance."
        )
    if prov.get("cache_status") == "bypass" or prov.get("ephemeral_bypass") is True:
        raise PersistenceInvariantError(
            f"Unpinned TradingView bypass {subject} results are ephemeral and cannot be persisted as durable state."
        )
    canon_sym = prov.get("canonical_symbol")
    if not isinstance(canon_sym, str) or ":" not in canon_sym or not all(part.strip() for part in canon_sym.split(":", 1)):
        raise PersistenceInvariantError(f"TradingView {subject} missing valid canonical_symbol: {canon_sym!r}")
    canon_norm = canon_sym.strip().upper()
    eff_sym = prov.get("effective_symbol")
    if not isinstance(eff_sym, str) or eff_sym.strip().upper() != canon_norm:
        raise PersistenceInvariantError(
            f"TradingView {subject} effective_symbol {eff_sym!r} contradicts canonical_symbol {canon_norm!r}."
        )
    inst = prov.get("instrument")
    if isinstance(inst, dict) and inst.get("canonical_symbol") is not None:
        inst_sym = inst["canonical_symbol"]
        if not isinstance(inst_sym, str) or inst_sym.strip().upper() != canon_norm:
            raise PersistenceInvariantError(
                f"TradingView {subject} instrument.canonical_symbol {inst_sym!r} contradicts {canon_norm!r}."
            )
    snap_sha = prov.get("snapshot_sha256")
    if not _is_sha64(snap_sha):
        raise PersistenceInvariantError(f"TradingView {subject} missing valid 64-hex snapshot_sha256: {snap_sha!r}")
    manifest_id = prov.get("replay_manifest_id")
    if not _is_sha64(manifest_id):
        raise PersistenceInvariantError(f"TradingView {subject} missing valid 64-hex replay_manifest_id: {manifest_id!r}")
    ds_ver = prov.get("dataset_version")
    if not _is_pos_int(ds_ver):
        raise PersistenceInvariantError(
            f"TradingView {subject} missing valid positive integer dataset_version: {ds_ver!r}"
        )

    req_snap_sha = None
    for owner in (cfg_dict, cfg_params):
        if "snapshot_sha256" in owner and owner["snapshot_sha256"] is not None:
            val = owner["snapshot_sha256"]
            if not _is_sha64(val):
                raise PersistenceInvariantError(f"Requested snapshot_sha256 must be a valid 64-hex string: {val!r}")
            if val != snap_sha:
                raise PersistenceInvariantError(
                    f"Requested snapshot_sha256 {val!r} contradicts provenance snapshot_sha256 {snap_sha!r}."
                )
            req_snap_sha = val
    req_manifest_id = None
    for owner in (cfg_dict, cfg_params):
        if "replay_manifest_id" in owner and owner["replay_manifest_id"] is not None:
            val = owner["replay_manifest_id"]
            if not _is_sha64(val):
                raise PersistenceInvariantError(f"Requested replay_manifest_id must be a valid 64-hex string: {val!r}")
            if val != manifest_id:
                raise PersistenceInvariantError(
                    f"Requested replay_manifest_id {val!r} contradicts provenance replay_manifest_id {manifest_id!r}."
                )
            req_manifest_id = val
    req_expected_ver = None
    for owner in (cfg_dict, cfg_params):
        if "expected_dataset_version" in owner and owner["expected_dataset_version"] is not None:
            val = owner["expected_dataset_version"]
            if not _is_pos_int(val):
                raise PersistenceInvariantError(
                    f"Requested expected_dataset_version must be a strict positive integer: {val!r}"
                )
            if val != ds_ver:
                raise PersistenceInvariantError(
                    f"Requested expected_dataset_version {val!r} contradicts provenance dataset_version {ds_ver!r}."
                )
            req_expected_ver = val
    top_im = None
    if "input_manifest_id" in cfg_dict and cfg_dict["input_manifest_id"] is not None:
        top_im = cfg_dict["input_manifest_id"]
        if not _is_sha64(top_im):
            raise PersistenceInvariantError(f"Requested input_manifest_id must be a valid 64-hex string: {top_im!r}")
    prm_im = None
    if "input_manifest_id" in cfg_params and cfg_params["input_manifest_id"] is not None:
        prm_im = cfg_params["input_manifest_id"]
        if not _is_sha64(prm_im):
            raise PersistenceInvariantError(f"Requested params.input_manifest_id must be a valid 64-hex string: {prm_im!r}")
    if top_im is not None and prm_im is not None and top_im != prm_im:
        raise PersistenceInvariantError(
            f"Conflicting requested input_manifest_id between config ({top_im!r}) and params ({prm_im!r})."
        )
    source_input_manifest_id = top_im if top_im is not None else prm_im

    raw_srefs = prov.get("snapshot_refs")
    if raw_srefs is not None:
        if not isinstance(raw_srefs, list) or any(not isinstance(r, dict) for r in raw_srefs):
            raise PersistenceInvariantError(
                f"TradingView {subject} provenance snapshot_refs must be a list of JSON objects."
            )
        if prov.get("input_manifest_id") is None and len(raw_srefs) > 0:
            raise PersistenceInvariantError(
                f"TradingView {subject} without input_manifest_id must not carry extraneous snapshot_refs."
            )

    for req_tv_str_key in ("interval", "requested_adjustment", "effective_adjustment", "requested_session_type"):
        pv = prov.get(req_tv_str_key)
        if not isinstance(pv, str) or not pv.strip():
            raise PersistenceInvariantError(
                f"TradingView {subject} missing or invalid provenance {req_tv_str_key}: {pv!r}"
            )
    if "effective_session_type" in prov and prov["effective_session_type"] is not None:
        eff_s_val = prov["effective_session_type"]
        if not isinstance(eff_s_val, str) or not eff_s_val.strip():
            raise PersistenceInvariantError(
                f"Invalid empty or non-string provenance effective_session_type: {eff_s_val!r}"
            )

    if cache is None:
        raise PersistenceInvariantError(
            f"Persisting a TradingView {subject} requires a MarketDataCache instance to verify snapshot & manifest integrity."
        )
    _check_tv_identity_consistency(
        [cfg_dict.get("dataset_id"), meta.get("dataset_id"), prov.get("requested_symbol"), prov.get("dataset_id"), eff_sym],
        canon_norm,
        cache,
    )
    lk_interval = prov["interval"].strip()
    lk_adj = prov["effective_adjustment"]
    lk_sess = prov["effective_session_type"] if prov.get("effective_session_type") is not None else prov["requested_session_type"]
    expected_lk = {
        "provider": "tradingview",
        "canonical_symbol": canon_norm,
        "interval": lk_interval,
        "adjustment": _canon_tv_adj(lk_adj),
        "session_type": _canon_tv_sess(lk_sess),
    }
    return "tradingview", {
        "canon_norm": canon_norm,
        "snap_sha": snap_sha,
        "manifest_id": manifest_id,
        "ds_ver": int(ds_ver),
        "expected_lk": expected_lk,
        "req_snap_sha": req_snap_sha,
        "req_manifest_id": req_manifest_id,
        "req_expected_ver": req_expected_ver,
        "source_input_manifest_id": source_input_manifest_id,
    }


def _check_verified_tv_meta(
    prov: dict[str, Any],
    verified_meta: dict[str, Any],
    req_snap_sha: str | None,
    req_manifest_id: str | None,
    req_expected_ver: int | None,
    verified_sha: str,
    verified_mid: str,
) -> int:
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
    ver_eff_adj = verified_meta.get("effective_adjustment")
    if ver_eff_adj is not None and _canon_tv_adj(prov["effective_adjustment"]) != _canon_tv_adj(ver_eff_adj):
        raise PersistenceInvariantError(
            f"Provenance effective_adjustment {prov['effective_adjustment']!r} contradicts manifest {ver_eff_adj!r}."
        )
    ver_eff_sess = verified_meta.get("effective_session_type")
    if ver_eff_sess is not None:
        if not isinstance(prov.get("effective_session_type"), str) or _canon_tv_sess(prov["effective_session_type"]) != _canon_tv_sess(ver_eff_sess):
            raise PersistenceInvariantError(
                f"Provenance effective_session_type {prov.get('effective_session_type')!r} contradicts manifest {ver_eff_sess!r}."
            )
    elif prov.get("effective_session_type") is not None:
        raise PersistenceInvariantError(
            f"Provenance effective_session_type {prov.get('effective_session_type')!r} contradicts manifest null effective_session_type."
        )
    ver_sess_status = verified_meta.get("session_verification_status")
    if ver_sess_status is not None:
        prov_sess_status = prov.get("session_verification_status")
        if not isinstance(prov_sess_status, str) or prov_sess_status != ver_sess_status:
            raise PersistenceInvariantError(
                f"Provenance session_verification_status {prov_sess_status!r} contradicts manifest {ver_sess_status!r}."
            )
    return verified_ver


def _validate_ml_diagnostics_dict(raw_ml_diag: Any) -> dict[str, Any]:
    if raw_ml_diag is None:
        return {}
    if not isinstance(raw_ml_diag, dict):
        raise PersistenceInvariantError("ml_diagnostics must be a JSON object.")
    if not raw_ml_diag:
        return {}
    cls = raw_ml_diag.get("classification")
    if not isinstance(cls, dict) or not cls:
        raise PersistenceInvariantError(
            "ml_diagnostics.classification is required and must be a JSON object."
        )
    for ck in _ML_CLASSIFICATION_REQUIRED_FLOAT_KEYS:
        if ck not in cls or cls[ck] is None:
            raise PersistenceInvariantError(
                f"ml_diagnostics.classification missing required numeric field '{ck}'."
            )
        _strict_float(cls[ck], f"ml_diagnostics.classification.{ck}")
    for ck in _ML_CLASSIFICATION_REQUIRED_INT_KEYS:
        if ck not in cls or cls[ck] is None:
            raise PersistenceInvariantError(
                f"ml_diagnostics.classification missing required integer field '{ck}'."
            )
        if _strict_int(cls[ck], f"ml_diagnostics.classification.{ck}") < 0:
            raise PersistenceInvariantError(
                f"ml_diagnostics.classification.{ck} must be non-negative."
            )
    cm = raw_ml_diag.get("confusion_matrix")
    if not isinstance(cm, dict) or not cm:
        raise PersistenceInvariantError(
            "ml_diagnostics.confusion_matrix is required and must be a JSON object."
        )
    for ck in _ML_CONFUSION_MATRIX_KEYS:
        if ck not in cm or cm[ck] is None:
            raise PersistenceInvariantError(
                f"ml_diagnostics.confusion_matrix missing required integer field '{ck}'."
            )
        if _strict_int(cm[ck], f"ml_diagnostics.confusion_matrix.{ck}") < 0:
            raise PersistenceInvariantError(
                f"ml_diagnostics.confusion_matrix.{ck} must be non-negative."
            )
    pit = raw_ml_diag.get("pit_disclosures")
    if pit is not None:
        if not isinstance(pit, list) or any(not isinstance(item, str) for item in pit):
            raise PersistenceInvariantError(
                "ml_diagnostics.pit_disclosures must be a list of strings or null."
            )
    hpo = raw_ml_diag.get("hpo")
    if hpo is not None and not isinstance(hpo, dict):
        raise PersistenceInvariantError("ml_diagnostics.hpo must be a JSON object or null.")
    if isinstance(hpo, dict) and hpo.get("enabled") is True:
        if hpo.get("best_score") is None:
            raise PersistenceInvariantError(
                "ml_diagnostics.hpo missing required numeric field 'best_score'."
            )
        _strict_float(hpo["best_score"], "ml_diagnostics.hpo.best_score")
        if hpo.get("best_trial_id") is None or _strict_int(hpo["best_trial_id"], "ml_diagnostics.hpo.best_trial_id") < 1:
            raise PersistenceInvariantError(
                "ml_diagnostics.hpo.best_trial_id must be a positive integer."
            )
        if hpo.get("n_trials") is None:
            raise PersistenceInvariantError(
                "ml_diagnostics.hpo missing required integer field 'n_trials'."
            )
        n_trials = _strict_int(hpo["n_trials"], "ml_diagnostics.hpo.n_trials")
        if n_trials < 1:
            raise PersistenceInvariantError(
                "ml_diagnostics.hpo.n_trials must be a positive integer."
            )
        if not isinstance(hpo.get("metric"), str) or not hpo["metric"].strip():
            raise PersistenceInvariantError(
                "ml_diagnostics.hpo.metric must be a non-empty string."
            )
        if not isinstance(hpo.get("budget"), str) or not hpo["budget"].strip():
            raise PersistenceInvariantError(
                "ml_diagnostics.hpo.budget must be a non-empty string."
            )
        trials = hpo.get("trials")
        if not isinstance(trials, list) or not trials or len(trials) != n_trials:
            raise PersistenceInvariantError(
                "ml_diagnostics.hpo.trials must be a non-empty list matching n_trials."
            )
        for ti, tr in enumerate(trials):
            if not isinstance(tr, dict):
                raise PersistenceInvariantError(
                    f"ml_diagnostics.hpo.trials[{ti}] must be a JSON object."
                )
            if _strict_int(tr.get("trial_id"), f"ml_diagnostics.hpo.trials[{ti}].trial_id") < 1:
                raise PersistenceInvariantError(
                    f"ml_diagnostics.hpo.trials[{ti}].trial_id must be a positive integer."
                )
            if not isinstance(tr.get("is_best"), bool):
                raise PersistenceInvariantError(
                    f"ml_diagnostics.hpo.trials[{ti}].is_best must be a boolean."
                )
            for tk in ("tune_roc_auc", "tune_f1", "tune_log_loss", "duration_ms"):
                if tk not in tr or tr[tk] is None:
                    raise PersistenceInvariantError(
                        f"ml_diagnostics.hpo.trials[{ti}] missing required numeric field '{tk}'."
                    )
                val = _strict_float(tr[tk], f"ml_diagnostics.hpo.trials[{ti}].{tk}")
                if tk == "duration_ms" and val < 0.0:
                    raise PersistenceInvariantError(
                        f"ml_diagnostics.hpo.trials[{ti}].duration_ms must be non-negative."
                    )
    cv = raw_ml_diag.get("cross_validation")
    if cv is not None and not isinstance(cv, dict):
        raise PersistenceInvariantError(
            "ml_diagnostics.cross_validation must be a JSON object or null."
        )
    if isinstance(cv, dict) and cv:
        if not isinstance(cv.get("mode"), str) or not cv["mode"].strip():
            raise PersistenceInvariantError(
                "ml_diagnostics.cross_validation.mode must be a non-empty string."
            )
        if cv.get("n_folds") is None:
            raise PersistenceInvariantError(
                "ml_diagnostics.cross_validation missing required integer field 'n_folds'."
            )
        n_folds = _strict_int(cv["n_folds"], "ml_diagnostics.cross_validation.n_folds")
        if n_folds < 1:
            raise PersistenceInvariantError(
                "ml_diagnostics.cross_validation.n_folds must be a positive integer."
            )
        if cv.get("purge_gap") is None or _strict_int(cv["purge_gap"], "ml_diagnostics.cross_validation.purge_gap") < 0:
            raise PersistenceInvariantError(
                "ml_diagnostics.cross_validation.purge_gap must be a non-negative integer."
            )
        cv_sum = cv.get("summary")
        if not isinstance(cv_sum, dict) or not cv_sum:
            raise PersistenceInvariantError(
                "ml_diagnostics.cross_validation.summary must be a non-empty JSON object."
            )
        for req_sk in ("accuracy", "sharpe_ratio", "total_return"):
            if req_sk not in cv_sum:
                raise PersistenceInvariantError(
                    f"ml_diagnostics.cross_validation.summary missing required metric '{req_sk}'."
                )
        for sk, sv in cv_sum.items():
            if not isinstance(sv, dict):
                raise PersistenceInvariantError(
                    f"ml_diagnostics.cross_validation.summary.{sk} must be a JSON object."
                )
            for stat_k in ("mean", "std"):
                if stat_k not in sv or sv[stat_k] is None:
                    raise PersistenceInvariantError(
                        f"ml_diagnostics.cross_validation.summary.{sk} missing required numeric field '{stat_k}'."
                    )
                _strict_float(sv[stat_k], f"ml_diagnostics.cross_validation.summary.{sk}.{stat_k}")
        folds = cv.get("folds")
        if not isinstance(folds, list) or not folds or len(folds) != n_folds:
            raise PersistenceInvariantError(
                "ml_diagnostics.cross_validation.folds must be a non-empty list matching n_folds."
            )
        for fi, fold in enumerate(folds):
            if not isinstance(fold, dict):
                raise PersistenceInvariantError(
                    f"ml_diagnostics.cross_validation.folds[{fi}] must be a JSON object."
                )
            if _strict_int(fold.get("fold"), f"ml_diagnostics.cross_validation.folds[{fi}].fold") < 1:
                raise PersistenceInvariantError(
                    f"ml_diagnostics.cross_validation.folds[{fi}].fold must be a positive integer."
                )
            for dk in ("train_start", "train_end", "test_start", "test_end"):
                if not isinstance(fold.get(dk), str) or not fold[dk].strip():
                    raise PersistenceInvariantError(
                        f"ml_diagnostics.cross_validation.folds[{fi}].{dk} must be a non-empty string."
                    )
            for fk in ("accuracy", "baseline_accuracy", "f1_score", "roc_auc", "total_return", "sharpe_ratio", "max_drawdown"):
                if fk not in fold or fold[fk] is None:
                    raise PersistenceInvariantError(
                        f"ml_diagnostics.cross_validation.folds[{fi}] missing required numeric field '{fk}'."
                    )
                _strict_float(fold[fk], f"ml_diagnostics.cross_validation.folds[{fi}].{fk}")
            if fold.get("total_trades") is None or _strict_int(fold["total_trades"], f"ml_diagnostics.cross_validation.folds[{fi}].total_trades") < 0:
                raise PersistenceInvariantError(
                    f"ml_diagnostics.cross_validation.folds[{fi}].total_trades must be a non-negative integer."
                )
    return raw_ml_diag


def _validate_persisted_phase4_settings(
    config: dict[str, Any],
    provenance: dict[str, Any],
    cache: Any,
    *,
    kind: str = "backtest",
    result: dict[str, Any] | None = None,
) -> None:
    if not isinstance(config, dict):
        raise PersistenceInvariantError("Persisted config must be a JSON object.")
    result = result or {}
    if not isinstance(result, dict):
        raise PersistenceInvariantError("Persisted result must be a JSON object.")
    meta = result.get("metadata") or {}
    if not isinstance(meta, dict):
        raise PersistenceInvariantError("Persisted result metadata must be a JSON object.")
    raw_metrics = _validate_metrics_dict(result.get("metrics"), required=(kind == "backtest"))
    if kind == "wfa":
        _validate_stitched_metrics_dict(result.get("stitched_metrics"))
    raw_summary = provenance.get("fitted_transforms_summary")
    if raw_summary is not None and not isinstance(raw_summary, dict):
        raise PersistenceInvariantError("fitted_transforms_summary must be a JSON object.")
    summary = raw_summary or {}
    prov_pit = provenance.get("pit_disclosures")
    if prov_pit is not None:
        if not isinstance(prov_pit, list) or any(not isinstance(item, str) for item in prov_pit):
            raise PersistenceInvariantError(
                "data_provenance.pit_disclosures must be a list of strings or null."
            )
    ml_diag_ver = _validate_ml_diagnostics_dict(result.get("ml_diagnostics"))
    raw_prm = config.get("params")
    if raw_prm is not None and not isinstance(raw_prm, dict):
        raise PersistenceInvariantError("Persisted config.params must be a JSON object.")
    is_tv = provenance.get("provider") == "tradingview"
    if is_tv and cache is None:
        raise PersistenceInvariantError("Persisting a TradingView record requires a MarketDataCache instance.")
    import numpy as np
    from engine import (
        ENSEMBLE_MODELS,
        HPO_CAPABLE_MODELS,
        SEQUENTIAL_MODELS,
        TORCH_MODELS,
        TREE_MODELS,
        VAL_SPLIT_MODELS,
        _ARCHIVED_SUMMARY_VERSIONS,
        _parse_optional_date,
        _resolve_input_manifest_pins,
        _sanitize_value,
        _sequence_length,
        resolve_effective_ml_params,
        validate_strategy_params,
    )
    from market_calendar import (
        UTC,
        _parse_iso_date,
        _parse_iso_timestamp_to_utc,
        get_market_calendar,
        is_datetime_bound,
    )
    from pipeline import (
        PHASE4_FEATURE_SETS,
        normalize_supported_interval,
        resolve_and_validate_phase4_options,
        sync_phase4_options_into_config,
        to_interval_frame,
    )
    from preprocessing_pipeline import FEATURE_SCHEMA_VERSION, SUPPORTED_TRANSFORM_VERSIONS, TRANSFORM_VERSION
    from sweep import STRICT_INTEGER_SWEEP_AXES, validate_sweep_axes, validate_sweep_axis_names
    from tv_cache import SUPPORTED_FEATURE_SCHEMA_VERSIONS, SUPPORTED_INPUT_MANIFEST_SCHEMA_VERSIONS, _validate_utc_bounds
    import pandas as pd

    def _strict_opt_date(
        val: Any,
        label: str,
        *,
        allow_empty: bool = False,
        require_canonical: bool = False,
    ) -> str | None:
        if val is None:
            return None
        if not isinstance(val, str):
            raise PersistenceInvariantError(f"Invalid non-string {label}: {val!r}")
        cleaned = val.strip()
        if not cleaned:
            if allow_empty:
                return None
            raise PersistenceInvariantError(f"Invalid empty {label}: {val!r}")
        try:
            canon = _parse_optional_date(cleaned, label)
        except ValueError as exc:
            raise PersistenceInvariantError(str(exc)) from exc
        if canon is None:
            raise PersistenceInvariantError(f"Invalid empty {label}: {val!r}")
        if require_canonical and val != canon:
            raise PersistenceInvariantError(f"Non-canonical {label}: {val!r} (expected {canon!r})")
        return canon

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
        pins: dict[str, Any] | None = None
        if is_tv:
            pins = _resolve_input_manifest_pins(config=config, phase4_opts=options, cache=cache)
            options["fundamental_lag_days"] = pins["fundamental_lag_days"]
        effective = sync_phase4_options_into_config(config, options, is_sweep=kind == "sweep")
        resolve_and_validate_phase4_options(effective, is_sweep=kind == "sweep", is_wfa=kind == "wfa")

        cfg_strat = config.get("strategy")
        if cfg_strat is not None and (not isinstance(cfg_strat, str) or not cfg_strat.strip()):
            raise PersistenceInvariantError(f"Invalid strategy in config: {cfg_strat!r}")
        meta_strat = meta.get("strategy")
        if meta_strat is not None and (not isinstance(meta_strat, str) or not meta_strat.strip()):
            raise PersistenceInvariantError(f"Invalid strategy in metadata: {meta_strat!r}")
        eff_strategy = cfg_strat if cfg_strat is not None else (meta_strat if meta_strat is not None else "MACrossover")
        if meta_strat is not None and eff_strategy != meta_strat:
            raise PersistenceInvariantError("Effective saved strategy contradicts its result")
        if eff_strategy not in {"MACrossover", "RSIMeanReversion", "MLHybridStrategy", "PureMLStrategy"}:
            raise PersistenceInvariantError(f"Unsupported strategy '{eff_strategy}'.")

        eff_exec = str(config.get("execution_mode", "same_bar_close_legacy"))
        if meta.get("execution_mode") is not None and eff_exec != meta["execution_mode"]:
            raise PersistenceInvariantError("Effective saved execution_mode contradicts its result")
        if provenance.get("execution_mode") is not None and eff_exec != provenance["execution_mode"]:
            raise PersistenceInvariantError("Effective saved execution_mode contradicts its result provenance")

        if is_tv and pins is not None:
            if provenance.get("requested_adjustment") is not None:
                if _canon_tv_adj(pins["adjustment"]) != _canon_tv_adj(provenance["requested_adjustment"]):
                    raise PersistenceInvariantError("Effective saved requested adjustment contradicts its result provenance")
            if "interval" in provenance and provenance["interval"] is not None:
                p_iv = provenance["interval"]
                if not isinstance(p_iv, str) or not p_iv.strip():
                    raise PersistenceInvariantError("Invalid empty or non-string provenance interval")
                if pins["interval"] != normalize_supported_interval(p_iv):
                    raise PersistenceInvariantError("Effective saved interval contradicts its result provenance")
            res_sess = (
                provenance["requested_session_type"]
                if provenance.get("requested_session_type") is not None
                else provenance.get("effective_session_type")
            )
            if res_sess is not None and _canon_tv_sess(pins["session_type"]) != _canon_tv_sess(res_sess):
                raise PersistenceInvariantError("Effective saved session_type contradicts its result provenance")

        raw_cfg_cap = config.get("starting_capital", 100_000.0)
        eff_starting_capital = _strict_float(raw_cfg_cap, "starting_capital")
        if eff_starting_capital <= 0.0:
            raise PersistenceInvariantError("Effective saved starting_capital must be positive.")
        if kind == "backtest":
            raw_metrics_cap = raw_metrics["starting_capital"]
            rec_metrics_cap = _strict_float(raw_metrics_cap, "metrics.starting_capital")
            if rec_metrics_cap <= 0.0 or raw_metrics_cap != raw_cfg_cap:
                raise PersistenceInvariantError("Effective saved starting_capital contradicts metrics.starting_capital")
        elif "starting_capital" in raw_metrics and raw_metrics["starting_capital"] is not None:
            raw_metrics_cap = raw_metrics["starting_capital"]
            rec_metrics_cap = _strict_float(raw_metrics_cap, "metrics.starting_capital")
            if rec_metrics_cap <= 0.0 or raw_metrics_cap != raw_cfg_cap:
                raise PersistenceInvariantError("Effective saved starting_capital contradicts metrics.starting_capital")
        if "starting_capital" in meta:
            if meta["starting_capital"] is None:
                raise PersistenceInvariantError("Effective saved starting_capital contradicts its result")
            raw_meta_cap = meta["starting_capital"]
            rec_meta_cap = _strict_float(raw_meta_cap, "metadata.starting_capital")
            if rec_meta_cap <= 0.0 or raw_meta_cap != raw_cfg_cap:
                raise PersistenceInvariantError("Effective saved starting_capital contradicts its result")
        if kind == "backtest":
            _validate_curve_points(
                result.get("equity_curve"),
                field_name="equity_curve",
                required=True,
                starting_capital=eff_starting_capital,
            )
        elif kind == "wfa":
            _validate_curve_points(
                result.get("stitched_curve"),
                field_name="stitched_curve",
                required=True,
                starting_capital=eff_starting_capital,
            )
        for field, default in (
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
            cfg_fqa = config.get("fractional_qty_allowed", False)
            if not isinstance(cfg_fqa, bool) or not isinstance(meta["fractional_qty_allowed"], bool) or cfg_fqa != meta["fractional_qty_allowed"]:
                raise PersistenceInvariantError("Effective saved fractional_qty_allowed contradicts its result")

        prm = raw_prm or {}
        is_ml = eff_strategy in {"PureMLStrategy", "MLHybridStrategy"}
        eff_ml: dict[str, Any] = {}
        legacy_exact_df: pd.DataFrame | None = None
        legacy_req_start: str | None = None
        legacy_req_end: str | None = None
        if not is_tv:
            legacy_req_start = _strict_opt_date(config.get("start_date"), "config.start_date", allow_empty=True)
            legacy_req_end = _strict_opt_date(config.get("end_date"), "config.end_date", allow_empty=True)
            _validate_utc_bounds(legacy_req_start, legacy_req_end)
            if "requested_start_utc" in provenance:
                prov_req_start = _strict_opt_date(
                    provenance["requested_start_utc"],
                    "data_provenance.requested_start_utc",
                    allow_empty=False,
                    require_canonical=True,
                )
                if prov_req_start != legacy_req_start:
                    raise PersistenceInvariantError("Legacy data_provenance.requested_start_utc contradicts config.start_date")
            elif legacy_req_start is not None:
                raise PersistenceInvariantError("Legacy data_provenance.requested_start_utc missing for requested config.start_date")
            if "requested_end_utc" in provenance:
                prov_req_end = _strict_opt_date(
                    provenance["requested_end_utc"],
                    "data_provenance.requested_end_utc",
                    allow_empty=False,
                    require_canonical=True,
                )
                if prov_req_end != legacy_req_end:
                    raise PersistenceInvariantError("Legacy data_provenance.requested_end_utc contradicts config.end_date")
            elif legacy_req_end is not None:
                raise PersistenceInvariantError("Legacy data_provenance.requested_end_utc missing for requested config.end_date")

            from engine import _discover_legacy_csv_datasets, _load_legacy_df_from_bytes

            prov_sha = provenance.get("snapshot_sha256")
            if not isinstance(prov_sha, str) or not _SHA64_RE.fullmatch(prov_sha):
                raise PersistenceInvariantError("Legacy record missing or invalid data_provenance.snapshot_sha256")
            ds_key = str(config.get("dataset_id") or meta.get("dataset_id") or provenance.get("dataset_id") or "").strip().upper()
            matched_leg = _discover_legacy_csv_datasets().get(ds_key)
            if matched_leg is None:
                raise PersistenceInvariantError(
                    f"Cannot verify legacy window without accessible source file for {ds_key!r}"
                )
            leg_ticker, leg_path, leg_fmt, _ = matched_leg
            try:
                raw_bytes = leg_path.read_bytes()
            except OSError as exc:
                raise PersistenceInvariantError(
                    f"Cannot read legacy source file for {ds_key!r}"
                ) from exc
            if hashlib.sha256(raw_bytes).hexdigest() != prov_sha:
                raise PersistenceInvariantError(
                    f"Legacy data_provenance.snapshot_sha256 contradicts on-disk source file for {ds_key!r}"
                )
            try:
                legacy_exact_df = _load_legacy_df_from_bytes(
                    leg_ticker, raw_bytes, leg_fmt, source_name=leg_path.name
                )
            except Exception as exc:
                raise PersistenceInvariantError(
                    f"Cannot parse verified legacy source bytes for {ds_key!r}: {exc}"
                ) from exc
            if legacy_exact_df.empty:
                raise PersistenceInvariantError(f"Legacy source file is empty or missing Close for {ds_key!r}")
            if _strict_int(provenance.get("row_count"), "data_provenance.row_count") != len(legacy_exact_df):
                raise PersistenceInvariantError("Legacy data_provenance.row_count contradicts verified source rows")
            raw_eff_first = provenance.get("effective_first_utc")
            raw_eff_last = provenance.get("effective_last_utc")
            exp_first_d = legacy_exact_df.index.min().strftime("%Y-%m-%d")
            exp_last_d = legacy_exact_df.index.max().strftime("%Y-%m-%d")
            if not isinstance(raw_eff_first, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", raw_eff_first) or raw_eff_first != exp_first_d:
                raise PersistenceInvariantError("Legacy data_provenance.effective_first_utc contradicts verified source file")
            if not isinstance(raw_eff_last, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", raw_eff_last) or raw_eff_last != exp_last_d:
                raise PersistenceInvariantError("Legacy data_provenance.effective_last_utc contradicts verified source file")
            if "source_path" in provenance and provenance["source_path"] != leg_path.name:
                raise PersistenceInvariantError("Legacy data_provenance.source_path contradicts verified source filename")

        if kind == "wfa":
            eff_mode = str(config.get("mode", "rolling")).lower()
            if meta.get("mode") is not None and eff_mode != str(meta["mode"]).lower():
                raise PersistenceInvariantError("Effective saved WFA mode contradicts its result")
            eff_folds = _strict_int(config.get("n_folds", 5), "n_folds")
            if meta.get("n_folds") is not None and eff_folds != _strict_int(meta["n_folds"], "metadata.n_folds"):
                raise PersistenceInvariantError("Effective saved WFA n_folds contradicts its result")
            if isinstance(result.get("folds"), list) and eff_folds != len(result["folds"]):
                raise PersistenceInvariantError("Effective saved WFA n_folds contradicts result fold count")
            eff_tr = _strict_float(config.get("train_ratio", 0.55), "train_ratio")
            if meta.get("train_ratio") is not None and not math.isclose(eff_tr, _strict_float(meta["train_ratio"], "metadata.train_ratio"), rel_tol=0.0, abs_tol=1e-9):
                raise PersistenceInvariantError("Effective saved WFA train_ratio contradicts its result")
            eff_purge = _strict_int(config.get("purge_gap", 5), "purge_gap")
            if meta.get("purge_gap") is not None and eff_purge != _strict_int(meta["purge_gap"], "metadata.purge_gap"):
                raise PersistenceInvariantError("Effective saved WFA purge_gap contradicts its result")
            if "purge_gap_bars" in meta and _strict_int(meta["purge_gap_bars"], "metadata.purge_gap_bars") != eff_purge:
                raise PersistenceInvariantError("Effective saved WFA purge_gap_bars contradicts its result")
            exp_target_horizon = int(options["prediction_horizon_bars"]) if (is_ml and options.get("prediction_horizon_bars") is not None) else 0
            if "target_horizon_bars" in meta and _strict_int(meta["target_horizon_bars"], "metadata.target_horizon_bars") != exp_target_horizon:
                raise PersistenceInvariantError("Effective saved WFA target_horizon_bars contradicts its result")
            eff_opt = str(config.get("optimize_metric", "sharpe_ratio")).lower()
            if meta.get("optimize_metric") is not None and eff_opt != str(meta["optimize_metric"]).lower():
                raise PersistenceInvariantError("Effective saved WFA optimize_metric contradicts its result")
            if is_ml or "params" in config:
                validate_strategy_params(eff_strategy, prm, kind="wfa")
            if is_ml:
                def _norm_naive_date(raw_val: Any, label: str) -> pd.Timestamp:
                    if not isinstance(raw_val, str) or not raw_val.strip():
                        raise PersistenceInvariantError(f"Invalid legacy bound {label}={raw_val!r}")
                    try:
                        ts_v = pd.Timestamp(raw_val)
                    except (ValueError, TypeError) as exc:
                        raise PersistenceInvariantError(f"Invalid legacy bound {label}={raw_val!r}") from exc
                    if pd.isna(ts_v):
                        raise PersistenceInvariantError(f"Invalid legacy bound {label}={raw_val!r}")
                    if ts_v.tzinfo is not None:
                        ts_v = ts_v.tz_convert("UTC").tz_localize(None)
                    return ts_v.normalize()

                eff_ml = resolve_effective_ml_params(eff_strategy, prm, kind="wfa")
                eff_model = eff_ml["model_type"]
                if not isinstance(meta.get("base_params"), dict):
                    raise PersistenceInvariantError("Missing required recorded WFA base_params")
                _validate_param_dict(eff_ml, meta["base_params"], "base_params", require_all=True)
                sum_folds = summary.get("folds")
                if not isinstance(sum_folds, list) or len(sum_folds) != eff_folds or any(not isinstance(sf, dict) or not sf for sf in sum_folds):
                    raise PersistenceInvariantError("Missing or incomplete WFA fitted_transforms_summary.folds")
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
                    if _strict_int(fold.get("fold"), f"folds[{fi}].fold") != fi + 1:
                        raise PersistenceInvariantError(f"WFA folds[{fi}].fold index mismatch")
                    f_bp = fold["best_params"]
                    f_mt = f_bp.get("model_type")
                    if not isinstance(f_mt, str) or not f_mt.strip():
                        raise PersistenceInvariantError(f"Missing or invalid model_type on WFA fold {fi + 1}")
                    if eff_model != f_mt.strip().lower():
                        raise PersistenceInvariantError(f"Effective saved WFA model_type contradicts result fold {fi + 1}")
                    _validate_param_dict(fixed_fold_extra, f_bp, f"folds[{fi}].best_params", require_all=True)
                    if eff_ml["enable_hpo"]:
                        f_is_bars = _strict_int(fold.get("is_bars"), f"folds[{fi}].is_bars")
                        f_is_days = _strict_int(fold.get("is_days"), f"folds[{fi}].is_days")
                        if f_is_bars != f_is_days or f_is_bars < 15:
                            raise PersistenceInvariantError(f"Invalid is_bars/is_days on HPO WFA fold {fi + 1}")
                        f_oos_bars = _strict_int(fold.get("oos_bars"), f"folds[{fi}].oos_bars")
                        f_oos_days = _strict_int(fold.get("oos_days"), f"folds[{fi}].oos_days")
                        if f_oos_bars != f_oos_days or f_oos_bars < 10:
                            raise PersistenceInvariantError(f"Invalid oos_bars/oos_days on HPO WFA fold {fi + 1}")
                        f_val_bars = _strict_int(fold.get("val_bars"), f"folds[{fi}].val_bars")
                        if f_val_bars < 0:
                            raise PersistenceInvariantError(f"Invalid val_bars on HPO WFA fold {fi + 1}")
                        f_ptv = _strict_int(fold.get("purged_train_to_val"), f"folds[{fi}].purged_train_to_val")
                        f_pvt = _strict_int(fold.get("purged_val_to_test"), f"folds[{fi}].purged_val_to_test")
                        if f_ptv < 0 or f_pvt < 0:
                            raise PersistenceInvariantError(f"Invalid purge counts on HPO WFA fold {fi + 1}")
                        f_hpo_app = fold.get("hpo_applied")
                        if not isinstance(f_hpo_app, bool):
                            raise PersistenceInvariantError(f"Missing or invalid hpo_applied flag on HPO WFA fold {fi + 1}")
                        expected_hpo = f_is_bars >= 35 and f_val_bars >= 12
                        if f_hpo_app != expected_hpo:
                            raise PersistenceInvariantError(
                                f"Contradictory hpo_applied={f_hpo_app!r} for fold eligibility (train={f_is_bars}, val={f_val_bars}) on WFA fold {fi + 1}"
                            )
                        if f_hpo_app:
                            if fold.get("hpo_fallback_reason") is not None:
                                raise PersistenceInvariantError(f"Unexpected hpo_fallback_reason on tuned WFA fold {fi + 1}")
                        else:
                            expected_fb = f"Insufficient fold rows for HPO (train={f_is_bars}, val={f_val_bars})"
                            if fold.get("hpo_fallback_reason") != expected_fb:
                                raise PersistenceInvariantError(f"Invalid hpo_fallback_reason on non-tuned HPO WFA fold {fi + 1}")
                    else:
                        if "val_bars" in fold:
                            raise PersistenceInvariantError(f"Unexpected val_bars={fold['val_bars']!r} on non-HPO WFA fold {fi + 1}")
                        if "hpo_applied" in fold and not (fold["hpo_applied"] is None or fold["hpo_applied"] is False):
                            raise PersistenceInvariantError(f"Unexpected hpo_applied={fold['hpo_applied']!r} on non-HPO WFA fold {fi + 1}")
                        if fold.get("hpo_fallback_reason") is not None:
                            raise PersistenceInvariantError(f"Unexpected hpo_fallback_reason on non-HPO WFA fold {fi + 1}")

                    if eff_model in TREE_MODELS:
                        f_md = _strict_int(f_bp.get("max_depth"), f"folds[{fi}].best_params.max_depth")
                        f_trees = _strict_int(f_bp.get("trees"), f"folds[{fi}].best_params.trees")
                        if f_md < 1 or f_trees < 1:
                            raise PersistenceInvariantError(f"Invalid tree parameters on WFA fold {fi + 1}")
                        if not eff_ml["enable_hpo"]:
                            if "tree_lr" in f_bp:
                                raise PersistenceInvariantError(f"Unexpected HPO tree_lr on non-HPO WFA fold {fi + 1}")
                            if f_md != eff_ml["tree_max_depth"] or f_trees != eff_ml["tree_n_estimators"]:
                                raise PersistenceInvariantError(f"Effective saved WFA tree parameters contradict result fold {fi + 1}")
                        elif fold["hpo_applied"]:
                            if "tree_lr" not in f_bp or _strict_float(f_bp["tree_lr"], f"folds[{fi}].best_params.tree_lr") <= 0.0:
                                raise PersistenceInvariantError(f"Missing or invalid tree_lr on tuned WFA fold {fi + 1}")
                        else:
                            if "tree_lr" in f_bp:
                                raise PersistenceInvariantError(f"Unexpected tree_lr on fallback WFA fold {fi + 1}")
                            raw_md = prm.get("tree_max_depth")
                            def_md = _strict_int(
                                (6 if eff_model == "random_forest" else 4) if raw_md is None else raw_md,
                                "tree_max_depth",
                            )
                            raw_trees = prm.get("tree_n_estimators")
                            def_trees = _strict_int(
                                200 if raw_trees is None else raw_trees,
                                "tree_n_estimators",
                            )
                            if f_md != def_md or f_trees != def_trees:
                                raise PersistenceInvariantError(f"Effective saved WFA fallback tree parameters contradict result fold {fi + 1}")
                    elif eff_model in ENSEMBLE_MODELS:
                        f_members_raw = f_bp.get("members")
                        if not isinstance(f_members_raw, str) or not f_members_raw.strip():
                            raise PersistenceInvariantError(f"Missing ensemble members on WFA fold {fi + 1}")
                        f_members = list(dict.fromkeys(x.strip().lower() for x in f_members_raw.split("+") if x.strip()))
                        if f_members != eff_ml["ensemble_members"]:
                            raise PersistenceInvariantError(f"Effective saved WFA ensemble_members contradict result fold {fi + 1}")
                        f_weight = f_bp.get("weighting")
                        if not isinstance(f_weight, str) or f_weight.strip().lower() != eff_ml["ensemble_weighting"]:
                            raise PersistenceInvariantError(f"Effective saved WFA ensemble_weighting contradicts result fold {fi + 1}")
                    elif eff_model in TORCH_MODELS:
                        f_hd = _strict_int(f_bp.get("hidden_dim"), f"folds[{fi}].best_params.hidden_dim")
                        if f_hd < 1 or "seq_len" not in f_bp:
                            raise PersistenceInvariantError(f"Missing or invalid torch parameters on WFA fold {fi + 1}")
                        if eff_model in SEQUENTIAL_MODELS:
                            f_sl = _strict_int(f_bp["seq_len"], f"folds[{fi}].best_params.seq_len")
                            if f_sl < 1:
                                raise PersistenceInvariantError(f"Invalid seq_len on WFA fold {fi + 1}")
                        else:
                            f_sl = None
                            if f_bp["seq_len"] is not None:
                                raise PersistenceInvariantError(f"Unexpected seq_len on non-sequential WFA fold {fi + 1}")
                        if not eff_ml["enable_hpo"]:
                            if "lr" in f_bp:
                                raise PersistenceInvariantError(f"Unexpected HPO lr on non-HPO WFA fold {fi + 1}")
                            if f_hd != eff_ml["hidden_dim"] or (eff_model in SEQUENTIAL_MODELS and f_sl != eff_ml["seq_len"]):
                                raise PersistenceInvariantError(f"Effective saved WFA torch parameters contradict result fold {fi + 1}")
                        elif fold["hpo_applied"]:
                            if "lr" not in f_bp or _strict_float(f_bp["lr"], f"folds[{fi}].best_params.lr") <= 0.0:
                                raise PersistenceInvariantError(f"Missing or invalid lr on tuned WFA fold {fi + 1}")
                        else:
                            if "lr" in f_bp:
                                raise PersistenceInvariantError(f"Unexpected lr on fallback WFA fold {fi + 1}")
                            raw_hd = prm.get("hidden_dim")
                            def_hd = _strict_int(32 if raw_hd is None else raw_hd, "hidden_dim")
                            if f_hd != def_hd or (eff_model in SEQUENTIAL_MODELS and f_sl != _sequence_length(prm)):
                                raise PersistenceInvariantError(f"Effective saved WFA fallback torch parameters contradict result fold {fi + 1}")
                fold_is_bars: list[int] = []
                fold_oos_bars: list[int] = []
                for fi, fold in enumerate(folds):
                    fi_is = _strict_int(fold.get("is_bars"), f"folds[{fi}].is_bars")
                    fi_is_d = _strict_int(fold.get("is_days"), f"folds[{fi}].is_days")
                    if fi_is != fi_is_d or fi_is < 15:
                        raise PersistenceInvariantError(f"Invalid is_bars/is_days on WFA fold {fi + 1}")
                    fi_oos = _strict_int(fold.get("oos_bars"), f"folds[{fi}].oos_bars")
                    fi_oos_d = _strict_int(fold.get("oos_days"), f"folds[{fi}].oos_days")
                    if fi_oos != fi_oos_d or fi_oos < 10:
                        raise PersistenceInvariantError(f"Invalid oos_bars/oos_days on WFA fold {fi + 1}")
                    fold_is_bars.append(fi_is)
                    fold_oos_bars.append(fi_oos)
                total_oos = sum(fold_oos_bars)
                if _strict_int(meta.get("simulated_oos_bars"), "metadata.simulated_oos_bars") != total_oos:
                    raise PersistenceInvariantError("Effective saved WFA metadata.simulated_oos_bars contradicts fold oos_bars sum")
                if _strict_int(meta.get("simulated_oos_days"), "metadata.simulated_oos_days") != total_oos:
                    raise PersistenceInvariantError("Effective saved WFA metadata.simulated_oos_days contradicts fold oos_bars sum")
                if meta.get("start_date") != folds[0].get("oos_start") or meta.get("end_date") != folds[-1].get("oos_end"):
                    raise PersistenceInvariantError("Effective saved WFA metadata start_date/end_date contradicts fold OOS bounds")

                fold_bounds = result.get("fold_boundaries")
                if not isinstance(fold_bounds, list) or len(fold_bounds) != eff_folds:
                    raise PersistenceInvariantError("Missing or incomplete WFA fold_boundaries")
                for fi, (fb, fold) in enumerate(zip(fold_bounds, folds)):
                    if not isinstance(fb, dict):
                        raise PersistenceInvariantError(f"Invalid WFA fold_boundaries[{fi}] entry")
                    if _strict_int(fb.get("fold"), f"fold_boundaries[{fi}].fold") != fi + 1:
                        raise PersistenceInvariantError(f"WFA fold_boundaries[{fi}].fold index mismatch")
                    if (
                        fb.get("start_date") != fold.get("oos_start")
                        or fb.get("end_date") != fold.get("oos_end")
                        or not _strict_eq(fb.get("start_timestamp"), fold.get("oos_start_timestamp"))
                        or not _strict_eq(fb.get("end_timestamp"), fold.get("oos_end_timestamp"))
                    ):
                        raise PersistenceInvariantError(f"WFA fold_boundaries[{fi}] contradicts fold {fi + 1} OOS bounds")

                stitched_curve = result.get("stitched_curve")
                if not isinstance(stitched_curve, list) or len(stitched_curve) != total_oos:
                    raise PersistenceInvariantError("WFA stitched_curve length contradicts fold oos_bars sum")
                prev_pt_ts: int | None = None
                for pi, pt in enumerate(stitched_curve):
                    if not isinstance(pt, dict):
                        raise PersistenceInvariantError(f"Invalid WFA stitched_curve[{pi}] entry")
                    pt_d = pt.get("date")
                    if not isinstance(pt_d, str) or not pt_d.strip():
                        raise PersistenceInvariantError(f"Invalid date on WFA stitched_curve[{pi}]")
                    pt_ts = _strict_int(pt.get("timestamp"), f"stitched_curve[{pi}].timestamp")
                    if prev_pt_ts is not None and prev_pt_ts >= pt_ts:
                        raise PersistenceInvariantError(f"WFA stitched_curve timestamps are not strictly increasing at index {pi}")
                    prev_pt_ts = pt_ts
                offset = 0
                for fi, (fold, f_len) in enumerate(zip(folds, fold_oos_bars)):
                    first_pt = stitched_curve[offset]
                    last_pt = stitched_curve[offset + f_len - 1]
                    if (
                        first_pt["date"] != fold.get("oos_start")
                        or not _strict_eq(first_pt["timestamp"], fold.get("oos_start_timestamp"))
                        or last_pt["date"] != fold.get("oos_end")
                        or not _strict_eq(last_pt["timestamp"], fold.get("oos_end_timestamp"))
                    ):
                        raise PersistenceInvariantError(f"WFA stitched_curve slice contradicts fold {fi + 1} OOS bounds")
                    offset += f_len

        elif kind == "sweep":
            if is_ml and options["sweep_eval_split"] != meta.get("sweep_eval_split"):
                raise PersistenceInvariantError("Saved sweep selection split contradicts its result")
            has_x_key = "x_axis" in config
            has_y_key = "y_axis" in config
            if has_x_key or has_y_key:
                if not (has_x_key and has_y_key):
                    raise PersistenceInvariantError("Sweep persistence requires both x_axis and y_axis or neither")
                cfg_x, cfg_y = config["x_axis"], config["y_axis"]
                if not isinstance(cfg_x, dict) or not isinstance(cfg_y, dict):
                    raise PersistenceInvariantError("Effective saved sweep x_axis and y_axis must be JSON objects")
                x_vals, y_vals = validate_sweep_axes(eff_strategy, cfg_x, cfg_y, prm)
                for axis_key, cfg_ax, exp_vals in (("x_axis", cfg_x, x_vals), ("y_axis", cfg_y, y_vals)):
                    res_ax = result.get(axis_key)
                    if not isinstance(res_ax, dict):
                        raise PersistenceInvariantError(f"Effective saved sweep {axis_key} must be a JSON object")
                    res_vals = res_ax.get("values")
                    if cfg_ax.get("name") != res_ax.get("name") or not isinstance(res_vals, list) or len(res_vals) != len(exp_vals):
                        raise PersistenceInvariantError(f"Effective saved sweep {axis_key} contradicts its result")
                    ax_name = cfg_ax.get("name")
                    for vi, (ev, rv) in enumerate(zip(exp_vals, res_vals)):
                        if ax_name in STRICT_INTEGER_SWEEP_AXES:
                            if _strict_int(rv, f"{axis_key}.values[{vi}]") != _strict_int(ev, f"{axis_key}.values[{vi}]"):
                                raise PersistenceInvariantError(f"Effective saved sweep {axis_key} contradicts its result")
                        else:
                            if not math.isclose(_strict_float(ev, f"{axis_key}.values[{vi}]"), _strict_float(rv, f"{axis_key}.values[{vi}]"), rel_tol=0.0, abs_tol=1e-9):
                                raise PersistenceInvariantError(f"Effective saved sweep {axis_key} contradicts its result")
                rec_x_vals, rec_y_vals = x_vals, y_vals
                swept_axes = (cfg_x["name"], cfg_y["name"])
            else:
                res_x, res_y = result.get("x_axis"), result.get("y_axis")
                if not isinstance(res_x, dict) or not isinstance(res_y, dict):
                    raise PersistenceInvariantError("Recorded sweep result x_axis and y_axis must be JSON objects")
                rx_name, ry_name = validate_sweep_axis_names(eff_strategy, res_x, res_y, prm)
                rec_vals_pair: list[list[int | float]] = []
                for axis_key, ax_name, res_ax in (("x_axis", rx_name, res_x), ("y_axis", ry_name, res_y)):
                    raw_vals = res_ax.get("values")
                    if not isinstance(raw_vals, list) or not (2 <= len(raw_vals) <= 12):
                        raise PersistenceInvariantError(f"Recorded sweep result {axis_key} must contain between 2 and 12 values")
                    parsed_vals: list[int | float] = []
                    for vi, rv in enumerate(raw_vals):
                        if ax_name in STRICT_INTEGER_SWEEP_AXES:
                            parsed_vals.append(_strict_int(rv, f"{axis_key}.values[{vi}]"))
                        else:
                            parsed_vals.append(_strict_float(rv, f"{axis_key}.values[{vi}]"))
                    for vi in range(len(parsed_vals) - 1):
                        if not (parsed_vals[vi] < parsed_vals[vi + 1]):
                            raise PersistenceInvariantError(
                                f"Recorded sweep result {axis_key}.values must be strictly increasing and unique"
                            )
                    rec_vals_pair.append(parsed_vals)
                rec_x_vals, rec_y_vals = rec_vals_pair[0], rec_vals_pair[1]
                swept_axes = (rx_name, ry_name)
            expected_total = len(rec_x_vals) * len(rec_y_vals)
            if expected_total > 144:
                raise PersistenceInvariantError(f"Recorded sweep grid size ({expected_total}) exceeds maximum 144")
            if "total_cells" not in meta or _strict_int(meta["total_cells"], "metadata.total_cells") != expected_total:
                raise PersistenceInvariantError("Recorded sweep metadata.total_cells missing or contradicts axis grid dimensions")
            if (
                "cells" not in result
                or not isinstance(result["cells"], list)
                or len(result["cells"]) != expected_total
                or any(not isinstance(cell, dict) for cell in result["cells"])
            ):
                raise PersistenceInvariantError("Recorded sweep cells missing or contradict axis grid dimensions")
            if is_ml or "params" in config:
                validate_strategy_params(
                    eff_strategy,
                    prm,
                    kind="sweep",
                    swept_axes=swept_axes,
                    sweep_eval_split=options["sweep_eval_split"],
                )
            if is_ml:
                if not summary:
                    raise PersistenceInvariantError("Missing required sweep fitted_transforms_summary")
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
            else:
                exp_tech: dict[str, Any] = {}
                if eff_strategy == "MACrossover":
                    exp_tech = {
                        k: _strict_int(prm.get(k, d), k)
                        for k, d in (("short_window", 20), ("long_window", 50))
                        if k not in swept_axes
                    }
                elif eff_strategy == "RSIMeanReversion":
                    for k, d in (("time_window", 14), ("oversold", 30.0), ("overbought", 70.0)):
                        if k not in swept_axes:
                            exp_tech[k] = _strict_int(prm.get(k, d), k) if k == "time_window" else _strict_float(prm.get(k, d), k)
                if "params" in config or exp_tech:
                    if not isinstance(meta.get("base_params"), dict):
                        raise PersistenceInvariantError("Missing required recorded sweep base_params")
                    _validate_param_dict(exp_tech, meta["base_params"], "base_params", require_all=True)

        elif kind == "backtest" and is_ml:
            validate_strategy_params(eff_strategy, prm, kind="backtest")
            if not summary:
                raise PersistenceInvariantError("Missing required ML backtest fitted_transforms_summary")
            if not ml_diag_ver:
                raise PersistenceInvariantError("Missing required ML backtest ml_diagnostics")
            res_params = meta.get("params")
            if not isinstance(res_params, dict):
                raise PersistenceInvariantError("Missing required recorded ML backtest metadata.params")
            ml_diag = ml_diag_ver
            eff_ml = resolve_effective_ml_params(eff_strategy, prm, kind="backtest")
            _validate_param_dict(eff_ml, res_params, "params", require_all=True)
            eff_model = eff_ml["model_type"]
            eff_hpo = eff_ml["enable_hpo"]
            diag_mt = ml_diag.get("model_type")
            if not isinstance(diag_mt, str) or eff_model != diag_mt.strip().lower():
                raise PersistenceInvariantError("Effective saved model_type contradicts ml_diagnostics")
            hpo_obj = ml_diag.get("hpo")
            if hpo_obj is not None and not isinstance(hpo_obj, dict):
                raise PersistenceInvariantError("ml_diagnostics.hpo must be a JSON object or null")
            if eff_hpo:
                if not isinstance(hpo_obj, dict) or hpo_obj.get("enabled") is not True:
                    raise PersistenceInvariantError("Missing or invalid ml_diagnostics.hpo.enabled for HPO-enabled run")
                hpo_b = hpo_obj.get("budget")
                if not isinstance(hpo_b, str) or str(prm.get("hpo_budget", "quick")).lower() != hpo_b.lower():
                    raise PersistenceInvariantError("Effective saved hpo_budget contradicts ml_diagnostics")
                hpo_m = hpo_obj.get("metric")
                if not isinstance(hpo_m, str) or str(prm.get("hpo_metric", "roc_auc")).lower() != hpo_m.lower():
                    raise PersistenceInvariantError("Effective saved hpo_metric contradicts ml_diagnostics")
            elif hpo_obj is not None:
                raise PersistenceInvariantError("Effective saved enable_hpo=False contradicts non-null ml_diagnostics.hpo")
            eff_cv = bool(prm.get("enable_cv", False))
            if "enable_cv" not in res_params or not isinstance(res_params["enable_cv"], bool) or eff_cv != res_params["enable_cv"]:
                raise PersistenceInvariantError("Effective saved enable_cv contradicts its result")
            ml_cv_raw = ml_diag.get("cross_validation")
            if ml_cv_raw is not None and not isinstance(ml_cv_raw, dict):
                raise PersistenceInvariantError("ml_diagnostics.cross_validation must be a JSON object or null")
            sum_cv_raw = summary.get("cross_validation")
            if sum_cv_raw is not None and not isinstance(sum_cv_raw, dict):
                raise PersistenceInvariantError("fitted_transforms_summary.cross_validation must be a JSON object or null")
            if not eff_cv:
                if ml_cv_raw:
                    raise PersistenceInvariantError("Effective saved enable_cv=False contradicts ml_diagnostics.cross_validation")
                if sum_cv_raw:
                    raise PersistenceInvariantError("Effective saved enable_cv=False contradicts fitted_transforms_summary.cross_validation")
            else:
                ml_cv = ml_cv_raw
                sum_cv = sum_cv_raw
                if not isinstance(ml_cv, dict) or not ml_cv:
                    raise PersistenceInvariantError("Missing required ml_diagnostics.cross_validation for CV-enabled run")
                if not isinstance(sum_cv, dict) or not sum_cv:
                    raise PersistenceInvariantError("Missing required fitted_transforms_summary.cross_validation for CV-enabled run")
                eff_cv_mode = str(prm.get("cv_mode", "expanding")).lower()
                eff_cv_folds = _strict_int(prm.get("cv_folds", 4), "cv_folds")
                raw_cv_purge = _strict_int(prm.get("cv_purge_gap", 5), "cv_purge_gap")
                eff_policy = options.get("split_policy") or "purged_v2"
                eff_lookback = str(options.get("lookback_mode") or "bar_native").lower()
                eff_horizon = int(options["prediction_horizon_bars"]) if options.get("prediction_horizon_bars") is not None else 5
                eff_cv_purge = raw_cv_purge if eff_policy == "legacy_v1" else max(raw_cv_purge, eff_horizon)
                allow_scaled_ge = eff_policy != "legacy_v1" and eff_lookback != "bar_native"

                if not isinstance(res_params.get("cv_mode"), str) or eff_cv_mode != res_params["cv_mode"].lower():
                    raise PersistenceInvariantError("Effective saved cv_mode contradicts its result")
                if _strict_int(res_params.get("cv_folds"), "params.cv_folds") != eff_cv_folds:
                    raise PersistenceInvariantError("Effective saved cv_folds contradicts its result")
                if _strict_int(res_params.get("cv_requested_purge_gap"), "params.cv_requested_purge_gap") != raw_cv_purge:
                    raise PersistenceInvariantError("Effective saved cv_requested_purge_gap contradicts its result")
                if _strict_int(res_params.get("cv_min_purge_gap"), "params.cv_min_purge_gap") != eff_cv_purge:
                    raise PersistenceInvariantError("Effective saved cv_min_purge_gap contradicts its result")
                realized_gaps: list[int] = [_strict_int(res_params.get("cv_purge_gap"), "params.cv_purge_gap")]
                fold_gap_sequences: list[tuple[int, ...]] = []
                for cv_label, cv_obj in (
                    ("ml_diagnostics.cross_validation", ml_cv),
                    ("fitted_transforms_summary.cross_validation", sum_cv),
                ):
                    if not isinstance(cv_obj.get("mode"), str) or eff_cv_mode != cv_obj["mode"].lower():
                        raise PersistenceInvariantError(f"Effective saved cv_mode contradicts {cv_label}")
                    if _strict_int(cv_obj.get("n_folds"), f"{cv_label}.n_folds") != eff_cv_folds:
                        raise PersistenceInvariantError(f"Effective saved cv_folds contradicts {cv_label}")
                    if _strict_int(cv_obj.get("requested_purge_gap"), f"{cv_label}.requested_purge_gap") != raw_cv_purge:
                        raise PersistenceInvariantError(f"Effective saved cv_requested_purge_gap contradicts {cv_label}")
                    if _strict_int(cv_obj.get("min_purge_gap"), f"{cv_label}.min_purge_gap") != eff_cv_purge:
                        raise PersistenceInvariantError(f"Effective saved cv_min_purge_gap contradicts {cv_label}")
                    cv_pg = _strict_int(cv_obj.get("purge_gap"), f"{cv_label}.purge_gap")
                    cv_folds_list = cv_obj.get("folds")
                    if not isinstance(cv_folds_list, list) or len(cv_folds_list) != eff_cv_folds:
                        raise PersistenceInvariantError(f"Missing or incomplete {cv_label}.folds")
                    fold_gaps: list[int] = []
                    for fi, f_obj in enumerate(cv_folds_list):
                        if not isinstance(f_obj, dict):
                            raise PersistenceInvariantError(f"Invalid CV fold record on {cv_label}.folds[{fi}]")
                        fg = _strict_int(f_obj.get("purge_gap"), f"{cv_label}.folds[{fi}].purge_gap")
                        if (fg < eff_cv_purge) if allow_scaled_ge else (fg != eff_cv_purge):
                            raise PersistenceInvariantError(
                                f"Recorded CV fold purge_gap ({fg}) contradicts expected effective gap ({eff_cv_purge}) in {cv_label}"
                            )
                        f_fts = f_obj.get("fitted_transforms_summary")
                        if not isinstance(f_fts, dict) or not f_fts:
                            raise PersistenceInvariantError(
                                f"Missing required fitted_transforms_summary on {cv_label}.folds[{fi}]"
                            )
                        for f_key in ("requested_feature_set", "effective_feature_set", "feature_fallback_reason"):
                            if f_key not in f_obj or not _strict_eq(f_obj[f_key], f_fts.get(f_key)):
                                raise PersistenceInvariantError(
                                    f"CV fold {f_key} contradicts fitted_transforms_summary on {cv_label}.folds[{fi}]"
                                )
                        fold_gaps.append(fg)
                    expected_max = max([eff_cv_purge] + fold_gaps)
                    if cv_pg != expected_max:
                        raise PersistenceInvariantError(f"Effective saved cv_purge_gap contradicts max CV fold purge_gap in {cv_label}")
                    realized_gaps.append(cv_pg)
                    fold_gap_sequences.append(tuple(fold_gaps))
                if len(set(fold_gap_sequences)) > 1:
                    raise PersistenceInvariantError("Conflicting CV fold purge_gap sequences across result containers")
                if len(set(realized_gaps)) > 1:
                    raise PersistenceInvariantError("Conflicting realized cv_purge_gap values across result records")

        elif kind == "backtest" and not is_ml:
            if "params" in config:
                validate_strategy_params(eff_strategy, prm, kind="backtest")
                if not isinstance(meta.get("params"), dict):
                    raise PersistenceInvariantError("Missing required recorded backtest metadata.params")
                res_params = meta["params"]
                if eff_strategy == "MACrossover":
                    exp_tech = {
                        k: _strict_int(prm.get(k, d), k)
                        for k, d in (("short_window", 20), ("long_window", 50))
                    }
                    _validate_param_dict(exp_tech, res_params, "params", require_all=True)
                elif eff_strategy == "RSIMeanReversion":
                    exp_tech = {
                        "time_window": _strict_int(prm.get("time_window", 14), "time_window"),
                        "oversold": _strict_float(prm.get("oversold", 30.0), "oversold"),
                        "overbought": _strict_float(prm.get("overbought", 70.0), "overbought"),
                    }
                    _validate_param_dict(exp_tech, res_params, "params", require_all=True)
            elif meta.get("params") is not None:
                if not isinstance(meta["params"], dict):
                    raise PersistenceInvariantError("Recorded backtest metadata.params must be a JSON object or null")
                validate_strategy_params(eff_strategy, meta["params"], kind="backtest")

        cv_fold_states: list[dict[str, Any]] = []
        for cv_src in (
            summary.get("cross_validation") if isinstance(summary, dict) else None,
            ml_diag_ver.get("cross_validation") if isinstance(ml_diag_ver, dict) else None,
        ):
            if isinstance(cv_src, dict) and isinstance(cv_src.get("folds"), list):
                for f_obj in cv_src["folds"]:
                    if isinstance(f_obj, dict) and isinstance(f_obj.get("fitted_transforms_summary"), dict):
                        cv_fold_states.append(f_obj["fitted_transforms_summary"])

        all_states: list[dict[str, Any]] = []
        primary_states: list[dict[str, Any]] = []
        if is_ml and kind == "wfa":
            primary_states = list(summary["folds"])
            all_states = [summary, *primary_states, *cv_fold_states]
        elif is_ml and kind in {"backtest", "sweep"}:
            if "folds" in summary:
                raise PersistenceInvariantError(f"Unexpected folds key in {kind} fitted_transforms_summary")
            if summary:
                primary_states = [summary]
                all_states = [summary, *cv_fold_states]
            else:
                all_states = list(cv_fold_states)
        elif summary:
            all_states = [summary, *cv_fold_states]
        elif cv_fold_states:
            all_states = list(cv_fold_states)

        observed_fsv: list[Any] = []
        observed_tv: list[Any] = []
        for container in (provenance, ml_diag_ver):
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
            if not isinstance(v, str) or v not in SUPPORTED_FEATURE_SCHEMA_VERSIONS:
                raise PersistenceInvariantError("Unsupported result feature_schema_version")
        if len(set(observed_fsv)) > 1:
            raise PersistenceInvariantError("Conflicting feature_schema_version values across result provenance, diagnostics, and fitted states")
        for v in observed_tv:
            if not isinstance(v, str) or v not in SUPPORTED_TRANSFORM_VERSIONS:
                raise PersistenceInvariantError("Unsupported result transform_version")
        if len(set(observed_tv)) > 1:
            raise PersistenceInvariantError("Conflicting transform_version values across result provenance, diagnostics, and fitted states")

        observed_df = None
        if is_tv and pins is not None:
            for key, field in (("snapshot_sha256", "snapshot_sha256"), ("replay_manifest_id", "replay_manifest_id"), ("expected_dataset_version", "dataset_version")):
                if pins[key] is not None and not _strict_eq(pins[key], provenance.get(field)):
                    raise PersistenceInvariantError("Effective saved primary pin contradicts its result")
            observed = cache.get_ohlcv(pins["dataset_id"], interval=pins["interval"], adjustment=pins["adjustment"],
                                      session_type=pins["session_type"], start_date=pins["start_date"], end_date=pins["end_date"],
                                      snapshot_sha256=provenance["snapshot_sha256"], replay_manifest_id=provenance["replay_manifest_id"],
                                      cache_only=True, allow_partial_history=bool(config.get("allow_partial_history", False)),
                                      drop_incomplete_last_bar=bool(config.get("drop_incomplete_last_bar", True))).df
            observed_df = observed
            for actual, field in ((observed.index.min(), "effective_first_utc"), (observed.index.max(), "effective_last_utc")):
                if observed.empty or provenance.get(field) is None or pd.to_datetime(actual, utc=True) != pd.to_datetime(provenance[field], utc=True):
                    raise PersistenceInvariantError("Effective saved date window contradicts observed result bounds")
            prov_req_start = (
                _strict_opt_date(
                    provenance["requested_start_utc"],
                    "data_provenance.requested_start_utc",
                    allow_empty=False,
                    require_canonical=True,
                )
                if "requested_start_utc" in provenance
                else None
            )
            prov_req_end = (
                _strict_opt_date(
                    provenance["requested_end_utc"],
                    "data_provenance.requested_end_utc",
                    allow_empty=False,
                    require_canonical=True,
                )
                if "requested_end_utc" in provenance
                else None
            )
            obs_cal = None
            cal_id_obs = provenance.get("calendar_id")
            if isinstance(cal_id_obs, str) and cal_id_obs.strip():
                try:
                    obs_cal = get_market_calendar(cal_id_obs)
                except Exception:
                    obs_cal = None
            if observed.empty:
                obs_first_sess = None
                obs_last_sess = None
            elif obs_cal is not None:
                obs_first_sess = obs_cal.utc_to_session_date(observed.index.min())
                obs_last_sess = obs_cal.utc_to_session_date(observed.index.max())
            else:
                obs_first_sess = pd.to_datetime(observed.index.min(), utc=True).strftime("%Y-%m-%d")
                obs_last_sess = pd.to_datetime(observed.index.max(), utc=True).strftime("%Y-%m-%d")
            source_im_id = options.get("input_manifest_id")
            for bound_name, cfg_val, prov_val, prov_key in (
                ("start_date", pins["start_date"], prov_req_start, "requested_start_utc"),
                ("end_date", pins["end_date"], prov_req_end, "requested_end_utc"),
            ):
                if cfg_val is not None and prov_val is not None:
                    if cfg_val != prov_val:
                        raise PersistenceInvariantError(
                            f"data_provenance.{prov_key} ({prov_val!r}) contradicts effective {bound_name} ({cfg_val!r})"
                        )
                elif cfg_val is not None and prov_val is None:
                    allow_archived_self_full_1d = (
                        source_im_id is not None
                        and source_im_id == provenance.get("input_manifest_id")
                        and "start_date" not in config
                        and "end_date" not in config
                        and prov_req_start is None
                        and prov_req_end is None
                        and pins["interval"] == "1D"
                        and provenance.get("transform_version") in _ARCHIVED_SUMMARY_VERSIONS
                        and pins["start_date"] == obs_first_sess
                        and pins["end_date"] == obs_last_sess
                    )
                    if not allow_archived_self_full_1d:
                        raise PersistenceInvariantError(
                            f"data_provenance.{prov_key} missing for effective {bound_name} ({cfg_val!r})"
                        )
                elif cfg_val is None and prov_val is not None:
                    allow_full_1d_omitted = (
                        pins["interval"] == "1D"
                        and "start_date" not in config
                        and "end_date" not in config
                        and not is_datetime_bound(prov_req_start)
                        and not is_datetime_bound(prov_req_end)
                        and prov_req_start == obs_first_sess
                        and prov_req_end == obs_last_sess
                    )
                    if not allow_full_1d_omitted:
                        raise PersistenceInvariantError(
                            f"data_provenance.{prov_key} ({prov_val!r}) contradicts omitted {bound_name}"
                        )
            if (prov_req_start, prov_req_end) != (pins["start_date"], pins["end_date"]):
                re_obs = cache.get_ohlcv(
                    pins["dataset_id"],
                    interval=pins["interval"],
                    adjustment=pins["adjustment"],
                    session_type=pins["session_type"],
                    start_date=prov_req_start,
                    end_date=prov_req_end,
                    snapshot_sha256=provenance["snapshot_sha256"],
                    replay_manifest_id=provenance["replay_manifest_id"],
                    cache_only=True,
                    allow_partial_history=bool(config.get("allow_partial_history", False)),
                    drop_incomplete_last_bar=bool(config.get("drop_incomplete_last_bar", True)),
                ).df
                for actual, field in ((re_obs.index.min(), "effective_first_utc"), (re_obs.index.max(), "effective_last_utc")):
                    if re_obs.empty or provenance.get(field) is None or pd.to_datetime(actual, utc=True) != pd.to_datetime(provenance[field], utc=True):
                        raise PersistenceInvariantError("Provenance requested date window contradicts observed result bounds")

        meta_prm_label = "metadata.params" if kind == "backtest" else "metadata.base_params"
        meta_prm_obj = meta.get("params") if kind == "backtest" else meta.get("base_params")
        ref_containers: list[tuple[str, Any]] = [
            ("metadata", meta),
            (meta_prm_label, meta_prm_obj),
            ("ml_diagnostics", ml_diag_ver),
            *((f"fitted_transforms[{si}]", st) for si, st in enumerate(all_states)),
        ]
        for c_name, c_obj in ref_containers:
            if not isinstance(c_obj, dict):
                continue
            for ref_field in (
                "input_manifest_id",
                "calendar_snapshot_sha256",
                "fundamentals_snapshot_sha256",
                "snapshot_sha256",
                "replay_manifest_id",
                "dataset_version",
                "canonical_symbol",
            ):
                if ref_field in c_obj and not _strict_eq(c_obj[ref_field], provenance.get(ref_field)):
                    raise PersistenceInvariantError(f"Contradictory {ref_field} between provenance and {c_name}")
            if "interval" in c_obj:
                if not is_tv and "interval" not in provenance:
                    continue
                c_iv = c_obj["interval"]
                p_iv = provenance.get("interval")
                if not isinstance(c_iv, str) or not c_iv.strip() or not isinstance(p_iv, str) or not p_iv.strip():
                    raise PersistenceInvariantError(f"Contradictory interval between provenance and {c_name}")
                if normalize_supported_interval(c_iv) != normalize_supported_interval(p_iv):
                    raise PersistenceInvariantError(f"Contradictory interval between provenance and {c_name}")

        def _assert_point_fmt(pt: Any, exp_fmt: dict[str, Any], label: str) -> None:
            if not isinstance(pt, dict):
                raise PersistenceInvariantError(f"Expected JSON object at {label}")
            if not isinstance(pt.get("date"), str) or pt["date"] != exp_fmt["date"]:
                raise PersistenceInvariantError(f"{label}.date ({pt.get('date')!r}) contradicts expected {exp_fmt['date']!r}")
            if "timestamp" not in pt or isinstance(pt["timestamp"], bool) or not _strict_eq(pt["timestamp"], exp_fmt["timestamp"]):
                raise PersistenceInvariantError(f"{label}.timestamp ({_safe_val_summary(pt.get('timestamp'))}) contradicts expected {exp_fmt['timestamp']!r}")
            if "exchange_date" not in pt or not isinstance(pt["exchange_date"], str) or pt["exchange_date"] != exp_fmt["exchange_date"]:
                raise PersistenceInvariantError(
                    f"{label}.exchange_date ({pt.get('exchange_date')!r}) contradicts expected {exp_fmt['exchange_date']!r}"
                )

        if (is_tv and pins is not None and observed_df is not None) or (not is_tv and legacy_exact_df is not None):
            from market_calendar import format_series_timestamp
            from preprocessing_pipeline import Pipeline
            from walk_forward import _safe_calendar, _slice_window_df

            w_cal_id = provenance.get("calendar_id") or "XNYS"
            w_cal = _safe_calendar(w_cal_id)
            if is_tv and pins is not None and observed_df is not None:
                w_iv = pins["interval"]
                w_sess = pins["session_type"]
                w_s = pins["start_date"]
                w_e = pins["end_date"]
                w_ticker = provenance.get("canonical_symbol") or pins["dataset_id"]
                w_base_frame = to_interval_frame(observed_df, interval=w_iv, calendar_id=w_cal_id)
            else:
                w_iv = "1D"
                w_sess = "regular"
                w_s = legacy_req_start
                w_e = legacy_req_end
                w_ticker = str(provenance.get("effective_symbol") or meta.get("ticker") or config.get("dataset_id") or "SPY")
                w_base_frame = legacy_exact_df
            w_df = _slice_window_df(w_base_frame, w_s, w_e, calendar=w_cal, interval=w_iv, session_type=w_sess)
            if w_df.empty:
                raise PersistenceInvariantError("Effective requested window produces zero bars against verified source")
            exp_win_s = format_series_timestamp(w_df.index.min(), interval=w_iv, calendar=w_cal)
            exp_win_e = format_series_timestamp(w_df.index.max(), interval=w_iv, calendar=w_cal)
            if kind == "backtest":
                if len(w_df) < 10:
                    raise PersistenceInvariantError("Effective requested backtest window has fewer than 10 bars")
                if not isinstance(meta.get("requested_start_date"), str) or meta["requested_start_date"] != exp_win_s["date"]:
                    raise PersistenceInvariantError("metadata.requested_start_date contradicts verified requested window")
                if not isinstance(meta.get("requested_end_date"), str) or meta["requested_end_date"] != exp_win_e["date"]:
                    raise PersistenceInvariantError("metadata.requested_end_date contradicts verified requested window")
                if not is_ml:
                    exp_sim_df = w_df
                else:
                    bt_fs = options["feature_set"] or ("basic" if eff_ml["model_type"] == "logistic_regression" else "extended")
                    bt_h = int(options["prediction_horizon_bars"])
                    bt_pipe = Pipeline(
                        w_df.copy(),
                        ticker=w_ticker,
                        feature_set=("basic" if bt_fs == "basic" else "extended"),
                        transform_version=str(provenance.get("transform_version") or TRANSFORM_VERSION),
                        split_policy=str(options.get("split_policy") or "purged_v2"),
                        lookback_mode=str(options.get("lookback_mode") or "bar_native"),
                        interval=w_iv,
                        calendar_id=w_cal_id,
                        session_type=w_sess,
                        prediction_horizon_bars=bt_h,
                    )
                    bt_pipe.generate_features()
                    bt_pipe.generate_target(horizon=bt_h)
                    bt_pipe.clean_and_prepare()
                    bt_run_hpo = bool(eff_ml.get("enable_hpo")) and eff_ml["model_type"] in HPO_CAPABLE_MODELS
                    if bt_run_hpo:
                        bt_pipe.train_val_tune_test_split_scale(
                            train_ratio=0.55,
                            val_ratio=0.12,
                            tune_ratio=0.13,
                            purge_gap=5 if bt_pipe.split_policy == "legacy_v1" else None,
                        )
                        bt_train_df = bt_pipe.train_df
                        bt_val_df = bt_pipe.val_df
                        bt_tune_df = bt_pipe.get_tune_dataframe()
                    elif eff_ml["model_type"] in VAL_SPLIT_MODELS:
                        bt_pipe.train_val_test_split_scale(train_ratio=eff_ml["train_ratio"], val_ratio=eff_ml["val_ratio"])
                        bt_train_df = bt_pipe.train_df
                        bt_val_df = bt_pipe.val_df
                        bt_tune_df = None
                    else:
                        bt_pipe.train_test_split_scale(train_ratio=eff_ml["train_ratio"])
                        bt_train_df = bt_pipe.train_df
                        bt_val_df = None
                        bt_tune_df = None
                    exp_sim_df = bt_pipe.get_test_dataframe()
                    if not isinstance(ml_diag_ver, dict) or not ml_diag_ver:
                        raise PersistenceInvariantError("ML backtest missing required ml_diagnostics")
                    exp_bt_purge = _sanitize_value(dict(bt_pipe.split_diagnostics))
                    rec_bt_purge = ml_diag_ver.get("purge_summary")
                    if not isinstance(rec_bt_purge, dict) or set(rec_bt_purge.keys()) != set(exp_bt_purge.keys()):
                        raise PersistenceInvariantError("ml_diagnostics.purge_summary missing or contradicts verified split diagnostics")
                    for dk, dv in exp_bt_purge.items():
                        if not _strict_eq(rec_bt_purge[dk], dv):
                            raise PersistenceInvariantError(
                                f"ml_diagnostics.purge_summary[{dk!r}] ({rec_bt_purge[dk]!r}) contradicts verified split diagnostics ({dv!r})"
                            )
                    exp_bt_split = _sanitize_value({
                        "train_days": int(len(bt_train_df)),
                        "train_start": _sanitize_value(bt_train_df.index.min()),
                        "train_end": _sanitize_value(bt_train_df.index.max()),
                        "val_days": int(len(bt_val_df)) if bt_val_df is not None else 0,
                        "val_start": _sanitize_value(bt_val_df.index.min()) if bt_val_df is not None else None,
                        "val_end": _sanitize_value(bt_val_df.index.max()) if bt_val_df is not None else None,
                        "tune_days": int(len(bt_tune_df)) if bt_tune_df is not None else 0,
                        "tune_start": _sanitize_value(bt_tune_df.index.min()) if bt_tune_df is not None else None,
                        "tune_end": _sanitize_value(bt_tune_df.index.max()) if bt_tune_df is not None else None,
                        "purge_gap": int(exp_bt_purge.get("total_purged_rows", 5 if bt_tune_df is not None else 0)),
                        "split_policy": bt_pipe.split_policy,
                        "test_days": int(len(exp_sim_df)),
                        "test_start": _sanitize_value(exp_sim_df.index.min()),
                        "test_end": _sanitize_value(exp_sim_df.index.max()),
                    })
                    rec_bt_split = ml_diag_ver.get("split")
                    if not isinstance(rec_bt_split, dict) or set(rec_bt_split.keys()) != set(exp_bt_split.keys()):
                        raise PersistenceInvariantError("ml_diagnostics.split missing or contradicts verified split metadata")
                    for sk, sv in exp_bt_split.items():
                        if not _strict_eq(rec_bt_split[sk], sv):
                            raise PersistenceInvariantError(
                                f"ml_diagnostics.split[{sk!r}] ({rec_bt_split[sk]!r}) contradicts verified split metadata ({sv!r})"
                            )
                exp_eff_s = format_series_timestamp(exp_sim_df.index.min(), interval=w_iv, calendar=w_cal)
                exp_eff_e = format_series_timestamp(exp_sim_df.index.max(), interval=w_iv, calendar=w_cal)
                if not isinstance(meta.get("effective_start_date"), str) or meta["effective_start_date"] != exp_eff_s["date"]:
                    raise PersistenceInvariantError("metadata.effective_start_date contradicts verified simulation window")
                if not isinstance(meta.get("effective_end_date"), str) or meta["effective_end_date"] != exp_eff_e["date"]:
                    raise PersistenceInvariantError("metadata.effective_end_date contradicts verified simulation window")
                if _strict_int(meta.get("simulated_days"), "metadata.simulated_days") != len(exp_sim_df):
                    raise PersistenceInvariantError("metadata.simulated_days contradicts verified simulation length")
                if "simulated_bars" in meta and _strict_int(meta["simulated_bars"], "metadata.simulated_bars") != len(exp_sim_df):
                    raise PersistenceInvariantError("metadata.simulated_bars contradicts verified simulation length")
                eq_curve = _validate_curve_points(result.get("equity_curve"), field_name="equity_curve", required=True, starting_capital=eff_starting_capital)
                if len(eq_curve) != len(exp_sim_df):
                    raise PersistenceInvariantError("equity_curve missing or length contradicts verified simulation window")
                for eq_i, (eq_pt, eq_ts) in enumerate(zip(eq_curve, exp_sim_df.index)):
                    _assert_point_fmt(eq_pt, format_series_timestamp(eq_ts, interval=w_iv, calendar=w_cal), f"equity_curve[{eq_i}]")
            elif kind == "sweep":
                if len(w_df) < 10:
                    raise PersistenceInvariantError("Effective requested sweep window has fewer than 10 bars")
                if not is_ml:
                    exp_sw_df = w_df
                else:
                    sw_fs = options["feature_set"] or ("basic" if eff_ml["model_type"] == "logistic_regression" else "extended")
                    sw_h = int(options["prediction_horizon_bars"])
                    sw_pipe = Pipeline(
                        w_df.copy(),
                        ticker=w_ticker,
                        feature_set=("basic" if sw_fs == "basic" else "extended"),
                        transform_version=str(provenance.get("transform_version") or TRANSFORM_VERSION),
                        split_policy=str(options.get("split_policy") or "purged_v2"),
                        lookback_mode=str(options.get("lookback_mode") or "bar_native"),
                        interval=w_iv,
                        calendar_id=w_cal_id,
                        session_type=w_sess,
                        prediction_horizon_bars=sw_h,
                    )
                    sw_pipe.generate_features()
                    sw_pipe.generate_target(horizon=sw_h)
                    sw_pipe.clean_and_prepare()
                    if options["sweep_eval_split"] == "val_tune":
                        sw_pipe.train_val_tune_test_split_scale(
                            train_ratio=0.55,
                            val_ratio=0.12,
                            tune_ratio=0.13,
                            purge_gap=5 if sw_pipe.split_policy == "legacy_v1" else None,
                        )
                        exp_sw_df = sw_pipe.get_tune_dataframe()
                    elif eff_ml["model_type"] in VAL_SPLIT_MODELS:
                        sw_pipe.train_val_test_split_scale(train_ratio=eff_ml["train_ratio"], val_ratio=eff_ml["val_ratio"])
                        exp_sw_df = sw_pipe.get_test_dataframe()
                    else:
                        sw_pipe.train_test_split_scale(train_ratio=eff_ml["train_ratio"])
                        exp_sw_df = sw_pipe.get_test_dataframe()
                exp_sw_s = format_series_timestamp(exp_sw_df.index.min(), interval=w_iv, calendar=w_cal)
                exp_sw_e = format_series_timestamp(exp_sw_df.index.max(), interval=w_iv, calendar=w_cal)
                if not isinstance(meta.get("start_date"), str) or meta["start_date"] != exp_sw_s["date"]:
                    raise PersistenceInvariantError("sweep metadata.start_date contradicts verified simulation window")
                if not isinstance(meta.get("end_date"), str) or meta["end_date"] != exp_sw_e["date"]:
                    raise PersistenceInvariantError("sweep metadata.end_date contradicts verified simulation window")
                if _strict_int(meta.get("simulated_days"), "metadata.simulated_days") != len(exp_sw_df):
                    raise PersistenceInvariantError("sweep metadata.simulated_days contradicts verified simulation length")
                if "simulated_bars" in meta and _strict_int(meta["simulated_bars"], "metadata.simulated_bars") != len(exp_sw_df):
                    raise PersistenceInvariantError("sweep metadata.simulated_bars contradicts verified simulation length")
                if is_ml:
                    exp_sw_diag = _sanitize_value(dict(sw_pipe.split_diagnostics))
                    rec_sw_diag = meta.get("purge_summary")
                    if not isinstance(rec_sw_diag, dict) or set(rec_sw_diag.keys()) != set(exp_sw_diag.keys()):
                        raise PersistenceInvariantError("sweep metadata.purge_summary missing or contradicts verified split diagnostics")
                    for dk, dv in exp_sw_diag.items():
                        if not _strict_eq(rec_sw_diag[dk], dv):
                            raise PersistenceInvariantError(
                                f"sweep metadata.purge_summary[{dk!r}] ({rec_sw_diag[dk]!r}) contradicts verified split diagnostics ({dv!r})"
                            )
            elif kind == "wfa" and not is_ml:
                n_w = len(w_df)
                init_tr = int(n_w * eff_tr)
                oos_len = (n_w - init_tr) // eff_folds
                if n_w < 60 or oos_len < 15 or (init_tr - eff_purge) < 30:
                    raise PersistenceInvariantError("Effective requested technical WFA window cannot produce valid folds")
                rolling_span = max(30, init_tr - eff_purge)
                wfa_folds = result.get("folds")
                wfa_curve = _validate_curve_points(result.get("stitched_curve"), field_name="stitched_curve", required=True, starting_capital=eff_starting_capital)
                wfa_bounds = result.get("fold_boundaries")
                if not isinstance(wfa_folds, list) or len(wfa_folds) != eff_folds:
                    raise PersistenceInvariantError("Technical WFA folds missing or count contradicts n_folds")
                if not isinstance(wfa_bounds, list) or len(wfa_bounds) != eff_folds:
                    raise PersistenceInvariantError("Technical WFA fold_boundaries missing or count contradicts n_folds")
                if not isinstance(wfa_curve, list):
                    raise PersistenceInvariantError("Technical WFA stitched_curve must be a list")
                tw_idx = 0
                first_oos_fmt = None
                last_oos_fmt = None
                for k in range(eff_folds):
                    oos_s_i = init_tr + k * oos_len
                    oos_e_i = n_w if k == eff_folds - 1 else oos_s_i + oos_len
                    is_e_i = oos_s_i - eff_purge
                    is_s_i = 0 if eff_mode == "expanding" else max(0, is_e_i - rolling_span)
                    is_slice = w_df.iloc[is_s_i:is_e_i]
                    oos_slice = w_df.iloc[oos_s_i:oos_e_i]
                    fold_obj = wfa_folds[k]
                    fb_obj = wfa_bounds[k]
                    if not isinstance(fold_obj, dict) or not isinstance(fb_obj, dict):
                        raise PersistenceInvariantError(f"Technical WFA fold/boundary {k + 1} must be JSON objects")
                    if _strict_int(fold_obj.get("fold"), f"folds[{k}].fold") != k + 1:
                        raise PersistenceInvariantError(f"Technical WFA folds[{k}].fold index mismatch")
                    if _strict_int(fb_obj.get("fold"), f"fold_boundaries[{k}].fold") != k + 1:
                        raise PersistenceInvariantError(f"Technical WFA fold_boundaries[{k}].fold index mismatch")
                    if _strict_int(fold_obj.get("is_days"), f"folds[{k}].is_days") != len(is_slice) or _strict_int(fold_obj.get("is_bars"), f"folds[{k}].is_bars") != len(is_slice):
                        raise PersistenceInvariantError(f"Technical WFA fold {k + 1} IS bar count contradicts verified window")
                    if _strict_int(fold_obj.get("oos_days"), f"folds[{k}].oos_days") != len(oos_slice) or _strict_int(fold_obj.get("oos_bars"), f"folds[{k}].oos_bars") != len(oos_slice):
                        raise PersistenceInvariantError(f"Technical WFA fold {k + 1} OOS bar count contradicts verified window")
                    is_sf = format_series_timestamp(is_slice.index.min(), interval=w_iv, calendar=w_cal)
                    is_ef = format_series_timestamp(is_slice.index.max(), interval=w_iv, calendar=w_cal)
                    oos_sf = format_series_timestamp(oos_slice.index.min(), interval=w_iv, calendar=w_cal)
                    oos_ef = format_series_timestamp(oos_slice.index.max(), interval=w_iv, calendar=w_cal)
                    if k == 0:
                        first_oos_fmt = oos_sf
                    if k == eff_folds - 1:
                        last_oos_fmt = oos_ef
                    for d_k, t_k, fmt_obj in (
                        ("is_start", "is_start_timestamp", is_sf),
                        ("is_end", "is_end_timestamp", is_ef),
                        ("oos_start", "oos_start_timestamp", oos_sf),
                        ("oos_end", "oos_end_timestamp", oos_ef),
                    ):
                        if not isinstance(fold_obj.get(d_k), str) or fold_obj[d_k] != fmt_obj["date"] or not _strict_eq(fold_obj.get(t_k), fmt_obj["timestamp"]):
                            raise PersistenceInvariantError(f"Technical WFA fold {k + 1} {d_k}/{t_k} contradicts verified window")
                    if (
                        not isinstance(fb_obj.get("start_date"), str) or fb_obj["start_date"] != oos_sf["date"]
                        or not isinstance(fb_obj.get("end_date"), str) or fb_obj["end_date"] != oos_ef["date"]
                        or not _strict_eq(fb_obj.get("start_timestamp"), oos_sf["timestamp"])
                        or not _strict_eq(fb_obj.get("end_timestamp"), oos_ef["timestamp"])
                        or not isinstance(fb_obj.get("start_exchange_date"), str) or fb_obj["start_exchange_date"] != oos_sf["exchange_date"]
                        or not isinstance(fb_obj.get("end_exchange_date"), str) or fb_obj["end_exchange_date"] != oos_ef["exchange_date"]
                    ):
                        raise PersistenceInvariantError(f"Technical WFA fold_boundaries[{k}] contradicts verified window")
                    for oos_ts in oos_slice.index:
                        if tw_idx >= len(wfa_curve):
                            raise PersistenceInvariantError("Technical WFA stitched_curve shorter than verified window")
                        pt_f = format_series_timestamp(oos_ts, interval=w_iv, calendar=w_cal)
                        _assert_point_fmt(wfa_curve[tw_idx], pt_f, f"stitched_curve[{tw_idx}]")
                        tw_idx += 1
                if tw_idx != len(wfa_curve):
                    raise PersistenceInvariantError("Technical WFA stitched_curve length contradicts verified window")
                if not isinstance(meta.get("start_date"), str) or meta["start_date"] != first_oos_fmt["date"]:
                    raise PersistenceInvariantError("Technical WFA metadata.start_date contradicts verified window")
                if not isinstance(meta.get("end_date"), str) or meta["end_date"] != last_oos_fmt["date"]:
                    raise PersistenceInvariantError("Technical WFA metadata.end_date contradicts verified window")
                if _strict_int(meta.get("simulated_oos_days"), "metadata.simulated_oos_days") != len(wfa_curve):
                    raise PersistenceInvariantError("Technical WFA metadata.simulated_oos_days contradicts verified window")
                if "simulated_oos_bars" in meta and _strict_int(meta["simulated_oos_bars"], "metadata.simulated_oos_bars") != len(wfa_curve):
                    raise PersistenceInvariantError("Technical WFA metadata.simulated_oos_bars contradicts verified window")
        if not is_ml and not provenance.get("input_manifest_id") and not summary:
            return
        if options["feature_set"] is None:
            model = str(prm.get("model_type", "xgboost" if eff_strategy == "PureMLStrategy" else "logistic_regression")).lower()
            options["feature_set"] = "basic" if model == "logistic_regression" else "extended"
        if is_tv and options["feature_set"] in {"macro", "full_quant"} and not provenance.get("input_manifest_id"):
            raise PersistenceInvariantError("Effective rich feature requirements require a durable input_manifest_id result input manifest")
        eff_fs = options["feature_set"]
        if kind == "wfa" and is_ml:
            if not (
                (is_tv and pins is not None and observed_df is not None)
                or (not is_tv and legacy_exact_df is not None)
            ):
                raise PersistenceInvariantError("Missing authoritative OHLCV source for exact WFA schedule verification")
            from market_calendar import format_series_timestamp
            from preprocessing_pipeline import Pipeline
            from walk_forward import _safe_calendar, _slice_window_df

            cal_id = provenance.get("calendar_id") or "XNYS"
            cal = _safe_calendar(cal_id)
            if is_tv and pins is not None and observed_df is not None:
                sched_interval = pins["interval"]
                sched_sess = pins["session_type"]
                sched_start = pins["start_date"]
                sched_end = pins["end_date"]
                sched_ticker = provenance.get("canonical_symbol") or pins["dataset_id"]
                base_frame = to_interval_frame(observed_df, interval=sched_interval, calendar_id=cal_id)
            else:
                sched_interval = "1D"
                sched_sess = "regular"
                sched_start = legacy_req_start
                sched_end = legacy_req_end
                sched_ticker = str(provenance.get("effective_symbol") or meta.get("ticker") or config.get("dataset_id") or "SPY")
                base_frame = legacy_exact_df
            win_df = _slice_window_df(
                base_frame,
                sched_start,
                sched_end,
                calendar=cal,
                interval=sched_interval,
                session_type=sched_sess,
            )
            sched_pipe = Pipeline(
                win_df.copy(),
                ticker=sched_ticker,
                feature_set=("basic" if eff_fs == "basic" else "extended"),
                split_policy=(options.get("split_policy") or "purged_v2"),
                lookback_mode=str(options.get("lookback_mode") or "bar_native"),
                interval=sched_interval,
                calendar_id=cal_id,
                session_type=sched_sess,
                prediction_horizon_bars=exp_target_horizon,
            )
            sched_pipe.generate_features()
            sched_pipe.generate_target(horizon=exp_target_horizon)
            sched_pipe.clean_and_prepare()
            sched_val_ratio = 0.15 if (eff_model in VAL_SPLIT_MODELS or eff_ml.get("enable_hpo")) else 0.0
            exp_folds = sched_pipe.compute_walk_forward_fold_schedule(
                n_folds=eff_folds,
                mode=eff_mode,
                min_train_ratio=eff_tr,
                purge_gap=eff_purge,
                val_ratio=sched_val_ratio,
                split_policy=(options.get("split_policy") or "purged_v2"),
            )
            if len(exp_folds) != len(result["folds"]):
                raise PersistenceInvariantError("Recorded WFA fold count contradicts exact Pipeline schedule")
            stitched_curve = _validate_curve_points(result.get("stitched_curve"), field_name="stitched_curve", required=True, starting_capital=eff_starting_capital)
            fold_bounds = result["fold_boundaries"]
            curve_idx = 0
            req_count_keys = ("is_bars", "val_bars", "oos_bars", "purged_train_to_val", "purged_val_to_test") if eff_ml.get("enable_hpo") else ("is_bars", "oos_bars", "purged_train_to_val", "purged_val_to_test")
            for fi, (fold, exp_f) in enumerate(zip(result["folds"], exp_folds)):
                for count_key in req_count_keys:
                    if _strict_int(fold.get(count_key), f"folds[{fi}].{count_key}") != int(exp_f[count_key]):
                        raise PersistenceInvariantError(
                            f"Recorded {count_key} ({fold.get(count_key)}) contradicts exact schedule ({exp_f[count_key]}) on WFA fold {fi + 1}"
                        )
                is_s_fmt = format_series_timestamp(sched_pipe.clean_df.index[exp_f["tr_idx"][0]], interval=sched_interval, calendar=cal)
                is_e_fmt = format_series_timestamp(sched_pipe.clean_df.index[exp_f["tr_idx"][-1]], interval=sched_interval, calendar=cal)
                oos_s_fmt = format_series_timestamp(sched_pipe.clean_df.index[exp_f["te_idx"][0]], interval=sched_interval, calendar=cal)
                oos_e_fmt = format_series_timestamp(sched_pipe.clean_df.index[exp_f["te_idx"][-1]], interval=sched_interval, calendar=cal)
                for date_key, ts_key, fmt in (
                    ("is_start", "is_start_timestamp", is_s_fmt),
                    ("is_end", "is_end_timestamp", is_e_fmt),
                    ("oos_start", "oos_start_timestamp", oos_s_fmt),
                    ("oos_end", "oos_end_timestamp", oos_e_fmt),
                ):
                    if fold.get(date_key) != fmt["date"] or not _strict_eq(fold.get(ts_key), fmt["timestamp"]):
                        raise PersistenceInvariantError(
                            f"Recorded {date_key}/{ts_key} contradicts exact schedule on WFA fold {fi + 1}"
                        )
                fb = fold_bounds[fi]
                if not isinstance(fb, dict):
                    raise PersistenceInvariantError(f"WFA fold_boundaries[{fi}] must be a JSON object")
                if (
                    not isinstance(fb.get("start_date"), str) or fb["start_date"] != oos_s_fmt["date"]
                    or not isinstance(fb.get("end_date"), str) or fb["end_date"] != oos_e_fmt["date"]
                    or not _strict_eq(fb.get("start_timestamp"), oos_s_fmt["timestamp"])
                    or not _strict_eq(fb.get("end_timestamp"), oos_e_fmt["timestamp"])
                ):
                    raise PersistenceInvariantError(f"WFA fold_boundaries[{fi}] contradicts exact schedule")
                if not isinstance(fb.get("start_exchange_date"), str) or fb["start_exchange_date"] != oos_s_fmt["exchange_date"]:
                    raise PersistenceInvariantError(f"WFA fold_boundaries[{fi}].start_exchange_date contradicts exact schedule")
                if not isinstance(fb.get("end_exchange_date"), str) or fb["end_exchange_date"] != oos_e_fmt["exchange_date"]:
                    raise PersistenceInvariantError(f"WFA fold_boundaries[{fi}].end_exchange_date contradicts exact schedule")
                if fi == 0 and (not isinstance(meta.get("start_date"), str) or meta["start_date"] != oos_s_fmt["date"]):
                    raise PersistenceInvariantError("WFA metadata.start_date contradicts exact schedule")
                if fi == len(exp_folds) - 1 and (not isinstance(meta.get("end_date"), str) or meta["end_date"] != oos_e_fmt["date"]):
                    raise PersistenceInvariantError("WFA metadata.end_date contradicts exact schedule")
                for te_pos in exp_f["te_idx"]:
                    if curve_idx >= len(stitched_curve):
                        raise PersistenceInvariantError("WFA stitched_curve shorter than exact schedule")
                    pt = stitched_curve[curve_idx]
                    pt_fmt = format_series_timestamp(sched_pipe.clean_df.index[te_pos], interval=sched_interval, calendar=cal)
                    _assert_point_fmt(pt, pt_fmt, f"stitched_curve[{curve_idx}]")
                    curve_idx += 1
                if eff_ml.get("enable_hpo"):
                    expected_hpo = exp_f["is_bars"] >= 35 and exp_f["val_bars"] >= 12
                    if fold["hpo_applied"] != expected_hpo:
                        raise PersistenceInvariantError(
                            f"Recorded hpo_applied contradicts exact schedule eligibility on WFA fold {fi + 1}"
                        )
            if curve_idx != len(stitched_curve):
                raise PersistenceInvariantError("WFA stitched_curve length contradicts exact schedule")
            if _strict_int(meta.get("simulated_oos_days"), "metadata.simulated_oos_days") != len(stitched_curve):
                raise PersistenceInvariantError("WFA metadata.simulated_oos_days contradicts exact schedule")
            if "simulated_oos_bars" in meta and _strict_int(meta["simulated_oos_bars"], "metadata.simulated_oos_bars") != len(stitched_curve):
                raise PersistenceInvariantError("WFA metadata.simulated_oos_bars contradicts exact schedule")

        p4_keys = ("feature_set", "split_policy", "lookback_mode", "prediction_horizon_bars", "fundamental_lag_days", "include_missing_flags", "non_equity_fallback")
        body = None
        source = None
        if is_tv and pins is not None:
            body = cache.read_input_manifest(provenance["input_manifest_id"]) if provenance.get("input_manifest_id") else None
            source = pins.get("manifest_body")
            if source:
                src_sv = source.get("schema_version")
                if not isinstance(src_sv, str) or src_sv not in SUPPORTED_INPUT_MANIFEST_SCHEMA_VERSIONS:
                    raise PersistenceInvariantError("Unsupported source input manifest schema_version")
                src_fsv = source.get("feature_schema_version", FEATURE_SCHEMA_VERSION)
                if not isinstance(src_fsv, str) or src_fsv not in SUPPORTED_FEATURE_SCHEMA_VERSIONS:
                    raise PersistenceInvariantError("Unsupported source feature_schema_version")
            if provenance.get("input_manifest_id"):
                b_sv = body.get("schema_version")
                if not isinstance(b_sv, str) or b_sv not in SUPPORTED_INPUT_MANIFEST_SCHEMA_VERSIONS:
                    raise PersistenceInvariantError("Unsupported result input manifest schema_version")
                manifest_fsv = body.get("feature_schema_version", FEATURE_SCHEMA_VERSION)
                if not isinstance(manifest_fsv, str) or manifest_fsv not in SUPPORTED_FEATURE_SCHEMA_VERSIONS:
                    raise PersistenceInvariantError("Unsupported result feature_schema_version")
                if provenance.get("feature_schema_version", FEATURE_SCHEMA_VERSION) != manifest_fsv or any(v != manifest_fsv for v in observed_fsv):
                    raise PersistenceInvariantError("Result provenance, manifest and fitted feature_schema_version contradict")
                req_adj = (body.get("primary_ohlcv") or {}).get("requested_adjustment")
                if req_adj is not None and _canon_tv_adj(req_adj) != _canon_tv_adj(pins["adjustment"]):
                    raise PersistenceInvariantError("Effective saved requested adjustment contradicts its result input manifest")
                version = body.get("transform_version", "train_only_zscore_winsor_v1")
                if not isinstance(version, str) or version not in SUPPORTED_TRANSFORM_VERSIONS:
                    raise PersistenceInvariantError("Unsupported result manifest transform_version")
                if version != provenance.get("transform_version") or any(v != version for v in observed_tv):
                    raise PersistenceInvariantError("Result manifest, provenance and fitted transform versions contradict")
                for key in p4_keys:
                    recorded = body.get("requested_feature_set" if key == "feature_set" else key)
                    if recorded is None:
                        raise PersistenceInvariantError(f"Effective saved config {key} contradicts its result input manifest")
                    _assert_param_match(options[key], recorded, f"input_manifest.{key}")

        def _check_container_p4(
            c_obj: dict[str, Any],
            c_name: str,
            keys: tuple[str, ...],
            *,
            check_plain_fs: bool = False,
            required_keys: tuple[str, ...] = (),
        ) -> None:
            for key in keys:
                rec_key = "requested_feature_set" if key == "feature_set" else key
                if rec_key not in c_obj:
                    if key in required_keys and options[key] is not None and not (check_plain_fs and key == "feature_set"):
                        raise PersistenceInvariantError(f"Missing required {c_name}.{rec_key}")
                    continue
                if c_obj[rec_key] is None:
                    if options[key] is not None:
                        raise PersistenceInvariantError(f"Effective saved config {key} contradicts null {c_name}.{rec_key}")
                    continue
                _assert_param_match(options[key], c_obj[rec_key], f"{c_name}.{rec_key}")
            if check_plain_fs:
                if "feature_set" not in c_obj:
                    if "feature_set" in required_keys and options["feature_set"] is not None:
                        raise PersistenceInvariantError(f"Missing required {c_name}.feature_set")
                elif c_obj["feature_set"] is None:
                    if options["feature_set"] is not None:
                        raise PersistenceInvariantError(f"Effective saved config feature_set contradicts null {c_name}.feature_set")
                else:
                    _assert_param_match(options["feature_set"], c_obj["feature_set"], f"{c_name}.feature_set")

        meta_req: tuple[str, ...] = ()
        if is_ml and kind == "sweep":
            meta_req = ("split_policy", "lookback_mode", "prediction_horizon_bars")
        elif is_ml and kind == "wfa":
            meta_req = ("split_policy", "lookback_mode", "prediction_horizon_bars", "fundamental_lag_days")
        _check_container_p4(meta, "metadata", p4_keys, check_plain_fs=True, required_keys=meta_req)
        if isinstance(meta_prm_obj, dict):
            _check_container_p4(
                meta_prm_obj,
                meta_prm_label,
                p4_keys,
                check_plain_fs=True,
                required_keys=(p4_keys if is_ml else ()),
            )
        if ml_diag_ver:
            _check_container_p4(
                ml_diag_ver,
                "ml_diagnostics",
                p4_keys,
                check_plain_fs=False,
                required_keys=(p4_keys if (is_ml and kind == "backtest") else ()),
            )
        _check_container_p4(provenance, "data_provenance", p4_keys, check_plain_fs=True)
        if is_ml:
            if kind == "wfa":
                _check_container_p4(summary, "fitted_transforms_summary", p4_keys, check_plain_fs=False, required_keys=())
            for prefix, states_seq in (("primary_fitted_transforms", primary_states), ("cv_fitted_transforms", cv_fold_states)):
                for si, st in enumerate(states_seq):
                    if st.get("transform_version") is None:
                        raise PersistenceInvariantError(f"Missing required transform_version in {prefix}[{si}]")
                    st_req = p4_keys if st.get("transform_version") == TRANSFORM_VERSION else ()
                    _check_container_p4(st, f"{prefix}[{si}]", p4_keys, check_plain_fs=False, required_keys=st_req)
        else:
            for si, st in enumerate(all_states):
                _check_container_p4(st, f"fitted_transforms[{si}]", p4_keys, check_plain_fs=False)

        if is_ml:
            def _check_state_fallback(st: dict[str, Any], label: str) -> None:
                req_fs = st.get("requested_feature_set")
                if not isinstance(req_fs, str) or req_fs not in PHASE4_FEATURE_SETS or req_fs != eff_fs:
                    raise PersistenceInvariantError(f"Invalid or contradictory requested_feature_set in {label}")
                st_eff = st.get("effective_feature_set")
                if not isinstance(st_eff, str) or st_eff not in PHASE4_FEATURE_SETS:
                    raise PersistenceInvariantError(f"Invalid or missing effective_feature_set in {label}")
                fb = st.get("feature_fallback_reason")
                if fb is None:
                    if st_eff != eff_fs:
                        raise PersistenceInvariantError(f"effective_feature_set {st_eff!r} differs from requested {eff_fs!r} without fallback reason in {label}")
                else:
                    if not isinstance(fb, str) or not fb.strip():
                        raise PersistenceInvariantError(f"Invalid feature_fallback_reason in {label}: {fb!r}")
                    if eff_fs != "full_quant":
                        raise PersistenceInvariantError(f"Unexpected feature_fallback_reason for requested feature_set {eff_fs!r} in {label}")
                    fb_pol = options["non_equity_fallback"]
                    if fb_pol == "macro":
                        if st_eff != "macro":
                            raise PersistenceInvariantError(f"Fallback policy 'macro' requires effective_feature_set='macro' in {label}")
                    elif fb_pol == "fixed_width_imputed":
                        if st_eff != "full_quant":
                            raise PersistenceInvariantError(f"Fallback policy 'fixed_width_imputed' requires effective_feature_set='full_quant' in {label}")
                    else:
                        raise PersistenceInvariantError(f"Fallback reason present under non_equity_fallback={fb_pol!r} in {label}")

            for si, st in enumerate(primary_states):
                _check_state_fallback(st, f"primary_fitted_transforms[{si}]")
            for si, st in enumerate(cv_fold_states):
                _check_state_fallback(st, f"cv_fitted_transforms[{si}]")

            if kind == "backtest":
                auth_eff = summary["effective_feature_set"]
                auth_fb = summary.get("feature_fallback_reason")
                if not _strict_eq(meta_prm_obj.get("effective_feature_set"), auth_eff):
                    raise PersistenceInvariantError("metadata.params.effective_feature_set contradicts fitted_transforms_summary")
                if "feature_fallback_reason" in meta_prm_obj and not _strict_eq(meta_prm_obj["feature_fallback_reason"], auth_fb):
                    raise PersistenceInvariantError("metadata.params.feature_fallback_reason contradicts fitted_transforms_summary")
                for c_name, c_obj in (("metadata", meta), ("data_provenance", provenance)):
                    if "effective_feature_set" in c_obj and not _strict_eq(c_obj["effective_feature_set"], auth_eff):
                        raise PersistenceInvariantError(f"{c_name}.effective_feature_set contradicts fitted_transforms_summary")
                    if "feature_fallback_reason" in c_obj and not _strict_eq(c_obj["feature_fallback_reason"], auth_fb):
                        raise PersistenceInvariantError(f"{c_name}.feature_fallback_reason contradicts fitted_transforms_summary")
                if not _strict_eq(ml_diag_ver.get("requested_feature_set"), eff_fs):
                    raise PersistenceInvariantError("ml_diagnostics.requested_feature_set contradicts effective config")
                if not _strict_eq(ml_diag_ver.get("effective_feature_set"), auth_eff):
                    raise PersistenceInvariantError("ml_diagnostics.effective_feature_set contradicts fitted_transforms_summary")
                if not _strict_eq(ml_diag_ver.get("feature_set"), auth_eff):
                    raise PersistenceInvariantError("ml_diagnostics.feature_set contradicts effective_feature_set")
                if not _strict_eq(ml_diag_ver.get("feature_fallback_reason"), auth_fb):
                    raise PersistenceInvariantError("ml_diagnostics.feature_fallback_reason contradicts fitted_transforms_summary")
                if body is not None:
                    if not _strict_eq(body.get("effective_feature_set"), auth_eff):
                        raise PersistenceInvariantError("input_manifest.effective_feature_set contradicts fitted_transforms_summary")
                    if not _strict_eq(body.get("feature_fallback_reason"), auth_fb):
                        raise PersistenceInvariantError("input_manifest.feature_fallback_reason contradicts fitted_transforms_summary")
            elif kind == "sweep":
                auth_eff = summary["effective_feature_set"]
                auth_fb = summary.get("feature_fallback_reason")
                if not _strict_eq(meta.get("requested_feature_set"), eff_fs):
                    raise PersistenceInvariantError("sweep metadata.requested_feature_set contradicts effective config")
                if not _strict_eq(meta.get("effective_feature_set"), auth_eff):
                    raise PersistenceInvariantError("sweep metadata.effective_feature_set contradicts fitted_transforms_summary")
                if not _strict_eq(meta.get("feature_fallback_reason"), auth_fb):
                    raise PersistenceInvariantError("sweep metadata.feature_fallback_reason contradicts fitted_transforms_summary")
                if "effective_feature_set" in provenance and not _strict_eq(provenance["effective_feature_set"], auth_eff):
                    raise PersistenceInvariantError("sweep data_provenance.effective_feature_set contradicts fitted_transforms_summary")
                if "feature_fallback_reason" in provenance and not _strict_eq(provenance["feature_fallback_reason"], auth_fb):
                    raise PersistenceInvariantError("sweep data_provenance.feature_fallback_reason contradicts fitted_transforms_summary")
                if isinstance(meta_prm_obj, dict):
                    if "effective_feature_set" in meta_prm_obj and not _strict_eq(meta_prm_obj["effective_feature_set"], auth_eff):
                        raise PersistenceInvariantError("sweep metadata.base_params.effective_feature_set contradicts fitted_transforms_summary")
                    if "feature_fallback_reason" in meta_prm_obj and not _strict_eq(meta_prm_obj["feature_fallback_reason"], auth_fb):
                        raise PersistenceInvariantError("sweep metadata.base_params.feature_fallback_reason contradicts fitted_transforms_summary")
                if body is not None:
                    if not _strict_eq(body.get("effective_feature_set"), auth_eff):
                        raise PersistenceInvariantError("input_manifest.effective_feature_set contradicts sweep fitted_transforms_summary")
                    if not _strict_eq(body.get("feature_fallback_reason"), auth_fb):
                        raise PersistenceInvariantError("input_manifest.feature_fallback_reason contradicts sweep fitted_transforms_summary")
            elif kind == "wfa":
                fold_effs = [st["effective_feature_set"] for st in summary["folds"]]
                fold_fbs = [st.get("feature_fallback_reason") for st in summary["folds"]]
                meta_eff = fold_effs[0] if len(set(fold_effs)) == 1 else fold_effs
                meta_fb = next((r for r in fold_fbs if r), None)
                if not _strict_eq(meta.get("requested_feature_set"), eff_fs):
                    raise PersistenceInvariantError("WFA metadata.requested_feature_set contradicts effective config")
                if not _strict_eq(meta.get("effective_feature_set"), meta_eff):
                    raise PersistenceInvariantError("WFA metadata.effective_feature_set contradicts fitted_transforms_summary.folds")
                if not _strict_eq(meta.get("feature_fallback_reason"), meta_fb):
                    raise PersistenceInvariantError("WFA metadata.feature_fallback_reason contradicts fitted_transforms_summary.folds")
                if "effective_feature_set" in provenance and not _strict_eq(provenance["effective_feature_set"], meta_eff):
                    raise PersistenceInvariantError("WFA data_provenance.effective_feature_set contradicts fitted_transforms_summary.folds")
                if "feature_fallback_reason" in provenance and not _strict_eq(provenance["feature_fallback_reason"], meta_fb):
                    raise PersistenceInvariantError("WFA data_provenance.feature_fallback_reason contradicts fitted_transforms_summary.folds")
                for fi, fold in enumerate(result["folds"]):
                    if not _strict_eq(fold.get("effective_feature_set"), fold_effs[fi]):
                        raise PersistenceInvariantError(f"WFA fold {fi + 1} effective_feature_set contradicts fitted_transforms_summary")
                    if not _strict_eq(fold.get("feature_fallback_reason"), fold_fbs[fi]):
                        raise PersistenceInvariantError(f"WFA fold {fi + 1} feature_fallback_reason contradicts fitted_transforms_summary")
                if isinstance(meta_prm_obj, dict):
                    if "effective_feature_set" in meta_prm_obj and not _strict_eq(meta_prm_obj["effective_feature_set"], meta_eff):
                        raise PersistenceInvariantError("WFA metadata.base_params.effective_feature_set contradicts fitted_transforms_summary")
                    if "feature_fallback_reason" in meta_prm_obj and not _strict_eq(meta_prm_obj["feature_fallback_reason"], meta_fb):
                        raise PersistenceInvariantError("WFA metadata.base_params.feature_fallback_reason contradicts fitted_transforms_summary")
                if body is not None:
                    if not _strict_eq(body.get("effective_feature_set"), fold_effs):
                        raise PersistenceInvariantError("input_manifest.effective_feature_set contradicts WFA fitted_transforms_summary.folds")
                    if not _strict_eq(body.get("feature_fallback_reason"), fold_fbs):
                        raise PersistenceInvariantError("input_manifest.feature_fallback_reason contradicts WFA fitted_transforms_summary.folds")

        if source and not _strict_eq(source.get("transform_version", "train_only_zscore_winsor_v1"), provenance.get("transform_version")):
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

    def ensure_paper_schema(self) -> None:
        """Opt-in v2 migration; ordinary historical startup never enables paper trading."""
        with self._lock, self.migration_lock_path.open("a+") as lock_fh:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
            try:
                if self._conn.execute("SELECT 1 FROM schema_migrations WHERE version=2").fetchone():
                    return
                self.last_backup_path = create_wal_safe_backup(self.db_path, 2)
                self._conn.execute("BEGIN IMMEDIATE")
                try:
                    for statement in _PAPER_SCHEMA:
                        self._conn.execute(statement)
                    if self._migration_hook is not None:
                        self._migration_hook(self._conn, "before_paper_ledger_commit")
                    self._conn.execute(
                        "INSERT INTO schema_migrations VALUES (2, 'v2_atomic_paper_trading', ?)",
                        (_utc_now_iso(),),
                    )
                    self._conn.execute("COMMIT")
                except BaseException:
                    self._conn.execute("ROLLBACK")
                    raise
            finally:
                fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)

    @contextmanager
    def paper_transaction(self):
        """One durable commit for ledger, indicators, fills, equity and audit events."""
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                yield self._conn
                self._conn.execute("COMMIT")
            except BaseException:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    def paper_rows(self, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
        with self._lock:
            return [dict(row) for row in self._conn.execute(sql, params).fetchall()]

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
            if _table_exists(ro_conn, "paper_snapshot_refs"):
                rows += ro_conn.execute(
                    "SELECT snapshot_sha256, NULL FROM paper_snapshot_refs WHERE kind = ?", (str(kind),)
                ).fetchall()
            if kind == "input_manifest":
                configs = ro_conn.execute("SELECT config_json FROM runs").fetchall()
                if _table_exists(ro_conn, "jobs"):
                    configs += ro_conn.execute(
                        "SELECT config_json FROM jobs WHERE status = 'completed' AND kind IN ('backtest', 'sweep', 'wfa')"
                    ).fetchall()
                for (payload,) in configs:
                    cfg = json.loads(payload or "{}")
                    if not isinstance(cfg, dict):
                        continue
                    cfg_prm = cfg.get("params")
                    owners = (cfg, cfg_prm) if isinstance(cfg_prm, dict) else (cfg,)
                    for owner in owners:
                        if owner.get("input_manifest_id"):
                            rows.append((owner["input_manifest_id"], None))
            if _table_exists(ro_conn, "jobs"):
                for (payload,) in ro_conn.execute(
                    "SELECT result_json FROM jobs WHERE status = 'completed' AND kind IN ('backtest', 'sweep', 'wfa') AND result_json IS NOT NULL"
                ):
                    parsed = json.loads(payload)
                    if not isinstance(parsed, dict):
                        continue
                    meta_obj = parsed.get("metadata")
                    prov = meta_obj.get("data_provenance") if isinstance(meta_obj, dict) else None
                    if not isinstance(prov, dict):
                        continue
                    if kind == "input_manifest" and prov.get("input_manifest_id"):
                        rows.append((prov["input_manifest_id"], None))
                    if kind == "ohlcv" and prov.get("snapshot_sha256"):
                        rows.append((prov["snapshot_sha256"], prov.get("replay_manifest_id")))
                    raw_srefs = prov.get("snapshot_refs")
                    if isinstance(raw_srefs, list):
                        for ref in raw_srefs:
                            if isinstance(ref, dict) and ref.get("kind") == kind:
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
        prov_json = _safe_json_dumps(prov, "provenance") if prov is not None else None
        config_json = _safe_json_dumps(config, "run.config")
        metrics_json = _safe_json_dumps(metrics, "run.metrics")
        meta_json = _safe_json_dumps(meta, "run.metadata")
        ml_summary_json = _safe_json_dumps(ml_summary, "run.ml_summary") if ml_summary is not None else None
        compact_eq_json = _safe_json_dumps(compact_eq, "run.equity_curve")
        lk_json = _safe_json_dumps(logical_key, "snapshot_ref.logical_key", sort_keys=True) if logical_key is not None else None
        in_mid = prov.get("input_manifest_id") if isinstance(prov, dict) else None
        in_mid_lk_json = (
            _safe_json_dumps(
                {"role": "input_manifest", "canonical_symbol": canonical_symbol, "interval": interval},
                "snapshot_ref.input_manifest_logical_key",
                sort_keys=True,
            )
            if _is_sha64(in_mid)
            else None
        )
        extra_refs_ser = []
        for er in ((prov.get("snapshot_refs") if isinstance(prov, dict) else None) or []):
            if not isinstance(er, dict):
                continue
            ekind = str(er.get("kind") or "").strip()
            esha = er.get("snapshot_sha256")
            if ekind not in {"ohlcv", "ohlcv_splits", "fundamentals", "calendar", "input_manifest"} or not _is_sha64(esha):
                continue
            extra_refs_ser.append((
                ekind,
                esha,
                er.get("replay_manifest_id"),
                _safe_json_dumps(
                    {"role": er.get("role"), "canonical_symbol": er.get("canonical_symbol"), "interval": er.get("interval")},
                    f"snapshot_ref.{ekind}_logical_key",
                    sort_keys=True,
                ),
            ))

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
                        config_json,
                        metrics_json,
                        meta_json,
                        ml_summary_json,
                        compact_eq_json,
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
                            lk_json,
                            int(ds_ver) if ds_ver is not None else None,
                            _utc_now_iso(),
                        ),
                    )
                    if on_after_ref_insert is not None:
                        on_after_ref_insert()
                # Phase 4: Atomically persist ALL additional multi-input snapshot refs
                # (ohlcv_splits, fundamentals, calendar, input_manifest) in the same BEGIN IMMEDIATE transaction!
                seen_refs: set[tuple[str, str]] = {("ohlcv", ref_snap_sha)} if _is_sha64(ref_snap_sha) else set()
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
                            in_mid_lk_json,
                            int(ds_ver) if ds_ver is not None else None,
                            _utc_now_iso(),
                        ),
                    )
                for ekind, esha, emid, er_lk_json in extra_refs_ser:
                    if (ekind, esha) in seen_refs:
                        continue
                    seen_refs.add((ekind, esha))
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
                            er_lk_json,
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
        if not isinstance(config, dict):
            raise PersistenceInvariantError("Run config must be a JSON object.")
        if not isinstance(result_dict, dict):
            raise PersistenceInvariantError("Run result must be a JSON object.")
        meta = result_dict.get("metadata") or {}
        if not isinstance(meta, dict):
            raise PersistenceInvariantError("Run result metadata must be a JSON object.")
        _validate_json_values((config, meta, result_dict.get("ml_diagnostics")), "run config, metadata and diagnostics")
        metrics = _validate_metrics_dict(result_dict.get("metrics"), required=True)
        ml_diag = result_dict.get("ml_diagnostics")
        ml_diag_valid = _validate_ml_diagnostics_dict(ml_diag)
        prov = meta.get("data_provenance") if isinstance(meta.get("data_provenance"), dict) else None

        ml_summary = None
        if ml_diag_valid:
            cls = ml_diag_valid["classification"]
            cv = ml_diag_valid.get("cross_validation") or {}
            cv_sum = cv.get("summary") or {}
            cv_sr = cv_sum.get("sharpe_ratio") or {}
            hpo = ml_diag_valid.get("hpo") or {}
            ml_summary = {
                "model_label": ml_diag_valid.get("model_label"),
                "model_type": ml_diag_valid.get("model_type"),
                "accuracy": _strict_float(cls["accuracy"], "ml_summary.accuracy") if cls.get("accuracy") is not None else None,
                "f1_score": _strict_float(cls["f1_score"], "ml_summary.f1_score") if cls.get("f1_score") is not None else None,
                "roc_auc": _strict_float(cls["roc_auc"], "ml_summary.roc_auc") if cls.get("roc_auc") is not None else None,
                "cv_enabled": bool(cv),
                "cv_mean_sharpe": _strict_float(cv_sr["mean"], "ml_summary.cv_mean_sharpe") if cv and cv_sr and cv_sr.get("mean") is not None else None,
                "hpo_enabled": bool(hpo.get("enabled") is True),
                "hpo_best_score": _strict_float(hpo["best_score"], "ml_summary.hpo_best_score") if hpo.get("enabled") is True and hpo.get("best_score") is not None else None,
            }

        raw_eq = _validate_curve_points(
            result_dict.get("equity_curve"),
            field_name="equity_curve",
            required=False,
            starting_capital=_strict_float(metrics["starting_capital"], "metrics.starting_capital"),
        )
        compact_eq: list[dict[str, Any]] = [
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
            for pt in raw_eq
        ]

        ticker = str(meta.get("ticker") or config.get("dataset_id", "SPY"))
        dataset_id = str(meta.get("dataset_id") or config.get("dataset_id", ticker))
        strategy = str(meta.get("strategy") or config.get("strategy", ""))
        strat_label = str(meta.get("strategy_label") or strategy)
        auto_label = label.strip() if label and label.strip() else f"{ticker} · {strat_label}"
        created_at = time.time()
        effective_start = str(meta.get("effective_start_date") or "")
        effective_end = str(meta.get("effective_end_date") or "")
        raw_sim_days = meta.get("simulated_days")
        if raw_sim_days is not None:
            simulated_days = _strict_int(raw_sim_days, "metadata.simulated_days")
            if simulated_days < 0:
                raise PersistenceInvariantError("Run metadata.simulated_days must be non-negative.")
        else:
            simulated_days = 0

        # P2-03A: authoritative source classification & identity parity shared with upsert_job.
        expected_kind, tv = _validate_persistence_identity_and_provenance(
            config,
            meta,
            prov,
            cache=cache,
            ml_diag=ml_diag,
            allow_manifest_inferred_tv=False,
            subject="run",
        )
        if expected_kind == "tradingview":
            assert tv is not None
            snap_sha = tv["snap_sha"]
            manifest_id = tv["manifest_id"]
            ds_ver = tv["ds_ver"]
            req_snap_sha = tv["req_snap_sha"]
            req_manifest_id = tv["req_manifest_id"]
            req_expected_ver = tv["req_expected_ver"]
            expected_lk = tv["expected_lk"]
            _validate_persisted_phase4_settings(config, prov, cache, kind="backtest", result=result_dict)

            def _reg_cb(verified_sha: str, verified_mid: str, verified_meta: dict[str, Any]) -> str:
                verified_ver = _check_verified_tv_meta(
                    prov, verified_meta, req_snap_sha, req_manifest_id, req_expected_ver, verified_sha, verified_mid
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
                source_input_manifest_id=tv["source_input_manifest_id"],
                register_with_meta_fn=_reg_cb,
            )
            return run_id

        # Non-TradingView (explicit legacy CSV or synthetic legacy tests)
        _validate_persisted_phase4_settings(config, prov, cache, kind="backtest", result=result_dict)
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
            raw_sc = item["metrics"].get("starting_capital") or (eq[0]["equity"] if eq else 100_000.0)
            try:
                start_cap = float(raw_sc)
            except (OverflowError, TypeError, ValueError):
                start_cap = 0.0
            if not math.isfinite(start_cap) or start_cap <= 0.0:
                start_cap = 0.0
            norm_pts = []
            for pt in eq:
                try:
                    eq_v = float(pt["equity"])
                    if not math.isfinite(eq_v):
                        eq_v = 0.0
                except (OverflowError, TypeError, ValueError):
                    eq_v = 0.0
                if start_cap > 0.0:
                    try:
                        ret_pct = ((eq_v - start_cap) / start_cap) * 100.0
                        if not math.isfinite(ret_pct):
                            ret_pct = 0.0
                    except (OverflowError, ZeroDivisionError, TypeError, ValueError):
                        ret_pct = 0.0
                else:
                    ret_pct = 0.0
                try:
                    dd_pct = float(pt["drawdown"]) * 100.0
                    if not math.isfinite(dd_pct):
                        dd_pct = 0.0
                except (OverflowError, TypeError, ValueError):
                    dd_pct = 0.0
                norm_pts.append(
                    {
                        "date": pt["date"],
                        **({"timestamp": pt["timestamp"]} if pt.get("timestamp") is not None else {}),
                        **({"exchange_date": pt["exchange_date"]} if pt.get("exchange_date") is not None else {}),
                        "equity": eq_v,
                        "return_pct": ret_pct,
                        "drawdown_pct": dd_pct,
                    }
                )
            item["normalized_series"] = norm_pts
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
        raw_kind = record.get("kind", "backtest")
        if not isinstance(raw_kind, str) or not raw_kind.strip():
            raise PersistenceInvariantError(f"Job kind must be a non-empty string: {raw_kind!r}")
        norm_kind = raw_kind.strip()
        raw_status = record.get("status")
        if not isinstance(raw_status, str) or not raw_status.strip():
            raise PersistenceInvariantError(f"Job status must be a non-empty string: {raw_status!r}")
        norm_status = raw_status.strip()
        if norm_status not in _ALLOWED_JOB_STATUSES:
            raise PersistenceInvariantError(f"Unsupported job status: {raw_status!r}")
        record = {**record, "kind": norm_kind, "status": norm_status}
        if norm_status == "completed" and norm_kind in {"backtest", "sweep", "wfa"}:
            cfg = record.get("config")
            res = record.get("result")
            if cfg is None and res is None:
                self._upsert_job_record(require_empty_placeholder=True, **record)
                return
            if cfg is not None and not isinstance(cfg, dict):
                raise PersistenceInvariantError("Completed job config must be a JSON object")
            if not isinstance(res, dict):
                raise PersistenceInvariantError("Completed job result must be a JSON object")
            meta = res.get("metadata")
            if not isinstance(meta, dict):
                raise PersistenceInvariantError("Completed job result metadata must be a JSON object")
            prov = meta.get("data_provenance")
            cfg_dict = cfg if isinstance(cfg, dict) else {}
            _validate_json_values((cfg_dict, meta, res.get("ml_diagnostics")), "completed job config, metadata and diagnostics")
            expected_kind, tv = _validate_persistence_identity_and_provenance(
                cfg_dict,
                meta,
                prov,
                cache=cache,
                ml_diag=res.get("ml_diagnostics"),
                allow_manifest_inferred_tv=True,
                subject="completed job",
            )
            if expected_kind != "tradingview":
                _validate_persisted_phase4_settings(cfg_dict, prov, cache, kind=norm_kind, result=res)
                self._upsert_job_record(overwrite_completed=True, **record)
                return

            assert tv is not None
            req_snap_sha = tv["req_snap_sha"]
            req_manifest_id = tv["req_manifest_id"]
            req_expected_ver = tv["req_expected_ver"]

            def persist_verified(verified_sha: str, verified_mid: str, verified_meta: dict[str, Any]) -> None:
                _check_verified_tv_meta(
                    prov, verified_meta, req_snap_sha, req_manifest_id, req_expected_ver, verified_sha, verified_mid
                )
                _validate_persisted_phase4_settings(cfg_dict, prov, cache, kind=norm_kind, result=res)
                self._upsert_job_record(overwrite_completed=True, **record)

            cache.register_snapshot_reference(
                snapshot_sha256=tv["snap_sha"],
                replay_manifest_id=tv["manifest_id"],
                logical_key=tv["expected_lk"],
                expected_dataset_version=int(tv["ds_ver"]),
                extra_refs=prov.get("snapshot_refs") or (),
                input_manifest_id=prov.get("input_manifest_id"),
                fitted_transforms_summary=prov.get("fitted_transforms_summary"),
                expected_composites={key: prov.get(key) for key in ("calendar_snapshot_sha256", "fundamentals_snapshot_sha256")},
                source_input_manifest_id=tv["source_input_manifest_id"],
                register_with_meta_fn=persist_verified,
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
        require_empty_placeholder: bool = False,
        overwrite_completed: bool = False,
    ) -> None:
        config_json = _safe_json_dumps(config or {}, "job.config")
        result_json = _safe_json_dumps(result, "job.result") if result is not None else None
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                existing = self._conn.execute(
                    "SELECT kind, status, config_json, result_json FROM jobs WHERE job_id = ?",
                    (job_id,),
                ).fetchone()
                if existing is not None:
                    if existing["kind"] != kind:
                        raise PersistenceInvariantError(
                            f"Cannot change existing job {job_id!r} kind from {existing['kind']!r} to {kind!r}"
                        )
                    if existing["status"] == "completed" and status != "completed":
                        raise PersistenceInvariantError(
                            f"Cannot downgrade completed job {job_id!r} to status {status!r}"
                        )
                    if existing["status"] in {"failed", "cancelled"} and status in {"queued", "running"}:
                        self._conn.execute("COMMIT")
                        return
                    if require_empty_placeholder:
                        ex_cfg = (existing["config_json"] or "").strip()
                        if ex_cfg not in ("", "{}") or existing["result_json"] is not None:
                            raise PersistenceInvariantError(
                                "Cannot promote existing job with unvalidated config/result to completed via empty placeholder"
                            )
                if overwrite_completed:
                    conflict_sql = """
                    ON CONFLICT(job_id) DO UPDATE SET
                        kind = excluded.kind,
                        status = excluded.status,
                        started_at = COALESCE(excluded.started_at, jobs.started_at),
                        finished_at = COALESCE(excluded.finished_at, jobs.finished_at),
                        progress_pct = excluded.progress_pct,
                        message = excluded.message,
                        error = excluded.error,
                        config_json = excluded.config_json,
                        result_json = excluded.result_json
                    """
                elif config is not None:
                    conflict_sql = """
                    ON CONFLICT(job_id) DO UPDATE SET
                        status = excluded.status,
                        started_at = COALESCE(excluded.started_at, jobs.started_at),
                        finished_at = COALESCE(excluded.finished_at, jobs.finished_at),
                        progress_pct = excluded.progress_pct,
                        message = excluded.message,
                        error = excluded.error,
                        config_json = excluded.config_json,
                        result_json = COALESCE(excluded.result_json, jobs.result_json)
                    """
                else:
                    conflict_sql = """
                    ON CONFLICT(job_id) DO UPDATE SET
                        status = excluded.status,
                        started_at = COALESCE(excluded.started_at, jobs.started_at),
                        finished_at = COALESCE(excluded.finished_at, jobs.finished_at),
                        progress_pct = excluded.progress_pct,
                        message = excluded.message,
                        error = excluded.error,
                        result_json = COALESCE(excluded.result_json, jobs.result_json)
                    """
                self._conn.execute(
                    f"""
                    INSERT INTO jobs (
                        job_id, kind, label, status, created_at, started_at, finished_at,
                        progress_pct, message, error, config_json, result_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    {conflict_sql}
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
                        config_json,
                        result_json,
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


_PAPER_SCHEMA = (
    """CREATE TABLE paper_sessions (
        session_id TEXT PRIMARY KEY, label TEXT NOT NULL, status TEXT NOT NULL,
        auto_resume INTEGER NOT NULL DEFAULT 0, canonical_symbol TEXT NOT NULL,
        interval TEXT NOT NULL, adjustment TEXT NOT NULL, effective_adjustment TEXT NOT NULL,
        session_type TEXT NOT NULL, live_transport TEXT NOT NULL, execution_mode TEXT NOT NULL,
        strategy TEXT NOT NULL, config_json TEXT NOT NULL, starting_capital REAL NOT NULL,
        cash REAL NOT NULL, position_qty REAL NOT NULL DEFAULT 0, avg_entry_price REAL,
        realized_pnl REAL NOT NULL DEFAULT 0, total_fees REAL NOT NULL DEFAULT 0,
        last_processed_bar_ts INTEGER, last_signal INTEGER NOT NULL DEFAULT 0, last_ml_prob REAL,
        last_quote_price REAL, last_quote_ts INTEGER, pending_flatten INTEGER NOT NULL DEFAULT 0,
        state_schema_version INTEGER NOT NULL DEFAULT 1, mutable_state_json TEXT NOT NULL,
        model_artifact_dir TEXT, model_manifest_sha256 TEXT, warmup_snapshot_sha256 TEXT,
        error_message TEXT, created_at REAL NOT NULL, updated_at REAL NOT NULL)""",
    """CREATE TABLE paper_orders_fills (
        fill_id TEXT PRIMARY KEY, session_id TEXT NOT NULL REFERENCES paper_sessions ON DELETE CASCADE,
        bar_ts INTEGER NOT NULL, decision_ts REAL NOT NULL, fill_ts REAL NOT NULL,
        side TEXT NOT NULL CHECK(side IN ('BUY','SELL','FLATTEN')), qty REAL NOT NULL,
        signal_bar_close REAL NOT NULL, quote_price REAL NOT NULL, quote_receipt_ts REAL NOT NULL,
        bid REAL, ask REAL, fill_price REAL NOT NULL, commission_fee REAL NOT NULL,
        slippage_cost REAL NOT NULL, realized_pnl REAL, cash_after REAL NOT NULL,
        position_after REAL NOT NULL, quote_age_secs REAL, reason TEXT,
        UNIQUE(session_id, bar_ts, side))""",
    "CREATE INDEX paper_fills_time ON paper_orders_fills(session_id, fill_ts, fill_id)",
    """CREATE TABLE paper_equity_points (
        session_id TEXT NOT NULL REFERENCES paper_sessions ON DELETE CASCADE, ts INTEGER NOT NULL,
        date_iso TEXT NOT NULL, equity REAL NOT NULL, cash REAL NOT NULL, position_qty REAL NOT NULL,
        mark_price REAL NOT NULL, drawdown REAL NOT NULL, ml_prob REAL, signal INTEGER,
        PRIMARY KEY(session_id, ts))""",
    """CREATE TABLE paper_events_audit (
        event_id INTEGER PRIMARY KEY AUTOINCREMENT,
        session_id TEXT NOT NULL REFERENCES paper_sessions ON DELETE CASCADE,
        ts REAL NOT NULL, event_type TEXT NOT NULL, detail_json TEXT)""",
    "CREATE INDEX paper_audit_session ON paper_events_audit(session_id, event_id)",
    """CREATE TABLE paper_snapshot_refs (
        session_id TEXT NOT NULL REFERENCES paper_sessions ON DELETE CASCADE,
        kind TEXT NOT NULL, snapshot_sha256 TEXT NOT NULL,
        PRIMARY KEY(session_id, kind, snapshot_sha256))""",
)
