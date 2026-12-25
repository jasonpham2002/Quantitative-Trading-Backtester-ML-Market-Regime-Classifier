from __future__ import annotations

import math
import re
from typing import Annotated, Any, Literal

from pydantic import BaseModel, Field, field_validator, model_validator

from pipeline import (
    LEGACY_CSV_PREFIX,
    LEGACY_SPY_ID,
    normalize_phase2_adjustment,
    normalize_phase2_session,
    normalize_supported_interval,
)
from tv_provider import UnsupportedIntervalError
from tv_symbols import InvalidSymbolError, validate_symbol_input

FiniteFloat = Annotated[float, Field(allow_inf_nan=False)]

_LEGACY_STEM_RE = re.compile(r"^[A-Z0-9._-]{1,20}$")
_SHA64_RE = re.compile(r"\A[0-9a-f]{64}\Z", re.ASCII)


def _check_dataset_id(value: str) -> str:
    if not isinstance(value, str):
        raise ValueError("dataset_id must be a string.")
    cleaned = value.strip().upper()
    if not cleaned:
        raise ValueError("Ticker symbol cannot be empty.")
    if cleaned == LEGACY_SPY_ID:
        return LEGACY_SPY_ID
    if cleaned.startswith(LEGACY_CSV_PREFIX):
        stem = cleaned[len(LEGACY_CSV_PREFIX):]
        if not stem or ".." in stem or "/" in stem or "\\" in stem or not _LEGACY_STEM_RE.fullmatch(stem):
            raise ValueError(f"Invalid legacy CSV dataset ID '{value}'.")
        return f"{LEGACY_CSV_PREFIX}{stem}"
    try:
        return validate_symbol_input(cleaned)
    except InvalidSymbolError as exc:
        raise ValueError(f"Invalid ticker symbol '{value}': {exc}") from exc


def _check_optional_sha64(value: str | None, field_name: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or not _SHA64_RE.fullmatch(value):
        raise ValueError(f"{field_name} must be an exact 64-character lowercase hex SHA-256 string.")
    return value


def _check_interval(value: str) -> str:
    try:
        return normalize_supported_interval(value)
    except UnsupportedIntervalError as exc:
        raise ValueError(str(exc)) from exc


def _check_adjustment(value: str) -> str:
    canon = normalize_phase2_adjustment(value)
    return "unadjusted" if canon == "none" else canon


def _check_session(value: str) -> str:
    return normalize_phase2_session(value)


def _assert_finite_nested(obj: Any, path: str = "value") -> None:
    if isinstance(obj, bool) or obj is None or isinstance(obj, str):
        return
    if isinstance(obj, float):
        if not math.isfinite(obj):
            raise ValueError(f"Non-finite floating-point value ({obj!r}) is not allowed at '{path}'.")
        return
    if isinstance(obj, int):
        return
    if isinstance(obj, dict):
        for k, v in obj.items():
            _assert_finite_nested(v, f"{path}.{k}")
        return
    if isinstance(obj, (list, tuple)):
        for idx, v in enumerate(obj):
            _assert_finite_nested(v, f"{path}[{idx}]")
        return


class _DailyDataOptionsMixin(BaseModel):
    interval: str = Field(default="1D")
    adjustment: Literal["dividends", "splits", "unadjusted", "none"] = "dividends"
    session_type: Literal["regular", "extended", "premarket", "postmarket", "pre_market", "post_market"] = "regular"
    drop_incomplete_last_bar: bool = True
    allow_partial_history: bool = False
    force_refresh: bool = False
    cache_only: bool = False
    snapshot_sha256: str | None = None
    replay_manifest_id: str | None = None
    input_manifest_id: str | None = None
    expected_dataset_version: int | None = Field(default=None, ge=1)
    # Phase 4 ML leakage/quant controls
    split_policy: Literal["purged_v2", "legacy_v1"] = "purged_v2"
    lookback_mode: Literal["bar_native", "trading_day_scaled", "calendar_time_scaled"] = "bar_native"
    prediction_horizon_bars: int = Field(default=5, ge=1, le=60)
    fundamental_lag_days: int = Field(default=45, ge=0, le=180)
    include_missing_flags: bool = False
    non_equity_fallback: Literal["macro", "fixed_width_imputed", "error"] = "macro"

    @field_validator("interval")
    @classmethod
    def validate_interval(cls, value: str) -> str:
        return _check_interval(value)

    @field_validator("adjustment")
    @classmethod
    def validate_adjustment(cls, value: str) -> str:
        return _check_adjustment(value)

    @field_validator("session_type")
    @classmethod
    def validate_session_type(cls, value: str) -> str:
        return _check_session(value)

    @field_validator("snapshot_sha256")
    @classmethod
    def validate_snapshot_sha256(cls, value: str | None) -> str | None:
        return _check_optional_sha64(value, "snapshot_sha256")

    @field_validator("replay_manifest_id")
    @classmethod
    def validate_replay_manifest_id(cls, value: str | None) -> str | None:
        return _check_optional_sha64(value, "replay_manifest_id")

    @field_validator("input_manifest_id")
    @classmethod
    def validate_input_manifest_id(cls, value: str | None) -> str | None:
        return _check_optional_sha64(value, "input_manifest_id")

    @model_validator(mode="after")
    def validate_replay_conflicts(self) -> "_DailyDataOptionsMixin":
        if self.cache_only and self.force_refresh:
            raise ValueError("Cannot combine cache_only=True with force_refresh=True.")
        if (self.snapshot_sha256 or self.replay_manifest_id or self.input_manifest_id) and self.force_refresh:
            raise ValueError("Cannot combine explicit snapshot replay with force_refresh=True.")
        return self


class BacktestConfigRequest(_DailyDataOptionsMixin):
    """Config dictionary passed from the UI/API into the Python backtester engine."""

    dataset_id: str = Field(default="AMEX:SPY")
    strategy: Literal["MACrossover", "RSIMeanReversion", "MLHybridStrategy", "PureMLStrategy"] = "MACrossover"
    start_date: str | None = None
    end_date: str | None = None
    starting_capital: FiniteFloat = Field(default=100_000.0, gt=0)
    commission_pct: FiniteFloat = Field(default=0.0, ge=0.0, le=5.0)
    slippage_bps: FiniteFloat = Field(default=0.0, ge=0.0, le=500.0)
    execution_mode: Literal["same_bar_close_legacy", "next_bar_open"] = "same_bar_close_legacy"
    fractional_qty_allowed: bool = False
    qty_step: FiniteFloat = Field(default=1.0, gt=0)
    min_order_notional: FiniteFloat = Field(default=0.0, ge=0.0)
    fallback_half_spread_bps: FiniteFloat = Field(default=0.0, ge=0.0, le=500.0)
    params: dict[str, Any] = Field(default_factory=dict)
    save_to_history: bool = True
    run_label: str | None = None

    @field_validator("dataset_id")
    @classmethod
    def validate_dataset_id(cls, value: str) -> str:
        return _check_dataset_id(value)

    @field_validator("params")
    @classmethod
    def validate_params_finite(cls, value: dict[str, Any]) -> dict[str, Any]:
        _assert_finite_nested(value, "params")
        return value


class SweepAxisSpec(BaseModel):
    name: str
    label: str | None = None
    type: Literal["integer", "number"] = "integer"
    min: FiniteFloat
    max: FiniteFloat
    steps: int = Field(default=6, ge=2, le=12)


class ParameterSweepRequest(_DailyDataOptionsMixin):
    dataset_id: str = Field(default="AMEX:SPY")
    strategy: Literal["MACrossover", "RSIMeanReversion", "MLHybridStrategy", "PureMLStrategy"] = "MACrossover"
    start_date: str | None = None
    end_date: str | None = None
    starting_capital: FiniteFloat = Field(default=100_000.0, gt=0)
    commission_pct: FiniteFloat = Field(default=0.0, ge=0.0, le=5.0)
    slippage_bps: FiniteFloat = Field(default=0.0, ge=0.0, le=500.0)
    execution_mode: Literal["same_bar_close_legacy", "next_bar_open"] = "same_bar_close_legacy"
    params: dict[str, Any] = Field(default_factory=dict)
    x_axis: SweepAxisSpec
    y_axis: SweepAxisSpec
    sweep_eval_split: Literal["val_tune", "test"] = "val_tune"

    @field_validator("dataset_id")
    @classmethod
    def validate_dataset_id(cls, value: str) -> str:
        return _check_dataset_id(value)

    @field_validator("params")
    @classmethod
    def validate_params_finite(cls, value: dict[str, Any]) -> dict[str, Any]:
        _assert_finite_nested(value, "params")
        return value


class CompareRunsRequest(BaseModel):
    run_ids: list[str] = Field(min_length=2, max_length=4)


class UpdateRunLabelRequest(BaseModel):
    label: str = Field(min_length=1, max_length=120)


class WalkForwardRequest(_DailyDataOptionsMixin):
    dataset_id: str = Field(default="AMEX:SPY")
    strategy: Literal["MACrossover", "RSIMeanReversion", "MLHybridStrategy", "PureMLStrategy"] = "MACrossover"
    start_date: str | None = None
    end_date: str | None = None
    starting_capital: FiniteFloat = Field(default=100_000.0, gt=0)
    commission_pct: FiniteFloat = Field(default=0.0, ge=0.0, le=5.0)
    slippage_bps: FiniteFloat = Field(default=0.0, ge=0.0, le=500.0)
    execution_mode: Literal["same_bar_close_legacy", "next_bar_open"] = "same_bar_close_legacy"
    mode: Literal["rolling", "expanding"] = "rolling"
    n_folds: int = Field(default=5, ge=3, le=8)
    train_ratio: FiniteFloat = Field(default=0.55, ge=0.35, le=0.75)
    purge_gap: int = Field(default=5, ge=0, le=50)
    optimize_metric: Literal["sharpe_ratio", "total_return"] = "sharpe_ratio"
    params: dict[str, Any] = Field(default_factory=dict)

    @field_validator("dataset_id")
    @classmethod
    def validate_dataset_id(cls, value: str) -> str:
        return _check_dataset_id(value)

    @field_validator("params")
    @classmethod
    def validate_params_finite(cls, value: dict[str, Any]) -> dict[str, Any]:
        _assert_finite_nested(value, "params")
        return value

    @model_validator(mode="after")
    def validate_ml_purge_gap(self) -> "WalkForwardRequest":
        if self.strategy in {"MLHybridStrategy", "PureMLStrategy"}:
            horizon = int(self.params.get("prediction_horizon_bars", self.params.get("target_horizon", self.prediction_horizon_bars)))
            if self.purge_gap < horizon:
                raise ValueError(
                    f"ML Walk-Forward purge_gap ({self.purge_gap} bars) must be >= target_horizon ({horizon} bars)."
                )
        return self


class _StressTiming(BaseModel):
    interval: str = "1D"
    annualization_factor: FiniteFloat | None = Field(default=None, gt=0)
    annualization_basis: str | None = None

    @field_validator("interval")
    @classmethod
    def validate_interval(cls, value: str) -> str:
        return _check_interval(value)

    @model_validator(mode="after")
    def require_interval_factor(self):
        if self.interval != "1D" and self.annualization_factor is None:
            raise ValueError("Non-daily stress tests require the source run's annualization_factor.")
        return self


class MonteCarloRequest(_StressTiming):
    method: Literal["trade_bootstrap", "trade_permutation", "bar_block_bootstrap", "daily_block_bootstrap"] = "bar_block_bootstrap"
    n_simulations: int = Field(default=2000, ge=500, le=10_000)
    block_size: int = Field(default=5, ge=2, le=30)
    seed: int = 42
    starting_capital: FiniteFloat = Field(default=100_000.0, gt=0)
    trade_returns: list[FiniteFloat] = Field(default_factory=list)
    daily_returns: list[FiniteFloat] = Field(default_factory=list)
    bar_returns: list[FiniteFloat] | None = None
    actual_equity: list[FiniteFloat] = Field(default_factory=list)
    label: str | None = None


class FrictionPricePoint(BaseModel):
    date: str
    timestamp: int | None = None
    exchange_date: str | None = None
    open: FiniteFloat | None = None
    close: FiniteFloat
    signal: int = 0


class FrictionStressRequest(_StressTiming):
    price_series: list[FrictionPricePoint] = Field(min_length=5)
    starting_capital: FiniteFloat = Field(default=100_000.0, gt=0)
    max_bps: FiniteFloat = Field(default=100.0, ge=10.0, le=250.0)
    steps: int = Field(default=21, ge=5, le=31)
    execution_mode: Literal["same_bar_close_legacy", "next_bar_open"] = "same_bar_close_legacy"
    fractional_qty_allowed: bool = False
    qty_step: FiniteFloat = Field(default=1.0, gt=0)
    min_order_notional: FiniteFloat = Field(default=0.0, ge=0.0)
    fallback_half_spread_bps: FiniteFloat = Field(default=0.0, ge=0.0, le=500.0)
    label: str | None = None

    @model_validator(mode="after")
    def validate_next_bar_open_bars(self) -> "FrictionStressRequest":
        if self.execution_mode == "next_bar_open":
            for i, pt in enumerate(self.price_series):
                if pt.open is None or pt.open <= 0:
                    raise ValueError(
                        f"execution_mode='next_bar_open' requires positive finite 'open' on every bar (invalid at bar {i})."
                    )
        return self


class PortfolioBuildRequest(BaseModel):
    run_ids: list[str] = Field(min_length=2, max_length=6)
    weighting: Literal["equal", "inverse_vol", "custom"] = "equal"
    custom_weights: list[FiniteFloat] | None = None
    rebalance: Literal["none", "monthly", "quarterly", "daily"] = "monthly"
    alignment: Literal["intersection", "union"] = "intersection"
    calendar_reconciliation: Literal["daily_resample", "exact_timestamp_intersection"] = "daily_resample"
    starting_capital: FiniteFloat = Field(default=100_000.0, gt=0)
    label: str | None = None

    @field_validator("run_ids")
    @classmethod
    def validate_unique_run_ids(cls, value: list[str]) -> list[str]:
        cleaned = [str(r).strip() for r in value]
        if any(not r for r in cleaned):
            raise ValueError("Portfolio run_ids cannot contain empty entries.")
        if len(set(cleaned)) != len(cleaned):
            raise ValueError("Duplicate run_ids are not allowed in a portfolio build request.")
        return cleaned
