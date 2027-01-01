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
    resolve_and_validate_phase4_options,
    sync_phase4_options_into_config,
)
from tv_provider import UnsupportedIntervalError
from tv_symbols import InvalidSymbolError, validate_symbol_input

FiniteFloat = Annotated[float, Field(allow_inf_nan=False)]
_I64_MIN, _I64_MAX = -(1 << 63), (1 << 63) - 1
StoredInt = Annotated[int, Field(ge=_I64_MIN, le=_I64_MAX)]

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
        if not _I64_MIN <= obj <= _I64_MAX:
            raise ValueError(f"Integer outside signed 64-bit range at '{path}'.")
        return
    if isinstance(obj, dict):
        for k, v in obj.items():
            _assert_finite_nested(v, f"{path}.{k}")
        return
    if isinstance(obj, (list, tuple)):
        for idx, v in enumerate(obj):
            _assert_finite_nested(v, f"{path}[{idx}]")
        return


class _ExecutionOptions(BaseModel):
    execution_mode: Literal["same_bar_close_legacy", "next_bar_open"] = "same_bar_close_legacy"
    fractional_qty_allowed: bool = False
    qty_step: FiniteFloat = Field(default=1.0, gt=0)
    min_order_notional: FiniteFloat = Field(default=0.0, ge=0.0)
    fallback_half_spread_bps: FiniteFloat = Field(default=0.0, ge=0.0, le=500.0)

    @model_validator(mode="after")
    def validate_quantity_step(self):
        if not self.fractional_qty_allowed and not self.qty_step.is_integer():
            raise ValueError("A fractional qty_step requires fractional_qty_allowed")
        return self


class _DailyDataOptionsMixin(_ExecutionOptions):
    interval: str | None = Field(default=None)
    adjustment: Literal["dividends", "splits", "unadjusted", "none"] | None = None
    session_type: Literal["regular", "extended", "premarket", "postmarket", "pre_market", "post_market"] | None = None
    drop_incomplete_last_bar: bool = True
    allow_partial_history: bool = False
    force_refresh: bool = False
    cache_only: bool = False
    snapshot_sha256: str | None = None
    replay_manifest_id: str | None = None
    input_manifest_id: str | None = None
    expected_dataset_version: int | None = Field(default=None, ge=1, le=_I64_MAX)
    # Phase 4 ML leakage/quant controls
    feature_set: Literal["basic", "extended", "macro", "full_quant"] | None = None
    split_policy: Literal["purged_v2", "legacy_v1"] | None = "purged_v2"
    lookback_mode: Literal["bar_native", "trading_day_scaled", "calendar_time_scaled"] | None = "bar_native"
    prediction_horizon_bars: int | None = Field(default=5, ge=1, le=60)
    target_horizon: int | None = Field(default=None, ge=1, le=60)
    fundamental_lag_days: int | None = Field(default=None, ge=0, le=180)
    include_missing_flags: bool | None = False
    non_equity_fallback: Literal["macro", "fixed_width_imputed", "error"] | None = "macro"

    @field_validator("prediction_horizon_bars", "target_horizon", "fundamental_lag_days", "expected_dataset_version", mode="before")
    @classmethod
    def validate_strict_int_fields(cls, value: Any) -> Any:
        if value is None:
            return None
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(f"Expected a strict integer value, got {type(value).__name__}: {value!r}.")
        return value

    @field_validator("include_missing_flags", "cache_only", "force_refresh", "drop_incomplete_last_bar", "allow_partial_history", mode="before")
    @classmethod
    def validate_strict_bool_fields(cls, value: Any) -> Any:
        if value is None or isinstance(value, bool):
            return value
        raise ValueError(f"Expected a strict boolean value, got {type(value).__name__}: {value!r}.")

    @field_validator("interval")
    @classmethod
    def validate_interval(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _check_interval(value)

    @field_validator("adjustment")
    @classmethod
    def validate_adjustment(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _check_adjustment(value)

    @field_validator("session_type")
    @classmethod
    def validate_session_type(cls, value: str | None) -> str | None:
        if value is None:
            return None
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

    def _apply_unified_phase4(self, *, is_sweep: bool = False, is_wfa: bool = False) -> None:
        raw_top = {k: getattr(self, k) for k in self.__class__.model_fields}
        fields_set = set(self.model_fields_set)
        resolved = resolve_and_validate_phase4_options(
            raw_top,
            self.params,
            explicit_top_keys=fields_set,
            is_sweep=is_sweep,
            is_wfa=is_wfa,
        )
        effective_manifest_id = resolved.get("input_manifest_id")
        if effective_manifest_id is None:
            if "dataset_id" in fields_set and self.dataset_id is None:
                raise ValueError("dataset_id cannot be null unless input_manifest_id is specified.")
            if raw_top.get("dataset_id") is None:
                raw_top["dataset_id"] = "AMEX:SPY"
            if raw_top.get("interval") is None:
                raw_top["interval"] = "1D"
            if raw_top.get("adjustment") is None:
                raw_top["adjustment"] = "dividends"
            if raw_top.get("session_type") is None:
                raw_top["session_type"] = "regular"
        synced = sync_phase4_options_into_config(raw_top, resolved, is_sweep=is_sweep)
        if effective_manifest_id is None:
            object.__setattr__(self, "dataset_id", synced.get("dataset_id") or "AMEX:SPY")
            object.__setattr__(self, "interval", synced.get("interval") or "1D")
            object.__setattr__(self, "adjustment", synced.get("adjustment") or "dividends")
            object.__setattr__(self, "session_type", synced.get("session_type") or "regular")
        for key in (
            "feature_set",
            "split_policy",
            "lookback_mode",
            "prediction_horizon_bars",
            "target_horizon",
            "fundamental_lag_days",
            "include_missing_flags",
            "non_equity_fallback",
            "snapshot_sha256",
            "replay_manifest_id",
            "input_manifest_id",
            "expected_dataset_version",
            "cache_only",
            "force_refresh",
        ):
            object.__setattr__(self, key, synced.get(key))
        if is_sweep:
            object.__setattr__(self, "sweep_eval_split", synced.get("sweep_eval_split", "val_tune"))
        object.__setattr__(self, "params", synced["params"])

    @model_validator(mode="after")
    def validate_replay_conflicts(self) -> "_DailyDataOptionsMixin":
        if self.cache_only and self.force_refresh:
            raise ValueError("Cannot combine cache_only=True with force_refresh=True.")
        if (self.snapshot_sha256 or self.replay_manifest_id or self.input_manifest_id) and self.force_refresh:
            raise ValueError("Cannot combine explicit snapshot replay with force_refresh=True.")
        return self


class BacktestConfigRequest(_DailyDataOptionsMixin):
    """Config dictionary passed from the UI/API into the Python backtester engine."""

    dataset_id: str | None = Field(default=None)
    strategy: Literal["MACrossover", "RSIMeanReversion", "MLHybridStrategy", "PureMLStrategy"] = "MACrossover"
    start_date: str | None = None
    end_date: str | None = None
    starting_capital: FiniteFloat = Field(default=100_000.0, gt=0)
    commission_pct: FiniteFloat = Field(default=0.0, ge=0.0, le=5.0)
    slippage_bps: FiniteFloat = Field(default=0.0, ge=0.0, le=500.0)
    params: dict[str, Any] = Field(default_factory=dict)
    save_to_history: bool = True
    run_label: str | None = None

    @field_validator("dataset_id")
    @classmethod
    def validate_dataset_id(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _check_dataset_id(value)

    @field_validator("params")
    @classmethod
    def validate_params_finite(cls, value: dict[str, Any]) -> dict[str, Any]:
        _assert_finite_nested(value, "params")
        return value

    @model_validator(mode="after")
    def validate_unified_phase4_options(self) -> "BacktestConfigRequest":
        from engine import validate_strategy_params

        self._apply_unified_phase4(is_sweep=False, is_wfa=False)
        validate_strategy_params(self.strategy, self.params, kind="backtest")
        return self


class PaperSessionRequest(BacktestConfigRequest):
    canonical_symbol: str
    adjustment: Literal["splits", "dividends", "unadjusted", "none"] = "splits"
    label: str = Field(default="", max_length=120)
    auto_resume: bool = Field(default=False, strict=True)
    max_quote_age_secs: FiniteFloat = Field(default=5.0, gt=0, le=60)
    execution_mode: Literal["confirmed_close_live_quote"] = "confirmed_close_live_quote"

    @model_validator(mode="before")
    @classmethod
    def apply_crypto_sizing_defaults(cls, value):
        from tv_symbols import CRYPTO_EXCHANGES

        if isinstance(value, dict) and str(value.get("canonical_symbol", "")).strip().upper().partition(":")[0] in CRYPTO_EXCHANGES:
            value = dict(value)
            value.setdefault("fractional_qty_allowed", True)
            value.setdefault("qty_step", 1e-6 if value["fractional_qty_allowed"] else 1.0)
            value.setdefault("min_order_notional", 10.0)
        return value

    @model_validator(mode="after")
    def validate_paper_source(self):
        try:
            symbol = validate_symbol_input(self.canonical_symbol)
        except InvalidSymbolError as exc:
            raise ValueError("Invalid paper symbol") from exc
        if ":" not in symbol or symbol.startswith(("LEGACY:", LEGACY_CSV_PREFIX)):
            raise ValueError("Paper trading requires an exchange-qualified live symbol")
        if "dataset_id" in self.model_fields_set and self.dataset_id != symbol:
            raise ValueError("dataset_id must match canonical_symbol")
        if self.cache_only or self.snapshot_sha256 or self.input_manifest_id or self.replay_manifest_id:
            raise ValueError("Paper sessions require a live source")
        if self.split_policy != "purged_v2" or self.allow_partial_history or not self.drop_incomplete_last_bar:
            raise ValueError("Paper sessions require purged_v2 and complete warmup history")
        self.canonical_symbol = self.dataset_id = symbol
        return self


class SweepAxisSpec(BaseModel):
    name: str
    label: str | None = None
    type: Literal["integer", "number"] | None = None
    min: int | FiniteFloat
    max: int | FiniteFloat
    steps: int = Field(default=6, ge=2, le=12)

    @field_validator("min", "max", mode="before")
    @classmethod
    def validate_strict_bound(cls, value: Any) -> Any:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"Sweep axis bound must be a finite number, got {type(value).__name__}: {value!r}.")
        if isinstance(value, int) and not _I64_MIN <= value <= _I64_MAX:
            raise ValueError("Sweep axis bound outside signed 64-bit range.")
        return value

    @field_validator("steps", mode="before")
    @classmethod
    def validate_strict_steps(cls, value: Any) -> Any:
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(f"Sweep axis steps must be a strict integer, got {type(value).__name__}: {value!r}.")
        return value


class ParameterSweepRequest(_DailyDataOptionsMixin):
    dataset_id: str | None = Field(default=None)
    strategy: Literal["MACrossover", "RSIMeanReversion", "MLHybridStrategy", "PureMLStrategy"] = "MACrossover"
    start_date: str | None = None
    end_date: str | None = None
    starting_capital: FiniteFloat = Field(default=100_000.0, gt=0)
    commission_pct: FiniteFloat = Field(default=0.0, ge=0.0, le=5.0)
    slippage_bps: FiniteFloat = Field(default=0.0, ge=0.0, le=500.0)
    params: dict[str, Any] = Field(default_factory=dict)
    x_axis: SweepAxisSpec
    y_axis: SweepAxisSpec
    sweep_eval_split: Literal["val_tune", "test"] = "val_tune"

    @field_validator("dataset_id")
    @classmethod
    def validate_dataset_id(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _check_dataset_id(value)

    @field_validator("params")
    @classmethod
    def validate_params_finite(cls, value: dict[str, Any]) -> dict[str, Any]:
        _assert_finite_nested(value, "params")
        return value

    @model_validator(mode="after")
    def validate_unified_phase4_options(self) -> "ParameterSweepRequest":
        from engine import validate_strategy_params
        from sweep import resolve_sweep_axis_type, validate_sweep_axes

        self._apply_unified_phase4(is_sweep=True, is_wfa=False)
        validate_sweep_axes(self.strategy, self.x_axis.model_dump(), self.y_axis.model_dump(), self.params)
        if self.x_axis.type is None:
            self.x_axis.type = resolve_sweep_axis_type(self.x_axis.name, None)
        if self.y_axis.type is None:
            self.y_axis.type = resolve_sweep_axis_type(self.y_axis.name, None)
        validate_strategy_params(
            self.strategy,
            self.params,
            kind="sweep",
            swept_axes=(self.x_axis.name, self.y_axis.name),
            sweep_eval_split=self.sweep_eval_split,
        )
        return self


class CompareRunsRequest(BaseModel):
    run_ids: list[str] = Field(min_length=2, max_length=4)


class UpdateRunLabelRequest(BaseModel):
    label: str = Field(min_length=1, max_length=120)


class WalkForwardRequest(_DailyDataOptionsMixin):
    dataset_id: str | None = Field(default=None)
    strategy: Literal["MACrossover", "RSIMeanReversion", "MLHybridStrategy", "PureMLStrategy"] = "MACrossover"
    start_date: str | None = None
    end_date: str | None = None
    starting_capital: FiniteFloat = Field(default=100_000.0, gt=0)
    commission_pct: FiniteFloat = Field(default=0.0, ge=0.0, le=5.0)
    slippage_bps: FiniteFloat = Field(default=0.0, ge=0.0, le=500.0)
    mode: Literal["rolling", "expanding"] = "rolling"
    n_folds: int = Field(default=5, ge=3, le=8)
    train_ratio: FiniteFloat = Field(default=0.55, ge=0.35, le=0.75)
    purge_gap: int = Field(default=5, ge=0, le=60)
    optimize_metric: Literal["sharpe_ratio", "total_return"] = "sharpe_ratio"
    params: dict[str, Any] = Field(default_factory=dict)

    @field_validator("dataset_id")
    @classmethod
    def validate_dataset_id(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _check_dataset_id(value)

    @field_validator("params")
    @classmethod
    def validate_params_finite(cls, value: dict[str, Any]) -> dict[str, Any]:
        _assert_finite_nested(value, "params")
        return value

    @field_validator("purge_gap", mode="before")
    @classmethod
    def validate_strict_purge_gap(cls, value: Any) -> Any:
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(f"purge_gap must be a strict integer, got {type(value).__name__}: {value!r}.")
        return value

    @model_validator(mode="after")
    def validate_ml_purge_gap(self) -> "WalkForwardRequest":
        from engine import validate_strategy_params

        self._apply_unified_phase4(is_sweep=False, is_wfa=True)
        validate_strategy_params(self.strategy, self.params, kind="wfa")
        return self


class _StressTiming(_ExecutionOptions):
    interval: str = "1D"
    annualization_factor: FiniteFloat | None = Field(default=None, gt=0)
    annualization_basis: str | None = None

    @field_validator("interval")
    @classmethod
    def validate_interval(cls, value: str | None) -> str | None:
        if value is None:
            return None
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
    seed: int = Field(default=42, ge=0, le=_I64_MAX)
    starting_capital: FiniteFloat = Field(default=100_000.0, gt=0)
    trade_returns: list[FiniteFloat] = Field(default_factory=list)
    daily_returns: list[FiniteFloat] = Field(default_factory=list)
    bar_returns: list[FiniteFloat] | None = None
    actual_equity: list[FiniteFloat] = Field(default_factory=list)
    label: str | None = None


class FrictionPricePoint(BaseModel):
    date: str
    timestamp: StoredInt | None = None
    exchange_date: str | None = None
    open: FiniteFloat | None = None
    close: FiniteFloat
    signal: StoredInt = 0


class FrictionStressRequest(_StressTiming):
    price_series: list[FrictionPricePoint] = Field(min_length=5)
    starting_capital: FiniteFloat = Field(default=100_000.0, gt=0)
    max_bps: FiniteFloat = Field(default=100.0, ge=10.0, le=250.0)
    steps: int = Field(default=21, ge=5, le=31)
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


class LiveWsCommand(BaseModel):
    """Inbound command frame accepted on ``WS /api/live/ws`` (Phase 5)."""

    action: Literal[
        "subscribe_quotes",
        "unsubscribe_quotes",
        "subscribe_bars",
        "unsubscribe_bars",
        "subscribe_paper",
        "unsubscribe_paper",
        "ping",
    ]
    symbols: list[str] | None = Field(default=None, max_length=20)
    symbol: str | None = None
    interval: str | None = None
    session_type: Literal["regular", "extended", "premarket", "postmarket", "pre_market", "post_market"] | None = None
    session_id: str | None = None

    @field_validator("symbols")
    @classmethod
    def validate_symbols_list(cls, value: list[str] | None) -> list[str] | None:
        if value is None:
            return None
        out: list[str] = []
        for raw in value:
            if not isinstance(raw, str):
                raise ValueError("Symbol entries must be strings.")
            out.append(validate_symbol_input(raw))
        return out

    @field_validator("symbol")
    @classmethod
    def validate_single_symbol(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return validate_symbol_input(value)

    @field_validator("interval")
    @classmethod
    def validate_live_interval(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _check_interval(value)

    @field_validator("session_type")
    @classmethod
    def validate_live_session(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _check_session(value)


class LiveQuoteEvent(BaseModel):
    type: Literal["quote"] = "quote"
    symbol: str
    timestamp: StoredInt
    date: str
    received_at_utc: str
    timestamp_trusted: bool = False
    market_activity: bool = False
    price: FiniteFloat = Field(gt=0)
    volume: FiniteFloat | None = Field(default=None, ge=0)
    bid: FiniteFloat | None = Field(default=None, gt=0)
    ask: FiniteFloat | None = Field(default=None, gt=0)
    change: FiniteFloat | None = None
    change_percent: FiniteFloat | None = None
    is_stale: bool = False
    feed_delay_sec: StoredInt | None = None
    data_server: str | None = None


class LiveBarEvent(BaseModel):
    type: Literal["bar"] = "bar"
    symbol: str
    interval: str
    session_type: str
    live_transport: Literal["ws_stream", "poll_historical"]
    event_kind: Literal["bootstrap", "forming", "finalized", "late_correction"]
    is_finalized: bool
    confirmation_tier: str | None = None
    date: str
    timestamp: StoredInt
    exchange_date: str
    open: FiniteFloat = Field(gt=0)
    high: FiniteFloat = Field(gt=0)
    low: FiniteFloat = Field(gt=0)
    close: FiniteFloat = Field(gt=0)
    volume: FiniteFloat | None = Field(default=None, ge=0)
    feed_delay_sec: StoredInt | None = None
    data_server: str | None = None
