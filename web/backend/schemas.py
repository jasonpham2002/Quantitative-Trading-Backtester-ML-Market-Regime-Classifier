from __future__ import annotations

import re
from typing import Any, Literal
from pydantic import BaseModel, Field, field_validator

_TICKER_RE = re.compile(r"^[A-Z0-9.\-^=]{1,20}$")


def _check_ticker(value: str) -> str:
    cleaned = str(value).strip().upper()
    if not cleaned:
        raise ValueError("Ticker symbol cannot be empty.")
    if not _TICKER_RE.fullmatch(cleaned):
        raise ValueError(
            f"Invalid ticker symbol '{value}'. Use a single symbol such as SPY, AAPL, or BRK-B."
        )
    return cleaned


class BacktestConfigRequest(BaseModel):
    """Simple config dictionary passed from the UI into the Python backtester engine."""

    dataset_id: str = Field(default="SPY")
    strategy: Literal["MACrossover", "RSIMeanReversion", "MLHybridStrategy", "PureMLStrategy"] = "MACrossover"
    start_date: str | None = None
    end_date: str | None = None
    starting_capital: float = Field(default=100_000.0, gt=0)
    commission_pct: float = Field(default=0.0, ge=0.0, le=5.0)
    slippage_bps: float = Field(default=0.0, ge=0.0, le=500.0)
    params: dict[str, Any] = Field(default_factory=dict)
    save_to_history: bool = True
    run_label: str | None = None

    @field_validator("dataset_id")
    @classmethod
    def validate_dataset_id(cls, value: str) -> str:
        return _check_ticker(value)


class SweepAxisSpec(BaseModel):
    name: str
    label: str | None = None
    type: Literal["integer", "number"] = "integer"
    min: float
    max: float
    steps: int = Field(default=6, ge=2, le=12)


class ParameterSweepRequest(BaseModel):
    dataset_id: str = Field(default="SPY")
    strategy: Literal["MACrossover", "RSIMeanReversion", "MLHybridStrategy", "PureMLStrategy"] = "MACrossover"
    start_date: str | None = None
    end_date: str | None = None
    starting_capital: float = Field(default=100_000.0, gt=0)
    commission_pct: float = Field(default=0.0, ge=0.0, le=5.0)
    slippage_bps: float = Field(default=0.0, ge=0.0, le=500.0)
    params: dict[str, Any] = Field(default_factory=dict)
    x_axis: SweepAxisSpec
    y_axis: SweepAxisSpec

    @field_validator("dataset_id")
    @classmethod
    def validate_dataset_id(cls, value: str) -> str:
        return _check_ticker(value)


class CompareRunsRequest(BaseModel):
    run_ids: list[str] = Field(min_length=2, max_length=4)


class UpdateRunLabelRequest(BaseModel):
    label: str = Field(min_length=1, max_length=120)


class WalkForwardRequest(BaseModel):
    dataset_id: str = Field(default="SPY")
    strategy: Literal["MACrossover", "RSIMeanReversion", "MLHybridStrategy", "PureMLStrategy"] = "MACrossover"
    start_date: str | None = None
    end_date: str | None = None
    starting_capital: float = Field(default=100_000.0, gt=0)
    commission_pct: float = Field(default=0.0, ge=0.0, le=5.0)
    slippage_bps: float = Field(default=0.0, ge=0.0, le=500.0)
    mode: Literal["rolling", "expanding"] = "rolling"
    n_folds: int = Field(default=5, ge=3, le=8)
    train_ratio: float = Field(default=0.55, ge=0.35, le=0.75)
    purge_gap: int = Field(default=5, ge=0, le=20)
    optimize_metric: Literal["sharpe_ratio", "total_return"] = "sharpe_ratio"
    params: dict[str, Any] = Field(default_factory=dict)

    @field_validator("dataset_id")
    @classmethod
    def validate_dataset_id(cls, value: str) -> str:
        return _check_ticker(value)


class MonteCarloRequest(BaseModel):
    method: Literal["trade_bootstrap", "trade_permutation", "daily_block_bootstrap"] = "trade_bootstrap"
    n_simulations: int = Field(default=2000, ge=500, le=10_000)
    block_size: int = Field(default=5, ge=2, le=30)
    seed: int = 42
    starting_capital: float = Field(default=100_000.0, gt=0)
    trade_returns: list[float] = Field(default_factory=list)
    daily_returns: list[float] = Field(default_factory=list)
    actual_equity: list[float] = Field(default_factory=list)
    label: str | None = None


class FrictionStressRequest(BaseModel):
    price_series: list[dict[str, Any]] = Field(min_length=5)
    starting_capital: float = Field(default=100_000.0, gt=0)
    max_bps: float = Field(default=100.0, ge=10.0, le=250.0)
    steps: int = Field(default=21, ge=5, le=31)
    label: str | None = None


class PortfolioBuildRequest(BaseModel):
    run_ids: list[str] = Field(min_length=2, max_length=6)
    weighting: Literal["equal", "inverse_vol", "custom"] = "equal"
    custom_weights: list[float] | None = None
    rebalance: Literal["none", "monthly", "quarterly", "daily"] = "monthly"
    alignment: Literal["intersection", "union"] = "intersection"
    starting_capital: float = Field(default=100_000.0, gt=0)
    label: str | None = None
