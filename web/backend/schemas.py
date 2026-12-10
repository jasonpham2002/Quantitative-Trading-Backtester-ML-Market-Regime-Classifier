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
    strategy: Literal["MACrossover", "RSIMeanReversion", "MLHybridStrategy"] = "MACrossover"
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
    strategy: Literal["MACrossover", "RSIMeanReversion", "MLHybridStrategy"] = "MACrossover"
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
