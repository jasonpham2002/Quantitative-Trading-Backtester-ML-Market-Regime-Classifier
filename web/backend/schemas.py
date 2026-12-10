from __future__ import annotations

from typing import Any, Literal
from pydantic import BaseModel, Field


class BacktestConfigRequest(BaseModel):
    """Simple config dictionary passed from the UI into the Python backtester engine."""

    dataset_id: str = Field(default="SPY", min_length=1)
    strategy: Literal["MACrossover", "RSIMeanReversion", "MLHybridStrategy"] = "MACrossover"
    start_date: str | None = None
    end_date: str | None = None
    starting_capital: float = Field(default=100_000.0, gt=0)
    commission_pct: float = Field(default=0.0, ge=0.0, le=5.0)
    slippage_bps: float = Field(default=0.0, ge=0.0, le=500.0)
    params: dict[str, Any] = Field(default_factory=dict)
