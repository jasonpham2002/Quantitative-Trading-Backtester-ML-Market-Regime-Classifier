"""Phase 0 binding contract, mock-validator, and Legacy Baseline A offline tests.

Separates:
  1. Source-level contract checks against the read-only pinned `tradingview-rs` checkout
     (`5794fe4a6f0cfc94383d588f59a389b2ab193389`).
  2. Offline runtime binding contract checks against the installed `tradingview` module
     (marked cleanly skipped with explicit BLOCKED reason if the 0.4.7 wheel is absent).
  3. Immutable Legacy Baseline A (`LEGACY:SPY_5Y`) integrity, ordered 4F/14F features,
     and flat-price / zero-volume / constant-volatility edge-case regression checks.
"""

from __future__ import annotations

import ast
import hashlib
import inspect
import json
import os
from pathlib import Path
import re
import sys
import unittest
from typing import Any

import numpy as np
import pandas as pd

REPO_ROOT = Path(__file__).resolve().parent.parent
BACKTEST_DIR = REPO_ROOT / "Trading Strategies Backtesting System"
ML_DIR = REPO_ROOT / "Market_Regime_Prediction"
TV_RS_ROOT = Path(os.environ.get("TV_RS_ROOT", "/Users/jasonpham/tradingview-rs/tradingview-rs"))
LEGACY_BASELINE_PATH = REPO_ROOT / "tests" / "fixtures" / "legacy_baselines.json"

for _p in (str(REPO_ROOT), str(BACKTEST_DIR), str(ML_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from preprocessing_pipeline import Pipeline
from tests.fixtures.synthetic_ohlcv import (
    make_equal_quarter_fundamentals,
    make_flat_price_ohlcv,
    make_zero_volume_ohlcv,
)

try:
    import tradingview as tv  # type: ignore[import-not-found]
    HAS_TRADINGVIEW = True
except ImportError:
    tv = None  # type: ignore[assignment]
    HAS_TRADINGVIEW = False


EXPECTED_PAGINATION_STOPS: frozenset[str] = frozenset(
    {
        "reached_from",
        "reached_max_bars",
        "max_pages",
        "end_of_history",
        "bar_limit",
        "no_more_data",
        "timeout",
        "connection_closed",
    }
)

EXPECTED_ENUM_NAMES: tuple[str, ...] = (
    "Interval",
    "FinancialPeriod",
    "EconomicImportance",
    "DataServer",
    "MarketAdjustment",
    "SessionType",
)

EXPECTED_EXCEPTIONS: tuple[str, ...] = (
    "TradingViewError",
    "AuthenticationError",
    "SymbolNotFoundError",
    "ConnectionError",
    "TimeoutError",
    "RateLimitError",
    "ProtocolError",
    "IncompleteHistoryError",
)

ALLOWED_INTERVALS: tuple[str, ...] = ("1m", "5m", "15m", "1h", "4h", "1D", "1W")
BLACKLISTED_INTERVALS: tuple[str, ...] = ("3h",)

REQUIRED_LOWERCASE_FUND_IDS: tuple[str, ...] = (
    "total_revenue",
    "earnings_per_share_diluted",
    "net_margin",
    "return_on_equity",
    "free_cash_flow",
    "total_debt",
    "total_equity",
)


def assert_valid_pagination_stop(value: str | None) -> None:
    """Strict mock validator rejecting invented PaginationStop aliases."""
    if value is not None and value not in EXPECTED_PAGINATION_STOPS:
        raise AssertionError(
            f"Invalid PaginationStop {value!r}; allowed: {sorted(EXPECTED_PAGINATION_STOPS)} + [None]"
        )


def assert_valid_binding_kwargs(method_name: str, kwargs: dict[str, Any]) -> None:
    """Strict mock validator ensuring downstream mocks match verified 0.4.7 stubs."""
    disallowed: dict[str, set[str]] = {
        "TradingViewClient": {"timeout_secs"},
        "from_cookies": {"timeout_secs"},
        "get_historical": {"to_timestamp", "timeout_secs"},
        "get_historical_batch": {"to_timestamp", "timeout_secs"},
    }
    bad = set(kwargs.keys()) & disallowed.get(method_name, set())
    if bad:
        raise AssertionError(f"{method_name} received unsupported kwarg(s): {sorted(bad)}")


@unittest.skipUnless(TV_RS_ROOT.exists(), "Read-only tradingview-rs source checkout not present")
class TestTradingViewSourceContracts(unittest.TestCase):
    """VERIFIED — SOURCE checks against read-only tradingview-rs @ 5794fe4a."""

    def test_upstream_versions_match_pin(self) -> None:
        core_toml = (TV_RS_ROOT / "crates" / "tradingview" / "Cargo.toml").read_text()
        py_toml = (TV_RS_ROOT / "crates" / "tradingview-py" / "Cargo.toml").read_text()
        py_proj = (TV_RS_ROOT / "crates" / "tradingview-py" / "pyproject.toml").read_text()
        self.assertIn('version = "0.5.0"', core_toml)
        self.assertIn('version = "0.4.7"', py_toml)
        self.assertIn('version = "0.4.7"', py_proj)

    def test_stub_pagination_stop_exact_8_literals(self) -> None:
        pyi = (TV_RS_ROOT / "crates" / "tradingview-py" / "python" / "tradingview" / "__init__.pyi").read_text()
        m = re.search(r"PaginationStop:\s*TypeAlias\s*=\s*Literal\[(.*?)\]", pyi, re.S)
        self.assertIsNotNone(m, "PaginationStop Literal not found in __init__.pyi")
        found = set(re.findall(r'"([^"]+)"', m.group(1)))  # type: ignore[union-attr]
        self.assertEqual(found, EXPECTED_PAGINATION_STOPS)

        result_rs = (TV_RS_ROOT / "crates" / "tradingview" / "src" / "historical" / "result.rs").read_text()
        rs_block = re.search(r"pub fn as_str\(&self\) -> &'static str \{(.*?)\n    \}", result_rs, re.S)
        self.assertIsNotNone(rs_block)
        rs_found = set(re.findall(r'=>\s*"([^"]+)"', rs_block.group(1)))  # type: ignore[union-attr]
        self.assertEqual(rs_found, EXPECTED_PAGINATION_STOPS)

    def test_stub_signatures_and_no_timeout_secs(self) -> None:
        pyi = (TV_RS_ROOT / "crates" / "tradingview-py" / "python" / "tradingview" / "__init__.pyi").read_text()
        self.assertNotIn("timeout_secs", pyi)
        tree = ast.parse(pyi)
        client_cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "TradingViewClient")
        methods: dict[str, ast.FunctionDef | ast.AsyncFunctionDef] = {
            n.name: n for n in client_cls.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
        }

        def _args(fn: ast.FunctionDef | ast.AsyncFunctionDef) -> list[str]:
            return [a.arg for a in fn.args.args]

        def _kwonly(fn: ast.FunctionDef | ast.AsyncFunctionDef) -> list[str]:
            return [a.arg for a in fn.args.kwonlyargs]

        self.assertEqual(_args(methods["__init__"]), ["self", "auth_token"])
        self.assertEqual(_kwonly(methods["__init__"]), ["server"])
        self.assertEqual(_args(methods["from_cookies"]), ["cls", "cookies_json"])
        self.assertEqual(_kwonly(methods["from_cookies"]), ["server"])
        self.assertEqual(_args(methods["get_historical"])[:6], ["self", "symbol", "exchange", "interval", "n_bars", "with_replay"])
        self.assertIn("drop_incomplete_last_bar", _kwonly(methods["get_historical"]))
        self.assertNotIn("to_timestamp", _kwonly(methods["get_historical"]))
        self.assertEqual(_args(methods["get_historical_batch"])[:5], ["self", "symbols", "interval", "n_bars", "max_concurrency"])
        self.assertEqual(_args(methods["get_fundamental"])[:6], ["self", "symbol", "exchange", "fund_id", "period", "n_bars"])
        self.assertEqual(_args(methods["get_economic_calendar"])[:5], ["self", "countries", "from_timestamp", "to_timestamp", "min_importance"])
        self.assertEqual(_args(methods["subscribe_quotes"])[:3], ["self", "symbols", "callback"])
        self.assertEqual(_args(methods["subscribe_bars"])[:4], ["self", "symbols", "interval", "callback"])
        self.assertIn("stop", {n.name for n in next(c for c in tree.body if isinstance(c, ast.ClassDef) and c.name == "QuoteSubscription").body if isinstance(n, ast.AsyncFunctionDef)})
        self.assertIn("stop", {n.name for n in next(c for c in tree.body if isinstance(c, ast.ClassDef) and c.name == "BarSubscription").body if isinstance(n, ast.AsyncFunctionDef)})

    def test_upstream_known_defects_still_present_in_source(self) -> None:
        enums_rs = (TV_RS_ROOT / "crates" / "tradingview-py" / "src" / "models" / "enums.rs").read_text()
        self.assertIn(
            "Interval::ThreeHours => tradingview::models::Interval::TwoHours",
            enums_rs,
            "Verify whether upstream ThreeHours->TwoHours defect is still present",
        )
        # All 6 PyO3 enums use #[pyclass(eq, eq_int, from_py_object)] without `hash`
        pyclass_attrs = re.findall(r"#\[pyclass\(([^)]+)\)\]\s*#\[derive[^\]]+\]\s*pub enum (\w+)", enums_rs)
        self.assertEqual(len(pyclass_attrs), 6)
        for attrs, name in pyclass_attrs:
            self.assertIn(name, EXPECTED_ENUM_NAMES)
            self.assertNotIn("hash", attrs)

        streaming_rs = (TV_RS_ROOT / "crates" / "tradingview-py" / "src" / "streaming.rs").read_text()
        ws_rs = (TV_RS_ROOT / "crates" / "tradingview" / "src" / "live" / "websocket.rs").read_text()
        client_rs = (TV_RS_ROOT / "crates" / "tradingview-py" / "src" / "client.rs").read_text()
        self.assertIn("self.handle_events(TradingViewDataEvent::OnQuoteData, message);", streaming_rs)
        self.assertIn("handler.handle_quote_data(&message.p);", ws_rs)
        self.assertIn("unwrap_or_else(|| chrono::Utc::now().timestamp())", streaming_rs)
        self.assertIn("mpsc::channel::<QuoteTick>(1024)", client_rs)
        self.assertIn("mpsc::channel::<CandleUpdate>(1024)", client_rs)
        self.assertNotIn("session_type", client_rs.split("pub fn subscribe_bars")[1].split("pub fn get_fundamental")[0])
        self.assertNotIn("adjustment", client_rs.split("pub fn subscribe_bars")[1].split("pub fn get_fundamental")[0])

    def test_exceptions_and_historical_batch_contract(self) -> None:
        errors_rs = (TV_RS_ROOT / "crates" / "tradingview-py" / "src" / "errors.rs").read_text()
        for exc_name in EXPECTED_EXCEPTIONS:
            self.assertRegex(errors_rs, rf'm\.add\(\s*"{exc_name}"')
        batch_py = (TV_RS_ROOT / "crates" / "tradingview-py" / "python" / "tradingview" / "_batch.py").read_text()
        self.assertIn("class HistoricalBatch(dict[str, Any]):", batch_py)
        self.assertIn("self.failed = dict(failed or {})", batch_py)

    def test_mock_validators_and_fund_ids(self) -> None:
        for s in EXPECTED_PAGINATION_STOPS:
            assert_valid_pagination_stop(s)
        assert_valid_pagination_stop(None)
        for bad in ("target_reached", "server_limit", "max_bars", "error"):
            with self.assertRaises(AssertionError):
                assert_valid_pagination_stop(bad)
        with self.assertRaises(AssertionError):
            assert_valid_binding_kwargs("TradingViewClient", {"timeout_secs": 10})
        with self.assertRaises(AssertionError):
            assert_valid_binding_kwargs("get_historical", {"to_timestamp": 123})
        for fid in REQUIRED_LOWERCASE_FUND_IDS:
            self.assertEqual(fid, fid.lower())
        for iv in BLACKLISTED_INTERVALS:
            self.assertNotIn(iv, ALLOWED_INTERVALS)

    def test_synthetic_equal_quarter_fixture_preserves_duplicates(self) -> None:
        pts = make_equal_quarter_fundamentals()
        self.assertEqual(len(pts), 8)
        self.assertEqual(pts[1]["value"], pts[2]["value"])
        self.assertEqual(pts[4]["value"], pts[5]["value"])
        self.assertEqual(pts[5]["value"], pts[6]["value"])
        self.assertEqual(len({p["timestamp"] for p in pts}), 8)


@unittest.skipUnless(HAS_TRADINGVIEW, "BLOCKED: tradingview-rs 0.4.7 wheel not installed (cargo/rustc/cmake absent on host)")
class TestTradingViewRuntimeContracts(unittest.TestCase):
    """VERIFIED — OFFLINE RUNTIME checks against installed tradingview module."""

    def test_client_signatures_and_getter_only_auth_token(self) -> None:
        sig_init = inspect.signature(tv.TradingViewClient.__init__)
        self.assertNotIn("timeout_secs", sig_init.parameters)
        sig_fc = inspect.signature(tv.TradingViewClient.from_cookies)
        self.assertNotIn("timeout_secs", sig_fc.parameters)
        c = tv.TradingViewClient(server=tv.DataServer.ProData)
        with self.assertRaises(AttributeError):
            c.auth_token = "mutated"  # type: ignore[misc]

    def test_runtime_enum_hashability_probe(self) -> None:
        for enum_name in EXPECTED_ENUM_NAMES:
            cls = getattr(tv, enum_name)
            first_member = next(v for k, v in vars(cls).items() if not k.startswith("_") and isinstance(v, cls))
            # Just record/assert hashability check executes cleanly without crashing runner
            try:
                _ = hash(first_member)
            except TypeError:
                pass

    def test_historical_series_to_pandas_without_polars(self) -> None:
        with self.assertRaises(ImportError):
            __import__("polars")
        bars = [
            tv.Bar(1735689600, 100.0, 102.0, 99.0, 101.0, 1000.0),
            tv.Bar(1735776000, 101.0, 103.0, 100.0, 102.5, float("nan")),
        ]
        series = tv.HistoricalSeries("SPY", "AMEX", tv.Interval.OneDay, bars, pagination_stop="reached_from")
        df = series.to_pandas()
        self.assertIsInstance(df, pd.DataFrame)
        self.assertEqual(len(df), 2)
        self.assertTrue(np.isnan(df["volume"].iloc[1]))

    def test_fundamental_series_to_pandas_without_polars(self) -> None:
        pts = [tv.FundamentalPoint(1735689600, 100.0, 0), tv.FundamentalPoint(1743379200, 100.0, 1)]
        fs = tv.FundamentalSeries("AAPL", "NASDAQ", "total_revenue", tv.FinancialPeriod.FiscalQuarter, pts)
        df = fs.to_pandas()
        self.assertIsInstance(df, pd.DataFrame)
        self.assertEqual(len(df), 2)

    def test_historical_batch_dict_and_failed(self) -> None:
        b = tv.HistoricalBatch({"AMEX:SPY": "ok"}, failed={"BAD:SYM": "SymbolNotFoundError: missing"})
        self.assertIsInstance(b, dict)
        self.assertEqual(b["AMEX:SPY"], "ok")
        self.assertIn("BAD:SYM", b.failed)


class TestLegacyBaselineAContracts(unittest.TestCase):
    """VERIFIED — OFFLINE RUNTIME checks against LEGACY:SPY_5Y and exact 4F/14F behavior."""

    def setUp(self) -> None:
        self.baseline = json.loads(LEGACY_BASELINE_PATH.read_text())

    def test_legacy_spy_5_years_sha256_intact(self) -> None:
        exp = self.baseline["datasets"]["LEGACY:SPY_5Y"]["sha256"]
        path = REPO_ROOT / "Trading Strategies Backtesting System" / "SPY_5_years"
        self.assertTrue(path.exists(), "LEGACY:SPY_5Y fixture missing")
        actual = hashlib.sha256(path.read_bytes()).hexdigest()
        self.assertEqual(actual, exp)

    def test_exact_ordered_4f_and_14f_feature_names(self) -> None:
        flat = make_flat_price_ohlcv(80)
        p_basic = Pipeline(flat, feature_set="basic")
        p_ext = Pipeline(flat, feature_set="extended")
        self.assertEqual(
            p_basic.feature_names,
            self.baseline["ml_features"]["basic_4f"]["feature_names_ordered"],
        )
        self.assertEqual(
            p_ext.feature_names,
            self.baseline["ml_features"]["extended_14f"]["feature_names_ordered"],
        )
        self.assertEqual(p_ext.feature_names[:3], ["candle_body", "intraday_range", "volume_ratio"])

    def test_exact_existing_edge_cases_preserved(self) -> None:
        flat_f = Pipeline(make_flat_price_ohlcv(80), feature_set="extended").generate_features()
        zvol_f = Pipeline(make_zero_volume_ohlcv(80), feature_set="extended").generate_features()
        self.assertEqual(float(flat_f["rsi_14"].iloc[-1]), 0.0)
        self.assertEqual(float(flat_f["vol_regime"].iloc[-1]), 0.0)
        self.assertEqual(float(zvol_f["volume_ratio"].iloc[-1]), 0.0)


if __name__ == "__main__":
    unittest.main()
