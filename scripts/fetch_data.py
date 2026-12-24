#!/usr/bin/env python3
"""Standalone daily historical data acquisition CLI powered by tradingview-rs.

Downloads daily OHLCV via the shared Phase 1 TradingViewProvider + MarketDataCache stack
and exports clean CSV or Parquet files to ``--out-dir`` (strictly separate from the
immutable Parquet cache and protected legacy CSVs).

Example:
    .venv-tv-migration/bin/python scripts/fetch_data.py \
        --tickers AMEX:SPY NASDAQ:AAPL --start 2021-09-02 --end 2026-09-01 \
        --adjustment dividends --session regular --format parquet --out-dir ./exports
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
import json
from pathlib import Path
import re
import sys
from typing import Any


@dataclass
class HistoricalBatch:
    """Result container for bounded multi-symbol CLI acquisitions."""

    succeeded: dict[str, dict[str, Any]] = field(default_factory=dict)
    failed: dict[str, str] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {"succeeded": self.succeeded, "failed": self.failed}

REPO_ROOT = Path(__file__).resolve().parent.parent
BACKTEST_DIR = REPO_ROOT / "Trading Strategies Backtesting System"
if str(BACKTEST_DIR) not in sys.path:
    sys.path.insert(0, str(BACKTEST_DIR))

from pipeline import (  # noqa: E402
    assert_safe_export_path,
    get_shared_cache,
    normalize_phase2_adjustment,
    normalize_phase2_session,
    normalize_supported_interval,
    to_interval_frame,
)
from tv_cache import MarketDataCache  # noqa: E402
from tv_provider import (  # noqa: E402
    NotImplementedInPhaseError,
    UnsupportedIntervalError,
)
from tv_symbols import validate_symbol_input  # noqa: E402

_SAFE_FILENAME_RE = re.compile(r"[^A-Za-z0-9._-]+")


def _safe_export_stem(canonical_symbol: str, interval: str) -> str:
    base = _SAFE_FILENAME_RE.sub("_", f"{canonical_symbol}_{interval}".replace(":", "_")).strip("._")
    if not base or ".." in base:
        raise ValueError(f"Unsafe export filename derived from '{canonical_symbol}'.")
    return base


def save_clean_dataset(df, symbol: str, interval: str, out_dir: Path, fmt: str) -> Path:
    resolved_dir = out_dir.resolve()
    if ".." in out_dir.parts:
        raise ValueError(f"Output directory must not contain '..' traversal segments: {out_dir}")
    resolved_dir.mkdir(parents=True, exist_ok=True)
    stem = _safe_export_stem(symbol, interval)
    ext = "parquet" if fmt == "parquet" else "csv"
    out_path = assert_safe_export_path(resolved_dir / f"{stem}.{ext}", allowed_root=resolved_dir)
    if fmt == "parquet":
        df.to_parquet(out_path)
    else:
        df.to_csv(out_path)
    return out_path


def _parse_tickers(raw_list: list[str]) -> list[str]:
    out: list[str] = []
    for item in raw_list:
        for tok in item.replace(",", " ").split():
            tok = tok.strip()
            if tok:
                out.append(validate_symbol_input(tok))
    if not out:
        raise ValueError("At least one ticker symbol is required.")
    return out


def fetch_batch(
    *,
    tickers: list[str],
    intervals: list[str],
    start: str,
    end: str,
    adjustment: str = "dividends",
    session: str = "regular",
    max_concurrency: int = 4,
    fmt: str = "parquet",
    out_dir: Path | None = None,
    force_refresh: bool = False,
    allow_partial_history: bool = False,
    drop_incomplete_last_bar: bool = True,
    cache: MarketDataCache | None = None,
    cache_root: Path | None = None,
) -> HistoricalBatch:
    """Acquires (ticker, interval) pairs with bounded concurrency; preserves successes on partial failure."""
    tv_cache = cache if cache is not None else get_shared_cache(cache_root)
    canon_intervals = [normalize_supported_interval(iv) for iv in intervals]
    canon_adj = normalize_phase2_adjustment(adjustment)
    canon_sess = normalize_phase2_session(session)
    bounded_workers = max(1, min(4, int(max_concurrency)))

    tasks = [(t, iv) for t in tickers for iv in canon_intervals]
    succeeded: dict[str, dict[str, Any]] = {}
    failed: dict[str, str] = {}

    def _run_one(sym: str, iv: str) -> tuple[str, dict[str, Any]]:
        res = tv_cache.get_ohlcv(
            sym,
            interval=iv,
            start_date=start,
            end_date=end,
            adjustment=canon_adj,
            session_type=canon_sess,
            drop_incomplete_last_bar=drop_incomplete_last_bar,
            allow_partial_history=allow_partial_history,
            force_refresh=force_refresh,
        )
        frame_df = to_interval_frame(res.df, interval=iv, calendar_id=res.provenance.calendar_id)
        export_path = None
        if out_dir is not None:
            export_path = str(
                save_clean_dataset(frame_df, res.provenance.canonical_symbol, iv, out_dir, fmt)
            )
        key = f"{sym}@{iv}"
        return key, {
            "requested_symbol": sym,
            "canonical_symbol": res.provenance.canonical_symbol,
            "interval": iv,
            "rows": int(len(frame_df)),
            "snapshot_sha256": res.provenance.snapshot_sha256,
            "replay_manifest_id": res.provenance.replay_manifest_id,
            "served_from": res.provenance.served_from,
            "cache_status": res.provenance.cache_status,
            "export_path": export_path,
        }

    with ThreadPoolExecutor(max_workers=bounded_workers) as pool:
        futs = {pool.submit(_run_one, sym, iv): f"{sym}@{iv}" for sym, iv in tasks}
        for fut in as_completed(futs):
            task_key = futs[fut]
            try:
                k, info = fut.result()
                succeeded[k] = info
            except Exception as exc:
                failed[task_key] = f"{type(exc).__name__}: {exc}"

    return HistoricalBatch(succeeded=succeeded, failed=failed)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Download daily historical OHLCV via tradingview-rs into the shared cache and optional CSV/Parquet exports."
    )
    parser.add_argument("--tickers", nargs="+", required=True, help="One or more ticker symbols (bare or EXCHANGE:SYMBOL).")
    parser.add_argument("--intervals", nargs="+", default=None, help="One or more bar intervals (1m, 5m, 15m, 1h, 4h, 1D, 1W).")
    parser.add_argument("--interval", default=None, help="Alias for a single --intervals value.")
    parser.add_argument("--start", required=True, help="Start date (YYYY-MM-DD) or ISO-8601 UTC instant.")
    parser.add_argument("--end", required=True, help="End date (YYYY-MM-DD) or ISO-8601 UTC instant.")
    parser.add_argument(
        "--adjustment",
        choices=["dividends", "splits", "unadjusted", "none"],
        default="dividends",
        help="Price adjustment mode (default: dividends).",
    )
    parser.add_argument(
        "--session",
        choices=["regular", "extended", "premarket", "postmarket", "pre_market", "post_market"],
        default="regular",
        help="Market session type (default: regular).",
    )
    parser.add_argument("--max-concurrency", type=int, default=4, help="Max concurrent requests (1-4, default: 4).")
    parser.add_argument("--format", choices=["parquet", "csv"], default="parquet", help="Export file format (default: parquet).")
    parser.add_argument("--out-dir", type=Path, default=None, help="Optional export directory (validated, never overwrites protected legacy CSVs).")
    parser.add_argument("--cache-root", type=Path, default=None, help="Optional injectable TradingView Parquet cache root.")
    parser.add_argument("--force-refresh", action="store_true", help="Force refresh from TradingView instead of serving cache.")
    parser.add_argument("--allow-partial-history", action="store_true", help="Proceed with WARN on recoverable partial-history shortfalls.")
    parser.add_argument("--include-incomplete-last-bar", action="store_true", help="Do not drop an incomplete trailing bar.")
    parser.add_argument("--with-fundamentals", action="store_true", help="Reserved for Phase 4 (not implemented in Phase 2).")
    parser.add_argument("--with-calendar", action="store_true", help="Reserved for Phase 4 (not implemented in Phase 2).")
    parser.add_argument("--json", action="store_true", help="Print structured JSON summary.")
    return parser


def main(argv: list[str] | None = None, *, cache: MarketDataCache | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.with_fundamentals or args.with_calendar:
        flag = "--with-fundamentals" if args.with_fundamentals else "--with-calendar"
        print(
            f"ERROR: {flag} is reserved for Phase 4.",
            file=sys.stderr,
        )
        return 2

    if args.intervals is not None and args.interval is not None:
        try:
            norm_list = [normalize_supported_interval(iv) for iv in args.intervals]
            norm_single = normalize_supported_interval(args.interval)
        except UnsupportedIntervalError as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return 2
        if norm_list != [norm_single]:
            print(
                f"ERROR: Conflicting --intervals={args.intervals!r} and --interval={args.interval!r}.",
                file=sys.stderr,
            )
            return 2
        raw_intervals = args.intervals
    elif args.intervals is not None:
        raw_intervals = args.intervals
    elif args.interval is not None:
        raw_intervals = [args.interval]
    else:
        raw_intervals = ["1D"]

    try:
        tickers = _parse_tickers(args.tickers)
        canon_intervals = [normalize_supported_interval(iv) for iv in raw_intervals]
        if args.out_dir is not None and ".." in args.out_dir.parts:
            raise ValueError(f"--out-dir must not contain '..' traversal segments: {args.out_dir}")
        if args.max_concurrency < 1:
            raise ValueError("--max-concurrency must be >= 1.")
    except (ValueError, UnsupportedIntervalError, NotImplementedInPhaseError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    report = fetch_batch(
        tickers=tickers,
        intervals=canon_intervals,
        start=args.start,
        end=args.end,
        adjustment=args.adjustment,
        session=args.session,
        max_concurrency=args.max_concurrency,
        fmt=args.format,
        out_dir=args.out_dir,
        force_refresh=args.force_refresh,
        allow_partial_history=args.allow_partial_history,
        drop_incomplete_last_bar=not args.include_incomplete_last_bar,
        cache=cache,
        cache_root=args.cache_root,
    )

    if args.json:
        print(json.dumps(report.to_dict(), indent=2))
    else:
        for key, info in sorted(report.succeeded.items()):
            dest = f" -> {info['export_path']}" if info.get("export_path") else " (cached)"
            print(f"OK {key}: {info['canonical_symbol']} {info['rows']} rows{dest}")
        for key, err in sorted(report.failed.items()):
            print(f"FAIL {key}: {err}", file=sys.stderr)

    return 1 if report.failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
