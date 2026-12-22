"""Daily exchange calendar foundation for QuantBacktester (Phase 1B).

Supports:
  - ``XNYS`` (New York Stock Exchange, via ``exchange_calendars``)
  - ``XNAS`` (Nasdaq — resolved through ``exchange_calendars`` preserving ``XNAS`` identity)
  - ``CRYPTO_24_7`` (continuous UTC calendar days including weekends)
  - ``FX_24_5`` (Sunday 17:00 America/New_York through Friday 17:00 America/New_York, DST-aware)

Designed so Phase 3 can extend this module with intraday bar enumeration, weekly boundaries,
full annualization, and mixed-calendar portfolio reconciliation without replacing the architecture.
Zero filesystem writes or network calls at import time.
"""

from __future__ import annotations

from dataclasses import dataclass
import datetime as dt
import functools
from typing import Any, Callable
from zoneinfo import ZoneInfo

import exchange_calendars as xcals
import pandas as pd

UTC = dt.timezone.utc
ET = ZoneInfo("America/New_York")

FINALIZATION_GRACE_SECONDS = 5
_DEFAULT_CAL_START = "1990-01-01"
_DEFAULT_CAL_END = "2030-12-31"

SUPPORTED_CALENDAR_IDS: frozenset[str] = frozenset(
    {"XNYS", "XNAS", "CRYPTO_24_7", "FX_24_5"}
)
_EQUITY_EXCHANGES: frozenset[str] = frozenset(
    {"AMEX", "ARCA", "NYSE", "NASDAQ", "BATS", "NYSEARCA", "IEX", "XNYS", "XNAS"}
)
_CRYPTO_EXCHANGES: frozenset[str] = frozenset(
    {"BINANCE", "COINBASE", "BYBIT", "OKX", "KRAKEN", "BITSTAMP", "BITFINEX", "CRYPTO"}
)
_FX_EXCHANGES: frozenset[str] = frozenset(
    {"FX_IDC", "FX", "FXCM", "OANDA", "PEPPERSTONE", "FOREXCOM", "ICE"}
)


class UnknownCalendarError(ValueError):
    """Raised when an unsupported or unknown calendar ID is requested."""


class CalendarRangeError(ValueError):
    """Raised when a requested date range is invalid or outside calendar support."""


@dataclass(frozen=True)
class SessionBounds:
    """UTC and exchange-local open/close timestamps for one daily trading session."""

    calendar_id: str
    session_date: str  # YYYY-MM-DD logical session date
    open_utc: dt.datetime
    close_utc: dt.datetime
    exchange_timezone: str
    is_early_close: bool


@dataclass(frozen=True)
class FinalizationDecision:
    """Result of evaluating whether the latest returned bar is finalized."""

    status: str  # "finalized" | "provisional" | "inferred_finalized" | "unknown"
    is_finalized: bool | None
    reason: str
    inferred_from_calendar: bool = False
    expected_close_utc: str | None = None
    evaluation_cutoff_utc: str | None = None


def _ensure_utc(ts: dt.datetime | pd.Timestamp | int | float) -> dt.datetime:
    if isinstance(ts, (int, float)):
        return dt.datetime.fromtimestamp(float(ts), tz=UTC)
    if isinstance(ts, pd.Timestamp):
        if ts.tzinfo is None:
            raise ValueError(f"Timezone-aware timestamp required; got naive Timestamp {ts!r}")
        return ts.tz_convert("UTC").to_pydatetime()
    if ts.tzinfo is None:
        raise ValueError(f"Timezone-aware datetime required; got naive datetime {ts!r}")
    return ts.astimezone(UTC)


def _parse_iso_date(value: str | dt.date | dt.datetime) -> dt.date:
    if isinstance(value, dt.datetime):
        return value.date()
    if isinstance(value, dt.date):
        return value
    s = str(value).strip()
    if len(s) >= 10:
        return dt.date.fromisoformat(s[:10])
    raise CalendarRangeError(f"Invalid date string: {value!r}")


@functools.lru_cache(maxsize=8)
def _load_xcals_calendar(calendar_id: str, start: str = _DEFAULT_CAL_START, end: str = _DEFAULT_CAL_END) -> Any:
    return xcals.get_calendar(calendar_id, start=start, end=end)


class MarketCalendar:
    """Daily session calendar abstraction supporting equities, crypto, and FX."""

    def __init__(
        self,
        calendar_id: str,
        *,
        clock_fn: Callable[[], dt.datetime] | None = None,
    ) -> None:
        cid = str(calendar_id).strip().upper()
        if cid not in SUPPORTED_CALENDAR_IDS:
            raise UnknownCalendarError(
                f"Unsupported calendar_id {calendar_id!r}. Supported: {sorted(SUPPORTED_CALENDAR_IDS)}"
            )
        self.calendar_id = cid
        self._clock_fn = clock_fn or (lambda: dt.datetime.now(UTC))

        if cid in ("XNYS", "XNAS"):
            self.exchange_timezone = "America/New_York"
            self._tz = ET
            self._xcal = _load_xcals_calendar(cid)
            self.underlying_calendar: str = str(self._xcal.name)
            self._early_close_dates: frozenset[str] = frozenset(
                ts.strftime("%Y-%m-%d") for ts in self._xcal.early_closes
            )
            self.first_supported_date: dt.date = self._xcal.first_session.date()
            self.last_supported_date: dt.date = self._xcal.last_session.date()
        elif cid == "CRYPTO_24_7":
            self.exchange_timezone = "UTC"
            self._tz = UTC
            self._xcal = None
            self.underlying_calendar = "CRYPTO_24_7"
            self._early_close_dates = frozenset()
            self.first_supported_date = dt.date(1970, 1, 1)
            self.last_supported_date = dt.date(2100, 12, 31)
        else:  # FX_24_5
            self.exchange_timezone = "America/New_York"
            self._tz = ET
            self._xcal = None
            self.underlying_calendar = "FX_24_5"
            self._early_close_dates = frozenset()
            self.first_supported_date = dt.date(1970, 1, 1)
            self.last_supported_date = dt.date(2100, 12, 31)

    def _now_utc(self, now_utc: dt.datetime | None = None) -> dt.datetime:
        return _ensure_utc(now_utc) if now_utc is not None else _ensure_utc(self._clock_fn())

    def _validate_range(self, start_d: dt.date, end_d: dt.date) -> None:
        if end_d < start_d:
            raise CalendarRangeError(f"end_date {end_d} precedes start_date {start_d}")
        if self.calendar_id in ("XNYS", "XNAS"):
            if start_d < self.first_supported_date or end_d > self.last_supported_date:
                # Dynamically extend calendar if still reasonable
                ext_start = min(start_d.isoformat(), _DEFAULT_CAL_START)
                ext_end = max(end_d.isoformat(), _DEFAULT_CAL_END)
                try:
                    self._xcal = _load_xcals_calendar(self.calendar_id, ext_start, ext_end)
                    self._early_close_dates = frozenset(
                        ts.strftime("%Y-%m-%d") for ts in self._xcal.early_closes
                    )
                    self.first_supported_date = self._xcal.first_session.date()
                    self.last_supported_date = self._xcal.last_session.date()
                except Exception as exc:
                    raise CalendarRangeError(
                        f"Requested range [{start_d}, {end_d}] outside supported {self.calendar_id} "
                        f"calendar range [{self.first_supported_date}, {self.last_supported_date}]"
                    ) from exc

    def expected_sessions(
        self,
        start_date: str | dt.date | dt.datetime,
        end_date: str | dt.date | dt.datetime,
    ) -> list[str]:
        """Returns sorted YYYY-MM-DD expected daily session dates in inclusive [start_date, end_date]."""
        start_d = _parse_iso_date(start_date)
        end_d = _parse_iso_date(end_date)
        self._validate_range(start_d, end_d)

        if self.calendar_id in ("XNYS", "XNAS"):
            sess = self._xcal.sessions_in_range(start_d.isoformat(), end_d.isoformat())
            return [s.strftime("%Y-%m-%d") for s in sess]
        if self.calendar_id == "CRYPTO_24_7":
            return [d.strftime("%Y-%m-%d") for d in pd.date_range(start_d, end_d, freq="D", tz="UTC")]
        # FX_24_5: Mon..Fri logical session dates (Sunday 17:00 ET opens Monday session -> Friday 17:00 ET closes Friday)
        return [d.strftime("%Y-%m-%d") for d in pd.date_range(start_d, end_d, freq="D") if d.weekday() < 5]

    def count_expected_sessions(
        self,
        start_date: str | dt.date | dt.datetime,
        end_date: str | dt.date | dt.datetime,
    ) -> int:
        return len(self.expected_sessions(start_date, end_date))

    def count_authorized_closures(
        self,
        start_date: str | dt.date | dt.datetime,
        end_date: str | dt.date | dt.datetime,
    ) -> int:
        start_d = _parse_iso_date(start_date)
        end_d = _parse_iso_date(end_date)
        self._validate_range(start_d, end_d)
        total_days = (end_d - start_d).days + 1
        return total_days - self.count_expected_sessions(start_d, end_d)

    def is_session(self, session_date: str | dt.date | dt.datetime) -> bool:
        d = _parse_iso_date(session_date)
        self._validate_range(d, d)
        if self.calendar_id in ("XNYS", "XNAS"):
            return bool(self._xcal.is_session(d.isoformat()))
        if self.calendar_id == "CRYPTO_24_7":
            return True
        return d.weekday() < 5

    def is_early_close(self, session_date: str | dt.date | dt.datetime) -> bool:
        d = _parse_iso_date(session_date)
        if self.calendar_id in ("XNYS", "XNAS"):
            return d.isoformat() in self._early_close_dates
        return False

    def session_bounds(self, session_date: str | dt.date | dt.datetime) -> SessionBounds:
        """Returns timezone-aware UTC open/close bounds for one valid daily session."""
        d = _parse_iso_date(session_date)
        if not self.is_session(d):
            raise CalendarRangeError(f"{d.isoformat()} is not a trading session on {self.calendar_id}")

        if self.calendar_id in ("XNYS", "XNAS"):
            ds = d.isoformat()
            op = self._xcal.session_open(ds).to_pydatetime().astimezone(UTC)
            cl = self._xcal.session_close(ds).to_pydatetime().astimezone(UTC)
            return SessionBounds(
                calendar_id=self.calendar_id,
                session_date=ds,
                open_utc=op,
                close_utc=cl,
                exchange_timezone=self.exchange_timezone,
                is_early_close=(ds in self._early_close_dates),
            )
        if self.calendar_id == "CRYPTO_24_7":
            op = dt.datetime(d.year, d.month, d.day, 0, 0, 0, tzinfo=UTC)
            cl = op + dt.timedelta(days=1)
            return SessionBounds(
                calendar_id=self.calendar_id,
                session_date=d.isoformat(),
                open_utc=op,
                close_utc=cl,
                exchange_timezone="UTC",
                is_early_close=False,
            )
        # FX_24_5: logical weekday session d opens on (d - 1 day) 17:00 America/New_York and closes on d 17:00 ET
        prev_d = d - dt.timedelta(days=1)
        op_local = dt.datetime(prev_d.year, prev_d.month, prev_d.day, 17, 0, 0, tzinfo=ET)
        cl_local = dt.datetime(d.year, d.month, d.day, 17, 0, 0, tzinfo=ET)
        return SessionBounds(
            calendar_id=self.calendar_id,
            session_date=d.isoformat(),
            open_utc=op_local.astimezone(UTC),
            close_utc=cl_local.astimezone(UTC),
            exchange_timezone=self.exchange_timezone,
            is_early_close=False,
        )

    def utc_to_session_date(
        self,
        ts_utc: dt.datetime | pd.Timestamp | int | float,
        *,
        provider_hint: str | None = None,
    ) -> str:
        """Maps a UTC bar timestamp to its logical YYYY-MM-DD session date.

        For ``FX_24_5``, separates provider labeling conventions (e.g., TradingView FX_IDC
        stamping daily bars at session open, 17:00 ET -> next weekday date) from raw UTC
        timestamps using DST-aware ``America/New_York`` conversion — never a fixed ``+2h`` shift.
        """
        utc_dt = _ensure_utc(ts_utc)
        if self.calendar_id == "CRYPTO_24_7":
            return utc_dt.strftime("%Y-%m-%d")
        local_et = utc_dt.astimezone(ET)
        if self.calendar_id in ("XNYS", "XNAS"):
            return local_et.strftime("%Y-%m-%d")
        # FX_24_5: session opens at 17:00 ET for the FOLLOWING weekday's logical session
        hint = (provider_hint or "fx_idc").strip().lower()
        if hint in ("fx_idc", "fx", "fxcm", "oanda", "pepperstone", "forexcom", "ice"):
            if local_et.time() >= dt.time(17, 0):
                return (local_et.date() + dt.timedelta(days=1)).isoformat()
            return local_et.date().isoformat()
        return local_et.date().isoformat()

    def date_range_to_utc_half_open_bounds(
        self,
        start_date: str | dt.date | dt.datetime,
        end_date: str | dt.date | dt.datetime,
    ) -> tuple[dt.datetime, dt.datetime]:
        """Returns half-open ``[start_inclusive_utc, end_exclusive_utc)`` for logical dates.

        For ``FX_24_5``, Monday-only ``2025-11-24..2025-11-24`` returns
        ``[2025-11-23T22:00Z, 2025-11-24T22:00Z)``, strictly excluding Tuesday's opening bar.
        """
        start_d = _parse_iso_date(start_date)
        end_d = _parse_iso_date(end_date)
        self._validate_range(start_d, end_d)
        next_d = end_d + dt.timedelta(days=1)
        if self.calendar_id == "CRYPTO_24_7":
            s_utc = dt.datetime(start_d.year, start_d.month, start_d.day, 0, 0, 0, tzinfo=UTC)
            e_utc = dt.datetime(next_d.year, next_d.month, next_d.day, 0, 0, 0, tzinfo=UTC)
            return s_utc, e_utc
        if self.calendar_id == "FX_24_5":
            prev_s = start_d - dt.timedelta(days=1)
            s_local = dt.datetime(prev_s.year, prev_s.month, prev_s.day, 17, 0, 0, tzinfo=ET)
            e_local = dt.datetime(end_d.year, end_d.month, end_d.day, 17, 0, 0, tzinfo=ET)
            return s_local.astimezone(UTC), e_local.astimezone(UTC)
        s_local = dt.datetime(start_d.year, start_d.month, start_d.day, 0, 0, 0, tzinfo=ET)
        e_local = dt.datetime(next_d.year, next_d.month, next_d.day, 0, 0, 0, tzinfo=ET)
        return s_local.astimezone(UTC), e_local.astimezone(UTC)

    def date_range_to_utc_bounds(
        self,
        start_date: str | dt.date | dt.datetime,
        end_date: str | dt.date | dt.datetime,
    ) -> tuple[dt.datetime, dt.datetime]:
        """Half-open ``[start_inclusive_utc, end_exclusive_utc)`` alias (H-06)."""
        return self.date_range_to_utc_half_open_bounds(start_date, end_date)

    def filter_df_by_session_dates(
        self,
        df: pd.DataFrame,
        start_date: str | dt.date | dt.datetime | None = None,
        end_date: str | dt.date | dt.datetime | None = None,
        *,
        provider_hint: str | None = None,
    ) -> pd.DataFrame:
        """Filters a UTC-indexed OHLCV DataFrame strictly by logical trading session dates.

        Supports two-sided, start-only, end-only, single-day, and DST-spanning windows
        consistently across ``XNYS``, ``XNAS``, ``CRYPTO_24_7``, and ``FX_24_5`` (H-06).
        """
        start_d = _parse_iso_date(start_date) if start_date is not None else None
        end_d = _parse_iso_date(end_date) if end_date is not None else None
        if start_d is not None and end_d is not None and end_d < start_d:
            raise CalendarRangeError(f"end_date {end_d} precedes start_date {start_d}")
        if df.empty or (start_d is None and end_d is None):
            return df.copy()
        s_str = start_d.isoformat() if start_d is not None else None
        e_str = end_d.isoformat() if end_d is not None else None
        mask: list[bool] = []
        for ts in df.index:
            sd = self.utc_to_session_date(ts, provider_hint=provider_hint)
            ok = True
            if s_str is not None and sd < s_str:
                ok = False
            if e_str is not None and sd > e_str:
                ok = False
            mask.append(ok)
        return df.loc[mask].copy()

    def latest_expected_finalized_session(
        self,
        now_utc: dt.datetime | None = None,
        *,
        feed_delay_sec: int = 0,
        grace_sec: int = FINALIZATION_GRACE_SECONDS,
    ) -> str:
        """Returns the most recent logical YYYY-MM-DD session whose bar should be finalized."""
        now = self._now_utc(now_utc)
        delay = max(0, int(feed_delay_sec))
        lag = dt.timedelta(seconds=delay + max(0, int(grace_sec)))
        cursor = now.astimezone(self._tz).date() + dt.timedelta(days=1)
        for _ in range(20):
            if self.is_session(cursor):
                bounds = self.session_bounds(cursor)
                if now >= bounds.close_utc + lag:
                    return cursor.isoformat()
            cursor -= dt.timedelta(days=1)
        raise CalendarRangeError(f"Could not locate finalized session prior to {now.isoformat()} on {self.calendar_id}")

    def is_cache_fresh(
        self,
        last_finalized_bar_utc: dt.datetime | pd.Timestamp | int | float | None,
        *,
        now_utc: dt.datetime | None = None,
        feed_delay_sec: int = 0,
        provider_hint: str | None = None,
    ) -> bool:
        if last_finalized_bar_utc is None:
            return False
        cached_session = self.utc_to_session_date(last_finalized_bar_utc, provider_hint=provider_hint)
        latest_exp = self.latest_expected_finalized_session(now_utc, feed_delay_sec=feed_delay_sec)
        return cached_session >= latest_exp

    def evaluate_bar_finalization(
        self,
        bar_ts_utc: dt.datetime | pd.Timestamp | int | float,
        last_bar_complete: bool | None,
        *,
        now_utc: dt.datetime | None = None,
        feed_delay_sec: int | None = None,
        grace_sec: int = FINALIZATION_GRACE_SECONDS,
        provider_hint: str | None = None,
    ) -> FinalizationDecision:
        """Determines whether the newest bar is finalized, provisional, inferred, or unknown.

        When ``last_bar_complete is None``, uses ``session_close_utc + feed_delay + 5s`` grace.
        If feed delay or session bounds cannot be established safely, returns ``status="unknown"``
        (never writing unverified bars into finalized historical snapshots).
        """
        if last_bar_complete is True:
            return FinalizationDecision(
                status="finalized", is_finalized=True, reason="upstream_reported_complete"
            )
        if last_bar_complete is False:
            return FinalizationDecision(
                status="provisional", is_finalized=False, reason="upstream_reported_incomplete"
            )
        # Unknown from upstream: attempt calendar close + feed delay + grace
        if feed_delay_sec is None:
            return FinalizationDecision(
                status="unknown",
                is_finalized=None,
                reason="last_bar_complete_none_and_feed_delay_unknown",
            )
        try:
            sess_date = self.utc_to_session_date(bar_ts_utc, provider_hint=provider_hint)
            bounds = self.session_bounds(sess_date)
        except Exception as exc:
            return FinalizationDecision(
                status="unknown",
                is_finalized=None,
                reason=f"session_bounds_unavailable: {exc}",
            )
        now = self._now_utc(now_utc)
        cutoff = bounds.close_utc + dt.timedelta(seconds=max(0, int(feed_delay_sec)) + max(0, int(grace_sec)))
        if now >= cutoff:
            return FinalizationDecision(
                status="inferred_finalized",
                is_finalized=True,
                reason="calendar_close_plus_delay_and_grace_elapsed",
                inferred_from_calendar=True,
                expected_close_utc=bounds.close_utc.isoformat(),
                evaluation_cutoff_utc=cutoff.isoformat(),
            )
        return FinalizationDecision(
            status="provisional",
            is_finalized=False,
            reason="session_still_open_or_within_delay_grace",
            inferred_from_calendar=True,
            expected_close_utc=bounds.close_utc.isoformat(),
            evaluation_cutoff_utc=cutoff.isoformat(),
        )

    def analyze_expected_session_gaps(
        self,
        actual_session_dates: list[str] | set[str],
        start_date: str | dt.date | dt.datetime,
        end_date: str | dt.date | dt.datetime,
    ) -> dict[str, Any]:
        """Computes missing/unexpected sessions and consecutive runs over the ordered expected-session index."""
        expected = self.expected_sessions(start_date, end_date)
        expected_set = set(expected)
        actual_set = set(actual_session_dates)
        # Separate interior vs leading/trailing gaps without double counting
        missing_all = [d for d in expected if d not in actual_set]
        unexpected = sorted(actual_set - expected_set)
        authorized_closures = self.count_authorized_closures(start_date, end_date)

        present_expected = [d for d in expected if d in actual_set]
        if not present_expected:
            leading_missing = list(missing_all)
            trailing_missing: list[str] = []
            interior_missing: list[str] = []
        else:
            first_idx = expected.index(present_expected[0])
            last_idx = expected.index(present_expected[-1])
            leading_missing = [d for d in expected[:first_idx] if d not in actual_set]
            trailing_missing = [d for d in expected[last_idx + 1:] if d not in actual_set]
            interior_missing = [d for d in expected[first_idx:last_idx + 1] if d not in actual_set]

        interior_set = set(interior_missing)
        interior_runs: list[dict[str, Any]] = []
        cur_start: str | None = None
        cur_end: str | None = None
        cur_len = 0
        for d in expected:
            if d in interior_set:
                if cur_start is None:
                    cur_start = d
                    cur_len = 1
                else:
                    cur_len += 1
                cur_end = d
            elif cur_start is not None:
                interior_runs.append({"start": cur_start, "end": cur_end, "sessions": cur_len})
                cur_start = None
                cur_end = None
                cur_len = 0
        if cur_start is not None:
            interior_runs.append({"start": cur_start, "end": cur_end, "sessions": cur_len})

        max_consec_interior = max((r["sessions"] for r in interior_runs), default=0)
        denom = len(expected)
        missing_interior_pct = (len(interior_missing) / denom) if denom > 0 else 0.0
        return {
            "calendar_id": self.calendar_id,
            "expected_sessions_count": denom,
            "expected_sessions": expected,
            "actual_expected_present_count": len(present_expected),
            "authorized_closures_count": authorized_closures,
            "closure_only_window": denom == 0,
            "leading_missing": leading_missing,
            "trailing_missing": trailing_missing,
            "interior_missing": interior_missing,
            "interior_missing_runs": interior_runs,
            "max_consecutive_interior_missing": max_consec_interior,
            "missing_interior_pct": missing_interior_pct,
            "missing_interior_denominator": denom,
            "unexpected_sessions": unexpected,
        }


def get_market_calendar(
    calendar_id: str,
    *,
    clock_fn: Callable[[], dt.datetime] | None = None,
) -> MarketCalendar:
    return MarketCalendar(calendar_id, clock_fn=clock_fn)


def infer_calendar_id(
    exchange: str | None,
    asset_class: str | None = None,
    timezone_name: str | None = None,
) -> str:
    """Infers canonical daily calendar ID from instrument metadata."""
    ac = (asset_class or "").strip().lower()
    ex = (exchange or "").strip().upper()
    if ac in ("crypto", "spot", "swap") or ex in _CRYPTO_EXCHANGES:
        return "CRYPTO_24_7"
    if ac in ("fx", "forex") or ex in _FX_EXCHANGES:
        return "FX_24_5"
    if ex in ("NASDAQ", "XNAS"):
        return "XNAS"
    if ex in _EQUITY_EXCHANGES:
        return "XNYS"
    if (timezone_name or "").upper() in ("UTC", "ETC/UTC"):
        return "CRYPTO_24_7"
    raise UnknownCalendarError(
        f"Cannot safely infer calendar for exchange={exchange!r}, asset_class={asset_class!r}, tz={timezone_name!r}"
    )
