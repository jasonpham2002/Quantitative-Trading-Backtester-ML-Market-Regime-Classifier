"""Exchange calendar module for QuantBacktester (Phase 1B daily + Phase 3 intraday/weekly).

Supports:
  - ``XNYS`` (New York Stock Exchange, via ``exchange_calendars``)
  - ``XNAS`` (Nasdaq — resolved through ``exchange_calendars`` preserving ``XNAS`` identity)
  - ``CRYPTO_24_7`` (continuous UTC calendar days including weekends)
  - ``FX_24_5`` (Sunday 17:00 America/New_York through Friday 17:00 America/New_York, DST-aware)

Phase 3 adds:
  - Intraday bar enumeration for ``1m``, ``5m``, ``15m``, ``1h``, ``4h`` across
    ``regular``, ``extended``, ``premarket``, and ``postmarket`` session modes,
    aligned to live-verified ``tradingview-rs 0.4.7`` bar open timestamps.
  - Weekly (``1W``) exchange week open/close alignment (including Tuesday 09:30 ET after
    Monday holidays on US equities, Sun 17:00 ET–Fri 17:00 ET for FX, Monday 00:00 UTC for crypto).
  - Exact ISO-8601 instant parsing and inclusive exchange-local date-only ``end_date`` expansion.
  - Nominal annualization factors (§9.3) independent of realized bar counts.
  - Dual-field series timestamp formatting (``date`` + ``timestamp`` + ``exchange_date``).
Zero filesystem writes or network calls at import time.
"""

from __future__ import annotations

from dataclasses import dataclass
import datetime as dt
import functools
import math
import re
from typing import Any, Callable, Sequence
from zoneinfo import ZoneInfo

import pandas as pd

UTC = dt.timezone.utc
ET = ZoneInfo("America/New_York")

FINALIZATION_GRACE_SECONDS = 5
_DEFAULT_CAL_START = "1990-01-01"
_DEFAULT_CAL_END = "2030-12-31"

INTRADAY_INTERVALS: frozenset[str] = frozenset({"1m", "5m", "15m", "1h", "4h"})
SUPPORTED_INTERVALS: tuple[str, ...] = ("1m", "5m", "15m", "1h", "4h", "1D", "1W")
INTERVAL_MINUTES: dict[str, int] = {
    "1m": 1,
    "5m": 5,
    "15m": 15,
    "1h": 60,
    "4h": 240,
}
_ISO_DATE_ONLY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_ISO_DATETIME_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}[Tt ]"
    r"(?:(?:[01]\d|2[0-3]):[0-5]\d(?::[0-5]\d(?:[.,]\d{1,9})?)?"
    r"|(?:[01]\d|2[0-3])[0-5]\d(?:[0-5]\d(?:[.,]\d{1,9})?)?"
    r"|(?:[01]\d|2[0-3]))"
    r"(?:[Zz]|[+-](?:[01]\d|2[0-3])(?::?[0-5]\d)?)?$"
)

# Section 9.3 nominal annualization factors (independent of realized bar counts / early closes)
_ANNUALIZATION_TABLE: dict[tuple[str, str, str], tuple[float, str]] = {
    # US Equities — regular (09:30–16:00 ET, 252 nominal sessions/yr; partial closing bars counted as discrete bars)
    ("US_EQ", "regular", "1m"): (98280.0, "nominal 390 bars/session × 252 sessions/yr (XNYS/XNAS regular; independent of actual bar count)"),
    ("US_EQ", "regular", "5m"): (19656.0, "nominal 78 bars/session × 252 sessions/yr (XNYS/XNAS regular; independent of actual bar count)"),
    ("US_EQ", "regular", "15m"): (6552.0, "nominal 26 bars/session × 252 sessions/yr (XNYS/XNAS regular; independent of actual bar count)"),
    ("US_EQ", "regular", "1h"): (1764.0, "nominal 7 bars/session (6×60m + 1×30m closing bar) × 252 sessions/yr (XNYS/XNAS regular; independent of actual bar count)"),
    ("US_EQ", "regular", "4h"): (504.0, "nominal 2 bars/session (1×240m + 1×150m closing bar) × 252 sessions/yr (XNYS/XNAS regular; independent of actual bar count)"),
    ("US_EQ", "regular", "1D"): (252.0, "nominal 252 sessions/yr (XNYS/XNAS daily; independent of actual bar count)"),
    ("US_EQ", "regular", "1W"): (52.0, "nominal 52 weeks/yr (XNYS/XNAS weekly; independent of actual bar count)"),
    # US Equities — extended (04:00–20:00 ET, 16h = 960m, 252 nominal sessions/yr)
    ("US_EQ", "extended", "1m"): (241920.0, "nominal 960 bars/session × 252 sessions/yr (XNYS/XNAS extended 04:00–20:00 ET; independent of actual bar count)"),
    ("US_EQ", "extended", "5m"): (48384.0, "nominal 192 bars/session × 252 sessions/yr (XNYS/XNAS extended 04:00–20:00 ET; independent of actual bar count)"),
    ("US_EQ", "extended", "15m"): (16128.0, "nominal 64 bars/session × 252 sessions/yr (XNYS/XNAS extended 04:00–20:00 ET; independent of actual bar count)"),
    ("US_EQ", "extended", "1h"): (4032.0, "nominal 16 bars/session × 252 sessions/yr (XNYS/XNAS extended 04:00–20:00 ET; independent of actual bar count)"),
    ("US_EQ", "extended", "4h"): (1008.0, "nominal 4 bars/session × 252 sessions/yr (XNYS/XNAS extended 04:00–20:00 ET; independent of actual bar count)"),
    ("US_EQ", "extended", "1D"): (252.0, "nominal 252 sessions/yr (XNYS/XNAS daily extended; independent of actual bar count)"),
    ("US_EQ", "extended", "1W"): (52.0, "nominal 52 weeks/yr (XNYS/XNAS weekly extended; independent of actual bar count)"),
    # US Equities — premarket (04:00–09:30 ET, 5.5h = 330m, 252 nominal sessions/yr)
    ("US_EQ", "premarket", "1m"): (83160.0, "nominal 330 bars/session × 252 sessions/yr (XNYS/XNAS premarket 04:00–09:30 ET; independent of actual bar count)"),
    ("US_EQ", "premarket", "5m"): (16632.0, "nominal 66 bars/session × 252 sessions/yr (XNYS/XNAS premarket 04:00–09:30 ET; independent of actual bar count)"),
    ("US_EQ", "premarket", "15m"): (5544.0, "nominal 22 bars/session × 252 sessions/yr (XNYS/XNAS premarket 04:00–09:30 ET; independent of actual bar count)"),
    ("US_EQ", "premarket", "1h"): (1512.0, "nominal 6 bars/session (5×60m + 1×30m closing bar) × 252 sessions/yr (XNYS/XNAS premarket; independent of actual bar count)"),
    ("US_EQ", "premarket", "4h"): (504.0, "nominal 2 bars/session (1×240m + 1×90m closing bar) × 252 sessions/yr (XNYS/XNAS premarket; independent of actual bar count)"),
    ("US_EQ", "premarket", "1D"): (252.0, "nominal 252 sessions/yr (XNYS/XNAS daily premarket; independent of actual bar count)"),
    ("US_EQ", "premarket", "1W"): (52.0, "nominal 52 weeks/yr (XNYS/XNAS weekly premarket; independent of actual bar count)"),
    # US Equities — postmarket (16:00–20:00 ET, 4h = 240m, 252 nominal sessions/yr)
    ("US_EQ", "postmarket", "1m"): (60480.0, "nominal 240 bars/session × 252 sessions/yr (XNYS/XNAS postmarket 16:00–20:00 ET; independent of actual bar count)"),
    ("US_EQ", "postmarket", "5m"): (12096.0, "nominal 48 bars/session × 252 sessions/yr (XNYS/XNAS postmarket 16:00–20:00 ET; independent of actual bar count)"),
    ("US_EQ", "postmarket", "15m"): (4032.0, "nominal 16 bars/session × 252 sessions/yr (XNYS/XNAS postmarket 16:00–20:00 ET; independent of actual bar count)"),
    ("US_EQ", "postmarket", "1h"): (1008.0, "nominal 4 bars/session × 252 sessions/yr (XNYS/XNAS postmarket 16:00–20:00 ET; independent of actual bar count)"),
    ("US_EQ", "postmarket", "4h"): (252.0, "nominal 1 bar/session × 252 sessions/yr (XNYS/XNAS postmarket 16:00–20:00 ET; independent of actual bar count)"),
    ("US_EQ", "postmarket", "1D"): (252.0, "nominal 252 sessions/yr (XNYS/XNAS daily postmarket; independent of actual bar count)"),
    ("US_EQ", "postmarket", "1W"): (52.0, "nominal 52 weeks/yr (XNYS/XNAS weekly postmarket; independent of actual bar count)"),
    # CRYPTO_24_7 (continuous UTC, 365 nominal days/yr)
    ("CRYPTO_24_7", "any", "1m"): (525600.0, "nominal 1440 bars/day × 365 days/yr (CRYPTO_24_7 continuous UTC; independent of actual bar count)"),
    ("CRYPTO_24_7", "any", "5m"): (105120.0, "nominal 288 bars/day × 365 days/yr (CRYPTO_24_7 continuous UTC; independent of actual bar count)"),
    ("CRYPTO_24_7", "any", "15m"): (35040.0, "nominal 96 bars/day × 365 days/yr (CRYPTO_24_7 continuous UTC; independent of actual bar count)"),
    ("CRYPTO_24_7", "any", "1h"): (8760.0, "nominal 24 bars/day × 365 days/yr (CRYPTO_24_7 continuous UTC; independent of actual bar count)"),
    ("CRYPTO_24_7", "any", "4h"): (2190.0, "nominal 6 bars/day × 365 days/yr (CRYPTO_24_7 continuous UTC; independent of actual bar count)"),
    ("CRYPTO_24_7", "any", "1D"): (365.0, "nominal 365 days/yr (CRYPTO_24_7 continuous UTC; independent of actual bar count)"),
    ("CRYPTO_24_7", "any", "1W"): (52.0, "nominal 52 weeks/yr (CRYPTO_24_7 continuous UTC; independent of actual bar count)"),
    # FX_24_5 (Sun 17:00 ET–Fri 17:00 ET, nominal 260 sessions/yr, distinct from realized session count in any year)
    ("FX_24_5", "any", "1m"): (374400.0, "nominal 1440 bars/session × 260 sessions/yr (FX_24_5 Sun 17:00 ET–Fri 17:00 ET; nominal, independent of actual bar count)"),
    ("FX_24_5", "any", "5m"): (74880.0, "nominal 288 bars/session × 260 sessions/yr (FX_24_5 Sun 17:00 ET–Fri 17:00 ET; nominal, independent of actual bar count)"),
    ("FX_24_5", "any", "15m"): (24960.0, "nominal 96 bars/session × 260 sessions/yr (FX_24_5 Sun 17:00 ET–Fri 17:00 ET; nominal, independent of actual bar count)"),
    ("FX_24_5", "any", "1h"): (6240.0, "nominal 24 bars/session × 260 sessions/yr (FX_24_5 Sun 17:00 ET–Fri 17:00 ET; nominal, independent of actual bar count)"),
    ("FX_24_5", "any", "4h"): (1560.0, "nominal 6 bars/session × 260 sessions/yr (FX_24_5 Sun 17:00 ET–Fri 17:00 ET; nominal, independent of actual bar count)"),
    ("FX_24_5", "any", "1D"): (260.0, "nominal 260 sessions/yr (FX_24_5 Sun 17:00 ET–Fri 17:00 ET; nominal, independent of actual bar count)"),
    ("FX_24_5", "any", "1W"): (52.0, "nominal 52 weeks/yr (FX_24_5 Sun 17:00 ET–Fri 17:00 ET; nominal, independent of actual bar count)"),
}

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


def _is_na_scalar(value: Any) -> bool:
    if value is None or value is pd.NaT:
        return True
    if isinstance(value, (str, bytes, dict, list, tuple, set)):
        return False
    try:
        return bool(pd.isna(value))
    except Exception:
        return False


def _normalize_iso_datetime_str(value: str) -> str:
    s = value.strip()
    if _ISO_DATE_ONLY_RE.fullmatch(s):
        return s
    if not _ISO_DATETIME_RE.fullmatch(s):
        raise CalendarRangeError(f"Invalid ISO-8601 timestamp bound: {value!r}")
    if len(s) > 10 and s[10] == "t":
        s = s[:10] + "T" + s[11:]
    if "," in s:
        s = s.replace(",", ".", 1)
    if s.endswith(("Z", "z")):
        s = s[:-1] + "+00:00"
    return s


def _parse_iso_date(value: str | dt.date | dt.datetime) -> dt.date:
    if value is None or isinstance(value, bool) or _is_na_scalar(value):
        raise CalendarRangeError(f"Invalid date string: {value!r}")
    if isinstance(value, (dt.datetime, pd.Timestamp)):
        return value.date()
    if isinstance(value, dt.date):
        return value
    if not isinstance(value, str):
        raise CalendarRangeError(f"Invalid date string: {value!r}")
    s = value.strip()
    if _ISO_DATE_ONLY_RE.fullmatch(s):
        try:
            return dt.date.fromisoformat(s)
        except ValueError as exc:
            raise CalendarRangeError(f"Invalid date string: {value!r}") from exc
    if _ISO_DATETIME_RE.fullmatch(s):
        try:
            return dt.datetime.fromisoformat(_normalize_iso_datetime_str(s)).date()
        except ValueError as exc:
            raise CalendarRangeError(f"Invalid date string: {value!r}") from exc
    raise CalendarRangeError(f"Invalid date string: {value!r}")


def is_datetime_bound(value: str | dt.date | dt.datetime | None) -> bool:
    """True when ``value`` specifies a time-of-day instant (not a date-only ``YYYY-MM-DD``)."""
    if value is None or isinstance(value, bool) or _is_na_scalar(value):
        return False
    if isinstance(value, (dt.datetime, pd.Timestamp)):
        return True
    if isinstance(value, dt.date):
        return False
    if not isinstance(value, str):
        return False
    return bool(_ISO_DATETIME_RE.fullmatch(value.strip()))


def _parse_iso_datetime_to_utc(value: str | dt.datetime | pd.Timestamp, default_tz: ZoneInfo | dt.timezone = UTC) -> dt.datetime:
    if value is None or isinstance(value, bool) or _is_na_scalar(value):
        raise CalendarRangeError(f"Invalid ISO-8601 timestamp bound: {value!r}")
    if isinstance(value, pd.Timestamp):
        if value.tzinfo is None:
            return value.tz_localize(default_tz).tz_convert("UTC").to_pydatetime()
        return value.tz_convert("UTC").to_pydatetime()
    if isinstance(value, dt.datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=default_tz).astimezone(UTC)
        return value.astimezone(UTC)
    if not isinstance(value, str):
        raise CalendarRangeError(f"Invalid ISO-8601 timestamp bound: {value!r}")
    s = _normalize_iso_datetime_str(value)
    try:
        parsed = dt.datetime.fromisoformat(s)
    except Exception as exc:
        raise CalendarRangeError(f"Invalid ISO-8601 timestamp bound: {value!r}") from exc
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=default_tz).astimezone(UTC)
    return parsed.astimezone(UTC)


def _parse_iso_timestamp_to_utc(value: str | dt.datetime | pd.Timestamp, default_tz: ZoneInfo | dt.timezone = UTC) -> pd.Timestamp:
    if value is None or isinstance(value, bool) or _is_na_scalar(value):
        raise CalendarRangeError(f"Invalid ISO-8601 timestamp bound: {value!r}")
    if isinstance(value, pd.Timestamp):
        return value.tz_localize(default_tz).tz_convert("UTC") if value.tzinfo is None else value.tz_convert("UTC")
    if isinstance(value, dt.datetime):
        ts = pd.Timestamp(value)
        if pd.isna(ts):
            raise CalendarRangeError(f"Invalid ISO-8601 timestamp bound: {value!r}")
        return ts.tz_localize(default_tz).tz_convert("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")
    if not isinstance(value, str):
        raise CalendarRangeError(f"Invalid ISO-8601 timestamp bound: {value!r}")
    s_iso = _normalize_iso_datetime_str(value)
    try:
        dt.datetime.fromisoformat(s_iso)
        ts = pd.Timestamp(s_iso)
        if pd.isna(ts):
            raise ValueError()
    except Exception as exc:
        raise CalendarRangeError(f"Invalid ISO-8601 timestamp bound: {value!r}") from exc
    return ts.tz_localize(default_tz).tz_convert("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")


def _normalize_session_type_local(session_type: str | None) -> str:
    s = (session_type or "regular").strip().lower().replace("_", "")
    if s in ("regular", "rth", ""):
        return "regular"
    if s in ("extended", "ext"):
        return "extended"
    if s in ("premarket", "pre"):
        return "premarket"
    if s in ("postmarket", "post"):
        return "postmarket"
    raise ValueError(f"Unsupported session_type: {session_type!r}")


def _normalize_interval_local(interval: str | None) -> str:
    if interval is None or not str(interval).strip():
        return "1D"
    raw = str(interval).strip()
    low = raw.lower()
    mapping = {
        "1m": "1m", "1min": "1m", "1": "1m",
        "5m": "5m", "5min": "5m", "5": "5m",
        "15m": "15m", "15min": "15m", "15": "15m",
        "1h": "1h", "60m": "1h", "60": "1h", "1hr": "1h", "hourly": "1h",
        "4h": "4h", "240m": "4h", "240": "4h", "4hr": "4h",
        "1d": "1D", "d": "1D", "daily": "1D", "day": "1D",
        "1w": "1W", "w": "1W", "1wk": "1W", "weekly": "1W", "week": "1W",
    }
    if low in mapping:
        return mapping[low]
    raise CalendarRangeError(f"Unsupported interval for calendar operation: {interval!r}")


def is_intraday_interval(interval: str | None) -> bool:
    """True for ``1m``, ``5m``, ``15m``, ``1h``, ``4h``."""
    try:
        return _normalize_interval_local(interval) in INTRADAY_INTERVALS
    except CalendarRangeError:
        return False


@functools.lru_cache(maxsize=8)
def _load_xcals_calendar(calendar_id: str, start: str = _DEFAULT_CAL_START, end: str = _DEFAULT_CAL_END) -> Any:
    # Legacy CSV calculations only need the nominal factors, not the exchange database.
    import exchange_calendars as xcals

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

    def session_window_bounds(
        self,
        session_date: str | dt.date | dt.datetime,
        session_type: str = "regular",
    ) -> SessionBounds:
        """Returns UTC open/close bounds for one session under ``regular``, ``extended``, ``premarket``, or ``postmarket``."""
        norm_sess = _normalize_session_type_local(session_type)
        base = self.session_bounds(session_date)
        if self.calendar_id not in ("XNYS", "XNAS") or norm_sess == "regular":
            return base
        d = _parse_iso_date(session_date)
        pre_open_utc = dt.datetime(d.year, d.month, d.day, 4, 0, 0, tzinfo=ET).astimezone(UTC)
        post_close_utc = base.close_utc + dt.timedelta(hours=4)  # 20:00 ET normal, 17:00 ET early close
        if norm_sess == "premarket":
            op_utc, cl_utc = pre_open_utc, base.open_utc
        elif norm_sess == "postmarket":
            op_utc, cl_utc = base.close_utc, post_close_utc
        else:  # extended
            op_utc, cl_utc = pre_open_utc, post_close_utc
        return SessionBounds(
            calendar_id=self.calendar_id,
            session_date=base.session_date,
            open_utc=op_utc,
            close_utc=cl_utc,
            exchange_timezone=self.exchange_timezone,
            is_early_close=base.is_early_close,
        )

    def expected_bars_in_session(
        self,
        session_date: str | dt.date | dt.datetime,
        interval: str,
        session_type: str = "regular",
    ) -> list[tuple[dt.datetime, dt.datetime]]:
        """Returns ``[(bar_open_utc, bar_close_utc), ...]`` for one trading session.

        Matches live-verified ``tradingview-rs 0.4.7`` bar stamps:
          - US equities ``regular``: anchored at 09:30 ET (1h: 09:30..15:30; 4h: 09:30, 13:30; early close 13:00 ET).
          - US equities ``extended``: anchored at 04:00 ET (1h: 04:00..19:00 normal, 04:00..16:00 early close).
          - US equities ``premarket``: 04:00–09:30 ET; ``postmarket``: reg_close to reg_close+4h.
          - ``FX_24_5``: anchored at (d-1) 17:00 ET (4h: 17:00, 21:00, 01:00, 05:00, 09:00, 13:00 ET).
          - ``CRYPTO_24_7``: continuous 00:00–24:00 UTC.
        """
        norm_iv = _normalize_interval_local(interval)
        norm_sess = _normalize_session_type_local(session_type)
        bounds = self.session_window_bounds(session_date, norm_sess)
        if norm_iv == "1D":
            return [(bounds.open_utc, bounds.close_utc)]
        if norm_iv == "1W":
            weeks = self.expected_weeks(session_date, session_date)
            return [(w[0], w[1]) for w in weeks]
        step = dt.timedelta(minutes=INTERVAL_MINUTES[norm_iv])
        bars: list[tuple[dt.datetime, dt.datetime]] = []
        cur = bounds.open_utc
        while cur < bounds.close_utc:
            end_bar = min(cur + step, bounds.close_utc)
            bars.append((cur, end_bar))
            cur = cur + step
        return bars

    def expected_weeks(
        self,
        start_date: str | dt.date | dt.datetime,
        end_date: str | dt.date | dt.datetime,
    ) -> list[tuple[dt.datetime, dt.datetime, str]]:
        """Returns ``[(week_open_utc, week_close_utc, iso_week_key), ...]`` covering ``[start_date, end_date]``.

        For US equities, ``week_open_utc`` is the first trading session's regular open (09:30 ET,
        including Tuesday 09:30 ET after Monday holidays) and ``week_close_utc`` is the last
        trading session's regular close (Friday 16:00 ET, 13:00 ET early close, or Thursday after Good Friday).
        For ``FX_24_5``, each week runs Sunday 17:00 ET through Friday 17:00 ET.
        For ``CRYPTO_24_7``, each week runs Monday 00:00 UTC through next Monday 00:00 UTC.
        """
        start_d = _parse_iso_date(start_date)
        end_d = _parse_iso_date(end_date)
        self._validate_range(start_d, end_d)
        pad_start = start_d - dt.timedelta(days=7)
        pad_end = end_d + dt.timedelta(days=7)
        if self.calendar_id in ("XNYS", "XNAS"):
            if pad_start < self.first_supported_date:
                pad_start = start_d
            if pad_end > self.last_supported_date:
                pad_end = end_d
        all_sessions = self.expected_sessions(pad_start, pad_end)
        in_range_weeks: set[tuple[int, int]] = set()
        for ds in all_sessions:
            d_obj = dt.date.fromisoformat(ds)
            if start_d <= d_obj <= end_d:
                iso = d_obj.isocalendar()
                in_range_weeks.add((int(iso.year), int(iso.week)))
        if not in_range_weeks:
            return []
        by_week: dict[tuple[int, int], list[str]] = {}
        for ds in all_sessions:
            d_obj = dt.date.fromisoformat(ds)
            iso = d_obj.isocalendar()
            wk = (int(iso.year), int(iso.week))
            if wk in in_range_weeks:
                by_week.setdefault(wk, []).append(ds)
        out: list[tuple[dt.datetime, dt.datetime, str]] = []
        for wk in sorted(by_week.keys()):
            sess_list = by_week[wk]
            first_b = self.session_bounds(sess_list[0])
            last_b = self.session_bounds(sess_list[-1])
            out.append((first_b.open_utc, last_b.close_utc, f"{wk[0]}-W{wk[1]:02d}"))
        return out

    def expected_bars(
        self,
        start_utc: dt.datetime | pd.Timestamp | str,
        end_utc: dt.datetime | pd.Timestamp | str,
        interval: str,
        session_type: str = "regular",
    ) -> list[tuple[dt.datetime, dt.datetime]]:
        """Returns all expected ``(bar_open_utc, bar_close_utc)`` intersecting ``[start_utc, end_utc]``."""
        norm_iv = _normalize_interval_local(interval)
        norm_sess = _normalize_session_type_local(session_type)
        s_utc = _parse_iso_datetime_to_utc(start_utc, UTC) if isinstance(start_utc, str) and is_datetime_bound(start_utc) else (
            self.parse_bound_to_utc(start_utc, is_end=False) if isinstance(start_utc, str) else _ensure_utc(start_utc)
        )
        e_utc = _parse_iso_datetime_to_utc(end_utc, UTC) if isinstance(end_utc, str) and is_datetime_bound(end_utc) else (
            self.parse_bound_to_utc(end_utc, is_end=True) if isinstance(end_utc, str) else _ensure_utc(end_utc)
        )
        if e_utc < s_utc:
            raise CalendarRangeError(f"end_utc {e_utc.isoformat()} precedes start_utc {s_utc.isoformat()}")
        s_date = s_utc.astimezone(self._tz).date() - dt.timedelta(days=1)
        e_date = e_utc.astimezone(self._tz).date() + dt.timedelta(days=1)
        if self.calendar_id in ("XNYS", "XNAS"):
            s_date = max(s_date, self.first_supported_date)
            e_date = min(e_date, self.last_supported_date)
        if norm_iv == "1W":
            weeks = self.expected_weeks(s_date, e_date)
            return [(w[0], w[1]) for w in weeks if w[0] <= e_utc and w[1] > s_utc]
        sessions = self.expected_sessions(s_date, e_date)
        bars: list[tuple[dt.datetime, dt.datetime]] = []
        for ds in sessions:
            for b_open, b_close in self.expected_bars_in_session(ds, norm_iv, norm_sess):
                if b_open >= s_utc and b_open <= e_utc:
                    bars.append((b_open, b_close))
        return bars

    def bar_close_utc(
        self,
        bar_ts_utc: dt.datetime | pd.Timestamp | int | float,
        interval: str = "1D",
        session_type: str = "regular",
        *,
        provider_hint: str | None = None,
    ) -> dt.datetime:
        """Computes exact UTC close timestamp for a bar given its open timestamp, interval, and session mode."""
        norm_iv = _normalize_interval_local(interval)
        norm_sess = _normalize_session_type_local(session_type)
        bar_dt = _ensure_utc(bar_ts_utc)
        if norm_iv == "1D":
            sd = self.utc_to_session_date(bar_dt, provider_hint=provider_hint)
            return self.session_window_bounds(sd, norm_sess).close_utc
        if norm_iv == "1W":
            sd = self.utc_to_session_date(bar_dt, provider_hint=provider_hint)
            weeks = self.expected_weeks(sd, sd)
            if weeks:
                return weeks[0][1]
            return bar_dt + dt.timedelta(days=5)
        step = dt.timedelta(minutes=INTERVAL_MINUTES[norm_iv])
        sd = self.utc_to_session_date(bar_dt, provider_hint=provider_hint)
        if self.is_session(sd):
            bounds = self.session_window_bounds(sd, norm_sess)
            if bounds.open_utc <= bar_dt < bounds.close_utc:
                return min(bar_dt + step, bounds.close_utc)
        return bar_dt + step

    def parse_bound_to_utc(
        self,
        value: str | dt.date | dt.datetime | pd.Timestamp,
        *,
        is_end: bool = False,
    ) -> dt.datetime:
        """Parses date-only ``YYYY-MM-DD`` (inclusive exchange-local end) OR exact ISO-8601 instant to UTC.

        For date-only ``end`` bounds, returns the inclusive end instant ``end_exclusive - 1 microsecond``
        so callers never truncate intraday bars at midnight or lose exchange-local final bars.
        """
        if is_datetime_bound(value):
            return _parse_iso_datetime_to_utc(value, UTC)
        d = _parse_iso_date(value)
        s_utc, e_excl_utc = self.date_range_to_utc_half_open_bounds(d, d)
        return (e_excl_utc - dt.timedelta(microseconds=1)) if is_end else s_utc

    def validate_bounds(
        self,
        start: str | dt.date | dt.datetime | pd.Timestamp | None,
        end: str | dt.date | dt.datetime | pd.Timestamp | None,
    ) -> None:
        """Validates chronological bound ordering using exchange-local inclusive end-of-day for date-only bounds."""
        if start is None or end is None:
            return
        if is_datetime_bound(start) or is_datetime_bound(end):
            s_ts = (
                _parse_iso_timestamp_to_utc(start, UTC)
                if is_datetime_bound(start)
                else pd.Timestamp(self.parse_bound_to_utc(start, is_end=False))
            )
            end_is_instant = is_datetime_bound(end)
            e_ts = (
                _parse_iso_timestamp_to_utc(end, UTC)
                if end_is_instant
                else pd.Timestamp(self.date_range_to_utc_half_open_bounds(_parse_iso_date(end), _parse_iso_date(end))[1])
            )
            if (e_ts < s_ts) if end_is_instant else (e_ts <= s_ts):
                raise CalendarRangeError(f"end {end!r} precedes start {start!r}")
            return
        start_d = _parse_iso_date(start)
        end_d = _parse_iso_date(end)
        if end_d < start_d:
            raise CalendarRangeError(f"end_date {end_d} precedes start_date {start_d}")

    def bounds_to_utc_half_open(
        self,
        start: str | dt.date | dt.datetime | pd.Timestamp,
        end: str | dt.date | dt.datetime | pd.Timestamp,
    ) -> tuple[dt.datetime, dt.datetime]:
        """Returns half-open ``[start_inclusive_utc, end_exclusive_utc)`` for date-only OR ISO-8601 instant bounds."""
        self.validate_bounds(start, end)
        if not is_datetime_bound(start) and not is_datetime_bound(end):
            return self.date_range_to_utc_half_open_bounds(start, end)
        s_utc = self.parse_bound_to_utc(start, is_end=False)
        if is_datetime_bound(end):
            e_excl = _parse_iso_datetime_to_utc(end, UTC) + dt.timedelta(microseconds=1)
        else:
            e_excl = self.date_range_to_utc_half_open_bounds(_parse_iso_date(end), _parse_iso_date(end))[1]
        if e_excl <= s_utc:
            raise CalendarRangeError(f"end {end!r} precedes start {start!r}")
        return s_utc, e_excl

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

    def filter_df_by_bounds(
        self,
        df: pd.DataFrame,
        start: str | dt.date | dt.datetime | pd.Timestamp | None = None,
        end: str | dt.date | dt.datetime | pd.Timestamp | None = None,
        *,
        interval: str = "1D",
        session_type: str = "regular",
        provider_hint: str | None = None,
    ) -> pd.DataFrame:
        """Filters a UTC-indexed OHLCV DataFrame using exact instants or inclusive exchange-local dates."""
        _ = _normalize_session_type_local(session_type)
        norm_iv = _normalize_interval_local(interval)
        if start is None and end is None:
            return df.copy()
        if is_datetime_bound(start) or is_datetime_bound(end):
            s_ts = (
                _parse_iso_timestamp_to_utc(start, UTC)
                if (start is not None and is_datetime_bound(start))
                else (pd.Timestamp(self.parse_bound_to_utc(start, is_end=False)) if start is not None else None)
            )
            end_is_instant = end is not None and is_datetime_bound(end)
            e_ts = (
                _parse_iso_timestamp_to_utc(end, UTC)
                if end_is_instant
                else (
                    pd.Timestamp(self.date_range_to_utc_half_open_bounds(_parse_iso_date(end), _parse_iso_date(end))[1])
                    if end is not None
                    else None
                )
            )
            if s_ts is not None and e_ts is not None:
                if (e_ts < s_ts) if end_is_instant else (e_ts <= s_ts):
                    raise CalendarRangeError(f"end {end!r} precedes start {start!r}")
            if df.empty:
                return df.copy()
            idx_utc = df.index.tz_convert("UTC") if getattr(df.index, "tz", None) is not None else df.index.tz_localize("UTC")
            mask = pd.Series(True, index=df.index)
            if s_ts is not None:
                mask &= (idx_utc >= s_ts)
            if e_ts is not None:
                mask &= (idx_utc <= e_ts) if end_is_instant else (idx_utc < e_ts)
            return df.loc[mask.to_numpy()].copy()
        if norm_iv in INTRADAY_INTERVALS and not df.empty and getattr(df.index, "tz", None) is not None:
            s_utc = self.date_range_to_utc_half_open_bounds(start, start)[0] if start is not None else None
            e_excl = self.date_range_to_utc_half_open_bounds(end, end)[1] if end is not None else None
            if s_utc is not None and e_excl is not None and e_excl <= s_utc:
                raise CalendarRangeError(f"end_date {end!r} precedes start_date {start!r}")
            idx_utc = df.index.tz_convert("UTC")
            mask = pd.Series(True, index=df.index)
            if s_utc is not None:
                mask &= (idx_utc >= pd.Timestamp(s_utc))
            if e_excl is not None:
                mask &= (idx_utc < pd.Timestamp(e_excl))
            return df.loc[mask.to_numpy()].copy()
        return self.filter_df_by_session_dates(df, start, end, provider_hint=provider_hint)

    def filter_df_by_session_dates(
        self,
        df: pd.DataFrame,
        start_date: str | dt.date | dt.datetime | None = None,
        end_date: str | dt.date | dt.datetime | None = None,
        *,
        provider_hint: str | None = None,
    ) -> pd.DataFrame:
        """Filters a UTC-indexed OHLCV DataFrame strictly by logical trading session dates (or exact instants).

        Supports two-sided, start-only, end-only, single-day, exact ISO instants, and DST-spanning
        windows consistently across ``XNYS``, ``XNAS``, ``CRYPTO_24_7``, and ``FX_24_5`` (H-06).
        """
        if is_datetime_bound(start_date) or is_datetime_bound(end_date):
            s_ts = (
                _parse_iso_timestamp_to_utc(start_date, UTC)
                if (start_date is not None and is_datetime_bound(start_date))
                else (pd.Timestamp(self.parse_bound_to_utc(start_date, is_end=False)) if start_date is not None else None)
            )
            end_is_instant = end_date is not None and is_datetime_bound(end_date)
            e_ts = (
                _parse_iso_timestamp_to_utc(end_date, UTC)
                if end_is_instant
                else (
                    pd.Timestamp(self.date_range_to_utc_half_open_bounds(_parse_iso_date(end_date), _parse_iso_date(end_date))[1])
                    if end_date is not None
                    else None
                )
            )
            if s_ts is not None and e_ts is not None:
                if (e_ts < s_ts) if end_is_instant else (e_ts <= s_ts):
                    raise CalendarRangeError(f"end_date {end_date} precedes start_date {start_date}")
            if df.empty:
                return df.copy()
            idx_utc = df.index.tz_convert("UTC") if getattr(df.index, "tz", None) is not None else df.index.tz_localize("UTC")
            mask_arr = pd.Series(True, index=df.index)
            if s_ts is not None:
                mask_arr &= (idx_utc >= s_ts)
            if e_ts is not None:
                mask_arr &= (idx_utc <= e_ts) if end_is_instant else (idx_utc < e_ts)
            return df.loc[mask_arr.to_numpy()].copy()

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
        session_type: str = "regular",
    ) -> str:
        """Returns the most recent logical YYYY-MM-DD session whose bar should be finalized."""
        now = self._now_utc(now_utc)
        delay = max(0, int(feed_delay_sec))
        lag = dt.timedelta(seconds=delay + max(0, int(grace_sec)))
        cursor = now.astimezone(self._tz).date() + dt.timedelta(days=1)
        for _ in range(20):
            if self.is_session(cursor):
                bounds = self.session_window_bounds(cursor, session_type)
                if now >= bounds.close_utc + lag:
                    return cursor.isoformat()
            cursor -= dt.timedelta(days=1)
        raise CalendarRangeError(f"Could not locate finalized session prior to {now.isoformat()} on {self.calendar_id}")

    def latest_expected_finalized_bar(
        self,
        interval: str = "1D",
        session_type: str = "regular",
        *,
        now_utc: dt.datetime | None = None,
        feed_delay_sec: int = 0,
        grace_sec: int = FINALIZATION_GRACE_SECONDS,
    ) -> tuple[dt.datetime, dt.datetime]:
        """Returns ``(bar_open_utc, bar_close_utc)`` for the most recent finalized bar on this calendar."""
        norm_iv = _normalize_interval_local(interval)
        norm_sess = _normalize_session_type_local(session_type)
        now = self._now_utc(now_utc)
        lag = dt.timedelta(seconds=max(0, int(feed_delay_sec)) + max(0, int(grace_sec)))
        if norm_iv == "1D":
            sess = self.latest_expected_finalized_session(now_utc=now, feed_delay_sec=feed_delay_sec, grace_sec=grace_sec, session_type=norm_sess)
            b = self.session_window_bounds(sess, norm_sess)
            return b.open_utc, b.close_utc
        if norm_iv == "1W":
            end_d = now.astimezone(self._tz).date() + dt.timedelta(days=2)
            start_d = end_d - dt.timedelta(days=28)
            for w_open, w_close, _wk in reversed(self.expected_weeks(start_d, end_d)):
                if now >= w_close + lag:
                    return w_open, w_close
            raise CalendarRangeError(f"Could not locate finalized 1W bar prior to {now.isoformat()} on {self.calendar_id}")
        cursor = now.astimezone(self._tz).date() + dt.timedelta(days=1)
        for _ in range(20):
            if self.is_session(cursor):
                bars = self.expected_bars_in_session(cursor, norm_iv, norm_sess)
                for b_open, b_close in reversed(bars):
                    if now >= b_close + lag:
                        return b_open, b_close
            cursor -= dt.timedelta(days=1)
        raise CalendarRangeError(f"Could not locate finalized {norm_iv} bar prior to {now.isoformat()} on {self.calendar_id}")

    def is_cache_fresh(
        self,
        last_finalized_bar_utc: dt.datetime | pd.Timestamp | int | float | None,
        *,
        interval: str = "1D",
        session_type: str = "regular",
        now_utc: dt.datetime | None = None,
        feed_delay_sec: int = 0,
        provider_hint: str | None = None,
    ) -> bool:
        if last_finalized_bar_utc is None:
            return False
        norm_iv = _normalize_interval_local(interval)
        norm_sess = _normalize_session_type_local(session_type)
        if norm_iv == "1D":
            cached_session = self.utc_to_session_date(last_finalized_bar_utc, provider_hint=provider_hint)
            latest_exp = self.latest_expected_finalized_session(now_utc, feed_delay_sec=feed_delay_sec, session_type=norm_sess)
            return cached_session >= latest_exp
        last_dt = _ensure_utc(last_finalized_bar_utc)
        latest_open, _latest_close = self.latest_expected_finalized_bar(
            norm_iv, norm_sess, now_utc=now_utc, feed_delay_sec=feed_delay_sec
        )
        return last_dt >= latest_open

    def evaluate_bar_finalization(
        self,
        bar_ts_utc: dt.datetime | pd.Timestamp | int | float,
        last_bar_complete: bool | None,
        *,
        interval: str = "1D",
        session_type: str = "regular",
        now_utc: dt.datetime | None = None,
        feed_delay_sec: int | None = None,
        grace_sec: int = FINALIZATION_GRACE_SECONDS,
        provider_hint: str | None = None,
    ) -> FinalizationDecision:
        """Determines whether the newest bar is finalized, provisional, inferred, or unknown.

        When ``last_bar_complete is None``, uses ``bar_close_utc + feed_delay + 5s`` grace.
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
        # Unknown from upstream: attempt bar close + feed delay + grace
        if feed_delay_sec is None:
            return FinalizationDecision(
                status="unknown",
                is_finalized=None,
                reason="last_bar_complete_none_and_feed_delay_unknown",
            )
        try:
            exp_close = self.bar_close_utc(
                bar_ts_utc, interval=interval, session_type=session_type, provider_hint=provider_hint
            )
        except Exception as exc:
            return FinalizationDecision(
                status="unknown",
                is_finalized=None,
                reason=f"session_bounds_unavailable: {exc}",
            )
        now = self._now_utc(now_utc)
        cutoff = exp_close + dt.timedelta(seconds=max(0, int(feed_delay_sec)) + max(0, int(grace_sec)))
        if now >= cutoff:
            return FinalizationDecision(
                status="inferred_finalized",
                is_finalized=True,
                reason="calendar_close_plus_delay_and_grace_elapsed",
                inferred_from_calendar=True,
                expected_close_utc=exp_close.isoformat(),
                evaluation_cutoff_utc=cutoff.isoformat(),
            )
        return FinalizationDecision(
            status="provisional",
            is_finalized=False,
            reason="session_still_open_or_within_delay_grace",
            inferred_from_calendar=True,
            expected_close_utc=exp_close.isoformat(),
            evaluation_cutoff_utc=cutoff.isoformat(),
        )

    def analyze_intraday_bar_gaps(
        self,
        actual_timestamps_utc: Sequence[dt.datetime | pd.Timestamp],
        start_utc: dt.datetime | pd.Timestamp | str,
        end_utc: dt.datetime | pd.Timestamp | str,
        interval: str,
        session_type: str = "regular",
        *,
        provider_hint: str | None = None,
    ) -> dict[str, Any]:
        """Evaluates intraday bar coverage within expected exchange sessions (handling early closes & DST)."""
        norm_iv = _normalize_interval_local(interval)
        norm_sess = _normalize_session_type_local(session_type)
        expected_pairs = self.expected_bars(start_utc, end_utc, norm_iv, norm_sess)
        expected_opens = [b[0] for b in expected_pairs]
        expected_epoch_set = {int(t.timestamp()) for t in expected_opens}
        actual_dt = [_ensure_utc(t) for t in actual_timestamps_utc]
        actual_epoch_set = {int(t.timestamp()) for t in actual_dt}

        present = [t for t in expected_opens if int(t.timestamp()) in actual_epoch_set]
        missing_all = [t for t in expected_opens if int(t.timestamp()) not in actual_epoch_set]
        unexpected = sorted({t.isoformat() for t in actual_dt if int(t.timestamp()) not in expected_epoch_set})

        if not present:
            leading = [t.isoformat() for t in missing_all]
            trailing: list[str] = []
            interior: list[str] = []
        else:
            first_i = expected_opens.index(present[0])
            last_i = expected_opens.index(present[-1])
            leading = [t.isoformat() for t in expected_opens[:first_i] if int(t.timestamp()) not in actual_epoch_set]
            trailing = [t.isoformat() for t in expected_opens[last_i + 1:] if int(t.timestamp()) not in actual_epoch_set]
            interior = [t.isoformat() for t in expected_opens[first_i:last_i + 1] if int(t.timestamp()) not in actual_epoch_set]

        denom = len(expected_opens)
        missing_bar_pct = (len(missing_all) / denom) if denom > 0 else 0.0
        missing_interior_pct = (len(interior) / denom) if denom > 0 else 0.0

        # Session-level rollups for compatibility with CoverageReport session fields
        exp_sessions_set = {self.utc_to_session_date(t, provider_hint=provider_hint) for t in expected_opens}
        act_sessions_set = {self.utc_to_session_date(t, provider_hint=provider_hint) for t in actual_dt}
        missing_sessions = sorted(exp_sessions_set - act_sessions_set)
        return {
            "calendar_id": self.calendar_id,
            "interval": norm_iv,
            "session_type": norm_sess,
            "expected_bars_count": denom,
            "actual_expected_present_bars": len(present),
            "missing_bars_count": len(missing_all),
            "missing_bar_pct": missing_bar_pct,
            "leading_missing_bars": leading,
            "trailing_missing_bars": trailing,
            "interior_missing_bars": interior,
            "missing_interior_pct": missing_interior_pct,
            "unexpected_bars": unexpected,
            "expected_sessions_count": len(exp_sessions_set),
            "actual_sessions_count": len(act_sessions_set & exp_sessions_set),
            "missing_sessions": missing_sessions,
        }

    def analyze_weekly_gaps(
        self,
        actual_timestamps_utc: Sequence[dt.datetime | pd.Timestamp],
        start_date: str | dt.date | dt.datetime,
        end_date: str | dt.date | dt.datetime,
        *,
        provider_hint: str | None = None,
    ) -> dict[str, Any]:
        """Evaluates weekly ``1W`` bar coverage against exchange ISO weeks (handles Monday holidays & Good Friday)."""
        weeks = self.expected_weeks(start_date, end_date)
        exp_keys = [w[2] for w in weeks]
        exp_key_set = set(exp_keys)

        def _wk_key(ts: dt.datetime) -> str:
            sd = self.utc_to_session_date(ts, provider_hint=provider_hint)
            iso = dt.date.fromisoformat(sd).isocalendar()
            return f"{int(iso.year)}-W{int(iso.week):02d}"

        actual_keys = {_wk_key(_ensure_utc(t)) for t in actual_timestamps_utc}
        present = [k for k in exp_keys if k in actual_keys]
        missing_all = [k for k in exp_keys if k not in actual_keys]
        unexpected = sorted(actual_keys - exp_key_set)
        if not present:
            leading = list(missing_all)
            trailing: list[str] = []
            interior: list[str] = []
        else:
            fi = exp_keys.index(present[0])
            li = exp_keys.index(present[-1])
            leading = [k for k in exp_keys[:fi] if k not in actual_keys]
            trailing = [k for k in exp_keys[li + 1:] if k not in actual_keys]
            interior = [k for k in exp_keys[fi:li + 1] if k not in actual_keys]
        denom = len(exp_keys)
        return {
            "calendar_id": self.calendar_id,
            "expected_weeks_count": denom,
            "actual_expected_present_count": len(present),
            "leading_missing": leading,
            "trailing_missing": trailing,
            "interior_missing": interior,
            "max_consecutive_interior_missing": _max_consec_missing(exp_keys, set(interior)),
            "missing_interior_pct": (len(interior) / denom) if denom > 0 else 0.0,
            "missing_interior_denominator": denom,
            "unexpected_weeks": unexpected,
        }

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


def _max_consec_missing(ordered: Sequence[str], missing_set: set[str]) -> int:
    best = 0
    cur = 0
    for item in ordered:
        if item in missing_set:
            cur += 1
            if cur > best:
                best = cur
        else:
            cur = 0
    return best


def annualize_return(total_return: float, exponent: float) -> float | None:
    """Return null when compounding a short window exceeds finite JSON numbers."""
    try:
        result = math.pow(1.0 + float(total_return), float(exponent)) - 1.0
    except (OverflowError, ValueError):
        return None
    return result if math.isfinite(result) else None


def get_annualization_factor(
    calendar_id: str | None,
    interval: str = "1D",
    session_type: str = "regular",
) -> tuple[float, str]:
    """Returns Section 9.3 ``(nominal_factor, basis_disclosure)`` independent of realized bar count."""
    norm_iv = _normalize_interval_local(interval)
    norm_sess = _normalize_session_type_local(session_type)
    cid = (calendar_id or "XNYS").strip().upper()
    if cid == "CRYPTO_24_7":
        key = ("CRYPTO_24_7", "any", norm_iv)
    elif cid == "FX_24_5":
        key = ("FX_24_5", "any", norm_iv)
    else:
        key = ("US_EQ", norm_sess, norm_iv)
    return _ANNUALIZATION_TABLE[key]


def format_series_timestamp(
    ts: dt.datetime | pd.Timestamp | int | float,
    interval: str = "1D",
    calendar: MarketCalendar | None = None,
    *,
    provider_hint: str | None = None,
) -> dict[str, Any]:
    """Emits the dual-field time contract: ``{date, timestamp, exchange_date}``.

    - ``date``: ``YYYY-MM-DD`` for ``1D`` / ``1W``, UTC ISO-8601 ``YYYY-MM-DDTHH:MM:SSZ`` for intraday.
    - ``timestamp``: Unix epoch seconds (int, UTC).
    - ``exchange_date``: logical ``YYYY-MM-DD`` session date on ``calendar`` (or UTC date if naive/no calendar).
    """
    norm_iv = _normalize_interval_local(interval)
    if isinstance(ts, (int, float)):
        utc_dt = dt.datetime.fromtimestamp(float(ts), tz=UTC)
    elif isinstance(ts, pd.Timestamp):
        if ts.tzinfo is None:
            if calendar is not None and calendar.calendar_id in ("XNYS", "XNAS", "FX_24_5") and norm_iv in ("1D", "1W"):
                # Naive logical session date for legacy CSV / daily session DataFrame
                d_str = ts.strftime("%Y-%m-%d")
                if calendar.is_session(d_str):
                    utc_dt = calendar.session_bounds(d_str).close_utc
                else:
                    utc_dt = ts.tz_localize("UTC").to_pydatetime()
                return {
                    "date": d_str,
                    "timestamp": int(utc_dt.timestamp()),
                    "exchange_date": d_str,
                }
            utc_dt = ts.tz_localize("UTC").to_pydatetime()
        else:
            utc_dt = ts.tz_convert("UTC").to_pydatetime()
    elif isinstance(ts, dt.datetime):
        utc_dt = ts.replace(tzinfo=UTC) if ts.tzinfo is None else ts.astimezone(UTC)
    else:
        parsed = pd.Timestamp(ts)
        utc_dt = (parsed.tz_localize("UTC") if parsed.tzinfo is None else parsed.tz_convert("UTC")).to_pydatetime()

    if calendar is not None:
        ex_date = calendar.utc_to_session_date(utc_dt, provider_hint=provider_hint)
    else:
        ex_date = utc_dt.strftime("%Y-%m-%d")

    date_str = utc_dt.strftime("%Y-%m-%dT%H:%M:%SZ") if norm_iv in INTRADAY_INTERVALS else ex_date
    return {
        "date": date_str,
        "timestamp": int(utc_dt.timestamp()),
        "exchange_date": ex_date,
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
