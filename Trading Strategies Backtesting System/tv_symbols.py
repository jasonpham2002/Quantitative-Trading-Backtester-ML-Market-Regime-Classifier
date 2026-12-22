"""Canonical TradingView symbol identity, validation, curated mappings & symbol_search/v3 resolver.

Phase 1B rules:
  - Strict canonical regex: ``^[A-Z0-9._-]{1,20}(:[A-Z0-9._!&^-]{1,24})?$``
    Rejects ``/``, ``\\``, ``..``, whitespace, control chars, HTML markup, empty parts.
  - Preserves ``COINBASE:BTCUSD`` (USD) distinct from ``BINANCE:BTCUSDT`` (USDT).
  - Prefers verified ``prefix`` over ``source_id`` when they differ (e.g., FXCM ``prefix="FX"``
    vs ``source_id="FXCM"``), preserves ``display_exchange`` separately, and disambiguates
    ``type`` (e.g., crypto ``spot`` vs ``futures``).
  - Never silently picks rank-0 on ambiguous bare tickers; raises ``AmbiguousSymbolError``.
  - Validates returned ``SymbolInfo.id`` on every historical retrieval.
  - Loop-safe ``httpx`` ownership: never shares one ``AsyncClient`` across event loops.
  - Injectable ``cache_root`` with atomic ``fcntl.flock``-protected ``symbol_cache.json``.
"""

from __future__ import annotations

import asyncio
from dataclasses import asdict, dataclass
import fcntl
import json
import math
import os
from pathlib import Path
import re
import shutil
import threading
import time
from typing import Any, Callable

import httpx

CANONICAL_SYMBOL_RE = re.compile(r"^[A-Z0-9._-]{1,20}(:[A-Z0-9._!&^-]{1,24})?$")
_HTML_TAG_RE = re.compile(r"<[^>]+>")
_CONTROL_RE = re.compile(r"[\x00-\x1f\x7f]")

SEARCH_URL = "https://symbol-search.tradingview.com/symbol_search/v3/"
SEARCH_HEADERS = {"Origin": "https://www.tradingview.com", "User-Agent": "Mozilla/5.0"}

CRYPTO_EXCHANGES: frozenset[str] = frozenset(
    {"BINANCE", "COINBASE", "BYBIT", "OKX", "KRAKEN", "BITSTAMP", "BITFINEX"}
)
FX_EXCHANGES: frozenset[str] = frozenset(
    {"FX_IDC", "FX", "FXCM", "OANDA", "PEPPERSTONE", "FOREXCOM"}
)


class InvalidSymbolError(ValueError):
    """Raised when a symbol string violates the canonical safe grammar."""


class SymbolResolutionError(RuntimeError):
    """Raised when symbol resolution fails due to transport or missing symbol."""


class OfflineSymbolUnavailableError(SymbolResolutionError):
    """Raised by ``resolve_offline`` when a bare symbol cannot be resolved without network (H-07)."""


def _redact_http_text(text: str) -> str:
    return re.sub(
        r"(session(?:_signature|_hash)?|auth_token|device_token|token|password|cookie|authorization)\s*[=:]\s*['\"]?[^'\"\s,;}{]+",
        lambda m: f"{m.group(1)}=[REDACTED]",
        str(text or ""),
        flags=re.IGNORECASE,
    )


def _fsync_dir(dir_path: Path) -> None:
    try:
        fd = os.open(str(dir_path), os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass


class AmbiguousSymbolError(SymbolResolutionError):
    """Raised when a bare symbol matches multiple distinct instruments."""

    def __init__(self, query: str, candidates: list[dict[str, Any]], message: str | None = None) -> None:
        self.query = query
        self.candidates = candidates
        detail = message or (
            f"Ambiguous symbol '{query}': matched {len(candidates)} candidate(s) — "
            + ", ".join(c.get("canonical_symbol", "?") for c in candidates[:5])
        )
        super().__init__(detail)


class SymbolIdentityMismatchError(SymbolResolutionError):
    """Raised when historical response SymbolInfo.id does not match requested canonical identity."""

    def __init__(self, expected_canonical: str, returned_id: str | None) -> None:
        self.expected_canonical = expected_canonical
        self.returned_id = returned_id
        super().__init__(
            f"Historical response identity mismatch: expected '{expected_canonical}', got '{returned_id}'"
        )


def validate_symbol_input(raw: Any) -> str:
    """Validates and normalizes a raw ticker or EXCHANGE:SYMBOL string before any network/path use."""
    if not isinstance(raw, str):
        raise InvalidSymbolError(f"Symbol must be a string, got {type(raw).__name__}")
    if _CONTROL_RE.search(raw):
        raise InvalidSymbolError(f"Symbol contains control characters: {raw!r}")
    if _HTML_TAG_RE.search(raw):
        raise InvalidSymbolError(f"Symbol contains HTML markup: {raw!r}")
    if "/" in raw or "\\" in raw:
        raise InvalidSymbolError(f"Symbol contains illegal slash character: {raw!r}")
    if any(ch.isspace() for ch in raw.strip()):
        raise InvalidSymbolError(f"Symbol contains whitespace: {raw!r}")
    if ".." in raw:
        raise InvalidSymbolError(f"Symbol contains path traversal sequence '..': {raw!r}")
    cleaned = raw.strip().upper()
    if not cleaned:
        raise InvalidSymbolError("Symbol cannot be empty")
    if cleaned.count(":") > 1:
        raise InvalidSymbolError(f"Symbol contains multiple ':' separators: {raw!r}")
    if cleaned.startswith(":") or cleaned.endswith(":"):
        raise InvalidSymbolError(f"Symbol has empty exchange or symbol component: {raw!r}")
    if not CANONICAL_SYMBOL_RE.match(cleaned):
        raise InvalidSymbolError(
            f"Symbol {raw!r} does not match canonical pattern {CANONICAL_SYMBOL_RE.pattern}"
        )
    return cleaned


def split_canonical_symbol(canonical: str) -> tuple[str, str]:
    """Splits ``EXCHANGE:SYMBOL`` into ``(provider_symbol, provider_exchange)`` for tradingview-rs calls."""
    norm = validate_symbol_input(canonical)
    if ":" not in norm:
        raise InvalidSymbolError(f"Expected canonical EXCHANGE:SYMBOL, got {canonical!r}")
    exch, sym = norm.split(":", 1)
    return sym, exch


SUPPORTED_ASSET_CLASSES: frozenset[str] = frozenset(
    {"equity", "etf", "crypto", "fx", "index", "futures", "commodity", "bond", "unknown"}
)
_OPTIONAL_STR_IDENTITY_FIELDS: tuple[str, ...] = (
    "display_exchange",
    "instrument_type",
    "quote_currency",
    "exchange_timezone",
    "calendar_id",
    "session",
    "resolution_diagnostics",
    "source_id",
    "prefix",
)


def _validate_identity_fields(
    *,
    canonical_symbol: Any,
    provider_symbol: Any,
    provider_exchange: Any,
    display_exchange: Any = None,
    asset_class: Any = "equity",
    instrument_type: Any = None,
    quote_currency: Any = None,
    exchange_timezone: Any = None,
    calendar_id: Any = None,
    session: Any = None,
    tick_size: Any = None,
    feed_delay_sec: Any = None,
    resolution_source: Any = "explicit",
    resolution_diagnostics: Any = None,
    source_id: Any = None,
    prefix: Any = None,
    expected_canonical: str | None = None,
    label: str = "InstrumentIdentity",
) -> None:
    """Shared runtime validator for InstrumentIdentity (R-03.3)."""
    if not isinstance(canonical_symbol, str) or not canonical_symbol.strip():
        raise InvalidSymbolError(f"{label}: canonical_symbol must be non-empty str")
    norm_canon = validate_symbol_input(canonical_symbol)
    if canonical_symbol != norm_canon:
        raise InvalidSymbolError(f"{label}: canonical_symbol {canonical_symbol!r} not normalized (expected {norm_canon!r})")
    canon_sym, canon_exch = split_canonical_symbol(norm_canon)
    if expected_canonical is not None and norm_canon != expected_canonical:
        raise InvalidSymbolError(f"{label}: canonical_symbol {norm_canon!r} != expected {expected_canonical!r}")

    if not isinstance(provider_exchange, str) or not provider_exchange.strip():
        raise InvalidSymbolError(f"{label}: provider_exchange must be non-empty str")
    norm_exch = validate_symbol_input(provider_exchange)
    if ":" in norm_exch or provider_exchange != norm_exch or norm_exch != canon_exch:
        raise InvalidSymbolError(
            f"{label}: provider_exchange {provider_exchange!r} contradicts canonical exchange {canon_exch!r}"
        )

    if not isinstance(provider_symbol, str) or not provider_symbol.strip():
        raise InvalidSymbolError(f"{label}: provider_symbol must be non-empty str")
    norm_sym = validate_symbol_input(provider_symbol)
    if ":" in norm_sym or provider_symbol != norm_sym or norm_sym != canon_sym:
        raise InvalidSymbolError(
            f"{label}: provider_symbol {provider_symbol!r} contradicts canonical symbol {canon_sym!r}"
        )

    if not isinstance(asset_class, str) or asset_class not in SUPPORTED_ASSET_CLASSES:
        raise InvalidSymbolError(f"{label}: unsupported asset_class {asset_class!r}")

    if not isinstance(resolution_source, str) or not resolution_source.strip() or _CONTROL_RE.search(resolution_source):
        raise InvalidSymbolError(f"{label}: invalid resolution_source {resolution_source!r}")

    opt_vals = {
        "display_exchange": display_exchange,
        "instrument_type": instrument_type,
        "quote_currency": quote_currency,
        "exchange_timezone": exchange_timezone,
        "calendar_id": calendar_id,
        "session": session,
        "resolution_diagnostics": resolution_diagnostics,
        "source_id": source_id,
        "prefix": prefix,
    }
    for fname, fval in opt_vals.items():
        if fval is not None:
            if not isinstance(fval, str) or _CONTROL_RE.search(fval):
                raise InvalidSymbolError(f"{label}: {fname} must be str or None, got {fval!r}")
    if quote_currency is not None:
        if not quote_currency.strip() or any(ch.isspace() for ch in quote_currency):
            raise InvalidSymbolError(f"{label}: invalid quote_currency {quote_currency!r}")

    if tick_size is not None:
        if (
            isinstance(tick_size, bool)
            or not isinstance(tick_size, (int, float))
            or not math.isfinite(float(tick_size))
            or float(tick_size) <= 0.0
        ):
            raise InvalidSymbolError(f"{label}: tick_size must be finite positive number or None, got {tick_size!r}")

    if feed_delay_sec is not None:
        if isinstance(feed_delay_sec, bool) or not isinstance(feed_delay_sec, int) or feed_delay_sec < 0:
            raise InvalidSymbolError(f"{label}: feed_delay_sec must be non-negative int or None, got {feed_delay_sec!r}")


def validate_instrument_identity_dict(
    data: Any,
    *,
    expected_canonical: str | None = None,
    label: str = "InstrumentIdentity",
) -> InstrumentIdentity:
    """Validates a serialized InstrumentIdentity dict at runtime and constructs it safely (R-03.3)."""
    if not isinstance(data, dict):
        raise InvalidSymbolError(f"{label}: instrument metadata must be dict, got {type(data).__name__}")
    if not all(isinstance(k, str) for k in data.keys()):
        raise InvalidSymbolError(f"{label}: instrument metadata keys must be strings")
    req_keys = ("canonical_symbol", "provider_symbol", "provider_exchange")
    missing = [k for k in req_keys if k not in data]
    if missing:
        raise InvalidSymbolError(f"{label}: missing required instrument fields: {missing}")
    kwargs = {k: data[k] for k in InstrumentIdentity.__dataclass_fields__ if k in data}
    _validate_identity_fields(
        canonical_symbol=kwargs.get("canonical_symbol"),
        provider_symbol=kwargs.get("provider_symbol"),
        provider_exchange=kwargs.get("provider_exchange"),
        display_exchange=kwargs.get("display_exchange"),
        asset_class=kwargs.get("asset_class", "equity"),
        instrument_type=kwargs.get("instrument_type"),
        quote_currency=kwargs.get("quote_currency"),
        exchange_timezone=kwargs.get("exchange_timezone"),
        calendar_id=kwargs.get("calendar_id"),
        session=kwargs.get("session"),
        tick_size=kwargs.get("tick_size"),
        feed_delay_sec=kwargs.get("feed_delay_sec"),
        resolution_source=kwargs.get("resolution_source", "explicit"),
        resolution_diagnostics=kwargs.get("resolution_diagnostics"),
        source_id=kwargs.get("source_id"),
        prefix=kwargs.get("prefix"),
        expected_canonical=expected_canonical,
        label=label,
    )
    return InstrumentIdentity(**kwargs)


@dataclass(frozen=True)
class InstrumentIdentity:
    """Canonical instrument metadata separating unavailable fields (None) from known zeros."""

    canonical_symbol: str
    provider_symbol: str
    provider_exchange: str
    display_exchange: str | None = None
    asset_class: str = "equity"  # "equity" | "etf" | "crypto" | "fx" | "unknown"
    instrument_type: str | None = None  # "stock" | "fund" | "spot" | "futures" | "forex" | ...
    quote_currency: str | None = None
    exchange_timezone: str | None = None
    calendar_id: str | None = None
    session: str | None = None
    tick_size: float | None = None
    feed_delay_sec: int | None = None
    resolution_source: str = "explicit"  # "curated" | "explicit" | "search_v3" | "cache"
    resolution_diagnostics: str | None = None
    source_id: str | None = None
    prefix: str | None = None

    def __post_init__(self) -> None:
        _validate_identity_fields(
            canonical_symbol=self.canonical_symbol,
            provider_symbol=self.provider_symbol,
            provider_exchange=self.provider_exchange,
            display_exchange=self.display_exchange,
            asset_class=self.asset_class,
            instrument_type=self.instrument_type,
            quote_currency=self.quote_currency,
            exchange_timezone=self.exchange_timezone,
            calendar_id=self.calendar_id,
            session=self.session,
            tick_size=self.tick_size,
            feed_delay_sec=self.feed_delay_sec,
            resolution_source=self.resolution_source,
            resolution_diagnostics=self.resolution_diagnostics,
            source_id=self.source_id,
            prefix=self.prefix,
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> InstrumentIdentity:
        return validate_instrument_identity_dict(data)


def _make_curated_entry(
    canonical: str,
    *,
    asset_class: str,
    instrument_type: str,
    quote_currency: str,
    tz: str,
    calendar_id: str,
    session: str,
) -> InstrumentIdentity:
    exch, sym = canonical.split(":", 1)
    return InstrumentIdentity(
        canonical_symbol=canonical,
        provider_symbol=sym,
        provider_exchange=exch,
        display_exchange=exch,
        asset_class=asset_class,
        instrument_type=instrument_type,
        quote_currency=quote_currency,
        exchange_timezone=tz,
        calendar_id=calendar_id,
        session=session,
        tick_size=None,
        feed_delay_sec=None,
        resolution_source="curated",
        source_id=exch,
    )


CURATED_SYMBOLS: dict[str, InstrumentIdentity] = {
    # Core 6-symbol QuantBacktester equities/ETFs + common US watchlist
    "SPY": _make_curated_entry("AMEX:SPY", asset_class="etf", instrument_type="fund", quote_currency="USD", tz="America/New_York", calendar_id="XNYS", session="0930-1600"),
    "IWM": _make_curated_entry("AMEX:IWM", asset_class="etf", instrument_type="fund", quote_currency="USD", tz="America/New_York", calendar_id="XNYS", session="0930-1600"),
    "GLD": _make_curated_entry("AMEX:GLD", asset_class="etf", instrument_type="fund", quote_currency="USD", tz="America/New_York", calendar_id="XNYS", session="0930-1600"),
    "AAPL": _make_curated_entry("NASDAQ:AAPL", asset_class="equity", instrument_type="stock", quote_currency="USD", tz="America/New_York", calendar_id="XNAS", session="0930-1600"),
    "NVDA": _make_curated_entry("NASDAQ:NVDA", asset_class="equity", instrument_type="stock", quote_currency="USD", tz="America/New_York", calendar_id="XNAS", session="0930-1600"),
    "AMZN": _make_curated_entry("NASDAQ:AMZN", asset_class="equity", instrument_type="stock", quote_currency="USD", tz="America/New_York", calendar_id="XNAS", session="0930-1600"),
    "GOOGL": _make_curated_entry("NASDAQ:GOOGL", asset_class="equity", instrument_type="stock", quote_currency="USD", tz="America/New_York", calendar_id="XNAS", session="0930-1600"),
    "TSLA": _make_curated_entry("NASDAQ:TSLA", asset_class="equity", instrument_type="stock", quote_currency="USD", tz="America/New_York", calendar_id="XNAS", session="0930-1600"),
    "MSFT": _make_curated_entry("NASDAQ:MSFT", asset_class="equity", instrument_type="stock", quote_currency="USD", tz="America/New_York", calendar_id="XNAS", session="0930-1600"),
    "META": _make_curated_entry("NASDAQ:META", asset_class="equity", instrument_type="stock", quote_currency="USD", tz="America/New_York", calendar_id="XNAS", session="0930-1600"),
    "QQQ": _make_curated_entry("NASDAQ:QQQ", asset_class="etf", instrument_type="fund", quote_currency="USD", tz="America/New_York", calendar_id="XNAS", session="0930-1600"),
    "TLT": _make_curated_entry("NASDAQ:TLT", asset_class="etf", instrument_type="fund", quote_currency="USD", tz="America/New_York", calendar_id="XNAS", session="0930-1600"),
    "JPM": _make_curated_entry("NYSE:JPM", asset_class="equity", instrument_type="stock", quote_currency="USD", tz="America/New_York", calendar_id="XNYS", session="0930-1600"),
    # Crypto (strict USD vs USDT distinction!)
    "BTC-USD": _make_curated_entry("COINBASE:BTCUSD", asset_class="crypto", instrument_type="spot", quote_currency="USD", tz="UTC", calendar_id="CRYPTO_24_7", session="24x7"),
    "ETH-USD": _make_curated_entry("COINBASE:ETHUSD", asset_class="crypto", instrument_type="spot", quote_currency="USD", tz="UTC", calendar_id="CRYPTO_24_7", session="24x7"),
    # FX
    "EURUSD": _make_curated_entry("FX_IDC:EURUSD", asset_class="fx", instrument_type="forex", quote_currency="USD", tz="America/New_York", calendar_id="FX_24_5", session="1700-1700"),
    "EUR-USD": _make_curated_entry("FX_IDC:EURUSD", asset_class="fx", instrument_type="forex", quote_currency="USD", tz="America/New_York", calendar_id="FX_24_5", session="1700-1700"),
}


def is_crypto_identity(identity: InstrumentIdentity) -> bool:
    return (
        identity.asset_class == "crypto"
        or (identity.instrument_type or "").lower() in {"spot", "swap", "crypto"}
        or identity.provider_exchange.upper() in CRYPTO_EXCHANGES
    )


def _infer_asset_class(exchange: str, inst_type: str | None) -> str:
    tp = (inst_type or "").strip().lower()
    ex = exchange.strip().upper()
    if tp in ("spot", "swap", "crypto") or ex in CRYPTO_EXCHANGES:
        return "crypto"
    if tp in ("forex", "fx") or ex in FX_EXCHANGES:
        return "fx"
    if tp in ("fund", "etf"):
        return "etf"
    if tp == "stock":
        return "equity"
    return "unknown"


def _infer_calendar_and_tz(exchange: str, asset_class: str) -> tuple[str | None, str | None]:
    ex = exchange.upper()
    if asset_class == "crypto" or ex in CRYPTO_EXCHANGES:
        return "CRYPTO_24_7", "UTC"
    if asset_class == "fx" or ex in FX_EXCHANGES:
        return "FX_24_5", "America/New_York"
    if ex in ("NASDAQ", "XNAS"):
        return "XNAS", "America/New_York"
    if ex in ("AMEX", "NYSE", "ARCA", "BATS", "XNYS"):
        return "XNYS", "America/New_York"
    return None, None


def _infer_quote_currency(symbol: str, asset_class: str, raw_currency: str | None) -> str | None:
    if raw_currency and isinstance(raw_currency, str) and raw_currency.strip():
        return raw_currency.strip().upper()
    sym = symbol.upper()
    if asset_class == "crypto":
        if sym.endswith("USDT"):
            return "USDT"
        if sym.endswith("USDC"):
            return "USDC"
        if sym.endswith("USD"):
            return "USD"
    if asset_class == "fx" and len(sym) == 6 and sym.isalpha():
        return sym[3:]
    return None


def parse_search_candidate(raw: dict[str, Any]) -> InstrumentIdentity:
    """Builds a validated ``InstrumentIdentity`` strictly from one ``symbol_search/v3`` object.

    Prefers ``prefix`` over ``source_id`` when both exist and differ (empirical FXCM proof:
    ``prefix="FX"`` succeeds on ``get_historical`` while ``source_id="FXCM"`` raises
    ``SymbolNotFoundError``). Keeps ``display_exchange`` strictly separate.
    """
    if not isinstance(raw, dict):
        raise InvalidSymbolError(f"Search candidate must be a dict, got {type(raw).__name__}")
    raw_sym = validate_symbol_input(raw.get("symbol"))
    if ":" in raw_sym:
        raise InvalidSymbolError(f"Search candidate symbol unexpectedly contains ':': {raw_sym!r}")
    source_id_raw = raw.get("source_id")
    prefix_raw = raw.get("prefix")
    source_id = validate_symbol_input(source_id_raw) if isinstance(source_id_raw, str) and source_id_raw.strip() else None
    prefix = validate_symbol_input(prefix_raw) if isinstance(prefix_raw, str) and prefix_raw.strip() else None
    if source_id and ":" in source_id:
        raise InvalidSymbolError(f"Invalid source_id: {source_id!r}")
    if prefix and ":" in prefix:
        raise InvalidSymbolError(f"Invalid prefix: {prefix!r}")
    req_exchange = prefix or source_id
    if not req_exchange:
        raise InvalidSymbolError(f"Candidate {raw_sym!r} lacks both prefix and source_id")

    display_exch = str(raw.get("exchange") or "").strip() or None
    inst_type = str(raw.get("type") or "").strip().lower() or None
    asset_class = _infer_asset_class(req_exchange, inst_type)
    cal_id, tz_name = _infer_calendar_and_tz(req_exchange, asset_class)
    quote_ccy = _infer_quote_currency(raw_sym, asset_class, raw.get("currency_code"))

    diag_parts: list[str] = []
    if prefix and source_id and prefix != source_id:
        diag_parts.append(f"prefix_overrides_source_id:{prefix}!={source_id}")
    if display_exch and display_exch.upper() != req_exchange:
        diag_parts.append(f"display_exchange_differs:{display_exch}")

    return InstrumentIdentity(
        canonical_symbol=f"{req_exchange}:{raw_sym}",
        provider_symbol=raw_sym,
        provider_exchange=req_exchange,
        display_exchange=display_exch,
        asset_class=asset_class,
        instrument_type=inst_type,
        quote_currency=quote_ccy,
        exchange_timezone=tz_name,
        calendar_id=cal_id,
        session=None,
        tick_size=None,
        feed_delay_sec=None,
        resolution_source="search_v3",
        resolution_diagnostics=";".join(diag_parts) if diag_parts else None,
        source_id=source_id,
        prefix=prefix,
    )


def verify_returned_symbol_info(
    identity: InstrumentIdentity,
    symbol_info: Any,
) -> InstrumentIdentity:
    """Validates historical response ``SymbolInfo.id`` matches canonical identity and enriches metadata."""
    if symbol_info is None:
        raise SymbolIdentityMismatchError(identity.canonical_symbol, None)
    si_dict = symbol_info.to_dict() if hasattr(symbol_info, "to_dict") else (symbol_info if isinstance(symbol_info, dict) else {})
    ret_id = str(si_dict.get("id") or "").strip().upper()
    if ret_id != identity.canonical_symbol:
        raise SymbolIdentityMismatchError(identity.canonical_symbol, ret_id or None)

    tick_val: float | None = identity.tick_size
    if hasattr(symbol_info, "tick_size"):
        raw_tick = getattr(symbol_info, "tick_size")
        if raw_tick is not None:
            tick_val = float(raw_tick)
    elif si_dict.get("tick_size") is not None:
        tick_val = float(si_dict["tick_size"])

    delay_raw = si_dict.get("delay")
    delay_val: int | None = int(delay_raw) if delay_raw is not None else identity.feed_delay_sec
    feed_display = str(si_dict.get("exchange") or "").strip() or identity.display_exchange
    ccy = str(si_dict.get("currency_code") or "").strip().upper() or identity.quote_currency
    tz_name = str(si_dict.get("timezone") or "").strip() or identity.exchange_timezone
    sess = str(si_dict.get("session") or "").strip() or identity.session
    inst_type = str(si_dict.get("market_type") or "").strip().lower() or identity.instrument_type
    asset_class = identity.asset_class if identity.asset_class != "unknown" else _infer_asset_class(identity.provider_exchange, inst_type)
    cal_id = identity.calendar_id
    if cal_id is None:
        cal_id, inferred_tz = _infer_calendar_and_tz(identity.provider_exchange, asset_class)
        tz_name = tz_name or inferred_tz

    diag = identity.resolution_diagnostics
    if feed_display and feed_display.upper() != identity.provider_exchange:
        tag = f"feed_display_exchange:{feed_display}"
        diag = f"{diag};{tag}" if diag else tag

    return InstrumentIdentity(
        canonical_symbol=identity.canonical_symbol,
        provider_symbol=identity.provider_symbol,
        provider_exchange=identity.provider_exchange,
        display_exchange=feed_display,
        asset_class=asset_class,
        instrument_type=inst_type,
        quote_currency=ccy,
        exchange_timezone=tz_name,
        calendar_id=cal_id,
        session=sess,
        tick_size=tick_val,
        feed_delay_sec=delay_val,
        resolution_source=identity.resolution_source,
        resolution_diagnostics=diag,
        source_id=identity.source_id,
        prefix=identity.prefix,
    )


class SymbolResolver:
    """Loop-safe symbol resolver with curated map, ``symbol_search/v3``, and TTL JSON cache."""

    def __init__(
        self,
        *,
        cache_root: Path | str | None = None,
        ttl_sec: float = 86400.0,
        timeout_sec: float = 10.0,
        async_client: httpx.AsyncClient | None = None,
        async_client_loop_id: int | None = None,
        sync_client: httpx.Client | None = None,
        clock_fn: Callable[[], float] | None = None,
        search_url: str = SEARCH_URL,
        budget: Any = None,
        token_bucket: Any = None,
    ) -> None:
        self.cache_root = Path(cache_root) if cache_root is not None else None
        self.ttl_sec = float(ttl_sec)
        self.timeout_sec = float(timeout_sec)
        self._injected_async_client = async_client
        self._injected_async_loop_id = async_client_loop_id
        self._async_loop_lock = threading.Lock()
        self._injected_sync_client = sync_client
        self._owned_sync_client: httpx.Client | None = None
        self._clock_fn = clock_fn or time.time
        self.search_url = search_url
        self._budget = budget
        self._token_bucket = token_bucket

    def _ensure_safe_cache_path(self, path: Path) -> Path:
        assert self.cache_root is not None
        root_res = self.cache_root.resolve()
        if path.is_symlink():
            raise SymbolResolutionError(f"Refusing symlink inside symbol cache: {path}")
        resolved = path.resolve()
        if not resolved.is_relative_to(root_res):
            raise SymbolResolutionError(f"Symbol cache path escapes cache root: {path}")
        return resolved

    def _cache_paths(self) -> tuple[Path, Path, Path] | None:
        if self.cache_root is None:
            return None
        return (
            self.cache_root / "symbol_cache.json",
            self.cache_root / "locks" / "symbol_cache.lock",
            self.cache_root / ".corrupt",
        )

    def _read_cache_entry_with_status(self, key: str) -> tuple[InstrumentIdentity | None, str]:
        paths = self._cache_paths()
        if paths is None:
            return None, "missing_cache_root"
        cache_file, lock_file, corrupt_dir = paths
        try:
            cache_file = self._ensure_safe_cache_path(cache_file)
            lock_file = self._ensure_safe_cache_path(lock_file)
            corrupt_dir = self._ensure_safe_cache_path(corrupt_dir)
        except SymbolResolutionError:
            return None, "unsafe_path"
        if not cache_file.exists():
            return None, "missing"
        if cache_file.is_dir():
            return None, "corrupt"
        lock_file.parent.mkdir(parents=True, exist_ok=True)
        with lock_file.open("a+b") as lfh:
            fcntl.flock(lfh.fileno(), fcntl.LOCK_SH)
            try:
                raw_text = cache_file.read_text(encoding="utf-8")
                data = json.loads(raw_text)
                if not isinstance(data, dict):
                    raise ValueError("symbol_cache.json root must be a dict")
            except Exception:
                # Quarantine malformed cache file without breaking callers
                corrupt_dir.mkdir(parents=True, exist_ok=True)
                q_path = corrupt_dir / f"symbol_cache.{int(self._clock_fn())}.{os.getpid()}.corrupt.json"
                try:
                    shutil.move(str(cache_file), str(q_path))
                except OSError:
                    pass
                return None, "corrupt"
            finally:
                fcntl.flock(lfh.fileno(), fcntl.LOCK_UN)

        entry = data.get(key)
        if not isinstance(entry, dict):
            return None, "missing"
        saved_at = entry.get("cached_at")
        ident_raw = entry.get("identity")
        if not isinstance(saved_at, (int, float)) or isinstance(saved_at, bool) or not isinstance(ident_raw, dict):
            return None, "corrupt"
        if (self._clock_fn() - float(saved_at)) > self.ttl_sec:
            return None, "expired"
        try:
            ident = InstrumentIdentity.from_dict(ident_raw)
            return InstrumentIdentity(**{**ident.to_dict(), "resolution_source": "cache"}), "hit"
        except Exception:
            return None, "corrupt"

    def _read_cache_entry(self, key: str) -> InstrumentIdentity | None:
        ident, _status = self._read_cache_entry_with_status(key)
        return ident

    def _write_cache_entry(self, key: str, identity: InstrumentIdentity) -> None:
        paths = self._cache_paths()
        if paths is None:
            return
        cache_file, lock_file, _corrupt_dir = paths
        cache_file = self._ensure_safe_cache_path(cache_file)
        lock_file = self._ensure_safe_cache_path(lock_file)
        cache_file.parent.mkdir(parents=True, exist_ok=True)
        lock_file.parent.mkdir(parents=True, exist_ok=True)
        with lock_file.open("a+b") as lfh:
            fcntl.flock(lfh.fileno(), fcntl.LOCK_EX)
            try:
                existing: dict[str, Any] = {}
                if cache_file.exists() and not cache_file.is_dir():
                    try:
                        loaded = json.loads(cache_file.read_text(encoding="utf-8"))
                        if isinstance(loaded, dict):
                            existing = loaded
                    except Exception:
                        existing = {}
                existing[key] = {
                    "cached_at": float(self._clock_fn()),
                    "identity": identity.to_dict(),
                }
                tmp = cache_file.with_name(f".symbol_cache.{os.getpid()}.{time.monotonic_ns()}.tmp")
                with tmp.open("w", encoding="utf-8") as fh:
                    fh.write(json.dumps(existing, indent=2, sort_keys=True) + "\n")
                    fh.flush()
                    os.fsync(fh.fileno())
                os.replace(tmp, cache_file)
                _fsync_dir(cache_file.parent)
            finally:
                fcntl.flock(lfh.fileno(), fcntl.LOCK_UN)

    def _get_sync_client(self) -> tuple[httpx.Client, bool]:
        if self._injected_sync_client is not None:
            return self._injected_sync_client, False
        return httpx.Client(timeout=self.timeout_sec, headers=SEARCH_HEADERS), True

    def close(self) -> None:
        if self._owned_sync_client is not None:
            self._owned_sync_client.close()
            self._owned_sync_client = None

    def _explicit_identity(self, canonical: str) -> InstrumentIdentity:
        exch, sym = canonical.split(":", 1)
        # Preserve exact curated match if canonical matches
        for entry in CURATED_SYMBOLS.values():
            if entry.canonical_symbol == canonical:
                return InstrumentIdentity(**{**entry.to_dict(), "resolution_source": "explicit"})
        asset_class = _infer_asset_class(exch, None)
        cal_id, tz_name = _infer_calendar_and_tz(exch, asset_class)
        quote_ccy = _infer_quote_currency(sym, asset_class, None)
        return InstrumentIdentity(
            canonical_symbol=canonical,
            provider_symbol=sym,
            provider_exchange=exch,
            display_exchange=exch,
            asset_class=asset_class,
            instrument_type=None,
            quote_currency=quote_ccy,
            exchange_timezone=tz_name,
            calendar_id=cal_id,
            resolution_source="explicit",
            source_id=exch,
        )

    def _select_from_candidates(
        self,
        query: str,
        raw_symbols: list[dict[str, Any]],
        *,
        expected_exchange: str | None = None,
        expected_type: str | None = None,
    ) -> InstrumentIdentity:
        valid: list[InstrumentIdentity] = []
        for cand in raw_symbols:
            try:
                valid.append(parse_search_candidate(cand))
            except InvalidSymbolError:
                continue

        sym_matches = [c for c in valid if c.provider_symbol == query]
        if expected_exchange:
            ex = expected_exchange.upper()
            sym_matches = [
                c for c in sym_matches
                if c.provider_exchange == ex or (c.source_id or "") == ex
            ]
        if expected_type:
            tp = expected_type.lower()
            sym_matches = [c for c in sym_matches if (c.instrument_type or "").lower() == tp]

        if not sym_matches:
            raise SymbolResolutionError(
                f"No valid TradingView symbol candidate matched '{query}'"
                + (f" (exchange={expected_exchange})" if expected_exchange else "")
                + (f" (type={expected_type})" if expected_type else "")
            )
        if len(sym_matches) == 1:
            return sym_matches[0]
        distinct_keys = {(c.canonical_symbol, c.instrument_type, c.quote_currency) for c in sym_matches}
        if len(distinct_keys) == 1:
            return sym_matches[0]
        raise AmbiguousSymbolError(query, [c.to_dict() for c in sym_matches])

    def _search_sync(self, query: str, *, exchange: str = "", limit: int = 15) -> list[dict[str, Any]]:
        if self._token_bucket is not None:
            self._token_bucket.acquire(1.0, timeout=self.timeout_sec)
        lease = None
        if self._budget is not None:
            lease = self._budget.acquire_slots(1, category="search", timeout=self.timeout_sec)
        client, should_close = self._get_sync_client()
        try:
            resp = client.get(
                self.search_url,
                params={"text": query, "hl": 0, "exchange": exchange, "lang": "en"},
                timeout=self.timeout_sec,
            )
            resp.raise_for_status()
            payload = resp.json()
            syms = payload.get("symbols") if isinstance(payload, dict) else None
            if not isinstance(syms, list):
                raise SymbolResolutionError(f"Malformed symbol_search/v3 response for {query!r}")
            return syms[: max(1, int(limit))]
        except SymbolResolutionError:
            raise
        except httpx.HTTPError as exc:
            raise SymbolResolutionError(f"symbol_search/v3 HTTP error for {query!r}: {_redact_http_text(str(exc))}") from None
        except ValueError as exc:
            raise SymbolResolutionError(f"symbol_search/v3 invalid JSON for {query!r}: {_redact_http_text(str(exc))}") from None
        finally:
            if should_close:
                client.close()
            if lease is not None:
                lease.release()

    async def _search_async(self, query: str, *, exchange: str = "", limit: int = 15) -> list[dict[str, Any]]:
        cur_loop_id = id(asyncio.get_running_loop())
        use_injected = False
        if self._injected_async_client is not None:
            with self._async_loop_lock:
                if self._injected_async_loop_id is None:
                    self._injected_async_loop_id = cur_loop_id
                use_injected = (self._injected_async_loop_id == cur_loop_id)
        if self._token_bucket is not None:
            await self._token_bucket.async_acquire(1.0, timeout=self.timeout_sec)
        lease = None
        if self._budget is not None:
            lease = await self._budget.async_acquire_slots(1, category="search", timeout=self.timeout_sec)
        try:
            if use_injected:
                assert self._injected_async_client is not None
                resp = await self._injected_async_client.get(
                    self.search_url,
                    params={"text": query, "hl": 0, "exchange": exchange, "lang": "en"},
                    timeout=self.timeout_sec,
                )
            else:
                # Never share an AsyncClient across independent event loops!
                async with httpx.AsyncClient(timeout=self.timeout_sec, headers=SEARCH_HEADERS) as client:
                    resp = await client.get(
                        self.search_url,
                        params={"text": query, "hl": 0, "exchange": exchange, "lang": "en"},
                    )
            resp.raise_for_status()
            payload = resp.json()
            syms = payload.get("symbols") if isinstance(payload, dict) else None
            if not isinstance(syms, list):
                raise SymbolResolutionError(f"Malformed symbol_search/v3 response for {query!r}")
            return syms[: max(1, int(limit))]
        except SymbolResolutionError:
            raise
        except httpx.HTTPError as exc:
            raise SymbolResolutionError(f"symbol_search/v3 HTTP error for {query!r}: {_redact_http_text(str(exc))}") from None
        except ValueError as exc:
            raise SymbolResolutionError(f"symbol_search/v3 invalid JSON for {query!r}: {_redact_http_text(str(exc))}") from None
        finally:
            if lease is not None:
                lease.release()

    def search(self, query: str, *, exchange: str = "", limit: int = 15) -> list[InstrumentIdentity]:
        clean = validate_symbol_input(query)
        raw = self._search_sync(clean, exchange=exchange, limit=limit)
        out: list[InstrumentIdentity] = []
        for cand in raw:
            try:
                out.append(parse_search_candidate(cand))
            except InvalidSymbolError:
                continue
        return out

    async def async_search(self, query: str, *, exchange: str = "", limit: int = 15) -> list[InstrumentIdentity]:
        clean = validate_symbol_input(query)
        raw = await self._search_async(clean, exchange=exchange, limit=limit)
        out: list[InstrumentIdentity] = []
        for cand in raw:
            try:
                out.append(parse_search_candidate(cand))
            except InvalidSymbolError:
                continue
        return out

    def resolve_offline(
        self,
        raw_symbol: str,
        *,
        expected_type: str | None = None,
    ) -> InstrumentIdentity:
        """Strictly zero-network symbol resolution for ``cache_only=True`` and replay (H-07)."""
        norm = validate_symbol_input(raw_symbol)
        if ":" in norm:
            return self._explicit_identity(norm)
        if norm in CURATED_SYMBOLS:
            cur = CURATED_SYMBOLS[norm]
            if expected_type is None or (cur.instrument_type or "").lower() == expected_type.lower():
                return cur
        cache_key = f"{norm}|type={expected_type or ''}"
        cached, status = self._read_cache_entry_with_status(cache_key)
        if cached is not None:
            return cached
        raise OfflineSymbolUnavailableError(
            f"Cannot resolve bare symbol '{norm}' offline (symbol_cache status={status}); "
            "use canonical EXCHANGE:SYMBOL or disable cache_only."
        )

    def resolve(
        self,
        raw_symbol: str,
        *,
        expected_type: str | None = None,
        use_cache: bool = True,
    ) -> InstrumentIdentity:
        """Resolves explicit canonical or bare symbol synchronously (cache -> curated -> search_v3)."""
        norm = validate_symbol_input(raw_symbol)
        if ":" in norm:
            return self._explicit_identity(norm)
        if norm in CURATED_SYMBOLS and expected_type is None:
            return CURATED_SYMBOLS[norm]
        cache_key = f"{norm}|type={expected_type or ''}"
        if use_cache:
            cached = self._read_cache_entry(cache_key)
            if cached is not None:
                return cached
        raw_syms = self._search_sync(norm)
        selected = self._select_from_candidates(norm, raw_syms, expected_type=expected_type)
        if use_cache:
            self._write_cache_entry(cache_key, selected)
        return selected

    async def async_resolve(
        self,
        raw_symbol: str,
        *,
        expected_type: str | None = None,
        use_cache: bool = True,
    ) -> InstrumentIdentity:
        """Resolves explicit canonical or bare symbol asynchronously without blocking the event loop."""
        norm = validate_symbol_input(raw_symbol)
        if ":" in norm:
            return self._explicit_identity(norm)
        if norm in CURATED_SYMBOLS and expected_type is None:
            return CURATED_SYMBOLS[norm]
        cache_key = f"{norm}|type={expected_type or ''}"
        if use_cache:
            cached = await asyncio.to_thread(self._read_cache_entry, cache_key)
            if cached is not None:
                return cached
        raw_syms = await self._search_async(norm)
        selected = self._select_from_candidates(norm, raw_syms, expected_type=expected_type)
        if use_cache:
            await asyncio.to_thread(self._write_cache_entry, cache_key, selected)
        return selected
