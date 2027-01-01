import { useEffect, useState, type FormEvent } from "react";
import { Plus, Radio, X } from "lucide-react";
import { subscribeLiveQuotesSse } from "../api/client";
import { liveWsClient } from "../api/liveWs";
import type {
  HealthInfo,
  LiveConnectionState,
  LiveQuoteEvent,
} from "../types/backtest";

const STORAGE_KEY = "qb-live-watchlist";
const SYMBOL_RE = /^[A-Z0-9._-]{1,20}:[A-Z0-9._!&^-]{1,24}$/;
const QUICK_SYMBOLS = ["AMEX:SPY", "NASDAQ:AAPL", "COINBASE:BTCUSD"];

interface SymbolStreamStatus {
  state: string;
  detail?: string;
}

interface LiveWatchlistBarProps {
  health: HealthInfo | null;
  onStatusChange?: (state: LiveConnectionState, transport: "ws" | "sse" | "idle") => void;
}

function loadInitialSymbols(): string[] {
  try {
    const raw = localStorage.getItem(STORAGE_KEY);
    if (!raw) return [];
    const parsed = JSON.parse(raw);
    if (!Array.isArray(parsed)) return [];
    return Array.from(
      new Set(
        parsed
          .map((x) => (typeof x === "string" ? x.trim().toUpperCase() : ""))
          .filter((s) => s.length > 0 && !s.includes("..") && SYMBOL_RE.test(s))
      )
    ).slice(0, 12);
  } catch {
    return [];
  }
}

function formatPrice(price: number): string {
  if (price >= 1000) return price.toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  if (price >= 1) return price.toFixed(2);
  return price.toFixed(4);
}

export function LiveWatchlistBar({ health, onStatusChange }: LiveWatchlistBarProps) {
  const [symbols, setSymbols] = useState<string[]>(loadInitialSymbols);
  const [inputValue, setInputValue] = useState("");
  const [quotes, setQuotes] = useState<Record<string, LiveQuoteEvent>>({});
  const [symbolStatus, setSymbolStatus] = useState<Record<string, SymbolStreamStatus>>({});
  const [wsState, setWsState] = useState<LiveConnectionState>(() =>
    health?.live_enabled === false ? "disabled" : liveWsClient.getState()
  );
  const [useSseFallback, setUseSseFallback] = useState(false);
  const [sseConnected, setSseConnected] = useState(false);
  const [notice, setNotice] = useState<string | null>(null);
  const maxStreamSlots = Math.max(1, Math.min(12, health?.max_stream_slots ?? 3));

  useEffect(() => {
    try {
      localStorage.setItem(STORAGE_KEY, JSON.stringify(symbols));
    } catch {
      // ignore storage quota errors
    }
  }, [symbols]);

  const effectiveDisabled = health?.live_enabled === false || wsState === "disabled";
  const transport: "ws" | "sse" | "idle" =
    symbols.length === 0 || effectiveDisabled
      ? "idle"
      : useSseFallback
        ? "sse"
        : "ws";

  const effectiveState: LiveConnectionState = effectiveDisabled
    ? "disabled"
    : symbols.length === 0
      ? "idle"
      : useSseFallback
        ? (sseConnected ? "connected" : "reconnecting")
        : wsState;

  useEffect(() => {
    onStatusChange?.(effectiveState, transport);
  }, [effectiveState, transport, onStatusChange]);

  useEffect(() => {
    if (symbols.length === 0) {
      setUseSseFallback(false);
      setSseConnected(false);
      setNotice(null);
      return;
    }
    if (health?.live_enabled === false) {
      setWsState("disabled");
      return;
    }

    const applyQuote = (q: LiveQuoteEvent) => {
      if (typeof q.price !== "number" || !Number.isFinite(q.price) || q.price <= 0) return;
      const key = q.symbol.toUpperCase();
      setQuotes((prev) => ({ ...prev, [key]: q }));
      if (!q.is_stale) {
        setSymbolStatus((prev) => {
          if (!(key in prev)) return prev;
          const next = { ...prev };
          delete next[key];
          return next;
        });
      }
    };

    const handleStatusEvent = (ev: {
      type?: string;
      symbol?: string;
      state?: string;
      code?: string;
      detail?: unknown;
    }) => {
      const sym = typeof ev.symbol === "string" ? ev.symbol.trim().toUpperCase() : "";
      const detail = typeof ev.detail === "string" && ev.detail.trim() ? ev.detail.trim() : undefined;
      if (ev.type === "stream_status") {
        const st = typeof ev.state === "string" && ev.state ? ev.state : "reconnecting";
        if (sym) {
          setSymbolStatus((prev) => ({ ...prev, [sym]: { state: st, detail } }));
        }
        if (detail && (st === "reconnecting" || st === "stale" || st === "capacity_exceeded")) {
          setNotice(detail);
        }
        return;
      }
      if (ev.type === "error") {
        if (ev.code === "STREAM_CAPACITY_EXCEEDED" && sym) {
          setSymbolStatus((prev) => ({ ...prev, [sym]: { state: "capacity", detail } }));
        }
        setNotice(detail || (ev.code ? `Live notice: ${ev.code}` : "Live stream error"));
        return;
      }
      if (ev.type === "bar_warning") {
        setNotice(detail || (ev.code ? `Live notice: ${ev.code}` : "Live stream notice"));
      }
    };

    if (useSseFallback) {
      setNotice("WebSocket unavailable; using SSE quote stream fallback.");
      const stopSse = subscribeLiveQuotesSse(symbols, {
        onOpen: () => setSseConnected(true),
        onQuote: applyQuote,
        onStatus: handleStatusEvent,
        onError: (msg) => {
          setSseConnected(false);
          setNotice(msg);
        },
      });
      return () => {
        stopSse();
      };
    }

    const unsubState = liveWsClient.onStateChange((nextState, failures) => {
      setWsState(nextState);
      if (nextState === "disabled") {
        setNotice("Live streaming is disabled on the server.");
        return;
      }
      if (nextState === "connected") {
        setNotice(null);
      } else if (failures >= 2 && symbols.length > 0) {
        setUseSseFallback(true);
      }
    });

    const unsubStatus = liveWsClient.onStatus(handleStatusEvent);

    const unsubs = symbols.map((sym) => liveWsClient.subscribeQuotes(sym, applyQuote));
    return () => {
      for (const fn of unsubs) fn();
      unsubStatus();
      unsubState();
    };
  }, [symbols, useSseFallback, health?.live_enabled]);

  const addSymbol = (raw: string) => {
    const cleaned = raw.trim().toUpperCase();
    if (!cleaned) return;
    if (cleaned.includes("..") || !SYMBOL_RE.test(cleaned)) {
      setNotice("Invalid symbol format. Use EXCHANGE:SYMBOL (e.g., AMEX:SPY).");
      return;
    }
    if (symbols.includes(cleaned)) {
      setInputValue("");
      return;
    }
    if (symbols.length >= maxStreamSlots) {
      setNotice(
        `Live stream limit reached (${maxStreamSlots} active streams; 1 slot reserved for historical/backfill). Remove a symbol first.`
      );
      return;
    }
    setNotice(null);
    setSymbols((prev) => [...prev, cleaned]);
    setInputValue("");
  };

  const handleSubmit = (e: FormEvent) => {
    e.preventDefault();
    addSymbol(inputValue);
  };

  const removeSymbol = (sym: string) => {
    setSymbols((prev) => prev.filter((s) => s !== sym));
    setQuotes((prev) => {
      const next = { ...prev };
      delete next[sym];
      return next;
    });
    setSymbolStatus((prev) => {
      if (!(sym in prev)) return prev;
      const next = { ...prev };
      delete next[sym];
      return next;
    });
  };

  const delays = Object.values(quotes)
    .map((q) => q.feed_delay_sec)
    .filter((d): d is number => typeof d === "number" && Number.isFinite(d));
  const maxDelaySec = delays.length > 0 ? Math.max(...delays) : null;
  const delayLabel =
    maxDelaySec === 0
      ? "Real-time"
      : maxDelaySec !== null && maxDelaySec > 0
        ? `Delayed ${Math.max(1, Math.round(maxDelaySec / 60))}m`
        : health?.auth_mode === "anonymous"
          ? "Anonymous feed"
          : null;

  const badgeLabel = effectiveDisabled
    ? "Live Off"
    : symbols.length === 0
      ? "Live Idle"
      : useSseFallback
        ? (sseConnected ? "Live SSE" : "SSE Retry")
        : effectiveState === "connected"
          ? "Live WS"
          : effectiveState === "reconnecting"
            ? "Reconnecting"
            : "Connecting";

  const badgeMod = effectiveDisabled
    ? "watchlist-badge--off"
    : effectiveState === "connected"
      ? "watchlist-badge--ok"
      : effectiveState === "reconnecting" || effectiveState === "connecting"
        ? "watchlist-badge--warn"
        : "watchlist-badge--idle";

  return (
    <section className="watchlist-bar" aria-label="Live quote watchlist">
      <div className="watchlist-bar__left">
        <span className={`watchlist-badge ${badgeMod}`} data-testid="live-connection-badge">
          <Radio size={12} />
          <span>{badgeLabel}</span>
        </span>
        {delayLabel && (
          <span
            className="watchlist-delay"
            title={health?.feed_delay_note || "Feed delay depends on exchange and authentication entitlements."}
          >
            {delayLabel}
          </span>
        )}
      </div>

      <div className="watchlist-bar__items">
        {symbols.length === 0 ? (
          <div className="watchlist-empty">
            <span>Add symbol for live quotes:</span>
            {QUICK_SYMBOLS.map((sym) => (
              <button
                key={sym}
                type="button"
                className="watchlist-quick-btn mono"
                onClick={() => addSymbol(sym)}
                disabled={effectiveDisabled}
              >
                + {sym}
              </button>
            ))}
          </div>
        ) : (
          symbols.map((sym) => {
            const q = quotes[sym];
            const symSt = symbolStatus[sym];
            const statusTag =
              symSt?.state === "capacity" || symSt?.state === "capacity_exceeded"
                ? "Limit"
                : symSt?.state === "reconnecting"
                  ? "Retry"
                  : symSt?.state === "stale" && !q?.is_stale
                    ? "Stale"
                    : null;
            const pct = q?.change_percent;
            const pctCls =
              typeof pct === "number" && Number.isFinite(pct)
                ? pct > 0
                  ? "watchlist-chg--pos"
                  : pct < 0
                    ? "watchlist-chg--neg"
                    : ""
                : "";
            const hasWarn = Boolean(q?.is_stale || statusTag);
            return (
              <div
                key={sym}
                className={`watchlist-pill ${hasWarn ? "watchlist-pill--warn" : ""}`}
                data-testid={`watchlist-pill-${sym}`}
                title={symSt?.detail}
              >
                <span className="watchlist-pill__sym mono">{sym}</span>
                <span className="watchlist-pill__price mono">
                  {q ? formatPrice(q.price) : "—"}
                </span>
                {typeof pct === "number" && Number.isFinite(pct) && (
                  <span className={`watchlist-pill__chg mono ${pctCls}`}>
                    {pct >= 0 ? "+" : ""}{pct.toFixed(2)}%
                  </span>
                )}
                {q?.is_stale && <span className="watchlist-pill__stale">Stale</span>}
                {statusTag && <span className="watchlist-pill__status">{statusTag}</span>}
                <button
                  type="button"
                  className="watchlist-pill__rm"
                  onClick={() => removeSymbol(sym)}
                  aria-label={`Remove ${sym}`}
                >
                  <X size={12} />
                </button>
              </div>
            );
          })
        )}
      </div>

      <div className="watchlist-bar__right">
        <form className="watchlist-form" onSubmit={handleSubmit}>
          <input
            type="text"
            className="watchlist-input mono"
            placeholder="EXCHANGE:SYMBOL"
            aria-label="Add watchlist symbol"
            value={inputValue}
            onChange={(e) => setInputValue(e.target.value)}
            disabled={effectiveDisabled}
          />
          <button
            type="submit"
            className="watchlist-add-btn"
            aria-label="Add symbol"
            disabled={effectiveDisabled}
          >
            <Plus size={13} />
            <span>Add</span>
          </button>
        </form>
        {notice && (
          <div className="watchlist-notice" role="status">
            <span>{notice}</span>
            <button
              type="button"
              className="watchlist-pill__rm"
              onClick={() => setNotice(null)}
              aria-label="Dismiss live notice"
            >
              <X size={11} />
            </button>
          </div>
        )}
      </div>
    </section>
  );
}
