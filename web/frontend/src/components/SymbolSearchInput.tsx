import { useEffect, useRef, useState } from "react";
import { Loader2, Search, X } from "lucide-react";
import { searchSymbols } from "../api/client";
import type { DatasetInfo, InstrumentIdentity } from "../types/backtest";

interface SymbolSearchInputProps {
  id?: string;
  value: string;
  datasets: DatasetInfo[];
  onSelect: (symbol: string, instrument?: InstrumentIdentity) => void;
  ambiguousCandidates?: InstrumentIdentity[];
  onEnterSubmit?: () => void;
  placeholder?: string;
}

export function SymbolSearchInput({
  id = "symbol-search-input",
  value,
  datasets,
  onSelect,
  ambiguousCandidates = [],
  onEnterSubmit,
  placeholder = "Search e.g. AMEX:SPY, AAPL, BTCUSD...",
}: SymbolSearchInputProps) {
  const [query, setQuery] = useState("");
  const [open, setOpen] = useState(false);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [remoteResults, setRemoteResults] = useState<InstrumentIdentity[]>([]);
  const seqRef = useRef(0);
  const abortRef = useRef<AbortController | null>(null);
  const wrapRef = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    const onDocClick = (ev: MouseEvent) => {
      if (wrapRef.current && !wrapRef.current.contains(ev.target as Node)) {
        setOpen(false);
      }
    };
    document.addEventListener("mousedown", onDocClick);
    return () => document.removeEventListener("mousedown", onDocClick);
  }, []);

  useEffect(() => {
    const trimmed = query.trim();
    if (!open || trimmed.length < 1) {
      abortRef.current?.abort();
      setLoading(false);
      setError(null);
      setRemoteResults([]);
      return;
    }

    const timer = window.setTimeout(() => {
      abortRef.current?.abort();
      const ctrl = new AbortController();
      abortRef.current = ctrl;
      const mySeq = ++seqRef.current;

      setLoading(true);
      setError(null);

      searchSymbols(trimmed, 15, ctrl.signal)
        .then((res) => {
          if (mySeq !== seqRef.current) return;
          setRemoteResults(res);
          setLoading(false);
        })
        .catch((err) => {
          if (err instanceof DOMException && err.name === "AbortError") return;
          if (mySeq !== seqRef.current) return;
          setRemoteResults([]);
          setError(err instanceof Error ? err.message : "Symbol search unavailable");
          setLoading(false);
        });
    }, 250);

    return () => {
      window.clearTimeout(timer);
    };
  }, [query, open]);

  useEffect(() => {
    return () => abortRef.current?.abort();
  }, []);

  const localMatches = datasets.filter((d) => {
    const q = query.trim().toUpperCase();
    if (!q) return false;
    return d.id.toUpperCase().includes(q) || d.name.toUpperCase().includes(q);
  }).slice(0, 5);

  const handleChoose = (sym: string, instrument?: InstrumentIdentity) => {
    const cleaned = sym.trim().toUpperCase();
    if (!cleaned) return;
    setQuery("");
    setOpen(false);
    setError(null);
    setRemoteResults([]);
    onSelect(cleaned, instrument);
  };

  const isAmbiguous = ambiguousCandidates.length > 0;
  const suggestions = isAmbiguous ? ambiguousCandidates : remoteResults;
  // The run request carries only dataset_id, so a shared ID cannot encode a contract type.
  const collisions = new Set(suggestions.filter((item, index) =>
    suggestions.findIndex(other => other.canonical_symbol === item.canonical_symbol) !== index
  ).map(item => item.canonical_symbol));
  const suggestionsVisible = isAmbiguous || (open && query.trim().length > 0);

  return (
    <div ref={wrapRef} style={{ position: "relative" }}>
      <div className="custom-ticker-row" style={{ position: "relative" }}>
        <Search
          size={13}
          style={{
            position: "absolute",
            left: 9,
            top: "50%",
            transform: "translateY(-50%)",
            color: "var(--muted)",
            pointerEvents: "none",
          }}
        />
        <input
          id={id}
          type="text"
          className="input input--mono"
          role="combobox"
          aria-expanded={suggestionsVisible}
          aria-controls={suggestionsVisible ? `${id}-suggestions` : undefined}
          aria-autocomplete="list"
          aria-label="Search TradingView symbols or legacy datasets"
          placeholder={placeholder}
          value={query}
          style={{ paddingLeft: 28, paddingRight: query ? 28 : 10 }}
          onFocus={() => setOpen(true)}
          onChange={(e) => {
            const raw = e.target.value.toUpperCase().replace(/\s+/g, "");
            setQuery(raw);
            setOpen(true);
            if (raw.length > 0) {
              onSelect(raw);
            }
          }}
          onKeyDown={(e) => {
            if (e.key === "Escape") {
              setOpen(false);
              return;
            }
            if (e.key === "Enter") {
              e.preventDefault();
              if (query.trim()) {
                handleChoose(query);
              } else {
                onEnterSubmit?.();
              }
            }
          }}
        />
        {loading ? (
          <Loader2
            size={13}
            className="spin"
            style={{ position: "absolute", right: 8, top: "50%", transform: "translateY(-50%)", color: "var(--muted)" }}
          />
        ) : query ? (
          <button
            type="button"
            className="custom-ticker-clear"
            aria-label="Clear symbol search"
            onClick={() => {
              setQuery("");
              setRemoteResults([]);
              setError(null);
            }}
          >
            <X size={13} />
          </button>
        ) : null}
      </div>

      {suggestionsVisible && (
        <div
          id={`${id}-suggestions`}
          role="listbox"
          aria-label={isAmbiguous ? "Ambiguous symbol candidates" : "Symbol search suggestions"}
          style={{
            position: "absolute",
            left: 0,
            right: 0,
            top: "calc(100% + 4px)",
            zIndex: 40,
            maxHeight: 260,
            overflowY: "auto",
            background: "var(--bg-panel, #1e293b)",
            border: "1px solid var(--border, rgba(148,163,184,0.28))",
            borderRadius: 8,
            boxShadow: "0 10px 28px rgba(0,0,0,0.35)",
            padding: 4,
            display: "flex",
            flexDirection: "column",
            gap: 2,
          }}
        >
          {!isAmbiguous && localMatches.length > 0 && (
            <>
              <div className="field__hint" style={{ padding: "3px 8px", fontSize: 11 }}>
                Legacy &amp; cached datasets
              </div>
              {localMatches.map((d) => (
                <button
                  key={`local-${d.id}`}
                  type="button"
                  role="option"
                  aria-selected={value === d.id}
                  className="mini-btn"
                  style={{ width: "100%", justifyContent: "space-between", textAlign: "left", padding: "6px 8px" }}
                  onClick={() => handleChoose(d.id)}
                >
                  <span className="mono" style={{ fontWeight: 600 }}>{d.id}</span>
                  <span style={{ fontSize: 11, opacity: 0.75 }}>
                    {d.source === "tradingview" ? "TV cached" : d.source}
                  </span>
                </button>
              ))}
            </>
          )}

          {!isAmbiguous && loading && (
            <div className="field__hint" style={{ padding: "6px 8px" }}>
              Searching TradingView...
            </div>
          )}

          {!isAmbiguous && !loading && error && (
            <div
              role="status"
              style={{ padding: "6px 8px", fontSize: 11.5, color: "var(--neg, #ef4444)" }}
            >
              {error} — you can still enter a canonical EXCHANGE:SYMBOL directly.
            </div>
          )}

          {(isAmbiguous || (!loading && !error)) && suggestions.length > 0 && (
            <>
              <div className="field__hint" style={{ padding: "3px 8px", fontSize: 11 }}>
                {isAmbiguous ? "Ambiguous symbol. Choose an exchange-qualified instrument to continue." : "TradingView instruments"}
              </div>
              {collisions.size > 0 && (
                <div role="status" className="field__hint">
                  Instruments sharing the same symbol cannot be selected. Search for a unique contract.
                </div>
              )}
              {suggestions.map((item, index) => (
                <button
                  key={`${item.canonical_symbol}-${index}`}
                  disabled={collisions.has(item.canonical_symbol)}
                  type="button"
                  role="option"
                  aria-selected={value === item.canonical_symbol}
                  className="mini-btn"
                  style={{ width: "100%", justifyContent: "space-between", textAlign: "left", padding: "6px 8px" }}
                  onClick={() => handleChoose(item.canonical_symbol, item)}
                >
                  <span style={{ display: "flex", flexDirection: "column", minWidth: 0 }}>
                    <span className="mono" style={{ fontWeight: 600 }}>{item.canonical_symbol}</span>
                    <span style={{ fontSize: 10.5, opacity: 0.7 }}>
                      {item.display_exchange || item.provider_exchange} · {item.quote_currency || "Currency unknown"}
                      {item.instrument_type ? ` · ${item.instrument_type}` : ""}
                    </span>
                  </span>
                  <span className="badge badge--neutral" style={{ fontSize: 10.5 }}>
                    {item.asset_class}
                  </span>
                </button>
              ))}
            </>
          )}

          {!isAmbiguous && !loading && !error && remoteResults.length === 0 && localMatches.length === 0 && (
            <div className="field__hint" style={{ padding: "6px 8px" }}>
              No matches found for &ldquo;{query}&rdquo;.
            </div>
          )}
        </div>
      )}
    </div>
  );
}
