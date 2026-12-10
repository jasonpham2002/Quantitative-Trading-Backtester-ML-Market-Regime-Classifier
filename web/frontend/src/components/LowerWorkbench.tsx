import { useEffect, useLayoutEffect, useRef, useState } from "react";
import type { BacktestResultPayload, ThemeMode } from "../types/backtest";
import { TradeLogTable } from "./TradeLogTable";
import { PriceSignalChart } from "./PriceSignalChart";
import { MlDiagnosticsPanel } from "./MlDiagnosticsPanel";

interface LowerWorkbenchProps {
  result: BacktestResultPayload;
  theme: ThemeMode;
}

type TabKey = "trades" | "signals" | "ml";

export function LowerWorkbench({ result, theme }: LowerWorkbenchProps) {
  const [activeTab, setActiveTab] = useState<TabKey>("trades");
  const listRef = useRef<HTMLDivElement | null>(null);
  const btnRefs = useRef<Record<TabKey, HTMLButtonElement | null>>({
    trades: null,
    signals: null,
    ml: null,
  });
  const [indicator, setIndicator] = useState({ left: 0, width: 0 });

  const hasMl = Boolean(result.ml_diagnostics);

  useEffect(() => {
    if (!hasMl && activeTab === "ml") {
      setActiveTab("trades");
    }
  }, [hasMl, activeTab]);

  useLayoutEffect(() => {
    const activeBtn = btnRefs.current[activeTab];
    const listEl = listRef.current;
    if (!activeBtn || !listEl) return;
    setIndicator({
      left: activeBtn.offsetLeft,
      width: activeBtn.offsetWidth,
    });
  }, [activeTab, result]);

  const oversold = Number(result.metadata.params.oversold ?? 30);
  const overbought = Number(result.metadata.params.overbought ?? 70);
  const mlThreshold = Number(result.metadata.params.threshold ?? 0.22);

  return (
    <section className="panel" aria-label="Detailed backtest workbench">
      <div className="tabs-header">
        <div className="tabs-list" role="tablist" ref={listRef}>
          <button
            ref={(el) => {
              btnRefs.current.trades = el;
            }}
            type="button"
            role="tab"
            aria-selected={activeTab === "trades"}
            className={`tab-btn ${activeTab === "trades" ? "tab-btn--active" : ""}`}
            onClick={() => setActiveTab("trades")}
          >
            <span>Trade log</span>
            <span className="tab-count">{result.trades.length}</span>
          </button>

          <button
            ref={(el) => {
              btnRefs.current.signals = el;
            }}
            type="button"
            role="tab"
            aria-selected={activeTab === "signals"}
            className={`tab-btn ${activeTab === "signals" ? "tab-btn--active" : ""}`}
            onClick={() => setActiveTab("signals")}
          >
            <span>Price &amp; trade signals</span>
          </button>

          <button
            ref={(el) => {
              btnRefs.current.ml = el;
            }}
            type="button"
            role="tab"
            aria-selected={activeTab === "ml"}
            disabled={!hasMl}
            className={`tab-btn ${activeTab === "ml" ? "tab-btn--active" : ""}`}
            onClick={() => setActiveTab("ml")}
          >
            <span>ML diagnostics</span>
            {hasMl && result.ml_diagnostics && (
              <span className="tab-count">
                {(result.ml_diagnostics.classification.accuracy * 100).toFixed(1)}%
              </span>
            )}
          </button>

          <div
            className="tab-indicator"
            style={{
              width: indicator.width,
              transform: `translateX(${indicator.left}px)`,
            }}
          />
        </div>

        <span className="field__hint mono">
          Alpha vs B&amp;H:{" "}
          <strong
            style={{
              color:
                result.metrics.alpha > 0
                  ? "var(--pos)"
                  : result.metrics.alpha < 0
                  ? "var(--neg)"
                  : "var(--ink)",
            }}
          >
            {result.metrics.alpha > 0 ? "+" : ""}
            {(result.metrics.alpha * 100).toFixed(2)}%
          </strong>
        </span>
      </div>

      {activeTab === "trades" && (
        <TradeLogTable
          trades={result.trades}
          ticker={result.metadata.ticker}
          strategy={result.metadata.strategy}
        />
      )}

      {activeTab === "signals" && (
        <PriceSignalChart
          equityCurve={result.equity_curve}
          theme={theme}
          oversold={oversold}
          overbought={overbought}
          mlThreshold={mlThreshold}
        />
      )}

      {activeTab === "ml" && (
        <MlDiagnosticsPanel diagnostics={result.ml_diagnostics} theme={theme} />
      )}
    </section>
  );
}
