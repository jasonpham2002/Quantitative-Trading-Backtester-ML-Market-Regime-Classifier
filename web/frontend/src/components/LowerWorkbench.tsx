import { useEffect, useLayoutEffect, useRef, useState } from "react";
import type {
  BacktestResultPayload,
  FrictionStressResultPayload,
  MonteCarloResultPayload,
  ThemeMode,
} from "../types/backtest";
import { TradeLogTable } from "./TradeLogTable";
import { PriceSignalChart } from "./PriceSignalChart";
import { RegimeBreakdownPanel } from "./RegimeBreakdownPanel";
import { StressMonteCarloPanel } from "./StressMonteCarloPanel";
import { MlDiagnosticsPanel } from "./MlDiagnosticsPanel";

export type WorkbenchTabKey = "trades" | "signals" | "regimes" | "stress" | "ml";

interface LowerWorkbenchProps {
  result: BacktestResultPayload;
  theme: ThemeMode;
  activeTab?: WorkbenchTabKey;
  onChangeTab?: (tab: WorkbenchTabKey) => void;
  mcResult: MonteCarloResultPayload | null;
  frictionResult: FrictionStressResultPayload | null;
  onMcResult: (res: MonteCarloResultPayload) => void;
  onFrictionResult: (res: FrictionStressResultPayload) => void;
}

export function LowerWorkbench({
  result,
  theme,
  activeTab: controlledTab,
  onChangeTab,
  mcResult,
  frictionResult,
  onMcResult,
  onFrictionResult,
}: LowerWorkbenchProps) {
  const [localTab, setLocalTab] = useState<WorkbenchTabKey>("trades");
  const activeTab = controlledTab ?? localTab;
  const setActiveTab = (tab: WorkbenchTabKey) => {
    setLocalTab(tab);
    onChangeTab?.(tab);
  };

  const listRef = useRef<HTMLDivElement | null>(null);
  const btnRefs = useRef<Record<WorkbenchTabKey, HTMLButtonElement | null>>({
    trades: null,
    signals: null,
    regimes: null,
    stress: null,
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
  const isPureMl = result.metadata.strategy === "PureMLStrategy";
  const mlThreshold = Number(result.metadata.params.threshold ?? 0.22);
  const mlEntryThreshold = isPureMl ? Number(result.metadata.params.entry_threshold ?? 0.45) : undefined;
  const mlExitThreshold = isPureMl ? Number(result.metadata.params.exit_threshold ?? 0.35) : undefined;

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
              btnRefs.current.regimes = el;
            }}
            type="button"
            role="tab"
            aria-selected={activeTab === "regimes"}
            className={`tab-btn ${activeTab === "regimes" ? "tab-btn--active" : ""}`}
            onClick={() => setActiveTab("regimes")}
          >
            <span>Regime breakdown</span>
          </button>

          <button
            ref={(el) => {
              btnRefs.current.stress = el;
            }}
            type="button"
            role="tab"
            aria-selected={activeTab === "stress"}
            className={`tab-btn ${activeTab === "stress" ? "tab-btn--active" : ""}`}
            onClick={() => setActiveTab("stress")}
          >
            <span>Stress &amp; Monte Carlo</span>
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
          Alpha:{" "}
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
          interval={result.metadata.interval}
        />
      )}

      {activeTab === "signals" && (
        <PriceSignalChart
          equityCurve={result.equity_curve}
          theme={theme}
          interval={result.metadata.interval}
          oversold={oversold}
          overbought={overbought}
          mlThreshold={mlThreshold}
          mlEntryThreshold={mlEntryThreshold}
          mlExitThreshold={mlExitThreshold}
        />
      )}

      {activeTab === "regimes" && (
        <RegimeBreakdownPanel regimes={result.regime_breakdown} />
      )}

      {activeTab === "stress" && (
        <StressMonteCarloPanel
          result={result}
          theme={theme}
          mcResult={mcResult}
          frictionResult={frictionResult}
          onMcResult={onMcResult}
          onFrictionResult={onFrictionResult}
        />
      )}

      {activeTab === "ml" && (
        <MlDiagnosticsPanel diagnostics={result.ml_diagnostics} theme={theme} />
      )}
    </section>
  );
}
