import { useCallback, useEffect, useRef, useState } from "react";
import { getDatasets, getStrategies, runBacktestStream } from "./api/client";
import { ConfigSidebar } from "./components/ConfigSidebar";
import { EquityDrawdownCharts } from "./components/EquityDrawdownCharts";
import { KpiStrip } from "./components/KpiStrip";
import { LowerWorkbench } from "./components/LowerWorkbench";
import { TopBar } from "./components/TopBar";
import type {
  BacktestConfig,
  BacktestResultPayload,
  DatasetInfo,
  ProgressState,
  StrategySchema,
  ThemeMode,
} from "./types/backtest";

function buildDefaultParams(schema: StrategySchema): Record<string, number | string> {
  const out: Record<string, number | string> = {};
  for (const p of schema.params) {
    out[p.name] = p.default;
  }
  return out;
}

export function App() {
  const [theme, setTheme] = useState<ThemeMode>(() => {
    const saved = localStorage.getItem("qb-theme");
    return saved === "light" ? "light" : "dark";
  });
  const [datasets, setDatasets] = useState<DatasetInfo[]>([]);
  const [strategies, setStrategies] = useState<StrategySchema[]>([]);
  const [config, setConfig] = useState<BacktestConfig>({
    dataset_id: "SPY",
    strategy: "MACrossover",
    start_date: null,
    end_date: null,
    starting_capital: 100000,
    commission_pct: 0,
    slippage_bps: 0,
    params: { short_window: 20, long_window: 50 },
  });

  const [result, setResult] = useState<BacktestResultPayload | null>(null);
  const [isRunning, setIsRunning] = useState(false);
  const [progress, setProgress] = useState<ProgressState | null>(null);
  const [errorMessage, setErrorMessage] = useState<string | null>(null);
  const [sidebarOpen, setSidebarOpen] = useState(false);

  const abortRef = useRef<AbortController | null>(null);
  const initializedRef = useRef(false);

  useEffect(() => {
    document.documentElement.setAttribute("data-theme", theme);
    localStorage.setItem("qb-theme", theme);
  }, [theme]);

  const executeRun = useCallback(async (targetConfig: BacktestConfig) => {
    if (abortRef.current) {
      abortRef.current.abort();
    }
    const controller = new AbortController();
    abortRef.current = controller;

    setIsRunning(true);
    setErrorMessage(null);
    setProgress({ stage: "starting", percent: 4, message: "Submitting backtest run..." });

    try {
      const payload = await runBacktestStream(
        targetConfig,
        (prog) => setProgress(prog),
        controller.signal
      );
      setResult(payload);
      setSidebarOpen(false);
    } catch (err) {
      if (err instanceof DOMException && err.name === "AbortError") {
        return;
      }
      setErrorMessage(err instanceof Error ? err.message : "Backtest failed");
      setProgress(null);
    } finally {
      setIsRunning(false);
    }
  }, []);

  useEffect(() => {
    let active = true;
    Promise.all([getDatasets(), getStrategies()])
      .then(([dsList, stratList]) => {
        if (!active) return;
        setDatasets(dsList);
        setStrategies(stratList);

        const defaultDs = dsList.find((d) => d.id === "SPY") ?? dsList[0];
        const defaultStrat = stratList.find((s) => s.id === "MACrossover") ?? stratList[0];
        const initialConfig: BacktestConfig = {
          dataset_id: defaultDs ? defaultDs.id : "SPY",
          strategy: defaultStrat ? defaultStrat.id : "MACrossover",
          start_date: defaultDs ? defaultDs.start_date : null,
          end_date: defaultDs ? defaultDs.end_date : null,
          starting_capital: 100000,
          commission_pct: 0,
          slippage_bps: 0,
          params: defaultStrat ? buildDefaultParams(defaultStrat) : { short_window: 20, long_window: 50 },
        };
        setConfig(initialConfig);

        if (!initializedRef.current && defaultDs) {
          initializedRef.current = true;
          void executeRun(initialConfig);
        }
      })
      .catch((err) => {
        if (!active) return;
        setErrorMessage(err instanceof Error ? err.message : "Failed to initialize metadata");
      });

    return () => {
      active = false;
    };
  }, [executeRun]);

  const handleSelectStrategy = (strategyId: BacktestConfig["strategy"]) => {
    const schema = strategies.find((s) => s.id === strategyId);
    setConfig((prev) => ({
      ...prev,
      strategy: strategyId,
      params: schema ? buildDefaultParams(schema) : {},
    }));
  };

  return (
    <div className="app-shell">
      <TopBar
        theme={theme}
        onToggleTheme={() => setTheme((t) => (t === "dark" ? "light" : "dark"))}
        metadata={result ? result.metadata : null}
        sidebarOpen={sidebarOpen}
        onToggleSidebar={() => setSidebarOpen((v) => !v)}
      />

      <div className="workspace-body">
        <ConfigSidebar
          datasets={datasets}
          strategies={strategies}
          config={config}
          onChangeConfig={setConfig}
          onSelectStrategy={handleSelectStrategy}
          onRun={() => void executeRun(config)}
          isRunning={isRunning}
          progress={progress}
          errorMessage={errorMessage}
          isOpen={sidebarOpen}
          onClose={() => setSidebarOpen(false)}
        />

        <main className="main-canvas">
          <KpiStrip metrics={result ? result.metrics : null} />

          <EquityDrawdownCharts
            equityCurve={result ? result.equity_curve : []}
            startingCapital={
              result ? result.metadata.starting_capital : config.starting_capital
            }
            strategyLabel={result ? result.metadata.strategy_label : config.strategy}
            theme={theme}
          />

          {result ? (
            <LowerWorkbench result={result} theme={theme} />
          ) : (
            <section className="panel">
              <div className="empty-state">
                {isRunning
                  ? "Running initial SPY baseline simulation..."
                  : "Configure strategy parameters in the left sidebar and click Run backtest."}
              </div>
            </section>
          )}
        </main>
      </div>
    </div>
  );
}
export default App;
