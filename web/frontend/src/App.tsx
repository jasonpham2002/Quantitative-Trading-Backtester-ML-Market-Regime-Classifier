import { useCallback, useEffect, useRef, useState } from "react";
import {
  cancelJob,
  getDatasets,
  getHistory,
  getJobDetail,
  getJobs,
  getStrategies,
  getSweepSchemas,
  runBacktestStream,
  subscribeJobsStream,
} from "./api/client";
import { ConfigSidebar } from "./components/ConfigSidebar";
import { EquityDrawdownCharts } from "./components/EquityDrawdownCharts";
import { HistoryCompareView } from "./components/HistoryCompareView";
import { JobsDrawer } from "./components/JobsDrawer";
import { KpiStrip } from "./components/KpiStrip";
import { LowerWorkbench, type WorkbenchTabKey } from "./components/LowerWorkbench";
import { ParameterSweepView } from "./components/ParameterSweepView";
import { PortfolioBuilderView } from "./components/PortfolioBuilderView";
import { TopBar } from "./components/TopBar";
import { WalkForwardView } from "./components/WalkForwardView";
import type {
  AppMode,
  BacktestConfig,
  BacktestResultPayload,
  DatasetInfo,
  FrictionStressResultPayload,
  JobSummary,
  MonteCarloResultPayload,
  PortfolioResultPayload,
  ProgressState,
  SavedRunSummary,
  StrategySchema,
  SweepSchema,
  ThemeMode,
  WalkForwardResultPayload,
} from "./types/backtest";

function buildDefaultParams(schema: StrategySchema): Record<string, number | string | boolean> {
  const out: Record<string, number | string | boolean> = {};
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
  const [activeMode, setActiveMode] = useState<AppMode>("backtest");
  const [workbenchTab, setWorkbenchTab] = useState<WorkbenchTabKey>("trades");
  const [datasets, setDatasets] = useState<DatasetInfo[]>([]);
  const [strategies, setStrategies] = useState<StrategySchema[]>([]);
  const [sweepSchemas, setSweepSchemas] = useState<SweepSchema[]>([]);
  const [historyRuns, setHistoryRuns] = useState<SavedRunSummary[]>([]);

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
  const [mcResult, setMcResult] = useState<MonteCarloResultPayload | null>(null);
  const [frictionResult, setFrictionResult] = useState<FrictionStressResultPayload | null>(null);
  const [wfaResult, setWfaResult] = useState<WalkForwardResultPayload | null>(null);
  const [portfolioResult, setPortfolioResult] = useState<PortfolioResultPayload | null>(null);

  const [isRunning, setIsRunning] = useState(false);
  const [progress, setProgress] = useState<ProgressState | null>(null);
  const [errorMessage, setErrorMessage] = useState<string | null>(null);
  const [sidebarOpen, setSidebarOpen] = useState(false);

  const [jobs, setJobs] = useState<JobSummary[]>([]);
  const [jobsOpen, setJobsOpen] = useState(false);

  const abortRef = useRef<AbortController | null>(null);
  const initializedRef = useRef(false);

  useEffect(() => {
    document.documentElement.setAttribute("data-theme", theme);
    localStorage.setItem("qb-theme", theme);
  }, [theme]);

  const refreshHistory = useCallback(async () => {
    try {
      const runs = await getHistory(100);
      setHistoryRuns(runs);
    } catch {
      // non-fatal history load failure
    }
  }, []);

  useEffect(() => {
    const unsub = subscribeJobsStream(
      (snap) => setJobs(snap),
      (upd) =>
        setJobs((prev) => {
          const idx = prev.findIndex((j) => j.job_id === upd.job_id);
          if (idx === -1) return [upd, ...prev].slice(0, 40);
          const next = [...prev];
          next[idx] = upd;
          return next;
        })
    );
    return unsub;
  }, []);

  const executeRun = useCallback(
    async (targetConfig: BacktestConfig, saveToHistory = true) => {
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
          { ...targetConfig, save_to_history: saveToHistory },
          (prog) => setProgress(prog),
          controller.signal
        );
        setResult(payload);
        setMcResult(null);
        setFrictionResult(null);
        setSidebarOpen(false);
        getDatasets()
          .then((dsList) => setDatasets(dsList))
          .catch(() => {});
        if (saveToHistory) {
          void refreshHistory();
        }
      } catch (err) {
        if (err instanceof DOMException && err.name === "AbortError") {
          return;
        }
        setErrorMessage(err instanceof Error ? err.message : "Backtest failed");
        setProgress(null);
      } finally {
        setIsRunning(false);
      }
    },
    [refreshHistory]
  );

  useEffect(() => {
    let active = true;
    Promise.all([getDatasets(), getStrategies(), getSweepSchemas(), getHistory(100), getJobs(40)])
      .then(([dsList, stratList, sweepList, histList, jobList]) => {
        if (!active) return;
        setDatasets(dsList);
        setStrategies(stratList);
        setSweepSchemas(sweepList);
        setHistoryRuns(histList);
        setJobs(jobList);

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
          void executeRun(initialConfig, false);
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

  const handleChangeConfig = useCallback(
    (updater: (prev: BacktestConfig) => BacktestConfig) => {
      setErrorMessage(null);
      setConfig(updater);
    },
    []
  );

  const handleSelectStrategy = (strategyId: BacktestConfig["strategy"]) => {
    const schema = strategies.find((s) => s.id === strategyId);
    setErrorMessage(null);
    setConfig((prev) => ({
      ...prev,
      strategy: strategyId,
      params: schema ? buildDefaultParams(schema) : {},
    }));
  };

  const handleLaunchFromParams = (
    datasetId: string,
    strategy: BacktestConfig["strategy"],
    params: Record<string, number | string | boolean>,
    startDate: string | null,
    endDate: string | null,
    startingCapital: number,
    commissionPct: number,
    slippageBps: number
  ) => {
    const schema = strategies.find((s) => s.id === strategy);
    const mergedParams = {
      ...(schema ? buildDefaultParams(schema) : {}),
      ...params,
    };
    const nextCfg: BacktestConfig = {
      dataset_id: datasetId,
      strategy,
      start_date: startDate,
      end_date: endDate,
      starting_capital: startingCapital,
      commission_pct: commissionPct,
      slippage_bps: slippageBps,
      params: mergedParams,
    };
    setConfig(nextCfg);
    setActiveMode("backtest");
    void executeRun(nextCfg, true);
  };

  const handleLoadFromHistory = (savedCfg: BacktestConfig) => {
    setConfig(savedCfg);
    setActiveMode("backtest");
    void executeRun(savedCfg, false);
  };

  const handleCancelJob = async (jobId: string) => {
    try {
      const updated = await cancelJob(jobId);
      setJobs((prev) => prev.map((j) => (j.job_id === jobId ? updated : j)));
    } catch {
      // non-fatal cancel error
    }
  };

  const handleOpenJob = async (job: JobSummary) => {
    try {
      const detail = await getJobDetail(job.job_id);
      if (!detail.result) return;
      if (detail.kind === "backtest") {
        setResult(detail.result as BacktestResultPayload);
        setActiveMode("backtest");
        setWorkbenchTab("trades");
      } else if (detail.kind === "wfa") {
        setWfaResult(detail.result as WalkForwardResultPayload);
        setActiveMode("wfa");
      } else if (detail.kind === "portfolio") {
        setPortfolioResult(detail.result as PortfolioResultPayload);
        setActiveMode("portfolio");
      } else if (detail.kind === "monte_carlo") {
        setMcResult(detail.result as MonteCarloResultPayload);
        setActiveMode("backtest");
        setWorkbenchTab("stress");
      } else if (detail.kind === "friction") {
        setFrictionResult(detail.result as FrictionStressResultPayload);
        setActiveMode("backtest");
        setWorkbenchTab("stress");
      } else if (detail.kind === "sweep") {
        setActiveMode("sweep");
      }
    } catch {
      // ignore unavailable job detail
    }
  };

  const activeJobsCount = jobs.filter((j) => j.status === "running" || j.status === "queued").length;

  return (
    <div className="app-shell">
      <TopBar
        theme={theme}
        onToggleTheme={() => setTheme((t) => (t === "dark" ? "light" : "dark"))}
        activeMode={activeMode}
        onSelectMode={setActiveMode}
        historyCount={historyRuns.length}
        activeJobsCount={activeJobsCount}
        totalJobsCount={jobs.length}
        onOpenJobs={() => setJobsOpen(true)}
        metadata={result ? result.metadata : null}
        sidebarOpen={sidebarOpen}
        onToggleSidebar={() => setSidebarOpen((v) => !v)}
      />

      {activeMode === "backtest" && (
        <div className="workspace-body">
          <ConfigSidebar
            datasets={datasets}
            strategies={strategies}
            config={config}
            onChangeConfig={handleChangeConfig}
            onSelectStrategy={handleSelectStrategy}
            onRun={() => void executeRun(config, true)}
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
              <LowerWorkbench
                result={result}
                theme={theme}
                activeTab={workbenchTab}
                onChangeTab={setWorkbenchTab}
                mcResult={mcResult}
                frictionResult={frictionResult}
                onMcResult={setMcResult}
                onFrictionResult={setFrictionResult}
              />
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
      )}

      {activeMode === "sweep" && (
        <ParameterSweepView
          datasets={datasets}
          sweepSchemas={sweepSchemas}
          baseConfig={config}
          onLaunchCell={handleLaunchFromParams}
        />
      )}

      {activeMode === "wfa" && (
        <WalkForwardView
          datasets={datasets}
          baseConfig={config}
          theme={theme}
          wfaResult={wfaResult}
          onWfaResult={setWfaResult}
          onLaunchFold={handleLaunchFromParams}
        />
      )}

      {activeMode === "portfolio" && (
        <PortfolioBuilderView
          runs={historyRuns}
          datasets={datasets}
          theme={theme}
          portfolioResult={portfolioResult}
          onPortfolioResult={setPortfolioResult}
          onRefreshHistory={refreshHistory}
        />
      )}

      {activeMode === "history" && (
        <HistoryCompareView
          runs={historyRuns}
          theme={theme}
          onRefreshHistory={refreshHistory}
          onLoadConfig={handleLoadFromHistory}
        />
      )}

      <JobsDrawer
        isOpen={jobsOpen}
        onClose={() => setJobsOpen(false)}
        jobs={jobs}
        onCancelJob={handleCancelJob}
        onOpenJob={handleOpenJob}
      />
    </div>
  );
}
export default App;
