import { useCallback, useEffect, useRef, useState } from "react";
import {
  cancelJob,
  getDatasets,
  getHealth,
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
  HealthInfo,
  JobSummary,
  MonteCarloResultPayload,
  ParamValue,
  PortfolioResultPayload,
  ProgressState,
  SavedRunSummary,
  StrategySchema,
  SweepSchema,
  ThemeMode,
  WalkForwardResultPayload,
} from "./types/backtest";

function buildDefaultParams(schema: StrategySchema): Record<string, ParamValue> {
  const out: Record<string, ParamValue> = {};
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
  const [health, setHealth] = useState<HealthInfo | null>(null);

  const [config, setConfig] = useState<BacktestConfig>({
    dataset_id: "AMEX:SPY",
    strategy: "MACrossover",
    start_date: null,
    end_date: null,
    starting_capital: 100000,
    commission_pct: 0,
    slippage_bps: 0,
    interval: "1D",
    execution_mode: "same_bar_close_legacy",
    adjustment: "dividends",
    session_type: "regular",
    drop_incomplete_last_bar: true,
    allow_partial_history: false,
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
  const [pendingUnknownDatasetRun, setPendingUnknownDatasetRun] = useState<SavedRunSummary | null>(null);
  const [unknownSelectionBlocked, setUnknownSelectionBlocked] = useState(false);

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

  const isUnknownBlocked = Boolean(pendingUnknownDatasetRun || unknownSelectionBlocked);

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
    Promise.all([getDatasets(), getStrategies(), getSweepSchemas(), getHistory(100), getJobs(40), getHealth().catch(() => null)])
      .then(([dsList, stratList, sweepList, histList, jobList, healthInfo]) => {
        if (!active) return;
        setDatasets(dsList);
        setStrategies(stratList);
        setSweepSchemas(sweepList);
        setHistoryRuns(histList);
        setJobs(jobList);
        if (healthInfo) setHealth(healthInfo);

        const defaultDs =
          dsList.find((d) => d.id === "AMEX:SPY") ??
          dsList.find((d) => d.source === "tradingview") ??
          dsList[0];
        const defaultStrat = stratList.find((s) => s.id === "MACrossover") ?? stratList[0];
        const initialConfig: BacktestConfig = {
          dataset_id: defaultDs ? defaultDs.id : "AMEX:SPY",
          strategy: defaultStrat ? defaultStrat.id : "MACrossover",
          start_date: defaultDs ? defaultDs.start_date : null,
          end_date: defaultDs ? defaultDs.end_date : null,
          starting_capital: 100000,
          commission_pct: 0,
          slippage_bps: 0,
          interval: "1D",
          execution_mode: "same_bar_close_legacy",
          adjustment: "dividends",
          session_type: "regular",
          drop_incomplete_last_bar: true,
          allow_partial_history: false,
          cache_only: false,
          params: defaultStrat ? buildDefaultParams(defaultStrat) : { short_window: 20, long_window: 50 },
        };
        setConfig(initialConfig);

        // Always default to TradingView AMEX:SPY on both cold and warm caches (never fall back to legacy CSV).
        if (!initializedRef.current) {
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
      setConfig((prev) => {
        const next = updater(prev);
        if (next.dataset_id !== prev.dataset_id) {
          setUnknownSelectionBlocked(false);
          setPendingUnknownDatasetRun(null);
        }
        const pinChanged =
          next.snapshot_sha256 !== prev.snapshot_sha256 ||
          next.replay_manifest_id !== prev.replay_manifest_id ||
          next.input_manifest_id !== prev.input_manifest_id ||
          next.expected_dataset_version !== prev.expected_dataset_version;
        const incompatibleChange =
          next.dataset_id !== prev.dataset_id ||
          next.interval !== prev.interval ||
          next.adjustment !== prev.adjustment ||
          next.session_type !== prev.session_type ||
          next.start_date !== prev.start_date ||
          next.end_date !== prev.end_date ||
          next.drop_incomplete_last_bar !== prev.drop_incomplete_last_bar ||
          next.allow_partial_history !== prev.allow_partial_history;
        if (!pinChanged && incompatibleChange && (prev.snapshot_sha256 || prev.replay_manifest_id || prev.input_manifest_id)) {
          const nextIsLegacy = next.dataset_id === "LEGACY:SPY_5Y" || next.dataset_id.startsWith("LEGACY_CSV:");
          const nextParams =
            !nextIsLegacy && next.params.split_policy === "legacy_v1"
              ? { ...next.params, split_policy: "purged_v2" }
              : next.params;
          return {
            ...next,
            snapshot_sha256: null,
            replay_manifest_id: null,
            input_manifest_id: null,
            expected_dataset_version: null,
            cache_only: false,
            params: nextParams,
            ...(next.split_policy === "legacy_v1" && !nextIsLegacy ? { split_policy: "purged_v2" as const } : {}),
          };
        }
        return next;
      });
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
    params: Record<string, ParamValue>,
    startDate: string | null,
    endDate: string | null,
    startingCapital: number,
    commissionPct: number,
    slippageBps: number,
    dataSource?: {
      interval?: BacktestConfig["interval"];
      execution_mode?: BacktestConfig["execution_mode"];
      adjustment?: BacktestConfig["adjustment"];
      session_type?: BacktestConfig["session_type"];
      drop_incomplete_last_bar?: boolean;
      allow_partial_history?: boolean;
      cache_only?: boolean;
    }
  ) => {
    if (isUnknownBlocked) {
      setErrorMessage("Select and confirm an explicit dataset before running this legacy_unknown configuration.");
      return;
    }
    const schema = strategies.find((s) => s.id === strategy);
    const mergedParams = {
      ...(schema ? buildDefaultParams(schema) : {}),
      ...params,
    };
    const explicitCacheOnly = Boolean(
      config.cache_only && !(config.snapshot_sha256 || config.replay_manifest_id || config.input_manifest_id)
    );
    const isLegacyLaunch = datasetId === "LEGACY:SPY_5Y" || datasetId.startsWith("LEGACY_CSV:");
    const cleanParams =
      !isLegacyLaunch && mergedParams.split_policy === "legacy_v1"
        ? { ...mergedParams, split_policy: "purged_v2" }
        : mergedParams;
    const nextCfg: BacktestConfig = {
      dataset_id: datasetId,
      strategy,
      start_date: startDate,
      end_date: endDate,
      starting_capital: startingCapital,
      commission_pct: commissionPct,
      slippage_bps: slippageBps,
      interval: dataSource?.interval ?? config.interval ?? "1D",
      execution_mode: dataSource?.execution_mode ?? config.execution_mode ?? "same_bar_close_legacy",
      adjustment: dataSource?.adjustment ?? config.adjustment ?? "dividends",
      session_type: dataSource?.session_type ?? config.session_type ?? "regular",
      drop_incomplete_last_bar: dataSource?.drop_incomplete_last_bar ?? config.drop_incomplete_last_bar ?? true,
      allow_partial_history: dataSource?.allow_partial_history ?? config.allow_partial_history ?? false,
      snapshot_sha256: null,
      replay_manifest_id: null,
      input_manifest_id: null,
      expected_dataset_version: null,
      cache_only: dataSource?.cache_only ?? explicitCacheOnly,
      force_refresh: false,
      params: cleanParams,
    };
    setConfig(nextCfg);
    setActiveMode("backtest");
    void executeRun(nextCfg, true);
  };

  const handleLoadFromHistory = (run: SavedRunSummary) => {
    const prov = run.data_provenance ?? run.metadata?.data_provenance ?? null;
    const provider = run.provider ?? prov?.provider ?? "legacy_unknown";
    const isUnknown = provider === "legacy_unknown";
    const loadedCfg: BacktestConfig = {
      ...run.config,
      dataset_id: isUnknown ? run.config.dataset_id : (run.canonical_symbol ?? run.config.dataset_id),
      interval: run.interval ?? run.config.interval ?? "1D",
      execution_mode: run.config.execution_mode ?? run.metadata?.execution_mode ?? "same_bar_close_legacy",
      snapshot_sha256: null,
      replay_manifest_id: null,
      input_manifest_id: null,
      expected_dataset_version: null,
      cache_only: false,
      force_refresh: false,
    };
    setErrorMessage(null);
    setConfig(loadedCfg);
    // P2-05: Load populates configuration WITHOUT executing immediately.
    // Unknown-provenance records require explicit dataset selection before execution.
    setPendingUnknownDatasetRun(isUnknown ? run : null);
    setUnknownSelectionBlocked(isUnknown);
    setActiveMode("backtest");
  };

  const handleConfirmUnknownDataset = (datasetId: string) => {
    setPendingUnknownDatasetRun(null);
    setUnknownSelectionBlocked(false);
    setErrorMessage(null);
    const isLegacyTarget = datasetId === "LEGACY:SPY_5Y" || datasetId.startsWith("LEGACY_CSV:");
    setConfig((prev) => ({
      ...prev,
      dataset_id: datasetId,
      snapshot_sha256: null,
      replay_manifest_id: null,
      input_manifest_id: null,
      expected_dataset_version: null,
      cache_only: false,
      force_refresh: false,
      split_policy: !isLegacyTarget && prev.split_policy === "legacy_v1" ? "purged_v2" : prev.split_policy,
      params:
        !isLegacyTarget && prev.params.split_policy === "legacy_v1"
          ? { ...prev.params, split_policy: "purged_v2" }
          : prev.params,
    }));
  };

  const handleCancelUnknownDataset = () => {
    setPendingUnknownDatasetRun(null);
    setUnknownSelectionBlocked(true);
    setErrorMessage("Execution blocked until an explicit dataset is selected for this legacy_unknown run.");
  };

  const handleRunFromSidebar = () => {
    if (isUnknownBlocked) {
      setErrorMessage("Select and confirm an explicit dataset before running this legacy_unknown configuration.");
      return;
    }
    void executeRun(config, true);
  };

  const handleReplaySnapshot = (run: SavedRunSummary) => {
    setPendingUnknownDatasetRun(null);
    setUnknownSelectionBlocked(false);
    const prov = run.data_provenance ?? run.metadata?.data_provenance ?? null;
    const sha = run.snapshot_sha256 ?? prov?.snapshot_sha256 ?? null;
    const manifestId = run.replay_manifest_id ?? prov?.replay_manifest_id ?? null;
    const inputManifestId = run.input_manifest_id ?? prov?.input_manifest_id ?? null;
    const dsVer = run.dataset_version ?? prov?.dataset_version ?? null;
    const replayCfg: BacktestConfig = {
      ...run.config,
      dataset_id: run.canonical_symbol ?? run.config.dataset_id,
      interval: run.interval ?? run.config.interval ?? "1D",
      execution_mode: run.config.execution_mode ?? run.metadata?.execution_mode ?? "same_bar_close_legacy",
      cache_only: true,
      force_refresh: false,
      snapshot_sha256: sha,
      replay_manifest_id: manifestId,
      input_manifest_id: inputManifestId,
      expected_dataset_version: dsVer,
    };
    setConfig(replayCfg);
    setActiveMode("backtest");
    void executeRun(replayCfg, false);
  };

  const handleRerunLatest = (run: SavedRunSummary, explicitDatasetId?: string) => {
    setPendingUnknownDatasetRun(null);
    setUnknownSelectionBlocked(false);
    const targetDataset = explicitDatasetId || run.canonical_symbol || run.config.dataset_id;
    const isLegacyTarget = targetDataset === "LEGACY:SPY_5Y" || targetDataset.startsWith("LEGACY_CSV:");
    const rerunParams =
      !isLegacyTarget && run.config.params?.split_policy === "legacy_v1"
        ? { ...run.config.params, split_policy: "purged_v2" }
        : run.config.params;
    const rerunCfg: BacktestConfig = {
      ...run.config,
      dataset_id: targetDataset,
      interval: isLegacyTarget ? "1D" : (run.interval ?? run.config.interval ?? "1D"),
      execution_mode: run.config.execution_mode ?? run.metadata?.execution_mode ?? "same_bar_close_legacy",
      force_refresh: !isLegacyTarget,
      cache_only: false,
      snapshot_sha256: null,
      replay_manifest_id: null,
      input_manifest_id: null,
      expected_dataset_version: null,
      split_policy: !isLegacyTarget && run.config.split_policy === "legacy_v1" ? "purged_v2" : run.config.split_policy,
      params: rerunParams,
    };
    setConfig(rerunCfg);
    setActiveMode("backtest");
    void executeRun(rerunCfg, true);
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
        health={health}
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
            onRun={handleRunFromSidebar}
            isRunning={isRunning}
            progress={progress}
            errorMessage={errorMessage}
            provenance={result ? result.metadata.data_provenance ?? null : null}
            health={health}
            pendingUnknownDatasetRun={pendingUnknownDatasetRun}
            unknownSelectionBlocked={unknownSelectionBlocked}
            onConfirmUnknownDataset={handleConfirmUnknownDataset}
            onCancelUnknownDataset={handleCancelUnknownDataset}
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
              interval={result ? result.metadata.interval : config.interval}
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
          unknownSelectionBlocked={isUnknownBlocked}
          onConfirmUnknownDataset={handleConfirmUnknownDataset}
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
          unknownSelectionBlocked={isUnknownBlocked}
          onConfirmUnknownDataset={handleConfirmUnknownDataset}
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
          datasets={datasets}
          theme={theme}
          onRefreshHistory={refreshHistory}
          onLoadConfig={handleLoadFromHistory}
          onReplaySnapshot={handleReplaySnapshot}
          onRerunLatest={handleRerunLatest}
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
