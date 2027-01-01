import { useEffect, useRef, useState } from "react";
import {
  ColorType,
  LineSeries,
  LineStyle,
  createChart,
  createSeriesMarkers,
  type IChartApi,
} from "lightweight-charts";
import { ArrowUpRight, Loader2, Play } from "lucide-react";
import { runWalkForwardStream } from "../api/client";
import type {
  BacktestConfig,
  DatasetInfo,
  ExecutionMode,
  IntervalMode,
  LookbackMode,
  NonEquityFallback,
  ParamValue,
  ProgressState,
  ThemeMode,
  WalkForwardFold,
  WalkForwardRequest,
  WalkForwardResultPayload,
} from "../types/backtest";
import { ALL_INTERVALS, isIntradayInterval, toChartTime } from "../utils/chartTime";
import { hasAnyReplayPin, isLegacyDatasetId, readEffectivePhase4Param, predictionHorizonDescription, predictionHorizonUnit } from "../utils/phase4Config";

interface WalkForwardViewProps {
  datasets: DatasetInfo[];
  baseConfig: BacktestConfig;
  theme: ThemeMode;
  wfaResult: WalkForwardResultPayload | null;
  onWfaResult: (res: WalkForwardResultPayload) => void;
  unknownSelectionBlocked?: boolean;
  onConfirmUnknownDataset?: (datasetId: string) => void;
  onLaunchFold: (
    datasetId: string,
    strategy: BacktestConfig["strategy"],
    params: Record<string, ParamValue>,
    startDate: string,
    endDate: string,
    startingCapital: number,
    commissionPct: number,
    slippageBps: number,
    dataSource?: {
      interval?: BacktestConfig["interval"];
      execution_mode?: BacktestConfig["execution_mode"];
      fractional_qty_allowed?: BacktestConfig["fractional_qty_allowed"];
      qty_step?: BacktestConfig["qty_step"];
      min_order_notional?: BacktestConfig["min_order_notional"];
      fallback_half_spread_bps?: BacktestConfig["fallback_half_spread_bps"];
      adjustment?: BacktestConfig["adjustment"];
      session_type?: BacktestConfig["session_type"];
      drop_incomplete_last_bar?: boolean;
      allow_partial_history?: boolean;
      cache_only?: boolean;
    }
  ) => void;
}

function fmtParamsCompact(p: Record<string, ParamValue | null>): string {
  return Object.entries(p)
    .filter(([, v]) => v !== null && v !== undefined)
    .map(([k, v]) => {
      const shortK = k
        .replace("short_window", "S")
        .replace("long_window", "L")
        .replace("time_window", "W")
        .replace("oversold", "OS")
        .replace("overbought", "OB")
        .replace("base_strategy", "Base")
        .replace("model_type", "M")
        .replace("threshold", "Thr")
        .replace("entry_threshold", "En")
        .replace("exit_threshold", "Ex")
        .replace("smooth_window", "Sm")
        .replace("hidden_dim", "H")
        .replace("seq_len", "Seq")
        .replace("max_depth", "D")
        .replace("tree_lr", "LR")
        .replace("trees", "T");
      return `${shortK}:${v}`;
    })
    .join(" ");
}

export function WalkForwardView({
  datasets,
  baseConfig,
  theme,
  wfaResult,
  onWfaResult,
  unknownSelectionBlocked = false,
  onConfirmUnknownDataset,
  onLaunchFold,
}: WalkForwardViewProps) {
  const [datasetId, setDatasetId] = useState(baseConfig.dataset_id);
  const [strategy, setStrategy] = useState<WalkForwardRequest["strategy"]>(baseConfig.strategy);
  const [interval, setIntervalMode] = useState<IntervalMode>((baseConfig.interval as IntervalMode) ?? "1D");
  const [executionMode, setExecutionMode] = useState<ExecutionMode>(
    baseConfig.execution_mode ?? "same_bar_close_legacy"
  );
  const [startDate, setStartDate] = useState(baseConfig.start_date || "");
  const [endDate, setEndDate] = useState(baseConfig.end_date || "");
  const [startingCapital, setStartingCapital] = useState(baseConfig.starting_capital);
  const [commissionPct, setCommissionPct] = useState(baseConfig.commission_pct);
  const [slippageBps, setSlippageBps] = useState(baseConfig.slippage_bps);
  const derivedCacheOnly = Boolean(baseConfig.cache_only && !hasAnyReplayPin(baseConfig));
  const [cacheOnly, setCacheOnly] = useState(derivedCacheOnly);

  const isLegacyDataset = (() => {
    const ds = datasets.find((d) => d.id === datasetId);
    return ds?.source === "legacy_csv" || ds?.source === "legacy_csv_local" || isLegacyDatasetId(datasetId);
  })();
  const isMlStrategy = strategy === "MLHybridStrategy" || strategy === "PureMLStrategy";

  useEffect(() => {
    setDatasetId(baseConfig.dataset_id);
    setStrategy(baseConfig.strategy);
    setIntervalMode((baseConfig.interval as IntervalMode) ?? "1D");
    setExecutionMode(baseConfig.execution_mode ?? "same_bar_close_legacy");
    setStartDate(baseConfig.start_date || "");
    setEndDate(baseConfig.end_date || "");
    setStartingCapital(baseConfig.starting_capital);
    setCommissionPct(baseConfig.commission_pct);
    setSlippageBps(baseConfig.slippage_bps);
    setCacheOnly(derivedCacheOnly);
  }, [
    baseConfig.dataset_id,
    baseConfig.strategy,
    baseConfig.interval,
    baseConfig.execution_mode,
    baseConfig.start_date,
    baseConfig.end_date,
    baseConfig.starting_capital,
    baseConfig.commission_pct,
    baseConfig.slippage_bps,
    derivedCacheOnly,
  ]);

  useEffect(() => {
    if (isLegacyDataset && interval !== "1D") {
      setIntervalMode("1D");
    }
  }, [isLegacyDataset, interval]);

  const [mode, setMode] = useState<"rolling" | "expanding">("rolling");
  const [nFolds, setNFolds] = useState(5);
  const [trainRatio, setTrainRatio] = useState(0.55);
  const initHorizon = Number(readEffectivePhase4Param(baseConfig, "prediction_horizon_bars") ?? 5);
  const [predictionHorizonBars, setPredictionHorizonBars] = useState<number>(initHorizon);
  const [purgeGap, setPurgeGap] = useState(Math.max(5, initHorizon));
  const [optimizeMetric, setOptimizeMetric] = useState<"sharpe_ratio" | "total_return">("sharpe_ratio");

  const [mlBase, setMlBase] = useState<"MACrossover" | "RSIMeanReversion">("MACrossover");
  const [mlModel, setMlModel] = useState<string>(() => String(baseConfig.params?.model_type ?? "xgboost"));
  const [mlFeatureSet, setMlFeatureSet] = useState<string>(() => String(readEffectivePhase4Param(baseConfig, "feature_set") ?? "extended"));
  const [splitPolicy, setSplitPolicy] = useState<"purged_v2" | "legacy_v1">(() => {
    const sp = readEffectivePhase4Param(baseConfig, "split_policy");
    return sp === "legacy_v1" && isLegacyDatasetId(baseConfig.dataset_id) ? "legacy_v1" : "purged_v2";
  });
  const [lookbackMode, setLookbackMode] = useState<LookbackMode>(
    () => (readEffectivePhase4Param(baseConfig, "lookback_mode") as LookbackMode | undefined) ?? "bar_native"
  );
  const [fundamentalLagDays, setFundamentalLagDays] = useState<number>(
    () => Number(readEffectivePhase4Param(baseConfig, "fundamental_lag_days") ?? 45)
  );
  const [includeMissingFlags, setIncludeMissingFlags] = useState<boolean>(
    () => Boolean(readEffectivePhase4Param(baseConfig, "include_missing_flags") ?? false)
  );
  const [nonEquityFallback, setNonEquityFallback] = useState<NonEquityFallback>(
    () => (readEffectivePhase4Param(baseConfig, "non_equity_fallback") as NonEquityFallback | undefined) ?? "macro"
  );

  useEffect(() => {
    if (baseConfig.params?.model_type) setMlModel(String(baseConfig.params.model_type));
    const fs = readEffectivePhase4Param(baseConfig, "feature_set");
    if (fs != null) setMlFeatureSet(String(fs));
    const sp = readEffectivePhase4Param(baseConfig, "split_policy");
    if (sp === "legacy_v1" || sp === "purged_v2") {
      setSplitPolicy(sp === "legacy_v1" && isLegacyDatasetId(baseConfig.dataset_id) ? "legacy_v1" : "purged_v2");
    }
    const lb = readEffectivePhase4Param(baseConfig, "lookback_mode");
    if (lb != null) setLookbackMode(String(lb) as LookbackMode);
    const hz = readEffectivePhase4Param(baseConfig, "prediction_horizon_bars");
    if (hz != null) setPredictionHorizonBars(Number(hz));
    const lg = readEffectivePhase4Param(baseConfig, "fundamental_lag_days");
    if (lg != null) setFundamentalLagDays(Number(lg));
    const mf = readEffectivePhase4Param(baseConfig, "include_missing_flags");
    if (mf != null) setIncludeMissingFlags(Boolean(mf));
    const fb = readEffectivePhase4Param(baseConfig, "non_equity_fallback");
    if (fb != null) setNonEquityFallback(String(fb) as NonEquityFallback);
  }, [
    baseConfig.dataset_id,
    baseConfig.params,
    baseConfig.feature_set,
    baseConfig.split_policy,
    baseConfig.lookback_mode,
    baseConfig.prediction_horizon_bars,
    baseConfig.fundamental_lag_days,
    baseConfig.include_missing_flags,
    baseConfig.non_equity_fallback,
  ]);

  useEffect(() => {
    if (isMlStrategy && purgeGap < predictionHorizonBars) {
      setPurgeGap(predictionHorizonBars);
    }
  }, [isMlStrategy, purgeGap, predictionHorizonBars]);

  useEffect(() => {
    if (!isLegacyDataset && splitPolicy === "legacy_v1") {
      setSplitPolicy("purged_v2");
    }
  }, [isLegacyDataset, splitPolicy]);
  const [mlThreshold, setMlThreshold] = useState<number>(0.22);
  const [mlEntryThreshold, setMlEntryThreshold] = useState<number>(0.45);
  const [mlExitThreshold, setMlExitThreshold] = useState<number>(0.35);
  const [mlMembers, setMlMembers] = useState<string[]>(["xgboost", "lightgbm", "logistic_regression"]);
  const [mlHpo, setMlHpo] = useState(false);

  const [isRunning, setIsRunning] = useState(false);
  const [progress, setProgress] = useState<ProgressState | null>(null);
  const [error, setError] = useState<string | null>(null);

  const chartHostRef = useRef<HTMLDivElement | null>(null);
  const chartRef = useRef<IChartApi | null>(null);

  const handleRun = async () => {
    if (unknownSelectionBlocked) {
      setError("Execution blocked: select an explicit dataset for this legacy_unknown run before running walk-forward analysis.");
      return;
    }
    setIsRunning(true);
    setError(null);
    setProgress({ stage: "queued", percent: 4, message: "Submitting Walk-Forward Analysis..." });
    try {
      const isMl = strategy === "MLHybridStrategy" || strategy === "PureMLStrategy";
      const effSplitPolicy = !isLegacyDataset && splitPolicy === "legacy_v1" ? "purged_v2" : splitPolicy;
      const effPurgeGap = isMl ? Math.max(purgeGap, predictionHorizonBars) : purgeGap;
      const params: Record<string, ParamValue> = isMl
        ? {
            ...(strategy === "MLHybridStrategy"
              ? { base_strategy: mlBase, threshold: mlThreshold }
              : { entry_threshold: mlEntryThreshold, exit_threshold: mlExitThreshold }),
            model_type: mlModel,
            feature_set: mlFeatureSet,
            split_policy: effSplitPolicy,
            lookback_mode: lookbackMode,
            prediction_horizon_bars: predictionHorizonBars,
            fundamental_lag_days: fundamentalLagDays,
            include_missing_flags: includeMissingFlags,
            non_equity_fallback: nonEquityFallback,
            smooth_window: 3,
            enable_hpo: mlHpo,
            ...(mlModel === "voting_ensemble" ? { ensemble_members: mlMembers } : {}),
          }
        : {};

      const payload = await runWalkForwardStream(
        {
          dataset_id: datasetId,
          strategy,
          start_date: startDate || null,
          end_date: endDate || null,
          starting_capital: startingCapital,
          commission_pct: commissionPct,
          slippage_bps: slippageBps,
          mode,
          n_folds: nFolds,
          train_ratio: trainRatio,
          purge_gap: effPurgeGap,
          optimize_metric: optimizeMetric,
          interval,
          execution_mode: executionMode,
          fractional_qty_allowed: baseConfig.fractional_qty_allowed,
          qty_step: baseConfig.qty_step,
          min_order_notional: baseConfig.min_order_notional,
          fallback_half_spread_bps: baseConfig.fallback_half_spread_bps,
          adjustment: baseConfig.adjustment ?? "dividends",
          session_type: baseConfig.session_type ?? "regular",
          drop_incomplete_last_bar: baseConfig.drop_incomplete_last_bar ?? true,
          allow_partial_history: baseConfig.allow_partial_history ?? false,
          cache_only: cacheOnly,
          feature_set: isMl ? mlFeatureSet : null,
          split_policy: effSplitPolicy,
          lookback_mode: lookbackMode,
          prediction_horizon_bars: predictionHorizonBars,
          fundamental_lag_days: fundamentalLagDays,
          include_missing_flags: includeMissingFlags,
          non_equity_fallback: nonEquityFallback,
          params,
        },
        (p) => setProgress(p)
      );
      onWfaResult(payload);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Walk-Forward Analysis failed");
    } finally {
      setIsRunning(false);
    }
  };

  useEffect(() => {
    const host = chartHostRef.current;
    if (!host || !wfaResult || wfaResult.stitched_curve.length === 0) return;

    const isDark = theme === "dark";
    const isIntraday =
      isIntradayInterval(wfaResult.metadata.interval) ||
      wfaResult.stitched_curve.some((pt) => pt.date.includes("T"));

    const chart = createChart(host, {
      width: Math.max(320, host.clientWidth),
      height: 270,
      layout: {
        background: { type: ColorType.Solid, color: "transparent" },
        textColor: isDark ? "#8a96a6" : "#526071",
        fontFamily: "JetBrains Mono, monospace",
        fontSize: 11,
      },
      grid: {
        vertLines: { color: isDark ? "rgba(232,240,250,0.06)" : "rgba(15,23,42,0.06)" },
        horzLines: { color: isDark ? "rgba(232,240,250,0.06)" : "rgba(15,23,42,0.06)" },
      },
      rightPriceScale: {
        borderColor: isDark ? "rgba(232,240,250,0.12)" : "rgba(15,23,42,0.12)",
        scaleMargins: { top: 0.14, bottom: 0.12 },
      },
      timeScale: {
        borderColor: isDark ? "rgba(232,240,250,0.12)" : "rgba(15,23,42,0.12)",
        timeVisible: isIntraday,
        secondsVisible: false,
        rightOffset: 3,
      },
      crosshair: {
        horzLine: { labelVisible: false },
      },
    });
    chartRef.current = chart;

    const oosSeries = chart.addSeries(LineSeries, {
      color: isDark ? "#10b981" : "#059669",
      lineWidth: 2,
      priceFormat: { type: "custom", formatter: (v: number) => `$${Math.round(v).toLocaleString()}` },
    });
    const benchSeries = chart.addSeries(LineSeries, {
      color: isDark ? "#94a3b8" : "#64748b",
      lineWidth: 1,
      lineStyle: LineStyle.Dashed,
      priceLineVisible: false,
      lastValueVisible: false,
    });

    oosSeries.setData(
      wfaResult.stitched_curve.map((pt) => ({ time: toChartTime(pt, isIntraday), value: pt.equity }))
    );
    benchSeries.setData(
      wfaResult.stitched_curve.map((pt) => ({
        time: toChartTime(pt, isIntraday),
        value: pt.benchmark_equity,
      }))
    );

    const eqByDate = new Map(wfaResult.stitched_curve.map((pt) => [pt.date, pt]));
    const markers = wfaResult.fold_boundaries
      .filter((fb) => eqByDate.has(fb.start_date))
      .map((fb) => {
        const match = eqByDate.get(fb.start_date)!;
        return {
          time: toChartTime(
            { date: fb.start_date, timestamp: fb.start_timestamp ?? match.timestamp },
            isIntraday
          ),
          position: "aboveBar" as const,
          color: isDark ? "#3b82f6" : "#2563eb",
          shape: "circle" as const,
          text: `F${fb.fold}`,
        };
      });
    if (markers.length > 0) {
      createSeriesMarkers(oosSeries, markers);
    }

    chart.timeScale().setVisibleLogicalRange({
      from: -2,
      to: wfaResult.stitched_curve.length + 12,
    });

    const obs = new ResizeObserver((entries) => {
      for (const e of entries) {
        chart.applyOptions({ width: Math.max(320, Math.floor(e.contentRect.width)) });
      }
    });
    obs.observe(host);
    return () => {
      obs.disconnect();
      chart.remove();
      chartRef.current = null;
    };
  }, [wfaResult, theme]);

  const handleOpenFold = (f: WalkForwardFold) => {
    if (unknownSelectionBlocked) {
      setError("Execution blocked: select an explicit dataset for this legacy_unknown run before launching a fold.");
      return;
    }
    if (!wfaResult) return;
    const strat = wfaResult.metadata.strategy as BacktestConfig["strategy"];
    const merged: Record<string, ParamValue> = { ...wfaResult.metadata.base_params };
    for (const [k, v] of Object.entries(f.best_params)) {
      if (v !== null && v !== undefined) merged[k] = v;
    }
    onLaunchFold(
      wfaResult.metadata.dataset_id,
      strat,
      merged,
      f.is_start,
      f.oos_end,
      wfaResult.metadata.starting_capital,
      wfaResult.metadata.commission_pct,
      wfaResult.metadata.slippage_bps,
      {
        interval: (wfaResult.metadata.interval as IntervalMode | undefined) ?? interval,
        execution_mode: wfaResult.metadata.execution_mode ?? executionMode,
        fractional_qty_allowed: wfaResult.metadata.fractional_qty_allowed ?? baseConfig.fractional_qty_allowed,
        qty_step: wfaResult.metadata.qty_step ?? baseConfig.qty_step,
        min_order_notional: wfaResult.metadata.min_order_notional ?? baseConfig.min_order_notional,
        fallback_half_spread_bps: wfaResult.metadata.fallback_half_spread_bps ?? baseConfig.fallback_half_spread_bps,
        adjustment: baseConfig.adjustment ?? "dividends",
        session_type: (wfaResult.metadata.session_type as BacktestConfig["session_type"] | undefined) ?? baseConfig.session_type ?? "regular",
        drop_incomplete_last_bar: baseConfig.drop_incomplete_last_bar ?? true,
        allow_partial_history: baseConfig.allow_partial_history ?? false,
        cache_only: cacheOnly,
      }
    );
  };

  const gridLine = theme === "dark" ? "rgba(232,240,250,0.08)" : "rgba(15,23,42,0.08)";
  const textCol = theme === "dark" ? "#8a96a6" : "#526071";

  return (
    <div className="workspace-body">
      <aside className="sidebar" aria-label="Walk-forward configuration">
        <div className="sidebar__scroll">
          <div className="sidebar-section">
            <div className="sidebar-section__head">
            <h2 className="sidebar-section__title">Walk-forward config</h2>
            <span className="field__hint mono">{nFolds} folds</span>
          </div>

          <div className="field">
            <label className="field__label" htmlFor="wfa-dataset">
              Dataset / ticker
            </label>
            <select
              id="wfa-dataset"
              className="select"
              value={unknownSelectionBlocked ? "" : datasetId}
              onChange={(e) => {
                const val = e.target.value;
                if (!val) return;
                setDatasetId(val);
                if (unknownSelectionBlocked) {
                  onConfirmUnknownDataset?.(val);
                  setError(null);
                }
              }}
            >
              {unknownSelectionBlocked && (
                <option value="" disabled>
                  — Unresolved legacy_unknown (select explicit dataset) —
                </option>
              )}
              {datasets.map((d) => (
                <option key={d.id} value={d.id}>
                  {d.name} {d.cached ? `(Cached)` : `(TradingView)`}
                </option>
              ))}
            </select>
          </div>

          <div className="field">
            <label className="field__label" htmlFor="wfa-strategy">
              Strategy
            </label>
            <select
              id="wfa-strategy"
              className="select"
              value={strategy}
              onChange={(e) => setStrategy(e.target.value as WalkForwardRequest["strategy"])}
            >
              <option value="MACrossover">Dual MA Crossover</option>
              <option value="RSIMeanReversion">RSI Mean Reversion</option>
              <option value="MLHybridStrategy">ML Regime Hybrid</option>
              <option value="PureMLStrategy">Pure ML Regime</option>
            </select>
          </div>

          <div className="field-row">
            <div className="field">
              <label className="field__label" htmlFor="wfa-interval">Interval</label>
              <select
                id="wfa-interval"
                className="select"
                value={isLegacyDataset ? "1D" : interval}
                disabled={isLegacyDataset}
                title={isLegacyDataset ? "Legacy CSV datasets support 1D only" : "Bar timeframe"}
                onChange={(e) => setIntervalMode(e.target.value as IntervalMode)}
              >
                {ALL_INTERVALS.map((iv) => (
                  <option key={iv} value={iv} disabled={isLegacyDataset && iv !== "1D"}>
                    {iv}
                  </option>
                ))}
              </select>
            </div>
            <div className="field">
              <label className="field__label" htmlFor="wfa-exec">Execution</label>
              <select
                id="wfa-exec"
                className="select"
                value={executionMode}
                onChange={(e) => setExecutionMode(e.target.value as ExecutionMode)}
              >
                <option value="same_bar_close_legacy">Same-bar close</option>
                <option value="next_bar_open">Next-bar open</option>
              </select>
            </div>
          </div>

          <div className="field-row">
            <div className="field">
              <label className="field__label" htmlFor="wfa-start">Start date</label>
              <input id="wfa-start" className="input" type="date" value={startDate} onChange={(e) => setStartDate(e.target.value)} />
            </div>
            <div className="field">
              <label className="field__label" htmlFor="wfa-end">End date</label>
              <input id="wfa-end" className="input" type="date" value={endDate} onChange={(e) => setEndDate(e.target.value)} />
            </div>
          </div>

          <div className="field-row">
            <div className="field">
              <label className="field__label" htmlFor="wfa-cap">Capital ($)</label>
              <input id="wfa-cap" className="input" type="number" min={1000} step={1000} value={startingCapital} onChange={(e) => setStartingCapital(Number(e.target.value) || 100000)} />
            </div>
            <div className="field">
              <label className="field__label" htmlFor="wfa-obj">IS Objective</label>
              <select id="wfa-obj" className="select" value={optimizeMetric} onChange={(e) => setOptimizeMetric(e.target.value as "sharpe_ratio" | "total_return")}>
                <option value="sharpe_ratio">Sharpe Ratio</option>
                <option value="total_return">Total Return</option>
              </select>
            </div>
          </div>

          <div className="field-row">
            <div className="field">
              <label className="field__label" htmlFor="wfa-comm">Comm. (%)</label>
              <input id="wfa-comm" className="input" type="number" min={0} step={0.01} value={commissionPct} onChange={(e) => setCommissionPct(Number(e.target.value) || 0)} />
            </div>
            <div className="field">
              <label className="field__label" htmlFor="wfa-slip">Slip (bps)</label>
              <input id="wfa-slip" className="input" type="number" min={0} step={1} value={slippageBps} onChange={(e) => setSlippageBps(Number(e.target.value) || 0)} />
            </div>
          </div>

          <label className="toggle-field">
            <input
              id="wfa-cache-only"
              type="checkbox"
              checked={cacheOnly}
              onChange={(e) => setCacheOnly(e.target.checked)}
            />
            <span className="field__label">Offline (cache-only)</span>
          </label>
        </div>

        <div className="sidebar-section">
          <h3 className="sidebar-section__title">Window schedule</h3>

          <div className="field-row">
            <div className="field">
              <label className="field__label" htmlFor="wfa-mode">Window mode</label>
              <select id="wfa-mode" className="select" value={mode} onChange={(e) => setMode(e.target.value as "rolling" | "expanding")}>
                <option value="rolling">Rolling</option>
                <option value="expanding">Expanding</option>
              </select>
            </div>
            <div className="field">
              <label className="field__label" htmlFor="wfa-folds">Folds (3–8)</label>
              <input id="wfa-folds" className="input" type="number" min={3} max={8} value={nFolds} onChange={(e) => setNFolds(Math.max(3, Math.min(8, Number(e.target.value) || 5)))} />
            </div>
          </div>

          <div className="field-row">
            <div className="field">
              <label className="field__label" htmlFor="wfa-tr">IS ratio</label>
              <input id="wfa-tr" className="input" type="number" min={0.35} max={0.75} step={0.05} value={trainRatio} onChange={(e) => setTrainRatio(Number(e.target.value) || 0.55)} />
            </div>
            <div className="field">
              <label className="field__label" htmlFor="wfa-purge">
                Purge (bars){isMlStrategy ? ` ≥${predictionHorizonBars}` : ""}
              </label>
              <input
                id="wfa-purge"
                className="input"
                type="number"
                min={isMlStrategy ? predictionHorizonBars : 0}
                max={60}
                value={purgeGap}
                onChange={(e) => {
                  const minVal = isMlStrategy ? predictionHorizonBars : 0;
                  const parsed = parseInt(e.target.value, 10);
                  setPurgeGap(Math.max(minVal, Math.min(60, Number.isFinite(parsed) ? parsed : minVal)));
                }}
              />
            </div>
          </div>

          {(strategy === "MLHybridStrategy" || strategy === "PureMLStrategy") && (
            <div className="field-group" style={{ marginTop: 6 }}>
              <div className="field">
                <label className="field__label" htmlFor="wfa-ml-model">Regime model</label>
                <select id="wfa-ml-model" className="select" value={mlModel} onChange={(e) => setMlModel(e.target.value)}>
                  <option value="logistic_regression">Logistic Regression (NumPy)</option>
                  <option value="xgboost">XGBoost (GBDT)</option>
                  <option value="lightgbm">LightGBM (GBDT)</option>
                  <option value="random_forest">Random Forest (Ensemble)</option>
                  <option value="voting_ensemble">Soft-Voting Meta-Ensemble</option>
                  <option value="mlp">MLP (PyTorch)</option>
                  <option value="lstm">LSTM (PyTorch)</option>
                  <option value="gru">GRU (PyTorch)</option>
                  <option value="cnn1d">1D-CNN (PyTorch)</option>
                  <option value="transformer">Transformer (PyTorch)</option>
                </select>
              </div>
              <div className="field-row">
                <div className="field">
                  <label className="field__label" htmlFor="wfa-feature-set">Feature set</label>
                  <select id="wfa-feature-set" className="select" value={mlFeatureSet} onChange={(e) => setMlFeatureSet(e.target.value)}>
                    <option value="basic">Basic (4F)</option>
                    <option value="extended">Extended (14F)</option>
                    <option value="macro">Macro (18F)</option>
                    <option value="full_quant">Full Quant (24F)</option>
                  </select>
                </div>
                <div className="field">
                  <label className="field__label" htmlFor="wfa-split-policy">Split policy</label>
                  <select id="wfa-split-policy" className="select" value={splitPolicy} onChange={(e) => setSplitPolicy(e.target.value as "purged_v2" | "legacy_v1")}>
                    <option value="purged_v2">purged_v2</option>
                    <option value="legacy_v1" disabled={!isLegacyDataset}>
                      legacy_v1{!isLegacyDataset ? " (legacy/replay only)" : ""}
                    </option>
                  </select>
                </div>
              </div>
              <div className="field-row">
                <div className="field">
                  <label className="field__label" htmlFor="wfa-lookback-mode">Lookback mode</label>
                  <select
                    id="wfa-lookback-mode"
                    className="select"
                    value={lookbackMode}
                    onChange={(e) => setLookbackMode(e.target.value as LookbackMode)}
                  >
                    <option value="bar_native">Bar native</option>
                    <option value="trading_day_scaled">Trading day scaled</option>
                    <option value="calendar_time_scaled">Calendar time scaled</option>
                  </select>
                </div>
                <div className="field">
                  <label className="field__label" htmlFor="wfa-non-equity-fallback">Non-equity fallback</label>
                  <select
                    id="wfa-non-equity-fallback"
                    className="select"
                    value={nonEquityFallback}
                    onChange={(e) => setNonEquityFallback(e.target.value as NonEquityFallback)}
                  >
                    <option value="macro">Macro (18F)</option>
                    <option value="fixed_width_imputed">Fixed-width imputed (24F)</option>
                    <option value="error">Error</option>
                  </select>
                </div>
              </div>
              <div className="field-row">
                <div className="field">
                  <label className="field__label" htmlFor="wfa-prediction-horizon">Prediction horizon ({predictionHorizonUnit(lookbackMode)})</label>
                  <input
                    id="wfa-prediction-horizon"
                    aria-describedby="wfa-horizon-description"
                    className="input"
                    type="number"
                    min={1}
                    max={60}
                    value={predictionHorizonBars}
                    onChange={(e) => setPredictionHorizonBars(Math.max(1, Math.min(60, parseInt(e.target.value, 10) || 5)))}
                  />
                  <span id="wfa-horizon-description" className="field__hint">{predictionHorizonDescription(predictionHorizonBars, lookbackMode, interval)}</span>
                </div>
                <div className="field">
                  <label className="field__label" htmlFor="wfa-fundamental-lag">Fund. lag (days)</label>
                  <input
                    id="wfa-fundamental-lag"
                    className="input"
                    type="number"
                    min={0}
                    max={180}
                    value={fundamentalLagDays}
                    onChange={(e) => setFundamentalLagDays(Math.max(0, Math.min(180, parseInt(e.target.value, 10) || 0)))}
                  />
                </div>
              </div>
              <label className="toggle-field" style={{ marginTop: 4 }}>
                <input
                  id="wfa-include-missing-flags"
                  type="checkbox"
                  checked={includeMissingFlags}
                  onChange={(e) => setIncludeMissingFlags(e.target.checked)}
                />
                <span className="field__label">Include missingness flags</span>
              </label>
              {mlModel === "voting_ensemble" && (
                <div className="field">
                  <span className="field__label">Ensemble members (min 2)</span>
                  <div className="multiselect-grid">
                    {[
                      ["xgboost", "XGBoost"],
                      ["lightgbm", "LightGBM"],
                      ["random_forest", "Random Forest"],
                      ["logistic_regression", "LogReg"],
                      ["mlp", "MLP"],
                      ["lstm", "LSTM"],
                    ].map(([val, lbl]) => {
                      const checked = mlMembers.includes(val);
                      return (
                        <label key={val} className={`multiselect-chip ${checked ? "multiselect-chip--active" : ""}`}>
                          <input
                            type="checkbox"
                            checked={checked}
                            onChange={() =>
                              setMlMembers((prev) =>
                                prev.includes(val) ? prev.filter((v) => v !== val) : [...prev, val]
                              )
                            }
                          />
                          <span>{lbl}</span>
                        </label>
                      );
                    })}
                  </div>
                </div>
              )}
              {strategy === "MLHybridStrategy" ? (
                <div className="field-row">
                  <div className="field">
                    <label className="field__label" htmlFor="wfa-ml-base">Base</label>
                    <select id="wfa-ml-base" className="select" value={mlBase} onChange={(e) => setMlBase(e.target.value as "MACrossover" | "RSIMeanReversion")}>
                      <option value="MACrossover">Dual MA</option>
                      <option value="RSIMeanReversion">RSI</option>
                    </select>
                  </div>
                  <div className="field">
                    <label className="field__label" htmlFor="wfa-ml-thr">Threshold</label>
                    <input id="wfa-ml-thr" className="input" type="number" min={0.05} max={0.95} step={0.01} value={mlThreshold} onChange={(e) => setMlThreshold(Number(e.target.value) || 0.22)} />
                  </div>
                </div>
              ) : (
                <div className="field-row">
                  <div className="field">
                    <label className="field__label" htmlFor="wfa-ml-entry">Entry &gt;=</label>
                    <input id="wfa-ml-entry" className="input" type="number" min={0.05} max={0.95} step={0.01} value={mlEntryThreshold} onChange={(e) => setMlEntryThreshold(Number(e.target.value) || 0.45)} />
                  </div>
                  <div className="field">
                    <label className="field__label" htmlFor="wfa-ml-exit">Exit &lt;=</label>
                    <input id="wfa-ml-exit" className="input" type="number" min={0.05} max={0.95} step={0.01} value={mlExitThreshold} onChange={(e) => setMlExitThreshold(Number(e.target.value) || 0.35)} />
                  </div>
                </div>
              )}
              {mlModel !== "logistic_regression" && mlModel !== "voting_ensemble" && (
                <label className="toggle-field" style={{ marginTop: 4 }}>
                  <input type="checkbox" checked={mlHpo} onChange={(e) => setMlHpo(e.target.checked)} />
                  <span className="field__label">Per-fold HPO</span>
                </label>
              )}
            </div>
          )}
          </div>
        </div>

        <div className="sidebar__footer">
          <button type="button" className="btn-primary" disabled={isRunning || unknownSelectionBlocked} onClick={() => void handleRun()}>
            {isRunning ? <Loader2 size={15} className="spin" /> : <Play size={15} />}
            <span>{isRunning ? "Optimizing folds..." : "Run walk-forward"}</span>
          </button>
          {progress && (
            <div style={{ marginTop: 8 }}>
              <div className="progress-track">
                <div className="progress-fill" style={{ width: `${progress.percent}%` }} />
              </div>
              <div className="progress-text" style={{ textAlign: "left" }}>{progress.message}</div>
            </div>
          )}
          {(unknownSelectionBlocked || error) && (
            <div className="validation-banner" role="alert">
              {unknownSelectionBlocked
                ? "Execution blocked: select an explicit dataset for this legacy_unknown run before running walk-forward analysis."
                : error}
            </div>
          )}
        </div>
      </aside>

      <main className="main-canvas">
        {wfaResult ? (
          <>
            <section className="v3-kpi-grid-5" aria-label="Walk-forward summary">
              <div className="kpi-card">
                <div className="kpi-card__label">Stitched OOS return</div>
                <div className={`kpi-card__value ${wfaResult.stitched_metrics.total_return >= 0 ? "kpi-card__value--pos" : "kpi-card__value--neg"}`}>
                  {(wfaResult.stitched_metrics.total_return * 100).toFixed(2)}%
                </div>
                <div className="kpi-card__sub mono">
                  B&amp;H {(wfaResult.stitched_metrics.benchmark_return * 100).toFixed(1)}%
                </div>
              </div>
              <div className="kpi-card">
                <div className="kpi-card__label">Stitched OOS Sharpe</div>
                <div className="kpi-card__value">
                  {wfaResult.stitched_metrics.sharpe_ratio.toFixed(2)}
                </div>
                <div className="kpi-card__sub mono">
                  B&amp;H {wfaResult.stitched_metrics.benchmark_sharpe.toFixed(2)}
                </div>
              </div>
              <div className="kpi-card">
                <div className="kpi-card__label">Stitched max DD</div>
                <div className="kpi-card__value kpi-card__value--neg">
                  {(wfaResult.stitched_metrics.max_drawdown * 100).toFixed(2)}%
                </div>
                <div className="kpi-card__sub mono">{wfaResult.stitched_metrics.total_trades} OOS trades</div>
              </div>
              <div className="kpi-card">
                <div className="kpi-card__label">Walk-forward eff.</div>
                <div
                  className={`kpi-card__value ${
                    (wfaResult.stitched_metrics.wfe_sharpe ?? 0) >= 0.5 ? "kpi-card__value--pos" : ""
                  }`}
                >
                  {wfaResult.stitched_metrics.wfe_sharpe !== null
                    ? `${(wfaResult.stitched_metrics.wfe_sharpe * 100).toFixed(0)}%`
                    : "—"}
                </div>
                <div className="kpi-card__sub mono">OOS / IS Sharpe</div>
              </div>
              <div className="kpi-card">
                <div className="kpi-card__label">IS &rarr; OOS avg SR</div>
                <div className="kpi-card__value" style={{ fontSize: 17 }}>
                  {wfaResult.stitched_metrics.is_mean_sharpe.toFixed(2)} &rarr;{" "}
                  {wfaResult.stitched_metrics.oos_mean_sharpe.toFixed(2)}
                </div>
                <div className="kpi-card__sub mono">
                  {wfaResult.metadata.mode} · {wfaResult.metadata.purge_gap_bars ?? wfaResult.metadata.purge_gap}b purge
                  {wfaResult.metadata.split_policy ? ` · ${wfaResult.metadata.split_policy}` : ""}
                  {wfaResult.metadata.effective_feature_set ? ` · ${wfaResult.metadata.effective_feature_set}` : ""}
                </div>
              </div>
            </section>

            <section className="panel" style={{ padding: 14 }}>
              <div className="panel__header">
                <div className="panel__title-group">
                  <h3 className="panel__title">Stitched out-of-sample equity curve</h3>
                  <span
                    className="badge badge--neutral"
                    title={wfaResult.metadata.annualization_basis ?? undefined}
                  >
                    {wfaResult.metadata.ticker} · {wfaResult.metadata.interval ?? "1D"} ·{" "}
                    {wfaResult.metadata.simulated_oos_bars ?? wfaResult.metadata.simulated_oos_days} OOS{" "}
                    {wfaResult.metadata.unit_label ?? "days"} · {wfaResult.metadata.runtime_ms.toFixed(0)} ms
                    {wfaResult.metadata.prediction_horizon_description ? ` · ${wfaResult.metadata.prediction_horizon_description}` : ""}
                  </span>
                </div>
                <div className="legend-row">
                  <span className="legend-item"><span className="legend-swatch" style={{ background: "var(--pos)" }} /> Stitched OOS</span>
                  <span className="legend-item"><span className="legend-swatch" style={{ background: "var(--bench)" }} /> Buy &amp; Hold</span>
                </div>
              </div>
              <div ref={chartHostRef} style={{ width: "100%" }} />
            </section>

            {/* IS vs OOS Fold Sharpe Comparison */}
            <section className="panel" style={{ padding: 14 }}>
              <div className="panel__header" style={{ marginBottom: 8 }}>
                <h3 className="panel__title">In-Sample vs. Out-of-Sample Sharpe per fold</h3>
                <div className="legend-row">
                  <span className="legend-item"><span className="legend-swatch" style={{ background: "var(--action)" }} /> In-Sample (IS)</span>
                  <span className="legend-item"><span className="legend-swatch" style={{ background: "var(--pos)" }} /> Out-of-Sample (OOS)</span>
                </div>
              </div>
              <svg viewBox="0 0 640 165" style={{ width: "100%", height: "auto", display: "block" }}>
                {(() => {
                  const folds = wfaResult.folds;
                  const vals = folds.flatMap((f) => [f.is_sharpe, f.oos_sharpe, 0]);
                  const minY = Math.min(...vals);
                  const maxY = Math.max(0.5, ...vals);
                  const span = Math.max(0.5, maxY - minY);
                  const padL = 42;
                  const padR = 14;
                  const padT = 12;
                  const padB = 26;
                  const plotW = 640 - padL - padR;
                  const plotH = 165 - padT - padB;
                  const yOf = (v: number) => padT + ((maxY - v) / span) * plotH;
                  const zeroY = yOf(0);
                  const grpW = plotW / folds.length;
                  const barW = Math.min(26, grpW * 0.28);
                  return (
                    <g>
                      <line x1={padL} y1={zeroY} x2={640 - padR} y2={zeroY} stroke={gridLine} strokeWidth={1.2} />
                      <text x={padL - 6} y={yOf(maxY) + 4} textAnchor="end" fill={textCol} fontSize={10} fontFamily="JetBrains Mono, monospace">
                        {maxY.toFixed(1)}
                      </text>
                      <text x={padL - 6} y={zeroY + 4} textAnchor="end" fill={textCol} fontSize={10} fontFamily="JetBrains Mono, monospace">
                        0.0
                      </text>
                      {folds.map((f, i) => {
                        const cx = padL + i * grpW + grpW / 2;
                        const yIs = yOf(Math.max(0, f.is_sharpe));
                        const hIs = Math.abs(yOf(f.is_sharpe) - zeroY);
                        const yOos = yOf(Math.max(0, f.oos_sharpe));
                        const hOos = Math.abs(yOf(f.oos_sharpe) - zeroY);
                        return (
                          <g key={f.fold}>
                            <rect
                              x={cx - barW - 2}
                              y={f.is_sharpe >= 0 ? yIs : zeroY}
                              width={barW}
                              height={Math.max(2, hIs)}
                              rx={2}
                              fill="var(--action)"
                              opacity={0.78}
                            >
                              <title>{`Fold #${f.fold} IS Sharpe: ${f.is_sharpe.toFixed(2)}`}</title>
                            </rect>
                            <rect
                              x={cx + 2}
                              y={f.oos_sharpe >= 0 ? yOos : zeroY}
                              width={barW}
                              height={Math.max(2, hOos)}
                              rx={2}
                              fill={f.oos_sharpe >= 0 ? "var(--pos)" : "var(--neg)"}
                              opacity={0.88}
                            >
                              <title>{`Fold #${f.fold} OOS Sharpe: ${f.oos_sharpe.toFixed(2)}`}</title>
                            </rect>
                            <text x={cx} y={165 - 6} textAnchor="middle" fill={textCol} fontSize={10.5} fontFamily="JetBrains Mono, monospace">
                              Fold #{f.fold}
                            </text>
                          </g>
                        );
                      })}
                    </g>
                  );
                })()}
              </svg>
            </section>

            {/* Per-Fold Breakdown Table */}
            <section className="panel" style={{ padding: 14 }}>
              <div className="panel__header" style={{ marginBottom: 8 }}>
                <h3 className="panel__title">Fold-by-fold winning parameters &amp; OOS results</h3>
                <span className="field__hint">Click a fold row to inspect winning rules in Backtest</span>
              </div>
              <div className="table-wrap">
                <table className="trade-table trade-table--compact">
                  <thead>
                    <tr>
                      <th className="num">#</th>
                      <th>IS Window</th>
                      <th>OOS Window</th>
                      <th>Best Params</th>
                      <th className="num">IS SR</th>
                      <th className="num">OOS Ret</th>
                      <th className="num">OOS SR</th>
                      <th className="num">Max DD</th>
                      <th className="num">Trd</th>
                      <th />
                    </tr>
                  </thead>
                  <tbody>
                    {wfaResult.folds.map((f) => (
                      <tr key={f.fold} className="sweep-row-click" onClick={() => handleOpenFold(f)}>
                        <td className="num">#{f.fold}</td>
                        <td
                          className="mono"
                          title={`${f.is_start} → ${f.is_end} (${f.is_bars ?? f.is_days} ${wfaResult.metadata.unit_label ?? "days"})`}
                        >
                          {f.is_start.slice(2, 7)}..{f.is_end.slice(2, 7)}
                        </td>
                        <td
                          className="mono"
                          title={`${f.oos_start} → ${f.oos_end} (${f.oos_bars ?? f.oos_days} ${wfaResult.metadata.unit_label ?? "days"})`}
                        >
                          {f.oos_start.slice(2, 7)}..{f.oos_end.slice(2, 7)}
                        </td>
                        <td className="mono" style={{ fontSize: 11.5 }}>
                          {fmtParamsCompact(f.best_params)}
                        </td>
                        <td className="num">{f.is_sharpe.toFixed(2)}</td>
                        <td className="num">
                          <span className={`badge ${f.oos_return >= 0 ? "badge--pos" : "badge--neg"}`}>
                            {f.oos_return >= 0 ? "+" : ""}
                            {(f.oos_return * 100).toFixed(1)}%
                          </span>
                        </td>
                        <td className="num">{f.oos_sharpe.toFixed(2)}</td>
                        <td className="num" style={{ color: "var(--neg)" }}>
                          {(f.oos_max_drawdown * 100).toFixed(1)}%
                        </td>
                        <td className="num">{f.oos_trades}</td>
                        <td className="num">
                          <ArrowUpRight size={13} />
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </section>
          </>
        ) : (
          <section className="panel">
            <div className="empty-state">
              Configure a rolling or expanding window schedule on the left and click{" "}
              <strong>Run walk-forward</strong> to optimize parameters In-Sample and stitch true Out-of-Sample equity.
            </div>
          </section>
        )}
      </main>
    </div>
  );
}
