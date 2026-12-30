import { useEffect, useMemo, useRef, useState } from "react";
import { Loader2, Play } from "lucide-react";
import { runSweepStream } from "../api/client";
import type {
  BacktestConfig,
  DatasetInfo,
  ExecutionMode,
  IntervalMode,
  LookbackMode,
  NonEquityFallback,
  ParamValue,
  ProgressState,
  SweepCell,
  SweepResultPayload,
  SweepSchema,
} from "../types/backtest";
import { ALL_INTERVALS } from "../utils/chartTime";
import { hasAnyReplayPin, isLegacyDatasetId, readEffectivePhase4Param, predictionHorizonDescription, predictionHorizonUnit } from "../utils/phase4Config";

interface ParameterSweepViewProps {
  datasets: DatasetInfo[];
  sweepSchemas: SweepSchema[];
  baseConfig: BacktestConfig;
  unknownSelectionBlocked?: boolean;
  onConfirmUnknownDataset?: (datasetId: string) => void;
  onLaunchCell: (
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

type SweepMetricKey =
  | "sharpe_ratio"
  | "total_return"
  | "max_drawdown"
  | "win_rate"
  | "profit_factor";

const METRIC_OPTIONS: Array<{ key: SweepMetricKey; label: string }> = [
  { key: "sharpe_ratio", label: "Sharpe ratio" },
  { key: "total_return", label: "Total return" },
  { key: "max_drawdown", label: "Max drawdown" },
  { key: "win_rate", label: "Win rate" },
  { key: "profit_factor", label: "Profit factor" },
];

function formatCellMetric(cell: SweepCell, key: SweepMetricKey): string {
  if (!cell.valid) return "—";
  if (key === "profit_factor") {
    if (cell.profit_factor_infinite) return "∞";
    return cell.profit_factor != null ? cell.profit_factor.toFixed(2) : "—";
  }
  const val = cell[key];
  if (val == null) return "—";
  if (key === "sharpe_ratio") return val.toFixed(2);
  if (key === "total_return") return `${val >= 0 ? "+" : ""}${(val * 100).toFixed(1)}%`;
  if (key === "max_drawdown") return `${(val * 100).toFixed(1)}%`;
  return `${(val * 100).toFixed(0)}%`;
}

function getHeatColor(val: number | null, min: number, max: number, higherIsBetter: boolean): string {
  if (val == null || !Number.isFinite(val)) return "var(--bg-elevated)";
  const span = max - min;
  const norm = span > 1e-9 ? (val - min) / span : 0.5;
  const score = higherIsBetter ? norm : 1 - norm; // 0 = worst, 1 = best
  if (score >= 0.5) {
    const alpha = 0.12 + (score - 0.5) * 2 * 0.44;
    return `rgba(16, 185, 129, ${alpha.toFixed(2)})`;
  }
  const alpha = 0.12 + (0.5 - score) * 2 * 0.44;
  return `rgba(239, 68, 68, ${alpha.toFixed(2)})`;
}

export function ParameterSweepView({
  datasets,
  sweepSchemas,
  baseConfig,
  unknownSelectionBlocked = false,
  onConfirmUnknownDataset,
  onLaunchCell,
}: ParameterSweepViewProps) {
  const cachedDatasets = useMemo(() => datasets.filter((d) => d.cached), [datasets]);
  const [datasetId, setDatasetId] = useState(baseConfig.dataset_id);
  const [strategy, setStrategy] = useState<BacktestConfig["strategy"]>(baseConfig.strategy);
  const [interval, setIntervalMode] = useState<IntervalMode>((baseConfig.interval as IntervalMode) ?? "1D");
  const [executionMode, setExecutionMode] = useState<ExecutionMode>(
    baseConfig.execution_mode ?? "same_bar_close_legacy"
  );
  const [startDate, setStartDate] = useState<string | null>(baseConfig.start_date);
  const [endDate, setEndDate] = useState<string | null>(baseConfig.end_date);
  const [startingCapital, setStartingCapital] = useState(baseConfig.starting_capital);
  const [commissionPct, setCommissionPct] = useState(baseConfig.commission_pct);
  const [slippageBps, setSlippageBps] = useState(baseConfig.slippage_bps);
  const derivedCacheOnly = Boolean(baseConfig.cache_only && !hasAnyReplayPin(baseConfig));
  const [cacheOnly, setCacheOnly] = useState(derivedCacheOnly);

  const isLegacyDataset = useMemo(() => {
    const ds = datasets.find((d) => d.id === datasetId);
    return ds?.source === "legacy_csv" || ds?.source === "legacy_csv_local" || isLegacyDatasetId(datasetId);
  }, [datasets, datasetId]);

  useEffect(() => {
    setDatasetId(baseConfig.dataset_id);
    setStrategy(baseConfig.strategy);
    setIntervalMode((baseConfig.interval as IntervalMode) ?? "1D");
    setExecutionMode(baseConfig.execution_mode ?? "same_bar_close_legacy");
    setStartDate(baseConfig.start_date);
    setEndDate(baseConfig.end_date);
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
  const [mlModelType, setMlModelType] = useState(() => String(baseConfig.params?.model_type ?? "xgboost"));
  const [mlFeatureSet, setMlFeatureSet] = useState<string>(() => String(readEffectivePhase4Param(baseConfig, "feature_set") ?? "extended"));
  const [sweepEvalSplit, setSweepEvalSplit] = useState<"val_tune" | "test">("val_tune");
  const [splitPolicy, setSplitPolicy] = useState<"purged_v2" | "legacy_v1">(() => {
    const sp = readEffectivePhase4Param(baseConfig, "split_policy");
    return sp === "legacy_v1" && isLegacyDatasetId(baseConfig.dataset_id) ? "legacy_v1" : "purged_v2";
  });
  const [lookbackMode, setLookbackMode] = useState<LookbackMode>(
    () => (readEffectivePhase4Param(baseConfig, "lookback_mode") as LookbackMode | undefined) ?? "bar_native"
  );
  const [predictionHorizonBars, setPredictionHorizonBars] = useState<number>(
    () => Number(readEffectivePhase4Param(baseConfig, "prediction_horizon_bars") ?? 5)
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
  const [ensembleMembers, setEnsembleMembers] = useState<string[]>([
    "xgboost",
    "lightgbm",
    "logistic_regression",
  ]);

  useEffect(() => {
    if (baseConfig.params?.model_type) setMlModelType(String(baseConfig.params.model_type));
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
    if (!isLegacyDataset && splitPolicy === "legacy_v1") {
      setSplitPolicy("purged_v2");
    }
  }, [isLegacyDataset, splitPolicy]);

  const activeSchema = useMemo(
    () => sweepSchemas.find((s) => s.strategy === strategy) ?? sweepSchemas[0] ?? null,
    [sweepSchemas, strategy]
  );

  const [xName, setXName] = useState("short_window");
  const [xMin, setXMin] = useState(5);
  const [xMax, setXMax] = useState(35);
  const [xSteps, setXSteps] = useState(7);

  const [yName, setYName] = useState("long_window");
  const [yMin, setYMin] = useState(30);
  const [yMax, setYMax] = useState(120);
  const [ySteps, setYSteps] = useState(7);

  const [metricKey, setMetricKey] = useState<SweepMetricKey>("sharpe_ratio");
  const [hoveredCell, setHoveredCell] = useState<SweepCell | null>(null);
  const [result, setResult] = useState<SweepResultPayload | null>(null);
  const [isRunning, setIsRunning] = useState(false);
  const [progress, setProgress] = useState<ProgressState | null>(null);
  const [errorMsg, setErrorMsg] = useState<string | null>(null);
  const abortRef = useRef<AbortController | null>(null);

  useEffect(() => {
    if (!activeSchema) return;
    const axX = activeSchema.axes.find((a) => a.name === activeSchema.default_x) ?? activeSchema.axes[0];
    const axY = activeSchema.axes.find((a) => a.name === activeSchema.default_y) ?? activeSchema.axes[1];
    if (axX) {
      setXName(axX.name);
      setXMin(axX.min);
      setXMax(axX.max);
      setXSteps(axX.steps);
    }
    if (axY) {
      setYName(axY.name);
      setYMin(axY.min);
      setYMax(axY.max);
      setYSteps(axY.steps);
    }
  }, [activeSchema]);

  const selectAxis = (which: "x" | "y", paramName: string) => {
    const spec = activeSchema?.axes.find((a) => a.name === paramName);
    if (!spec) return;
    if (which === "x") {
      setXName(spec.name);
      setXMin(spec.min);
      setXMax(spec.max);
      setXSteps(spec.steps);
    } else {
      setYName(spec.name);
      setYMin(spec.min);
      setYMax(spec.max);
      setYSteps(spec.steps);
    }
  };

  const xSpec = activeSchema?.axes.find((a) => a.name === xName) ?? activeSchema?.axes[0];
  const ySpec = activeSchema?.axes.find((a) => a.name === yName) ?? activeSchema?.axes[1];

  const validationError = useMemo(() => {
    if (xName === yName) return "Axis X and Axis Y must be different parameters.";
    if (xMin >= xMax) return "Axis X min must be less than max.";
    if (yMin >= yMax) return "Axis Y min must be less than max.";
    if (xSteps * ySteps > 144) return "Grid cannot exceed 144 cells.";
    return null;
  }, [xName, yName, xMin, xMax, yMin, yMax, xSteps, ySteps]);

  const handleRunSweep = async () => {
    if (unknownSelectionBlocked) {
      setErrorMsg("Execution blocked: select an explicit dataset for this legacy_unknown run before running a parameter sweep.");
      return;
    }
    if (!xSpec || !ySpec || validationError) return;
    abortRef.current?.abort();
    const ctrl = new AbortController();
    abortRef.current = ctrl;
    setIsRunning(true);
    setErrorMsg(null);
    setProgress({ stage: "starting", percent: 4, message: "Submitting parameter sweep..." });

    const isMlSweep = strategy === "MLHybridStrategy" || strategy === "PureMLStrategy";
    const effSplitPolicy = !isLegacyDataset && splitPolicy === "legacy_v1" ? "purged_v2" : splitPolicy;
    const fixedParams: Record<string, ParamValue> = isMlSweep
      ? {
          ...(strategy === "MLHybridStrategy"
            ? { base_strategy: "MACrossover", short_window: 20, long_window: 50, threshold: 0.22 }
            : { entry_threshold: 0.45, exit_threshold: 0.35 }),
          model_type: mlModelType,
          feature_set: mlFeatureSet,
          split_policy: effSplitPolicy,
          lookback_mode: lookbackMode,
          prediction_horizon_bars: predictionHorizonBars,
          fundamental_lag_days: fundamentalLagDays,
          include_missing_flags: includeMissingFlags,
          non_equity_fallback: nonEquityFallback,
          smooth_window: 3,
          ...(mlModelType === "voting_ensemble" ? { ensemble_members: ensembleMembers } : {}),
        }
      : strategy === "RSIMeanReversion"
      ? { time_window: 14, oversold: 30, overbought: 70 }
      : { short_window: 20, long_window: 50 };

    try {
      const payload = await runSweepStream(
        {
          dataset_id: datasetId,
          strategy,
          start_date: startDate,
          end_date: endDate,
          starting_capital: startingCapital,
          commission_pct: commissionPct,
          slippage_bps: slippageBps,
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
          feature_set: isMlSweep ? mlFeatureSet : null,
          split_policy: effSplitPolicy,
          lookback_mode: lookbackMode,
          prediction_horizon_bars: predictionHorizonBars,
          fundamental_lag_days: fundamentalLagDays,
          include_missing_flags: includeMissingFlags,
          non_equity_fallback: nonEquityFallback,
          sweep_eval_split: sweepEvalSplit,
          params: fixedParams,
          x_axis: {
            name: xSpec.name,
            label: xSpec.label,
            type: xSpec.type,
            min: xMin,
            max: xMax,
            steps: xSteps,
          },
          y_axis: {
            name: ySpec.name,
            label: ySpec.label,
            type: ySpec.type,
            min: yMin,
            max: yMax,
            steps: ySteps,
          },
        },
        (p) => setProgress(p),
        ctrl.signal
      );
      setResult(payload);
      setHoveredCell(payload.top_combos[0] ?? null);
    } catch (err) {
      if (!(err instanceof DOMException && err.name === "AbortError")) {
        setErrorMsg(err instanceof Error ? err.message : "Sweep failed");
        setProgress(null);
      }
    } finally {
      setIsRunning(false);
    }
  };

  const { minVal, maxVal, cellMap } = useMemo(() => {
    const map = new Map<string, SweepCell>();
    if (!result) return { minVal: 0, maxVal: 1, cellMap: map };
    const vals: number[] = [];
    for (const c of result.cells) {
      map.set(`${c.x_idx}:${c.y_idx}`, c);
      if (c.valid) {
        const v = c[metricKey];
        if (v != null && Number.isFinite(v)) vals.push(v);
      }
    }
    return {
      minVal: vals.length ? Math.min(...vals) : 0,
      maxVal: vals.length ? Math.max(...vals) : 1,
      cellMap: map,
    };
  }, [result, metricKey]);

  const handleCellClick = (cell: SweepCell) => {
    if (unknownSelectionBlocked) {
      setErrorMsg("Execution blocked: select an explicit dataset for this legacy_unknown run before launching a sweep cell.");
      return;
    }
    if (!result || !cell.valid) return;
    const nextParams = {
      ...result.metadata.base_params,
      [result.x_axis.name]: cell.x_val,
      [result.y_axis.name]: cell.y_val,
    };
    onLaunchCell(
      result.metadata.dataset_id,
      result.metadata.strategy as BacktestConfig["strategy"],
      nextParams,
      startDate,
      endDate,
      startingCapital,
      commissionPct,
      slippageBps,
      {
        interval: (result.metadata.interval as IntervalMode | undefined) ?? interval,
        execution_mode: result.metadata.execution_mode ?? executionMode,
        fractional_qty_allowed: result.metadata.fractional_qty_allowed ?? baseConfig.fractional_qty_allowed,
        qty_step: result.metadata.qty_step ?? baseConfig.qty_step,
        min_order_notional: result.metadata.min_order_notional ?? baseConfig.min_order_notional,
        fallback_half_spread_bps: result.metadata.fallback_half_spread_bps ?? baseConfig.fallback_half_spread_bps,
        adjustment: baseConfig.adjustment ?? "dividends",
        session_type: (result.metadata.session_type as BacktestConfig["session_type"] | undefined) ?? baseConfig.session_type ?? "regular",
        drop_incomplete_last_bar: baseConfig.drop_incomplete_last_bar ?? true,
        allow_partial_history: baseConfig.allow_partial_history ?? false,
        cache_only: cacheOnly,
      }
    );
  };

  const activeInspection = hoveredCell ?? (result?.top_combos[0] ?? null);

  return (
    <div className="workspace-body">
      <aside className="sidebar" aria-label="Parameter sweep configuration">
        <div className="sidebar__scroll">
          <section className="sidebar-section">
            <div className="sidebar-section__head">
              <h2 className="sidebar-section__title">Sweep universe</h2>
              <span className="sidebar-section__badge mono">{xSteps * ySteps} cells</span>
            </div>

            <div className="field">
              <label className="field__label" htmlFor="sweep-dataset">
                Dataset / ticker
              </label>
              <select
                id="sweep-dataset"
                className="select"
                value={unknownSelectionBlocked ? "" : datasetId}
                onChange={(e) => {
                  const val = e.target.value;
                  if (!val) return;
                  setDatasetId(val);
                  if (unknownSelectionBlocked) {
                    onConfirmUnknownDataset?.(val);
                    setErrorMsg(null);
                  }
                }}
              >
                {unknownSelectionBlocked && (
                  <option value="" disabled>
                    — Unresolved legacy_unknown (select explicit dataset) —
                  </option>
                )}
                {cachedDatasets.map((ds) => (
                  <option key={ds.id} value={ds.id}>
                    {ds.name}
                  </option>
                ))}
                {!unknownSelectionBlocked && !cachedDatasets.some((d) => d.id === datasetId) && (
                  <option value={datasetId}>{datasetId} (TradingView)</option>
                )}
              </select>
            </div>

            <div className="field">
              <label className="field__label" htmlFor="sweep-strategy">
                Strategy
              </label>
              <select
                id="sweep-strategy"
                className="select"
                value={strategy}
                onChange={(e) => setStrategy(e.target.value as BacktestConfig["strategy"])}
              >
                <option value="MACrossover">Dual MA Crossover</option>
                <option value="RSIMeanReversion">RSI Mean Reversion</option>
                <option value="MLHybridStrategy">ML Regime Hybrid (train once)</option>
                <option value="PureMLStrategy">Pure ML Regime (train once)</option>
              </select>
            </div>

            {(strategy === "MLHybridStrategy" || strategy === "PureMLStrategy") && (
              <>
                <div className="field">
                  <label className="field__label" htmlFor="sweep-ml-model">
                    ML regime classifier
                  </label>
                  <select
                    id="sweep-ml-model"
                    className="select"
                    value={mlModelType}
                    onChange={(e) => setMlModelType(e.target.value)}
                  >
                    <option value="logistic_regression">Logistic Regression (NumPy)</option>
                    <option value="xgboost">XGBoost (GBDT)</option>
                    <option value="lightgbm">LightGBM (GBDT)</option>
                    <option value="random_forest">Random Forest (Ensemble)</option>
                    <option value="voting_ensemble">Soft-Voting Meta-Ensemble</option>
                    <option value="mlp">MLP (PyTorch)</option>
                    <option value="lstm">LSTM (PyTorch)</option>
                    <option value="gru">GRU (PyTorch)</option>
                  </select>
                </div>
                <div className="field-row-2">
                  <div className="field">
                    <label className="field__label" htmlFor="sweep-feature-set">
                      Feature set
                    </label>
                    <select
                      id="sweep-feature-set"
                      className="select"
                      value={mlFeatureSet}
                      onChange={(e) => setMlFeatureSet(e.target.value)}
                    >
                      <option value="basic">Basic (4F)</option>
                      <option value="extended">Extended (14F)</option>
                      <option value="macro">Macro (18F)</option>
                      <option value="full_quant">Full Quant (24F)</option>
                    </select>
                  </div>
                  <div className="field">
                    <label className="field__label" htmlFor="sweep-split-policy">
                      Split policy
                    </label>
                    <select
                      id="sweep-split-policy"
                      className="select"
                      value={splitPolicy}
                      onChange={(e) => setSplitPolicy(e.target.value as "purged_v2" | "legacy_v1")}
                    >
                      <option value="purged_v2">purged_v2</option>
                      <option value="legacy_v1" disabled={!isLegacyDataset}>
                        legacy_v1{!isLegacyDataset ? " (legacy/replay only)" : ""}
                      </option>
                    </select>
                  </div>
                </div>
                <div className="field-row-2">
                  <div className="field">
                    <label className="field__label" htmlFor="sweep-lookback-mode">
                      Lookback mode
                    </label>
                    <select
                      id="sweep-lookback-mode"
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
                    <label className="field__label" htmlFor="sweep-non-equity-fallback">
                      Non-equity fallback
                    </label>
                    <select
                      id="sweep-non-equity-fallback"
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
                <div className="field-row-2">
                  <div className="field">
                    <label className="field__label" htmlFor="sweep-prediction-horizon">
                      Prediction horizon ({predictionHorizonUnit(lookbackMode)})
                    </label>
                    <input
                      id="sweep-prediction-horizon"
                      aria-describedby="sweep-horizon-description"
                      type="number"
                      className="input input--mono"
                      min={1}
                      max={60}
                      value={predictionHorizonBars}
                      onChange={(e) => setPredictionHorizonBars(Math.max(1, Math.min(60, parseInt(e.target.value, 10) || 5)))}
                    />
                    <span id="sweep-horizon-description" className="field__hint">{predictionHorizonDescription(predictionHorizonBars, lookbackMode, interval)}</span>
                  </div>
                  <div className="field">
                    <label className="field__label" htmlFor="sweep-fundamental-lag">
                      Fund. lag (days)
                    </label>
                    <input
                      id="sweep-fundamental-lag"
                      type="number"
                      className="input input--mono"
                      min={0}
                      max={180}
                      value={fundamentalLagDays}
                      onChange={(e) => setFundamentalLagDays(Math.max(0, Math.min(180, parseInt(e.target.value, 10) || 0)))}
                    />
                  </div>
                </div>
                <label className="toggle-field">
                  <input
                    id="sweep-include-missing-flags"
                    type="checkbox"
                    checked={includeMissingFlags}
                    onChange={(e) => setIncludeMissingFlags(e.target.checked)}
                  />
                  <span className="field__label">Include missingness flags</span>
                </label>
                <div className="field">
                  <label className="field__label" htmlFor="sweep-eval-split">
                    Evaluation split
                  </label>
                  <select
                    id="sweep-eval-split"
                    className="select"
                    value={sweepEvalSplit}
                    onChange={(e) => setSweepEvalSplit(e.target.value as "val_tune" | "test")}
                  >
                    <option value="val_tune">Val/Tune (Test Sealed)</option>
                    <option value="test">Test (In-Test Selection Bias)</option>
                  </select>
                  {sweepEvalSplit === "test" && (
                    <div className="validation-banner" role="alert" style={{ marginTop: 6, fontSize: 11.5 }}>
                      <strong>In-Test Selection Bias Warning:</strong> ranking combinations directly on
                      the held-out Test partition overfits selection. Prefer Val/Tune.
                    </div>
                  )}
                </div>
                {mlModelType === "voting_ensemble" && (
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
                        const checked = ensembleMembers.includes(val);
                        return (
                          <label key={val} className={`multiselect-chip ${checked ? "multiselect-chip--active" : ""}`}>
                            <input
                              type="checkbox"
                              checked={checked}
                              onChange={() =>
                                setEnsembleMembers((prev) =>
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
              </>
            )}

            <div className="field-row-2">
              <div className="field">
                <label className="field__label" htmlFor="sweep-interval">
                  Interval
                </label>
                <select
                  id="sweep-interval"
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
                <label className="field__label" htmlFor="sweep-exec">
                  Execution
                </label>
                <select
                  id="sweep-exec"
                  className="select"
                  value={executionMode}
                  onChange={(e) => setExecutionMode(e.target.value as ExecutionMode)}
                >
                  <option value="same_bar_close_legacy">Same-bar close</option>
                  <option value="next_bar_open">Next-bar open</option>
                </select>
              </div>
            </div>

            <div className="field-row-2">
              <div className="field">
                <label className="field__label" htmlFor="sweep-start">
                  Start date
                </label>
                <input
                  id="sweep-start"
                  type="date"
                  className="input input--mono"
                  value={startDate ?? ""}
                  onChange={(e) => setStartDate(e.target.value || null)}
                />
              </div>
              <div className="field">
                <label className="field__label" htmlFor="sweep-end">
                  End date
                </label>
                <input
                  id="sweep-end"
                  type="date"
                  className="input input--mono"
                  value={endDate ?? ""}
                  onChange={(e) => setEndDate(e.target.value || null)}
                />
              </div>
            </div>

            <label className="toggle-field">
              <input
                id="sweep-cache-only"
                type="checkbox"
                checked={cacheOnly}
                onChange={(e) => setCacheOnly(e.target.checked)}
              />
              <span className="field__label">Offline (cache-only)</span>
            </label>
          </section>

          <section className="sidebar-section">
            <h2 className="sidebar-section__title">Axis X (columns)</h2>
            <select
              aria-label="Axis X parameter"
              className="select"
              value={xName}
              onChange={(e) => selectAxis("x", e.target.value)}
            >
              {(activeSchema?.axes ?? []).map((a) => (
                <option key={a.name} value={a.name}>
                  {a.label}
                </option>
              ))}
            </select>
            <div className="field-row-2">
              <div className="field">
                <label className="field__label" htmlFor="x-min">Min</label>
                <input
                  id="x-min"
                  type="number"
                  className="input input--mono"
                  step={xSpec?.type === "number" ? 0.05 : 1}
                  value={xMin}
                  onChange={(e) => setXMin(Number(e.target.value))}
                />
              </div>
              <div className="field">
                <label className="field__label" htmlFor="x-max">Max</label>
                <input
                  id="x-max"
                  type="number"
                  className="input input--mono"
                  step={xSpec?.type === "number" ? 0.05 : 1}
                  value={xMax}
                  onChange={(e) => setXMax(Number(e.target.value))}
                />
              </div>
            </div>
            <div className="field">
              <label className="field__label" htmlFor="x-steps">Steps (2–12)</label>
              <input
                id="x-steps"
                type="number"
                className="input input--mono"
                min={2}
                max={12}
                value={xSteps}
                onChange={(e) => setXSteps(Math.max(2, Math.min(12, parseInt(e.target.value, 10) || 2)))}
              />
            </div>
          </section>

          <section className="sidebar-section">
            <h2 className="sidebar-section__title">Axis Y (rows)</h2>
            <select
              aria-label="Axis Y parameter"
              className="select"
              value={yName}
              onChange={(e) => selectAxis("y", e.target.value)}
            >
              {(activeSchema?.axes ?? []).map((a) => (
                <option key={a.name} value={a.name}>
                  {a.label}
                </option>
              ))}
            </select>
            <div className="field-row-2">
              <div className="field">
                <label className="field__label" htmlFor="y-min">Min</label>
                <input
                  id="y-min"
                  type="number"
                  className="input input--mono"
                  step={ySpec?.type === "number" ? 0.05 : 1}
                  value={yMin}
                  onChange={(e) => setYMin(Number(e.target.value))}
                />
              </div>
              <div className="field">
                <label className="field__label" htmlFor="y-max">Max</label>
                <input
                  id="y-max"
                  type="number"
                  className="input input--mono"
                  step={ySpec?.type === "number" ? 0.05 : 1}
                  value={yMax}
                  onChange={(e) => setYMax(Number(e.target.value))}
                />
              </div>
            </div>
            <div className="field">
              <label className="field__label" htmlFor="y-steps">Steps (2–12)</label>
              <input
                id="y-steps"
                type="number"
                className="input input--mono"
                min={2}
                max={12}
                value={ySteps}
                onChange={(e) => setYSteps(Math.max(2, Math.min(12, parseInt(e.target.value, 10) || 2)))}
              />
            </div>
          </section>

          <section className="sidebar-section">
            <h2 className="sidebar-section__title">Capital &amp; friction</h2>
            <div className="field">
              <label className="field__label" htmlFor="sweep-cap">Starting capital ($)</label>
              <input
                id="sweep-cap"
                type="number"
                className="input input--mono"
                value={startingCapital}
                onChange={(e) => setStartingCapital(Number(e.target.value) || 100000)}
              />
            </div>
            <div className="field-row-2">
              <div className="field">
                <label className="field__label" htmlFor="sweep-comm">Commission (%)</label>
                <input
                  id="sweep-comm"
                  type="number"
                  className="input input--mono"
                  step={0.01}
                  min={0}
                  value={commissionPct}
                  onChange={(e) => setCommissionPct(Math.max(0, Number(e.target.value) || 0))}
                />
              </div>
              <div className="field">
                <label className="field__label" htmlFor="sweep-slip">Slippage (bps)</label>
                <input
                  id="sweep-slip"
                  type="number"
                  className="input input--mono"
                  step={1}
                  min={0}
                  value={slippageBps}
                  onChange={(e) => setSlippageBps(Math.max(0, Number(e.target.value) || 0))}
                />
              </div>
            </div>
          </section>
        </div>

        <div className="sidebar__footer">
          {(unknownSelectionBlocked || validationError || errorMsg) && (
            <div className="validation-banner" role="alert">
              {unknownSelectionBlocked
                ? "Execution blocked: select an explicit dataset for this legacy_unknown run before running a parameter sweep."
                : validationError || errorMsg}
            </div>
          )}
          <button
            type="button"
            className="btn-primary"
            disabled={isRunning || unknownSelectionBlocked || Boolean(validationError)}
            onClick={() => void handleRunSweep()}
          >
            {isRunning ? (
              <>
                <Loader2 size={16} className="spin" />
                <span>Sweeping grid...</span>
              </>
            ) : (
              <>
                <Play size={15} fill="currentColor" />
                <span>Run parameter sweep</span>
              </>
            )}
          </button>
          {progress && (isRunning || progress.stage === "complete") && (
            <div className="progress-box" aria-live="polite">
              <div className="progress-track">
                <div
                  className="progress-fill"
                  style={{ width: `${Math.min(100, Math.max(4, progress.percent))}%` }}
                />
              </div>
              <div className="progress-text mono">{progress.message}</div>
            </div>
          )}
        </div>
      </aside>

      <main className="main-canvas">
        <section className="panel">
          <div className="panel__header">
            <div className="panel__title-group">
              <h2 className="panel__title">2D parameter sweep heatmap</h2>
              {result && (
                <span className="field__hint mono" title={result.metadata.annualization_basis ?? undefined}>
                  {result.metadata.ticker} · {result.metadata.interval ?? "1D"} ·{" "}
                  {result.metadata.valid_cells}/{result.metadata.total_cells} valid ·{" "}
                  {result.metadata.runtime_ms.toFixed(0)} ms
                  {result.metadata.prediction_horizon_description ? ` · ${result.metadata.prediction_horizon_description}` : ""}
                  {result.metadata.sweep_eval_split ? ` · eval=${result.metadata.sweep_eval_split}` : ""}
                  {result.metadata.test_partition_sealed ? " (test sealed)" : ""}
                </span>
              )}
            </div>

            <div className="range-group" role="group" aria-label="Heatmap metric">
              {METRIC_OPTIONS.map((opt) => (
                <button
                  key={opt.key}
                  type="button"
                  className={`range-btn ${metricKey === opt.key ? "range-btn--active" : ""}`}
                  onClick={() => setMetricKey(opt.key)}
                >
                  {opt.label}
                </button>
              ))}
            </div>
          </div>

          {result?.selection_bias_warning && (
            <div className="validation-banner" role="alert" style={{ marginBottom: 10 }}>
              {result.selection_bias_warning}
            </div>
          )}

          {!result ? (
            <div className="empty-state">
              Configure your X and Y parameter ranges on the left and click{" "}
              <strong>Run parameter sweep</strong> to inspect return/Sharpe stability across the 2D
              surface. Click any cell to open that exact parameter combination in Backtest.
            </div>
          ) : (
            <>
              {activeInspection && activeInspection.valid && (
                <div className="chart-subbar mono">
                  <span>
                    {result.x_axis.label}: <strong>{activeInspection.x_val}</strong> ·{" "}
                    {result.y_axis.label}: <strong>{activeInspection.y_val}</strong>
                  </span>
                  <span>
                    Sharpe <strong>{activeInspection.sharpe_ratio?.toFixed(2)}</strong> · Return{" "}
                    <strong>
                      {activeInspection.total_return != null
                        ? `${(activeInspection.total_return * 100).toFixed(2)}%`
                        : "—"}
                    </strong>{" "}
                    · Max DD{" "}
                    <strong>
                      {activeInspection.max_drawdown != null
                        ? `${(activeInspection.max_drawdown * 100).toFixed(2)}%`
                        : "—"}
                    </strong>{" "}
                    · Trades <strong>{activeInspection.total_trades}</strong>
                  </span>
                </div>
              )}

              <div className="sweep-grid-wrap">
                <div
                  className="sweep-grid"
                  style={{
                    gridTemplateColumns: `110px repeat(${result.x_axis.values.length}, minmax(72px, 1fr))`,
                  }}
                >
                  <div className="sweep-axis-label">
                    {result.y_axis.name} \ {result.x_axis.name}
                  </div>
                  {result.x_axis.values.map((xv) => (
                    <div key={`xh-${xv}`} className="sweep-axis-label">
                      {xv}
                    </div>
                  ))}

                  {result.y_axis.values.map((yv, yi) => (
                    <div key={`row-${yv}`} style={{ display: "contents" }}>
                      <div className="sweep-axis-label">{yv}</div>
                      {result.x_axis.values.map((_xv, xi) => {
                        const cell = cellMap.get(`${xi}:${yi}`);
                        if (!cell || !cell.valid) {
                          return (
                            <button
                              key={`c-${xi}-${yi}`}
                              type="button"
                              disabled
                              className="sweep-cell sweep-cell--invalid"
                              title="Invalid parameter combination"
                            >
                              —
                            </button>
                          );
                        }
                        const bg = getHeatColor(
                          cell[metricKey],
                          minVal,
                          maxVal,
                          true
                        );
                        return (
                          <button
                            key={`c-${xi}-${yi}`}
                            type="button"
                            className="sweep-cell"
                            style={{ background: bg }}
                            onMouseEnter={() => setHoveredCell(cell)}
                            onClick={() => handleCellClick(cell)}
                            title="Click to launch this parameter combination in Backtest"
                          >
                            <span>{formatCellMetric(cell, metricKey)}</span>
                          </button>
                        );
                      })}
                    </div>
                  ))}
                </div>
              </div>
            </>
          )}
        </section>

        {result && result.top_combos.length > 0 && (
          <section className="panel">
            <div className="panel__header">
              <h3 className="panel__title">Top 5 parameter combinations (click row to inspect in Backtest)</h3>
              <span className="field__hint">Neighbor Sharpe reflects local plateau robustness</span>
            </div>
            <div className="table-wrap">
              <table className="trade-table trade-table--compact">
                <thead>
                  <tr>
                    <th className="num">Rank</th>
                    <th className="num">{result.x_axis.label.replace(/ (window|threshold)$/i, "")}</th>
                    <th className="num">{result.y_axis.label.replace(/ (window|threshold)$/i, "")}</th>
                    <th className="num">Sharpe</th>
                    <th className="num">Nb SR</th>
                    <th className="num">Return</th>
                    <th className="num">Max DD</th>
                    <th className="num">Win %</th>
                    <th className="num">Trades</th>
                  </tr>
                </thead>
                <tbody>
                  {result.top_combos.map((c, idx) => (
                    <tr
                      key={`${c.x_idx}-${c.y_idx}`}
                      style={{ cursor: "pointer" }}
                      onClick={() => handleCellClick(c)}
                    >
                      <td className="num">#{idx + 1}</td>
                      <td className="num">{c.x_val}</td>
                      <td className="num">{c.y_val}</td>
                      <td className="num">{c.sharpe_ratio?.toFixed(2)}</td>
                      <td className="num">{c.robustness_sharpe?.toFixed(2) ?? "—"}</td>
                      <td className="num">
                        <span
                          className={`badge ${
                            (c.total_return ?? 0) >= 0 ? "badge--pos" : "badge--neg"
                          }`}
                        >
                          {c.total_return != null
                            ? `${c.total_return >= 0 ? "+" : ""}${(c.total_return * 100).toFixed(2)}%`
                            : "—"}
                        </span>
                      </td>
                      <td className="num" style={{ color: "var(--neg)" }}>
                        {c.max_drawdown != null ? `${(c.max_drawdown * 100).toFixed(2)}%` : "—"}
                      </td>
                      <td className="num">
                        {c.win_rate != null ? `${(c.win_rate * 100).toFixed(1)}%` : "—"}
                      </td>
                      <td className="num">{c.total_trades}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </section>
        )}
      </main>
    </div>
  );
}
