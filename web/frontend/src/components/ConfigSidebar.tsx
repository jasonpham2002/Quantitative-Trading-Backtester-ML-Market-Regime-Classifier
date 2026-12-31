import { useEffect, useMemo, useState, type ReactNode } from "react";
import { ChevronDown, ChevronRight, Loader2, Play, X } from "lucide-react";
import type {
  AdjustmentMode,
  BacktestConfig,
  DataProvenance,
  DatasetInfo,
  ExecutionMode,
  HealthInfo,
  InstrumentIdentity,
  IntervalMode,
  ParamValue,
  ProgressState,
  SessionMode,
  StrategyParamSchema,
  StrategySchema,
} from "../types/backtest";
import { ALL_INTERVALS } from "../utils/chartTime";
import {
  PHASE4_SYNC_KEYS,
  type Phase4SyncKey,
  hasAnyReplayPin,
  isLegacyDatasetId,
  readEffectivePhase4Param,
  predictionHorizonDescription,
  predictionHorizonUnit,
  unpinConfig,
} from "../utils/phase4Config";
import { DynamicParamField } from "./DynamicParamField";
import { SymbolSearchInput } from "./SymbolSearchInput";

interface ConfigSidebarProps {
  datasets: DatasetInfo[];
  strategies: StrategySchema[];
  config: BacktestConfig;
  onChangeConfig: (updater: (prev: BacktestConfig) => BacktestConfig) => void;
  onSelectStrategy: (strategyId: BacktestConfig["strategy"]) => void;
  onRun: () => void;
  isRunning: boolean;
  progress: ProgressState | null;
  errorMessage: string | null;
  ambiguousCandidates?: InstrumentIdentity[];
  provenance?: DataProvenance | null;
  health?: HealthInfo | null;
  pendingUnknownDatasetRun?: { run_id: string; label: string } | null;
  unknownSelectionBlocked?: boolean;
  onConfirmUnknownDataset?: (datasetId: string) => void;
  onCancelUnknownDataset?: () => void;
  isOpen: boolean;
  onClose: () => void;
  paperMode?: boolean;
  children?: ReactNode;
}

const DATASET_ID_PATTERN =
  /^(LEGACY:SPY_5Y|LEGACY_CSV:[A-Z0-9._-]{1,20}|[A-Z0-9._-]{1,20}(:[A-Z0-9._!&^-]{1,24})?)$/;
const HPO_TUNED_FIELDS = new Set([
  "hidden_dim",
  "torch_lr",
  "seq_len",
  "tree_n_estimators",
  "tree_max_depth",
  "tree_lr",
  "tree_subsample",
  "tree_colsample",
  "lgb_num_leaves",
  "rf_min_samples_leaf",
]);
const VAL_SPLIT_MODELS = new Set(["mlp", "lstm", "gru", "cnn1d", "transformer", "xgboost", "lightgbm", "voting_ensemble"]);
const HPO_CAPABLE_MODELS = new Set(["mlp", "lstm", "gru", "cnn1d", "transformer", "xgboost", "lightgbm", "random_forest"]);

function addYearsIso(endIso: string, years: number): string {
  const dt = new Date(`${endIso}T00:00:00Z`);
  dt.setUTCFullYear(dt.getUTCFullYear() - years);
  return dt.toISOString().slice(0, 10);
}

export function ConfigSidebar({
  datasets,
  strategies,
  config,
  onChangeConfig,
  onSelectStrategy,
  onRun,
  isRunning,
  progress,
  errorMessage,
  ambiguousCandidates,
  provenance,
  health,
  pendingUnknownDatasetRun,
  unknownSelectionBlocked,
  onConfirmUnknownDataset,
  onCancelUnknownDataset,
  isOpen,
  onClose,
  paperMode = false,
  children,
}: ConfigSidebarProps) {
  const [advancedOpen, setAdvancedOpen] = useState(false);
  const [dropdownId, setDropdownId] = useState(config.dataset_id);
  const [unknownChoice, setUnknownChoice] = useState("AMEX:SPY");
  const [selectedInstrument, setSelectedInstrument] = useState<InstrumentIdentity | null>(null);

  useEffect(() => {
    const match = datasets.find((d) => d.id === config.dataset_id);
    if (match) {
      setDropdownId(match.id);
    }
  }, [datasets, config.dataset_id]);

  const legacyDatasets = useMemo(
    () => datasets.filter((d) => d.source === "legacy_csv" || d.source === "legacy_csv_local"),
    [datasets]
  );
  const tvCachedDatasets = useMemo(
    () => datasets.filter((d) => d.source === "tradingview" && d.cached),
    [datasets]
  );
  const watchlistDatasets = useMemo(
    () => datasets.filter((d) => d.source === "tradingview" && !d.cached),
    [datasets]
  );

  const activeDataset = useMemo(
    () => datasets.find((d) => d.id === config.dataset_id) ?? null,
    [datasets, config.dataset_id]
  );

  const activeStrategy = useMemo(
    () => strategies.find((s) => s.id === config.strategy) ?? strategies[0] ?? null,
    [strategies, config.strategy]
  );

  const isParamVisible = (param: StrategyParamSchema): boolean => {
    if (!param.visible_when) return true;
    return Object.entries(param.visible_when).every(([depKey, allowed]) => {
      const val = config.params[depKey] ?? false;
      return allowed.includes(String(val));
    });
  };

  const visibleParams = useMemo(() => {
    if (!activeStrategy) return [];
    return activeStrategy.params.filter(isParamVisible);
  }, [activeStrategy, config.params]);

  const coreParams = visibleParams.filter(
    (p) =>
      p.group !== "ML hyperparameters" &&
      p.group !== "Cross-validation" &&
      p.group !== "Hyperparameter tuning"
  );
  const cvParams = visibleParams.filter((p) => p.group === "Cross-validation");
  const hpoParams = visibleParams.filter((p) => p.group === "Hyperparameter tuning");
  const hyperParams = visibleParams.filter((p) => p.group === "ML hyperparameters");

  const validationError = useMemo(() => {
    if (paperMode && (config.dataset_id.startsWith("LEGACY") || !config.dataset_id.includes(":"))) {
      return "Paper sessions require an exchange-qualified live instrument.";
    }
    if (!config.dataset_id || !DATASET_ID_PATTERN.test(config.dataset_id)) {
      return "Enter a valid canonical symbol (e.g. AMEX:SPY, NASDAQ:AAPL, LEGACY:SPY_5Y).";
    }
    if (config.start_date && config.end_date && config.end_date < config.start_date) {
      return "End date must be on or after Start date.";
    }
    if (config.starting_capital <= 0) {
      return "Starting capital must be greater than $0.";
    }
    const baseStrat =
      config.strategy === "MLHybridStrategy"
        ? String(config.params.base_strategy ?? "MACrossover")
        : config.strategy;

    if (baseStrat === "MACrossover") {
      const sw = Number(config.params.short_window ?? 20);
      const lw = Number(config.params.long_window ?? 50);
      if (sw >= lw) {
        return `Short SMA (${sw}) must be smaller than Long SMA (${lw}).`;
      }
    }
    if (baseStrat === "RSIMeanReversion") {
      const os = Number(config.params.oversold ?? 30);
      const ob = Number(config.params.overbought ?? 70);
      if (os >= ob) {
        return `Oversold threshold (${os}) must be lower than Overbought (${ob}).`;
      }
    }
    if (config.strategy === "PureMLStrategy") {
      const entryT = Number(config.params.entry_threshold ?? 0.45);
      const exitT = Number(config.params.exit_threshold ?? 0.35);
      if (!(exitT > 0 && exitT <= entryT && entryT < 1)) {
        return `Entry P(Bull) (${entryT.toFixed(2)}) must be >= Exit P(Bull) (${exitT.toFixed(2)}) within (0, 1).`;
      }
    }
    if ((config.strategy === "MLHybridStrategy" || config.strategy === "PureMLStrategy") && String(config.params.model_type ?? "") === "voting_ensemble") {
      const members = config.params.ensemble_members;
      if (!Array.isArray(members) || members.length < 2) {
        return "Soft-Voting Meta-Ensemble requires at least 2 member models.";
      }
    }
    return null;
  }, [config, paperMode]);

  const activePreset = useMemo(() => {
    const maxEnd = activeDataset?.end_date ?? new Date().toISOString().slice(0, 10);
    const maxStart = activeDataset?.start_date ?? addYearsIso(maxEnd, 5);
    if (config.start_date === maxStart && config.end_date === maxEnd) {
      return "MAX";
    }
    if (config.end_date === maxEnd) {
      if (config.start_date === addYearsIso(maxEnd, 1)) return "1Y";
      if (config.start_date === addYearsIso(maxEnd, 3)) return "3Y";
    }
    return "CUSTOM";
  }, [activeDataset, config.start_date, config.end_date]);

  const applyPreset = (preset: "1Y" | "3Y" | "MAX") => {
    const end = activeDataset?.end_date ?? new Date().toISOString().slice(0, 10);
    const floorStart = activeDataset?.start_date ?? addYearsIso(end, 5);
    let start = floorStart;
    if (preset === "1Y") {
      const candidate = addYearsIso(end, 1);
      start = activeDataset?.start_date && candidate < floorStart ? floorStart : candidate;
    } else if (preset === "3Y") {
      const candidate = addYearsIso(end, 3);
      start = activeDataset?.start_date && candidate < floorStart ? floorStart : candidate;
    }
    onChangeConfig((prev) =>
      unpinConfig(
        {
          ...prev,
          start_date: start,
          end_date: end,
        },
        { preserveExplicitCacheOnly: true, forceRefresh: false }
      )
    );
  };

  const handleParamChange = (name: string, next: ParamValue) => {
    onChangeConfig((prev) => {
      const updated: Record<string, ParamValue> = { ...prev.params, [name]: next };
      delete updated.target_horizon;
      if (name === "model_type") {
        const m = String(next);
        if (m === "logistic_regression" || m === "random_forest") {
          updated.train_ratio = 0.8;
          if (m === "logistic_regression") updated.enable_hpo = false;
        } else {
          updated.train_ratio = 0.65;
          updated.val_ratio = 0.15;
          if (!updated.feature_set || updated.feature_set === "basic") {
            updated.feature_set = "extended";
          }
        }
        if (m === "random_forest" && (!updated.feature_set || updated.feature_set === "basic")) {
          updated.feature_set = "extended";
        }
        if (!HPO_CAPABLE_MODELS.has(m)) {
          updated.enable_hpo = false;
        }
      }
      return { ...prev, target_horizon: undefined, params: updated };
    });
  };

  const handleDatasetChange = (datasetId: string) => {
    setDropdownId(datasetId);
    const ds = datasets.find((d) => d.id === datasetId);
    const targetLegacy = datasetId === "LEGACY:SPY_5Y" || datasetId.startsWith("LEGACY_CSV:");
    onChangeConfig((prev) =>
      unpinConfig(
        {
          ...prev,
          dataset_id: datasetId,
          interval: targetLegacy ? "1D" : (prev.interval ?? "1D"),
          split_policy: !targetLegacy && prev.split_policy === "legacy_v1" ? "purged_v2" : prev.split_policy,
          params:
            !targetLegacy && prev.params.split_policy === "legacy_v1"
              ? { ...prev.params, split_policy: "purged_v2" }
              : prev.params,
          start_date: ds && ds.start_date ? ds.start_date : prev.start_date,
          end_date: ds && ds.end_date ? ds.end_date : prev.end_date,
        },
        { preserveExplicitCacheOnly: true, forceRefresh: false }
      )
    );
  };

  const handleSearchSelect = (sym: string, instrument?: InstrumentIdentity) => {
    setSelectedInstrument(instrument ?? null);
    const ds = datasets.find((d) => d.id === sym);
    if (ds) setDropdownId(ds.id);
    const targetLegacy = sym === "LEGACY:SPY_5Y" || sym.startsWith("LEGACY_CSV:");
    onChangeConfig((prev) =>
      unpinConfig(
        {
          ...prev,
          dataset_id: sym,
          interval: targetLegacy ? "1D" : (prev.interval ?? "1D"),
          split_policy: !targetLegacy && prev.split_policy === "legacy_v1" ? "purged_v2" : prev.split_policy,
          params:
            !targetLegacy && prev.params.split_policy === "legacy_v1"
              ? { ...prev.params, split_policy: "purged_v2" }
              : prev.params,
          start_date: ds && ds.start_date ? ds.start_date : prev.start_date,
          end_date: ds && ds.end_date ? ds.end_date : prev.end_date,
        },
        { preserveExplicitCacheOnly: true, forceRefresh: false }
      )
    );
  };

  const isMlStrategy = config.strategy === "MLHybridStrategy" || config.strategy === "PureMLStrategy";
  const modelType = String(config.params.model_type ?? (config.strategy === "PureMLStrategy" ? "xgboost" : "logistic_regression"));
  const usesValSplit = isMlStrategy && VAL_SPLIT_MODELS.has(modelType);
  const hpoEnabled = isMlStrategy && HPO_CAPABLE_MODELS.has(modelType) && Boolean(config.params.enable_hpo);
  const trainPct = hpoEnabled ? 55 : Math.round(Number(config.params.train_ratio ?? (usesValSplit ? 0.65 : 0.8)) * 100);
  const valPct = usesValSplit ? (hpoEnabled ? 12 : Math.round(Number(config.params.val_ratio ?? 0.15) * 100)) : 0;
  const tunePct = hpoEnabled ? 13 : 0;
  const testPct = Math.max(0, 100 - trainPct - valPct - tunePct);

  const isCached = Boolean(activeDataset?.cached);
  const isLegacyDataset = isLegacyDatasetId(config.dataset_id);
  const isCrypto = !isLegacyDataset && (
    (selectedInstrument?.canonical_symbol === config.dataset_id && (
      selectedInstrument.asset_class === "crypto"
      || ["spot", "swap", "crypto"].includes(selectedInstrument.instrument_type ?? "")
    ))
    || ["BINANCE", "COINBASE", "BYBIT", "OKX", "KRAKEN", "BITSTAMP", "BITFINEX"].includes(config.dataset_id.split(":")[0])
    || ["BTC-USD", "ETH-USD"].includes(config.dataset_id)
  );
  const hasReplayPin = hasAnyReplayPin(config);
  const resolveParamValue = (param: StrategyParamSchema): ParamValue => {
    if ((PHASE4_SYNC_KEYS as readonly string[]).includes(param.name)) {
      const eff = readEffectivePhase4Param(config, param.name as Phase4SyncKey);
      if (eff !== undefined) return eff;
    }
    return config.params[param.name] ?? param.default;
  };
  const decorateParam = (param: StrategyParamSchema): StrategyParamSchema => {
    if (param.name === "prediction_horizon_bars") {
      return { ...param, label: `Prediction horizon (${predictionHorizonUnit(String(readEffectivePhase4Param(config, "lookback_mode") ?? "bar_native"))})` };
    }
    if (param.name === "split_policy" && param.options && !isLegacyDataset && !hasReplayPin) {
      return {
        ...param,
        options: param.options.map((opt) =>
          opt.value === "legacy_v1"
            ? { ...opt, disabled: true, label: `${opt.label} (legacy/pinned replay only)` }
            : opt
        ),
      };
    }
    return param;
  };
  const coverageWarn = provenance?.coverage_report?.decision === "WARN";
  const provWarnings = provenance?.warnings ?? [];

  return (
    <aside className={`sidebar ${isOpen ? "sidebar--open" : ""}`} aria-label="Run configuration">
      <div className="sidebar__scroll">
        {children}
        {/* Market Data Section */}
        <section className="sidebar-section">
          <div className="sidebar-section__head">
            <h2 className="sidebar-section__title">Market data</h2>
            <span
              className={`sidebar-section__badge mono ${
                isCached ? "sidebar-section__badge--cached" : "sidebar-section__badge--remote"
              }`}
            >
              {isLegacyDataset && activeDataset?.rows
                ? `${activeDataset.rows} bars · legacy CSV`
                : isCached && activeDataset?.rows
                ? `${activeDataset.rows} bars · TV cached`
                : "TradingView · on demand"}
            </span>
            <button
              type="button"
              className="icon-btn mobile-sidebar-toggle"
              onClick={onClose}
              aria-label="Close sidebar"
              style={{ height: 28, padding: "0 6px" }}
            >
              <X size={14} />
            </button>
          </div>

          <div className="field">
            <label className="field__label" htmlFor="dataset-select">
              Dataset / instrument
            </label>
            <select
              id="dataset-select"
              className="select"
              value={datasets.some((d) => d.id === config.dataset_id) ? config.dataset_id : dropdownId}
              onChange={(e) => handleDatasetChange(e.target.value)}
            >
              {tvCachedDatasets.length > 0 && (
                <optgroup label="TradingView cached (Parquet)">
                  {tvCachedDatasets.map((ds) => (
                    <option key={ds.id} value={ds.id}>
                      {ds.name} ({ds.rows}d)
                    </option>
                  ))}
                </optgroup>
              )}
              {watchlistDatasets.length > 0 && (
                <optgroup label="TradingView watchlist (on demand)">
                  {watchlistDatasets.map((ds) => (
                    <option key={ds.id} value={ds.id}>
                      {ds.name}
                    </option>
                  ))}
                </optgroup>
              )}
              {legacyDatasets.length > 0 && (
                <optgroup label="Legacy CSV datasets (frozen)">
                  {legacyDatasets.map((ds) => (
                    <option key={ds.id} value={ds.id}>
                      {ds.name} ({ds.rows}d)
                    </option>
                  ))}
                </optgroup>
              )}
            </select>
          </div>

          <div className="field">
            <div className="field__label-row">
              <label className="field__label" htmlFor="symbol-search-input" style={{ whiteSpace: "nowrap" }}>
                Symbol search
              </label>
              <span
                className="field__hint mono"
                style={{ color: "var(--action)", whiteSpace: "nowrap", fontSize: 11.5 }}
              >
                {config.dataset_id}
              </span>
            </div>
            <SymbolSearchInput
              id="symbol-search-input"
              value={config.dataset_id}
              datasets={datasets}
              onSelect={handleSearchSelect}
              ambiguousCandidates={ambiguousCandidates}
              onEnterSubmit={() => {
                if (!isRunning && !validationError && !pendingUnknownDatasetRun && !unknownSelectionBlocked) onRun();
              }}
            />
          </div>

          <div className="field-row-2">
            <div className="field">
              <label className="field__label" htmlFor="interval-select">
                Interval
              </label>
              <select
                id="interval-select"
                className="select"
                value={isLegacyDataset ? "1D" : (config.interval ?? "1D")}
                disabled={isLegacyDataset}
                title={isLegacyDataset ? "Legacy CSV datasets only support daily ('1D') interval." : "Bar timeframe"}
                onChange={(e) =>
                  onChangeConfig((prev) => ({
                    ...prev,
                    interval: e.target.value as IntervalMode,
                  }))
                }
              >
                {ALL_INTERVALS.map((iv) => (
                  <option key={iv} value={iv}>
                    {iv}
                  </option>
                ))}
              </select>
            </div>
            <div className="field">
              <label className="field__label" htmlFor="execution-mode-select">
                Execution
              </label>
              <select
                id="execution-mode-select"
                className="select"
                value={paperMode ? "confirmed_close_live_quote" : (config.execution_mode ?? "same_bar_close_legacy")}
                disabled={paperMode}
                onChange={(e) =>
                  onChangeConfig((prev) => ({
                    ...prev,
                    execution_mode: e.target.value as ExecutionMode,
                  }))
                }
              >
                {paperMode && <option value="confirmed_close_live_quote">Confirmed close + live quote</option>}
                <option value="same_bar_close_legacy">Close (legacy)</option>
                <option value="next_bar_open">Next bar open</option>
              </select>
            </div>
          </div>

          {!isLegacyDataset && (
            <>
              <div className="field-row-2">
                <div className="field">
                  <label className="field__label" htmlFor="adjustment-select">
                    Adjustment
                  </label>
                  <select
                    id="adjustment-select"
                    className="select"
                    value={config.adjustment ?? "dividends"}
                    onChange={(e) =>
                      onChangeConfig((prev) => ({
                        ...prev,
                        adjustment: e.target.value as AdjustmentMode,
                      }))
                    }
                  >
                    <option value="dividends">Dividends</option>
                    <option value="splits">Splits only</option>
                    <option value="unadjusted">Unadjusted</option>
                  </select>
                  {isCrypto && (config.adjustment ?? "dividends") === "dividends" && (
                    <span className="field__hint" role="status" aria-label="Crypto adjustment">
                      Crypto automatically uses unadjusted prices when Dividends is requested.
                    </span>
                  )}
                </div>
                <div className="field">
                  <label className="field__label" htmlFor="session-select">
                    Session
                  </label>
                  <select
                    id="session-select"
                    className="select"
                    value={config.session_type ?? "regular"}
                    onChange={(e) =>
                      onChangeConfig((prev) => ({
                        ...prev,
                        session_type: e.target.value as SessionMode,
                      }))
                    }
                  >
                    <option value="regular">Regular</option>
                    <option value="extended">Extended</option>
                    <option value="premarket">Pre-market</option>
                    <option value="postmarket">Post-market</option>
                  </select>
                </div>
              </div>

              <div style={{ display: "flex", flexDirection: "column", gap: 6 }}>
                <label className="toggle-field">
                  <input
                    id="drop-incomplete-toggle"
                    type="checkbox"
                    checked={config.drop_incomplete_last_bar ?? true}
                    onChange={(e) =>
                      onChangeConfig((prev) => ({
                        ...prev,
                        drop_incomplete_last_bar: e.target.checked,
                      }))
                    }
                  />
                  <span className="field__label">Drop incomplete last bar</span>
                </label>
                {config.drop_incomplete_last_bar === false && (
                  <div className="field__hint" role="status" aria-label="Provisional bar warning" style={{ color: "var(--warn, #f59e0b)" }}>
                    Provisional bars may be included and can change until finalized; they are excluded from finalized snapshots.
                  </div>
                )}
                <label className="toggle-field">
                  <input
                    id="allow-partial-toggle"
                    type="checkbox"
                    checked={config.allow_partial_history ?? false}
                    onChange={(e) =>
                      onChangeConfig((prev) => ({
                        ...prev,
                        allow_partial_history: e.target.checked,
                      }))
                    }
                  />
                  <span className="field__label">Allow partial history</span>
                </label>
                <label className="toggle-field">
                  <input
                    id="cache-only-toggle"
                    type="checkbox"
                    checked={config.cache_only ?? false}
                    onChange={(e) =>
                      onChangeConfig((prev) => ({
                        ...prev,
                        cache_only: e.target.checked,
                      }))
                    }
                  />
                  <span className="field__label">Offline (cache-only)</span>
                </label>
              </div>
            </>
          )}

          {provenance && (
            <div
              className="split-notice"
              aria-label="Data provenance"
              style={{ fontSize: 11.5, display: "flex", flexDirection: "column", gap: 3 }}
            >
              <div>
                <strong>{provenance.provider}</strong>
                {provenance.canonical_symbol ? ` · ${provenance.canonical_symbol}` : ""}
                {provenance.served_from ? ` · ${provenance.served_from}` : ""}
              </div>
              {provenance.snapshot_sha256 && (
                <div className="mono" title={provenance.snapshot_sha256}>
                  SHA: {provenance.snapshot_sha256.slice(0, 12)}…
                  {provenance.dataset_version ? ` · v${provenance.dataset_version}` : ""}
                </div>
              )}
              {provenance.fetched_at_utc && (
                <div className="mono">Fetched: {provenance.fetched_at_utc.slice(0, 19)}Z</div>
              )}
              {provenance.effective_adjustment_public && (
                <div>
                  Adj: {provenance.effective_adjustment_public} · Sess: {provenance.requested_session_type || "regular"}
                  {provenance.session_verification_status === "unverified_upstream_request_only"
                    ? " (req-only)"
                    : ""}
                </div>
              )}
              {(coverageWarn || provWarnings.length > 0) && (
                <div style={{ color: "var(--warn, #f59e0b)" }}>
                  Warning: {provWarnings[0] || "Partial history coverage warning"}
                </div>
              )}
              {health?.feed_delay_note && provenance.provider === "tradingview" && (
                <div style={{ opacity: 0.78 }}>{health.feed_delay_note}</div>
              )}
            </div>
          )}

          <div className="field-row-2">
            <div className="field">
              <label className="field__label" htmlFor="start-date">
                Start date
              </label>
              <input
                id="start-date"
                type="date"
                className="input input--mono"
                value={config.start_date ?? ""}
                onChange={(e) =>
                  onChangeConfig((prev) => ({ ...prev, start_date: e.target.value || null }))
                }
              />
            </div>
            <div className="field">
              <label className="field__label" htmlFor="end-date">
                End date
              </label>
              <input
                id="end-date"
                type="date"
                className="input input--mono"
                value={config.end_date ?? ""}
                onChange={(e) =>
                  onChangeConfig((prev) => ({ ...prev, end_date: e.target.value || null }))
                }
              />
            </div>
          </div>

          <div className="preset-row" role="group" aria-label="Date range presets">
            {(["1Y", "3Y", "MAX"] as const).map((preset) => (
              <button
                key={preset}
                type="button"
                className={`preset-btn ${activePreset === preset ? "preset-btn--active" : ""}`}
                onClick={() => applyPreset(preset)}
              >
                {preset}
              </button>
            ))}
          </div>

        </section>

        {/* Strategy & Dynamic Parameters */}
        <section className="sidebar-section">
          <div className="sidebar-section__head">
            <h2 className="sidebar-section__title">Strategy</h2>
            {activeStrategy && (
              <span className="sidebar-section__badge">{activeStrategy.category}</span>
            )}
          </div>

          <div className="field">
            <label className="field__label" htmlFor="strategy-select">
              OOP strategy class
            </label>
            <select
              id="strategy-select"
              className="select"
              value={config.strategy}
              onChange={(e) => onSelectStrategy(e.target.value as BacktestConfig["strategy"])}
            >
              {strategies.map((strat) => (
                <option key={strat.id} value={strat.id}>
                  {strat.name}
                </option>
              ))}
            </select>
            {activeStrategy && <span className="field__hint">{activeStrategy.description}</span>}
          </div>

          {(config.strategy === "MLHybridStrategy" || config.strategy === "PureMLStrategy") && (
            <div className="split-notice">
              Chronological split ({String(config.params.split_policy ?? "purged_v2")}):{" "}
              <span className="mono">
                {hpoEnabled
                  ? `${trainPct}% / ${valPct}% / ${tunePct}% / ${testPct}%`
                  : valPct > 0
                  ? `${trainPct}% / ${valPct}% / ${testPct}%`
                  : `${trainPct}% / ${testPct}%`}
              </span>
              . {hpoEnabled ? "HPO ranks trials on Tune; Test stays sealed." : `Backtest runs on final ${testPct}%.`}
              {String(config.params.split_policy ?? "purged_v2") === "legacy_v1" && (
                <div style={{ marginTop: 4, color: "var(--warn, #f59e0b)" }}>
                  Legacy v1 unpurged parity mode active (for historical reproduction only).
                </div>
              )}
              {String(config.params.feature_set ?? "") === "full_quant" && (
                <div style={{ marginTop: 4, opacity: 0.85 }}>
                  Full Quant uses train-fold-only eligibility; non-equities apply{" "}
                  <span className="mono">{String(config.params.non_equity_fallback ?? "macro")}</span> fallback.
                </div>
              )}
            </div>
          )}

          {coreParams.map((param) => (
            <DynamicParamField
              key={param.name}
              param={decorateParam(param)}
              value={resolveParamValue(param)}
              onChange={handleParamChange}
              disabled={hpoEnabled && (param.name === "train_ratio" || param.name === "val_ratio")}
              disabledNote="4-way split"
              hint={param.name === "prediction_horizon_bars" ? predictionHorizonDescription(Number(resolveParamValue(param)), String(readEffectivePhase4Param(config, "lookback_mode") ?? "bar_native"), config.interval ?? "1D") : undefined}
            />
          ))}

          {hpoParams.length > 0 && (
            <div style={{ display: "flex", flexDirection: "column", gap: 10, paddingTop: 4 }}>
              <span className="sidebar-section__title">Hyperparameter tuning</span>
              {hpoParams.map((param) => (
                <DynamicParamField
                  key={param.name}
                  param={param}
                  value={config.params[param.name] ?? param.default}
                  onChange={handleParamChange}
                />
              ))}
            </div>
          )}

          {cvParams.length > 0 && (
            <div style={{ display: "flex", flexDirection: "column", gap: 10, paddingTop: 4 }}>
              <span className="sidebar-section__title">Cross-validation</span>
              {cvParams.map((param) => (
                <DynamicParamField
                  key={param.name}
                  param={param}
                  value={config.params[param.name] ?? param.default}
                  onChange={handleParamChange}
                />
              ))}
            </div>
          )}

          {hyperParams.length > 0 && (
            <div>
              <button
                type="button"
                className="accordion-btn"
                onClick={() => setAdvancedOpen((v) => !v)}
                aria-expanded={advancedOpen}
              >
                <span>Model hyperparameters ({hyperParams.length})</span>
                {advancedOpen ? <ChevronDown size={15} /> : <ChevronRight size={15} />}
              </button>
              {advancedOpen && (
                <div style={{ display: "flex", flexDirection: "column", gap: 12, paddingTop: 8 }}>
                  {hyperParams.map((param) => (
                    <DynamicParamField
                      key={param.name}
                      param={param}
                      value={config.params[param.name] ?? param.default}
                      onChange={handleParamChange}
                      disabled={
                        hpoEnabled &&
                        (HPO_TUNED_FIELDS.has(param.name) || param.name === "val_ratio")
                      }
                      disabledNote="Tuned by HPO"
                    />
                  ))}
                </div>
              )}
            </div>
          )}
        </section>

        {/* Capital & Execution Friction */}
        <section className="sidebar-section">
          <div className="sidebar-section__head">
            <h2 className="sidebar-section__title">Capital &amp; execution</h2>
          </div>

          <div className="field">
            <label className="field__label" htmlFor="starting-capital">
              Starting capital ($)
            </label>
            <input
              id="starting-capital"
              type="number"
              className="input input--mono"
              min={100}
              step={1000}
              value={config.starting_capital}
              onChange={(e) => {
                const val = parseFloat(e.target.value);
                if (!Number.isNaN(val)) {
                  onChangeConfig((prev) => ({ ...prev, starting_capital: val }));
                }
              }}
            />
          </div>

          <div className="field-row-2">
            <div className="field">
              <label className="field__label" htmlFor="commission-pct">
                Commission (%)
              </label>
              <input
                id="commission-pct"
                type="number"
                className="input input--mono"
                min={0}
                max={5}
                step={0.01}
                value={config.commission_pct}
                onChange={(e) => {
                  const val = parseFloat(e.target.value);
                  if (!Number.isNaN(val)) {
                    onChangeConfig((prev) => ({ ...prev, commission_pct: Math.max(0, val) }));
                  }
                }}
              />
            </div>

            <div className="field">
              <label className="field__label" htmlFor="slippage-bps">
                Slippage (bps)
              </label>
              <input
                id="slippage-bps"
                type="number"
                className="input input--mono"
                min={0}
                max={500}
                step={1}
                value={config.slippage_bps}
                onChange={(e) => {
                  const val = parseFloat(e.target.value);
                  if (!Number.isNaN(val)) {
                    onChangeConfig((prev) => ({ ...prev, slippage_bps: Math.max(0, val) }));
                  }
                }}
              />
            </div>
          </div>
          <label className="toggle-field">
            <input type="checkbox" checked={config.fractional_qty_allowed ?? false}
              onChange={(e) => onChangeConfig((prev) => ({ ...prev, fractional_qty_allowed: e.target.checked }))} />
            Fractional quantities allowed
          </label>
          <div className="field-row-2">
            <label className="field">
              <span className="field__label">Quantity step</span>
              <input className="input input--mono" type="number" min={0.000001} step="any"
                value={config.qty_step ?? 1}
                onChange={(e) => { const value = Number(e.target.value); if (value > 0 && Number.isFinite(value)) onChangeConfig((prev) => ({ ...prev, qty_step: value })); }} />
            </label>
            <label className="field">
              <span className="field__label">Minimum order notional</span>
              <input className="input input--mono" type="number" min={0} step="any"
                value={config.min_order_notional ?? 0}
                onChange={(e) => { const value = Number(e.target.value); if (value >= 0 && Number.isFinite(value)) onChangeConfig((prev) => ({ ...prev, min_order_notional: value })); }} />
            </label>
          </div>
          <label className="field">
            <span className="field__label">Fallback half spread (bps)</span>
            <input className="input input--mono" type="number" min={0} step="any"
              value={config.fallback_half_spread_bps ?? 0}
              onChange={(e) => { const value = Number(e.target.value); if (value >= 0 && Number.isFinite(value)) onChangeConfig((prev) => ({ ...prev, fallback_half_spread_bps: value })); }} />
          </label>
        </section>
      </div>

      <div className="sidebar__footer">
        {pendingUnknownDatasetRun && (
          <div className="validation-banner" role="alert" style={{ display: "flex", flexDirection: "column", gap: 6 }}>
            <div>
              <strong>Unknown provenance ({pendingUnknownDatasetRun.label}):</strong> explicitly choose a dataset before running.
            </div>
            <select
              aria-label="Explicit dataset for loaded legacy run"
              className="select"
              value={unknownChoice}
              onChange={(e) => setUnknownChoice(e.target.value)}
            >
              {datasets.map((d) => (
                <option key={d.id} value={d.id}>{d.id}</option>
              ))}
            </select>
            <div style={{ display: "flex", gap: 6 }}>
              <button
                type="button"
                className="mini-btn"
                onClick={() => onConfirmUnknownDataset?.(unknownChoice)}
              >
                Confirm dataset
              </button>
              <button
                type="button"
                className="mini-btn"
                onClick={() => onCancelUnknownDataset?.()}
              >
                Cancel
              </button>
            </div>
          </div>
        )}

        {(validationError || errorMessage) && (
          <div className="validation-banner" role="alert">
            {validationError || errorMessage}
          </div>
        )}

        <button
          type="button"
          className="btn-primary"
          onClick={onRun}
          disabled={isRunning || Boolean(validationError) || Boolean(pendingUnknownDatasetRun) || Boolean(unknownSelectionBlocked) || datasets.length === 0}
        >
          {isRunning ? (
            <>
              <Loader2 size={16} className="spin" />
              <span>{paperMode ? "Starting paper session..." : "Running simulation..."}</span>
            </>
          ) : (
            <>
              <Play size={15} fill="currentColor" />
              <span>{paperMode ? "Start paper session" : "Run backtest"}</span>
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
  );
}
