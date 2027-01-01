import type { BacktestConfig, LookbackMode, NonEquityFallback, ParamValue, SavedRunSummary, SplitPolicy } from "../types/backtest";

export const NESTED_REPLAY_PIN_KEYS = [
  "snapshot_sha256",
  "replay_manifest_id",
  "input_manifest_id",
  "expected_dataset_version",
  "cache_only",
  "force_refresh",
] as const;

export const PHASE4_SYNC_KEYS = [
  "feature_set",
  "split_policy",
  "lookback_mode",
  "prediction_horizon_bars",
  "fundamental_lag_days",
  "include_missing_flags",
  "non_equity_fallback",
] as const;

export type Phase4SyncKey = (typeof PHASE4_SYNC_KEYS)[number];

export function predictionHorizonUnit(mode?: string): string {
  return mode === "trading_day_scaled" ? "trading sessions" : mode === "calendar_time_scaled" ? "calendar days" : "bars";
}

export function predictionHorizonDescription(horizon: number, mode?: string, interval?: string): string {
  if (mode === "trading_day_scaled") return `${horizon} trading sessions (calendar duration varies)`;
  if (mode === "calendar_time_scaled") return `${horizon} calendar days (${horizon * 24}h minimum; next observed bar)`;
  const seconds = ({ "1m": 60, "5m": 300, "15m": 900, "1h": 3600, "4h": 14400 } as Record<string, number>)[interval ?? ""];
  const duration = seconds ? `${Number((horizon * seconds / 3600).toPrecision(6))}h nominal; gaps vary` :
    interval ? `${horizon} ${interval === "1W" ? "weeks" : "sessions"} approximately` : "duration unavailable";
  return `${horizon} bars (${duration})`;
}

export function isLegacyDatasetId(datasetId: string | null | undefined): boolean {
  if (!datasetId) return false;
  return datasetId === "LEGACY:SPY_5Y" || datasetId.startsWith("LEGACY_CSV:");
}

export function isMlStrategyId(strategy: string | null | undefined): boolean {
  return strategy === "MLHybridStrategy" || strategy === "PureMLStrategy";
}

export function canReplaySavedRun(run: SavedRunSummary): boolean {
  const prov = run.data_provenance ?? run.metadata?.data_provenance;
  const fs = readEffectivePhase4Param(run.config, "feature_set");
  const needsInputs = isMlStrategyId(run.strategy) && (fs === "macro" || fs === "full_quant" ||
    Boolean(run.calendar_snapshot_sha256 ?? prov?.calendar_snapshot_sha256) ||
    Boolean(run.fundamentals_snapshot_sha256 ?? prov?.fundamentals_snapshot_sha256));
  return (run.provider ?? prov?.provider) === "tradingview" &&
    Boolean((run.snapshot_sha256 ?? prov?.snapshot_sha256) && (run.replay_manifest_id ?? prov?.replay_manifest_id)) &&
    (!needsInputs || Boolean(run.input_manifest_id ?? prov?.input_manifest_id));
}

export function stripNestedReplayAndAliasKeys(
  params?: Record<string, ParamValue> | null
): Record<string, ParamValue> {
  const out: Record<string, ParamValue> = { ...(params ?? {}) };
  for (const k of NESTED_REPLAY_PIN_KEYS) {
    delete out[k];
  }
  delete out.target_horizon;
  delete out.sweep_eval_split;
  return out;
}

export function hasAnyReplayPin(cfg?: Partial<BacktestConfig> | null): boolean {
  if (!cfg) return false;
  const p = (cfg.params ?? {}) as Record<string, unknown>;
  return Boolean(
    cfg.snapshot_sha256 ||
      cfg.replay_manifest_id ||
      cfg.input_manifest_id ||
      p.snapshot_sha256 ||
      p.replay_manifest_id ||
      p.input_manifest_id
  );
}

export function readEffectivePhase4Param(
  cfg: Partial<BacktestConfig> | null | undefined,
  key: Phase4SyncKey
): ParamValue | undefined {
  if (!cfg) return undefined;
  const p = (cfg.params ?? {}) as Record<string, unknown>;
  if (key === "prediction_horizon_bars") {
    const candidates = [p.prediction_horizon_bars, p.target_horizon, cfg.prediction_horizon_bars, cfg.target_horizon];
    for (const v of candidates) {
      if (v !== undefined && v !== null) return v as ParamValue;
    }
    return undefined;
  }
  const nestedVal = p[key];
  if (nestedVal !== undefined && nestedVal !== null) return nestedVal as ParamValue;
  const topVal = (cfg as Record<string, unknown>)[key];
  if (topVal !== undefined && topVal !== null) return topVal as ParamValue;
  return undefined;
}

export function syncPhase4Fields(
  cfg: BacktestConfig,
  opts?: { preserveReplayPin?: boolean }
): BacktestConfig {
  const out: BacktestConfig = { ...cfg };
  const params = stripNestedReplayAndAliasKeys(cfg.params);
  delete out.target_horizon;
  delete (out as unknown as Record<string, unknown>).sweep_eval_split;

  const isLegacy = isLegacyDatasetId(out.dataset_id);
  const hasActivePin = Boolean(
    opts?.preserveReplayPin &&
      (out.input_manifest_id || (out.cache_only && out.snapshot_sha256 && out.replay_manifest_id))
  );

  if (isMlStrategyId(out.strategy)) {
    for (const key of PHASE4_SYNC_KEYS) {
      const eff = readEffectivePhase4Param(cfg, key);
      if (eff !== undefined) {
        params[key] = eff;
        if (key === "feature_set") out.feature_set = String(eff);
        else if (key === "split_policy") out.split_policy = String(eff) as SplitPolicy;
        else if (key === "lookback_mode") out.lookback_mode = String(eff) as LookbackMode;
        else if (key === "prediction_horizon_bars") out.prediction_horizon_bars = Number(eff);
        else if (key === "fundamental_lag_days") out.fundamental_lag_days = Number(eff);
        else if (key === "include_missing_flags") out.include_missing_flags = Boolean(eff);
        else if (key === "non_equity_fallback") out.non_equity_fallback = String(eff) as NonEquityFallback;
      } else {
        if (key === "feature_set") delete out.feature_set;
        else if (key === "split_policy") delete out.split_policy;
        else if (key === "lookback_mode") delete out.lookback_mode;
        else if (key === "prediction_horizon_bars") delete out.prediction_horizon_bars;
        else if (key === "fundamental_lag_days") delete out.fundamental_lag_days;
        else if (key === "include_missing_flags") delete out.include_missing_flags;
        else if (key === "non_equity_fallback") delete out.non_equity_fallback;
      }
    }
    if (!isLegacy && !hasActivePin && (out.split_policy === "legacy_v1" || params.split_policy === "legacy_v1")) {
      out.split_policy = "purged_v2";
      params.split_policy = "purged_v2";
    }
  } else {
    for (const key of PHASE4_SYNC_KEYS) delete params[key];
    delete out.feature_set;
    delete out.split_policy;
    delete out.lookback_mode;
    delete out.prediction_horizon_bars;
    delete out.fundamental_lag_days;
    delete out.include_missing_flags;
    delete out.non_equity_fallback;
  }

  return { ...out, params };
}

export function unpinConfig(
  cfg: BacktestConfig,
  opts?: { preserveExplicitCacheOnly?: boolean; forceRefresh?: boolean }
): BacktestConfig {
  const wasPinned = hasAnyReplayPin(cfg);
  const cleared: BacktestConfig = {
    ...cfg,
    snapshot_sha256: null,
    replay_manifest_id: null,
    input_manifest_id: null,
    expected_dataset_version: null,
    force_refresh: opts?.forceRefresh ?? false,
    cache_only: opts?.preserveExplicitCacheOnly && !wasPinned ? Boolean(cfg.cache_only) : false,
  };
  return syncPhase4Fields(cleared, { preserveReplayPin: false });
}
