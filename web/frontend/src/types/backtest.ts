export type ThemeMode = "dark" | "light";
export type AppMode = "backtest" | "sweep" | "wfa" | "portfolio" | "history" | "paper";

export interface InstrumentIdentity {
  canonical_symbol: string;
  provider_symbol: string;
  provider_exchange: string;
  display_exchange?: string | null;
  asset_class: string;
  instrument_type?: string | null;
  quote_currency?: string | null;
  exchange_timezone?: string | null;
  calendar_id?: string | null;
  session?: string | null;
  feed_delay_sec?: number | null;
  resolution_source?: string;
}

export interface DataProvenance {
  provider: string;
  provider_version?: string | null;
  dataset_id?: string | null;
  canonical_symbol?: string | null;
  requested_symbol?: string | null;
  effective_symbol?: string | null;
  interval?: string | null;
  adjustment?: string | null;
  session_type?: string | null;
  execution_mode?: ExecutionMode | string | null;
  requested_adjustment?: string | null;
  effective_adjustment?: string | null;
  requested_adjustment_public?: string | null;
  effective_adjustment_public?: string | null;
  adjustment_fallback_reason?: string | null;
  requested_session_type?: string | null;
  sent_session_type?: string | null;
  effective_session_type?: string | null;
  session_verification_status?: string | null;
  requested_start_utc?: string | null;
  requested_end_utc?: string | null;
  effective_first_utc?: string | null;
  effective_last_utc?: string | null;
  calendar_id?: string | null;
  annualization_factor?: number;
  annualization_basis?: string;
  exchange_timezone?: string | null;
  data_server?: string | null;
  feed_delay_sec?: number | null;
  row_count?: number | null;
  cache_status?: string | null;
  served_from?: string | null;
  snapshot_sha256?: string | null;
  replay_manifest_id?: string | null;
  input_manifest_id?: string | null;
  fundamentals_snapshot_sha256?: string | null;
  calendar_snapshot_sha256?: string | null;
  feature_schema_version?: string | null;
  split_policy?: SplitPolicy | string | null;
  dataset_version?: number | null;
  finalized_only?: boolean | null;
  fetched_at_utc?: string | null;
  accessed_at_utc?: string | null;
  coverage_report?: {
    decision?: string;
    expected_sessions_count?: number | null;
    actual_sessions_count?: number;
    missing_interior_sessions?: string[];
    issues?: Array<{ code: string; severity: string; message: string }>;
  } | null;
  original_first_utc?: string | null;
  original_last_utc?: string | null;
  original_row_count?: number | null;
  warnings?: string[];
}

export interface HealthInfo {
  status: string;
  torch_device?: string;
  provider: string;
  tradingview_rs_version: string;
  auth_mode: string;
  data_server: string;
  feed_delay_note: string;
  live_enabled?: boolean;
  max_stream_slots?: number;
}

export type LiveConnectionState =
  | "idle"
  | "connecting"
  | "connected"
  | "reconnecting"
  | "disconnected"
  | "disabled";

export interface LiveQuoteEvent {
  type: "quote";
  symbol: string;
  timestamp: number;
  date: string;
  received_at_utc: string;
  price: number;
  volume: number | null;
  bid: number | null;
  ask: number | null;
  change: number | null;
  change_percent: number | null;
  is_stale: boolean;
  feed_delay_sec: number | null;
  data_server?: string | null;
}

export interface LiveBarEvent {
  type: "bar";
  symbol: string;
  interval: string;
  session_type: string;
  live_transport: "ws_stream" | "poll_historical";
  event_kind: "bootstrap" | "forming" | "finalized" | "late_correction";
  is_finalized: boolean;
  confirmation_tier?: string | null;
  date: string;
  timestamp: number;
  exchange_date: string;
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number | null;
  feed_delay_sec: number | null;
  data_server?: string | null;
}

export interface LiveStreamStatusEvent {
  type: "stream_status" | "bar_warning" | "error";
  stream?: string;
  symbol?: string;
  interval?: string;
  session_type?: string;
  state?: string;
  code?: string;
  is_stale?: boolean;
  max_stream_slots?: number;
  in_use_stream_slots?: number;
  detail?: unknown;
}

export interface LiveStatusResponse {
  live_enabled: boolean;
  disabled_reason: string | null;
  worker_lock: { path: string; acquired: boolean; pid: number | null };
  active_ws_clients: number;
  active_sse_clients: number;
  total_subscribers: number;
  active_quote_subscriptions: number;
  active_bar_subscriptions: number;
  active_upstream_subscriptions: number;
  pending_drain_tasks: number;
  reconnect_count: number;
  drained_events: number;
  invalid_quote_events: number;
  duplicate_quote_events: number;
  invalid_bar_events: number;
  duplicate_bar_events: number;
  late_correction_events: number;
  unconfirmed_bars_skipped: number;
  reconcile_overflow_count: number;
  dropped_slow_subscriber_events: number;
  callback_errors: number;
  auth_mode: string;
  feed_delay_sec: number | null;
  feed_delay_note: string;
}

export type AdjustmentMode = "dividends" | "splits" | "unadjusted";
export type SessionMode = "regular" | "extended" | "premarket" | "postmarket";
export type IntervalMode = "1m" | "5m" | "15m" | "1h" | "4h" | "1D" | "1W";
export type ExecutionMode = "same_bar_close_legacy" | "next_bar_open";
export type CalendarReconciliationMode = "daily_resample" | "exact_timestamp_intersection";
export type SplitPolicy = "purged_v2" | "legacy_v1";
export type LookbackMode = "bar_native" | "trading_day_scaled" | "calendar_time_scaled";
export type NonEquityFallback = "macro" | "fixed_width_imputed" | "error";
export type SweepEvalSplit = "val_tune" | "test";

export interface DatasetInfo {
  id: string;
  ticker: string;
  canonical_symbol?: string | null;
  name: string;
  filename: string | null;
  format: string;
  cached: boolean;
  source: "legacy_csv" | "legacy_csv_local" | "tradingview" | "local" | "yfinance";
  dataset_kind?: "legacy_spy_5y" | "legacy_csv" | "tradingview_cached" | "tradingview_watchlist";
  rows: number | null;
  start_date: string | null;
  end_date: string | null;
  snapshot_sha256?: string | null;
  replay_manifest_id?: string | null;
  input_manifest_id?: string | null;
  fundamentals_snapshot_sha256?: string | null;
  calendar_snapshot_sha256?: string | null;
  feature_schema_version?: string | null;
  split_policy?: SplitPolicy | string | null;
  dataset_version?: number | null;
  supported_intervals?: string[];
  cached_intervals?: string[];
}

export interface StrategyParamOption {
  value: string;
  label: string;
  disabled?: boolean;
}

export type StrategyId = "MACrossover" | "RSIMeanReversion" | "MLHybridStrategy" | "PureMLStrategy";
export type ParamValue = number | string | boolean | string[];

export interface StrategyParamSchema {
  name: string;
  label: string;
  type: "integer" | "number" | "select" | "multiselect" | "boolean";
  default: ParamValue;
  min?: number;
  max?: number;
  step?: number;
  options?: StrategyParamOption[];
  group: string;
  visible_when?: Record<string, string[]>;
}

export interface StrategySchema {
  id: StrategyId;
  name: string;
  category: string;
  description: string;
  params: StrategyParamSchema[];
}

export interface BacktestConfig {
  dataset_id: string;
  strategy: StrategyId;
  start_date: string | null;
  end_date: string | null;
  starting_capital: number;
  commission_pct: number;
  slippage_bps: number;
  params: Record<string, ParamValue>;
  save_to_history?: boolean;
  run_label?: string | null;
  interval?: IntervalMode | string;
  adjustment?: AdjustmentMode;
  session_type?: SessionMode;
  execution_mode?: ExecutionMode;
  fractional_qty_allowed?: boolean;
  qty_step?: number;
  min_order_notional?: number;
  fallback_half_spread_bps?: number;
  drop_incomplete_last_bar?: boolean;
  allow_partial_history?: boolean;
  force_refresh?: boolean;
  cache_only?: boolean;
  snapshot_sha256?: string | null;
  replay_manifest_id?: string | null;
  input_manifest_id?: string | null;
  expected_dataset_version?: number | null;
  feature_set?: string | null;
  split_policy?: SplitPolicy;
  lookback_mode?: LookbackMode;
  prediction_horizon_bars?: number;
  target_horizon?: number | null;
  fundamental_lag_days?: number;
  include_missing_flags?: boolean;
  non_equity_fallback?: NonEquityFallback;
}

export interface BacktestMetrics {
  total_return: number;
  annualized_return?: number | null;
  sharpe_ratio: number;
  max_drawdown: number;
  win_rate: number;
  profit_factor: number | null;
  profit_factor_infinite: boolean;
  total_trades: number;
  closed_trades: number;
  open_positions: number;
  winning_trades: number;
  losing_trades: number;
  starting_capital: number;
  final_equity: number;
  net_profit: number;
  total_fees: number;
  benchmark_return: number;
  benchmark_sharpe: number;
  benchmark_max_drawdown: number;
  alpha: number;
  avg_trade_pnl: number;
  best_trade_pnl: number;
  worst_trade_pnl: number;
}

export interface EquityPoint {
  date: string;
  timestamp?: number;
  exchange_date?: string;
  equity: number;
  benchmark_equity: number;
  drawdown: number;
  benchmark_drawdown: number;
  open?: number;
  high?: number;
  low?: number;
  close: number;
  volume?: number;
  signal: number;
  position: number;
  short_ma?: number | null;
  long_ma?: number | null;
  rsi?: number | null;
  ml_prob?: number | null;
  ml_pred?: number | null;
}

export interface TradeRecord {
  trade_id: number;
  entry_date: string;
  entry_timestamp?: number;
  entry_exchange_date?: string;
  exit_date: string;
  exit_timestamp?: number;
  exit_exchange_date?: string;
  side: string;
  entry_price: number;
  exit_price: number;
  shares: number;
  entry_fee: number;
  exit_fee: number;
  fees: number;
  gross_pnl: number;
  net_pnl: number;
  return_pct: number;
  holding_bars?: number;
  holding_hours?: number;
  holding_days: number;
  status: string;
}

export interface BacktestMetadata {
  prediction_horizon_description?: string;
  prediction_horizon_unit?: string;
  prediction_horizon_duration_seconds?: number | null;
  dataset_id: string;
  ticker: string;
  strategy: string;
  strategy_label: string;
  interval?: string;
  session_type?: string;
  calendar_id?: string | null;
  annualization_factor?: number;
  annualization_basis?: string;
  execution_mode?: ExecutionMode;
  fractional_qty_allowed?: boolean;
  qty_step?: number;
  min_order_notional?: number;
  fallback_half_spread_bps?: number;
  requested_start_date: string;
  requested_end_date: string;
  effective_start_date: string;
  effective_end_date: string;
  simulated_days: number;
  simulated_bars?: number;
  unit_label?: string;
  starting_capital: number;
  commission_pct: number;
  slippage_bps: number;
  params: Record<string, ParamValue | null>;
  runtime_ms: number;
  data_provenance?: DataProvenance | null;
}

export interface HpoTrialRow {
  trial_id: number;
  is_best: boolean;
  hpo_family?: "pytorch" | "tree";
  hidden_dim?: number;
  learning_rate: number;
  dropout?: number;
  num_layers?: number;
  filters?: number | null;
  seq_len?: number | null;
  n_estimators?: number;
  max_depth?: number;
  subsample?: number;
  colsample_bytree?: number;
  num_leaves?: number | null;
  min_samples_leaf?: number | null;
  best_iteration?: number | null;
  tune_roc_auc: number;
  tune_f1: number;
  tune_accuracy: number;
  tune_log_loss: number;
  score: number;
  epochs_run: number;
  duration_ms: number;
}

export interface HpoDiagnostics {
  enabled: boolean;
  hpo_family?: "pytorch" | "tree";
  budget: string;
  n_trials: number;
  metric: string;
  best_trial_id: number;
  best_score: number;
  best_params: Record<string, number | null>;
  trials: HpoTrialRow[];
}

export interface NativeImportanceRow {
  feature: string;
  importance: number;
}

export interface EnsembleMemberRow {
  model_type: string;
  label: string;
  weight: number;
  val_auc: number;
  test_auc: number;
  test_accuracy: number;
  test_f1: number;
}

export interface EnsembleSummary {
  weighting: "equal" | "val_auc";
  agreement_rate: number;
  pairwise_prob_corr: number;
  ensemble_test_auc: number;
  members: EnsembleMemberRow[];
}

export interface CvFoldRow {
  fold: number;
  train_days: number;
  train_start: string;
  train_end: string;
  purge_gap: number;
  test_days: number;
  test_start: string;
  test_end: string;
  accuracy: number;
  baseline_accuracy: number;
  f1_score: number;
  roc_auc: number;
  total_return: number;
  benchmark_return: number;
  sharpe_ratio: number;
  max_drawdown: number;
  win_rate: number;
  total_trades: number;
}

export interface CvDiagnostics {
  mode: string;
  n_folds: number;
  purge_gap: number;
  folds: CvFoldRow[];
  summary: Record<string, { mean: number; std: number }>;
}

export interface FeatureCorrelationData {
  labels: string[];
  matrix: number[][];
  high_collinearity_pairs: Array<{
    feature_a: string;
    feature_b: string;
    corr: number;
  }>;
}

export interface QuantMlMetrics {
  spearman_ic: number;
  ic_t_stat: number;
  mcc: number;
  balanced_accuracy: number;
  brier_score: number;
  log_loss: number;
  pr_auc: number;
  flip_rate: number;
  avg_regime_streak: number;
  q5_minus_q1_spread: number;
  quintiles: Array<{
    bucket: string;
    count: number;
    prob_min: number;
    prob_max: number;
    mean_fwd_return: number;
    bullish_rate: number;
  }>;
  ece: number;
  calibration_bins: Array<{
    bin_label: string;
    mean_pred_prob: number;
    empirical_bull_rate: number;
    count: number;
  }>;
}

export interface PermutationImportanceRow {
  feature: string;
  auc_drop: number;
  auc_drop_std: number;
  prob_shift: number;
}

export interface RegimeRow {
  regime: string;
  days: number;
  bars?: number;
  pct_of_period: number;
  exposure_pct: number;
  cumulative_return: number;
  annualized_return: number | null;
  sharpe_ratio: number;
  benchmark_return: number;
  alpha: number;
  win_day_rate: number;
  max_drawdown: number;
}

export interface RegimeBreakdown {
  vol_threshold_ann: number;
  adx_threshold: number;
  used_er_fallback: boolean;
  total_days: number;
  total_bars?: number;
  unit_label?: string;
  interval?: string;
  annualization_factor?: number;
  annualization_basis?: string;
  volatility: RegimeRow[];
  trend: RegimeRow[];
  quadrants: RegimeRow[];
  timeline: Array<{
    date: string;
    timestamp?: number;
    exchange_date?: string;
    vol_regime: string;
    trend_regime: string;
    quadrant: string;
  }>;
}

export interface MlDiagnostics {
  interval?: string;
  prediction_horizon_description?: string;
  prediction_horizon_unit?: string;
  prediction_horizon_duration_seconds?: number | null;
  model_type: string;
  model_label: string;
  feature_set: string;
  requested_feature_set?: string;
  effective_feature_set?: string;
  feature_fallback_reason?: string | null;
  feature_schema_version?: string;
  transform_version?: string;
  split_policy?: SplitPolicy | string;
  lookback_mode?: LookbackMode | string;
  prediction_horizon_bars?: number;
  fundamental_lag_days?: number;
  include_missing_flags?: boolean;
  non_equity_fallback?: NonEquityFallback | string;
  feature_count: number;
  feature_names?: string[];
  purge_summary?: {
    total_purged_rows?: number;
    purged_train_to_test?: number;
    purged_train_to_val?: number;
    purged_val_to_tune?: number;
    purged_tune_to_test?: number;
    purged_val_to_test?: number;
  };
  missingness_diagnostics?: Record<string, unknown>;
  pit_disclosures?: string[];
  input_manifest_id?: string | null;
  fundamentals_snapshot_sha256?: string | null;
  calendar_snapshot_sha256?: string | null;
  device: string;
  epochs_completed?: number;
  split: {
    train_days: number;
    train_start: string;
    train_end: string;
    val_days: number;
    val_start: string | null;
    val_end: string | null;
    tune_days?: number;
    tune_start?: string | null;
    tune_end?: string | null;
    purge_gap?: number;
    split_policy?: SplitPolicy | string;
    test_days: number;
    test_start: string;
    test_end: string;
  };
  classification: {
    accuracy: number;
    baseline_accuracy: number;
    precision: number;
    recall: number;
    f1_score: number;
    roc_auc: number;
    bullish_predictions: number;
    bearish_predictions: number;
  };
  confusion_matrix: {
    tn: number;
    fp: number;
    fn: number;
    tp: number;
  };
  loss_history: Array<{
    epoch: number;
    train_loss: number;
    val_loss: number | null;
  }>;
  feature_weights: Array<{
    feature: string;
    weight: number;
  }> | null;
  native_importance?: NativeImportanceRow[] | null;
  ensemble_summary?: EnsembleSummary | null;
  feature_correlation?: FeatureCorrelationData | null;
  quant_metrics?: QuantMlMetrics | null;
  permutation_importance?: PermutationImportanceRow[] | null;
  hpo?: HpoDiagnostics | null;
  cross_validation?: CvDiagnostics | null;
}

export interface BacktestResultPayload {
  metrics: BacktestMetrics;
  equity_curve: EquityPoint[];
  trades: TradeRecord[];
  metadata: BacktestMetadata;
  ml_diagnostics: MlDiagnostics | null;
  regime_breakdown?: RegimeBreakdown | null;
}

export interface ProgressState {
  stage: string;
  percent: number;
  message: string;
  epoch?: number;
  total_epochs?: number;
  train_loss?: number;
  val_loss?: number | null;
}

// --- Parameter Sweep Types ---

export interface SweepAxisOption {
  name: string;
  label: string;
  type: "integer" | "number";
  min: number;
  max: number;
  steps: number;
  bound_min: number;
  bound_max: number;
}

export interface SweepSchema {
  strategy: StrategyId;
  default_x: string;
  default_y: string;
  axes: SweepAxisOption[];
}

export interface SweepRequest {
  dataset_id: string;
  strategy: StrategyId;
  start_date: string | null;
  end_date: string | null;
  starting_capital: number;
  commission_pct: number;
  slippage_bps: number;
  params: Record<string, ParamValue>;
  interval?: IntervalMode | string;
  execution_mode?: ExecutionMode;
  fractional_qty_allowed?: boolean;
  qty_step?: number;
  min_order_notional?: number;
  fallback_half_spread_bps?: number;
  adjustment?: AdjustmentMode;
  session_type?: SessionMode;
  drop_incomplete_last_bar?: boolean;
  allow_partial_history?: boolean;
  force_refresh?: boolean;
  cache_only?: boolean;
  feature_set?: string | null;
  split_policy?: SplitPolicy;
  lookback_mode?: LookbackMode;
  prediction_horizon_bars?: number;
  fundamental_lag_days?: number;
  include_missing_flags?: boolean;
  non_equity_fallback?: NonEquityFallback;
  input_manifest_id?: string | null;
  sweep_eval_split?: SweepEvalSplit;
  x_axis: {
    name: string;
    label: string;
    type: "integer" | "number";
    min: number;
    max: number;
    steps: number;
  };
  y_axis: {
    name: string;
    label: string;
    type: "integer" | "number";
    min: number;
    max: number;
    steps: number;
  };
}

export interface SweepCell {
  x_idx: number;
  y_idx: number;
  x_val: number;
  y_val: number;
  valid: boolean;
  sharpe_ratio: number | null;
  total_return: number | null;
  max_drawdown: number | null;
  win_rate: number | null;
  profit_factor: number | null;
  profit_factor_infinite?: boolean;
  total_trades: number;
  robustness_sharpe?: number | null;
}

export interface SweepResultPayload {
  metadata: {
    prediction_horizon_description?: string;
    prediction_horizon_unit?: string;
    prediction_horizon_duration_seconds?: number | null;
    dataset_id: string;
    ticker: string;
    strategy: string;
    interval?: string;
    session_type?: string;
    calendar_id?: string | null;
    annualization_factor?: number;
    annualization_basis?: string;
    execution_mode?: ExecutionMode;
    fractional_qty_allowed?: boolean;
    qty_step?: number;
    min_order_notional?: number;
    fallback_half_spread_bps?: number;
    start_date: string;
    end_date: string;
    simulated_days: number;
    simulated_bars?: number;
    unit_label?: string;
    total_cells: number;
    valid_cells: number;
    runtime_ms: number;
    base_params: Record<string, ParamValue>;
    data_provenance?: DataProvenance | null;
    sweep_eval_split?: SweepEvalSplit | string;
    test_partition_sealed?: boolean;
    selection_bias_warning?: string | null;
    warnings?: string[];
    split_policy?: SplitPolicy | string;
    lookback_mode?: LookbackMode | string;
    requested_feature_set?: string;
    effective_feature_set?: string;
    feature_fallback_reason?: string | null;
    pit_disclosures?: string[];
    input_manifest_id?: string | null;
    fundamentals_snapshot_sha256?: string | null;
    calendar_snapshot_sha256?: string | null;
  };
  warnings?: string[];
  selection_bias_warning?: string | null;
  x_axis: { name: string; label: string; values: number[] };
  y_axis: { name: string; label: string; values: number[] };
  cells: SweepCell[];
  top_combos: SweepCell[];
}

// --- Run History & Comparison Types ---

export interface SavedRunSummary {
  run_id: string;
  created_at: number;
  label: string;
  ticker: string;
  dataset_id: string;
  strategy: string;
  strategy_label: string;
  effective_start: string;
  effective_end: string;
  simulated_days: number;
  config: BacktestConfig;
  metrics: BacktestMetrics;
  metadata: BacktestMetadata;
  provider?: string;
  canonical_symbol?: string | null;
  interval?: string;
  adjustment?: string | null;
  session_type?: string | null;
  snapshot_sha256?: string | null;
  replay_manifest_id?: string | null;
  input_manifest_id?: string | null;
  fundamentals_snapshot_sha256?: string | null;
  calendar_snapshot_sha256?: string | null;
  feature_schema_version?: string | null;
  split_policy?: SplitPolicy | string | null;
  dataset_version?: number | null;
  fetched_at_utc?: string | null;
  data_provenance?: DataProvenance | null;
  ml_summary: {
    model_label: string | null;
    model_type: string | null;
    accuracy: number | null;
    f1_score: number | null;
    roc_auc: number | null;
    cv_enabled: boolean;
    cv_mean_sharpe: number | null;
    hpo_enabled: boolean;
    hpo_best_score: number | null;
  } | null;
}

export interface ComparedRunItem extends SavedRunSummary {
  normalized_series: Array<{
    date: string;
    timestamp?: number;
    exchange_date?: string;
    equity: number;
    return_pct: number;
    drawdown_pct: number;
  }>;
}

export interface CompareRunsResponse {
  runs: ComparedRunItem[];
  param_diff: Array<{
    key: string;
    values: Array<number | string | boolean | null>;
    differs: boolean;
  }>;
}

// --- Walk-Forward Analysis Types ---

export interface WalkForwardRequest {
  dataset_id: string;
  strategy: StrategyId;
  start_date: string | null;
  end_date: string | null;
  starting_capital: number;
  commission_pct: number;
  slippage_bps: number;
  mode: "rolling" | "expanding";
  n_folds: number;
  train_ratio: number;
  purge_gap: number;
  optimize_metric: "sharpe_ratio" | "total_return";
  params: Record<string, ParamValue>;
  interval?: IntervalMode | string;
  execution_mode?: ExecutionMode;
  fractional_qty_allowed?: boolean;
  qty_step?: number;
  min_order_notional?: number;
  fallback_half_spread_bps?: number;
  adjustment?: AdjustmentMode;
  session_type?: SessionMode;
  drop_incomplete_last_bar?: boolean;
  allow_partial_history?: boolean;
  force_refresh?: boolean;
  cache_only?: boolean;
  feature_set?: string | null;
  split_policy?: SplitPolicy;
  lookback_mode?: LookbackMode;
  prediction_horizon_bars?: number;
  fundamental_lag_days?: number;
  include_missing_flags?: boolean;
  non_equity_fallback?: NonEquityFallback;
  input_manifest_id?: string | null;
}

export interface WalkForwardFold {
  fold: number;
  is_start: string;
  is_end: string;
  oos_start: string;
  oos_end: string;
  is_start_timestamp?: number;
  is_end_timestamp?: number;
  oos_start_timestamp?: number;
  oos_end_timestamp?: number;
  is_days: number;
  oos_days: number;
  is_bars?: number;
  oos_bars?: number;
  best_params: Record<string, ParamValue | null>;
  is_return: number;
  is_sharpe: number;
  oos_return: number;
  oos_sharpe: number;
  oos_max_drawdown: number;
  oos_trades: number;
  oos_accuracy: number | null;
}

export interface WalkForwardResultPayload {
  metadata: {
    prediction_horizon_description?: string;
    prediction_horizon_unit?: string;
    prediction_horizon_duration_seconds?: number | null;
    base_params?: Record<string, ParamValue>;
    dataset_id: string;
    ticker: string;
    strategy: string;
    interval?: string;
    session_type?: string;
    calendar_id?: string | null;
    annualization_factor?: number;
    annualization_basis?: string;
    execution_mode?: ExecutionMode;
    fractional_qty_allowed?: boolean;
    qty_step?: number;
    min_order_notional?: number;
    fallback_half_spread_bps?: number;
    mode: string;
    n_folds: number;
    train_ratio: number;
    purge_gap: number;
    purge_gap_bars?: number;
    target_horizon_bars?: number;
    optimize_metric: string;
    start_date: string;
    end_date: string;
    simulated_oos_days: number;
    simulated_oos_bars?: number;
    unit_label?: string;
    starting_capital: number;
    commission_pct: number;
    slippage_bps: number;
    runtime_ms: number;
    data_provenance?: DataProvenance | null;
    split_policy?: SplitPolicy | string;
    lookback_mode?: LookbackMode | string;
    prediction_horizon_bars?: number;
    requested_feature_set?: string;
    effective_feature_set?: string | string[];
    feature_fallback_reason?: string | null;
    pit_disclosures?: string[];
    input_manifest_id?: string | null;
    fundamentals_snapshot_sha256?: string | null;
    calendar_snapshot_sha256?: string | null;
  };
  stitched_metrics: {
    total_return: number;
    annualized_return?: number | null;
    sharpe_ratio: number;
    max_drawdown: number;
    win_rate: number;
    total_trades: number;
    benchmark_return: number;
    benchmark_sharpe: number;
    alpha: number;
    is_mean_sharpe: number;
    oos_mean_sharpe: number;
    wfe_sharpe: number | null;
    wfe_return: number | null;
    final_equity: number;
  };
  stitched_curve: Array<{
    date: string;
    timestamp?: number;
    exchange_date?: string;
    equity: number;
    benchmark_equity: number;
    drawdown: number;
  }>;
  fold_boundaries: Array<{
    fold: number;
    start_date: string;
    end_date: string;
    start_timestamp?: number;
    end_timestamp?: number;
    start_exchange_date?: string;
    end_exchange_date?: string;
  }>;
  folds: WalkForwardFold[];
}

// --- Monte Carlo & Friction Stress Types ---

export type MonteCarloMethod = "trade_bootstrap" | "trade_permutation" | "bar_block_bootstrap" | "daily_block_bootstrap";

export interface MonteCarloRequest {
  execution_mode?: ExecutionMode;
  method: MonteCarloMethod;
  n_simulations: number;
  block_size: number;
  seed: number;
  starting_capital: number;
  trade_returns: number[];
  daily_returns: number[];
  bar_returns?: number[];
  actual_equity: number[];
  interval?: string;
  annualization_factor?: number;
  annualization_basis?: string;
  label?: string;
}

export interface MonteCarloResultPayload {
  metadata: {
    execution_mode?: ExecutionMode;
    method: MonteCarloMethod;
    method_canonical?: string;
    recommended_method: MonteCarloMethod;
    recommended_method_canonical?: string;
    block_unit?: string;
    interval?: string;
    annualization_factor?: number;
    annualization_basis?: string | null;
    low_trade_warning: string | null;
    n_simulations: number;
    block_size: number | null;
    n_trades: number;
    n_steps: number;
    starting_capital: number;
    seed: number;
    runtime_ms: number;
  };
  summary: {
    median_final_equity: number;
    p5_final_equity: number;
    p95_final_equity: number;
    var_95_return: number;
    cvar_95_return: number;
    median_max_drawdown: number;
    p95_max_drawdown: number;
    prob_loss: number;
    prob_dd_20: number;
    actual_final_equity: number;
    actual_max_drawdown: number;
  };
  fan_curves: Array<{
    step: number;
    p5: number;
    p25: number;
    p50: number;
    p75: number;
    p95: number;
    actual: number;
  }>;
  drawdown_histogram: Array<{
    bin_start: number;
    bin_end: number;
    count: number;
    pct: number;
  }>;
}

export interface FrictionStressRequest {
  price_series: Array<{
    date: string;
    timestamp?: number;
    exchange_date?: string;
    open?: number;
    close: number;
    signal: number;
  }>;
  starting_capital: number;
  max_bps: number;
  steps: number;
  interval?: string;
  execution_mode?: ExecutionMode;
  annualization_factor?: number;
  annualization_basis?: string | null;
  fractional_qty_allowed?: boolean;
  qty_step?: number;
  min_order_notional?: number;
  fallback_half_spread_bps?: number;
  label?: string;
}

export interface BreakevenMarker {
  bps: number | null;
  status: "crossed" | "negative_at_zero" | "survives_max" | "unavailable";
  max_tested_bps?: number;
}

export interface FrictionStressResultPayload {
  metadata: {
    bars: number;
    interval?: string;
    execution_mode?: ExecutionMode;
    annualization_factor?: number;
    annualization_basis?: string | null;
    fractional_qty_allowed?: boolean;
    qty_step?: number;
    min_order_notional?: number;
    fallback_half_spread_bps?: number;
    starting_capital: number;
    max_bps: number;
    steps: number;
    runtime_ms: number;
  };
  breakeven: {
    zero_return: BreakevenMarker;
    zero_alpha: BreakevenMarker;
  };
  decay_curve: Array<{
    cost_bps: number;
    total_return: number;
    sharpe_ratio: number;
    max_drawdown: number;
    total_fees: number;
    alpha: number;
  }>;
  matrix: {
    commissions_pct: number[];
    slippages_bps: number[];
    cells: Array<{
      comm_idx: number;
      slip_idx: number;
      commission_pct: number;
      slippage_bps: number;
      total_return: number;
      sharpe_ratio: number;
      max_drawdown: number;
      total_fees: number;
    }>;
  };
}

// --- Multi-Strategy Portfolio Builder Types ---

export interface PortfolioBuildRequest {
  run_ids: string[];
  weighting: "equal" | "inverse_vol" | "custom";
  custom_weights: number[] | null;
  rebalance: "none" | "monthly" | "quarterly" | "daily";
  alignment: "intersection" | "union";
  calendar_reconciliation?: CalendarReconciliationMode;
  starting_capital: number;
  label?: string;
}

export interface PortfolioResultPayload {
  metadata: {
    weighting: string;
    rebalance: string;
    alignment: string;
    calendar_reconciliation?: CalendarReconciliationMode;
    reconciliation_policy?: string;
    closed_day_policy?: string;
    mixed_calendar_detected?: boolean;
    annualization_factor?: number;
    annualization_basis?: string;
    effective_interval?: string;
    sleeve_intervals?: Record<string, string>;
    sleeve_calendars?: Record<string, string>;
    aligned_points?: number;
    unit_label?: string;
    starting_capital: number;
    start_date: string;
    end_date: string;
    simulated_days: number;
    simulated_bars?: number;
    n_sleeves: number;
    runtime_ms: number;
  };
  metrics: {
    total_return: number;
    annualized_return?: number | null;
    sharpe_ratio: number;
    max_drawdown: number;
    annualized_vol: number;
    diversification_ratio: number;
    avg_pairwise_corr: number;
    dd_reduction: number;
    final_equity: number;
  };
  correlation: {
    labels: string[];
    matrix: number[][];
  };
  sleeves: Array<{
    run_id: string;
    label: string;
    ticker: string;
    strategy_label: string;
    interval?: string;
    calendar_id?: string;
    weight: number;
    total_return: number;
    sharpe_ratio: number;
    max_drawdown: number;
    annualized_vol: number;
    risk_contribution_pct: number;
  }>;
  series: Array<{
    date: string;
    timestamp?: number;
    exchange_date?: string;
    portfolio_equity: number;
    portfolio_return_pct: number;
    portfolio_drawdown: number;
    sleeves: Record<string, number>;
  }>;
}

// --- Unified Background Job Queue Types ---

export type JobKind = "backtest" | "sweep" | "wfa" | "monte_carlo" | "friction" | "portfolio";
export type JobStatus = "queued" | "running" | "completed" | "failed" | "cancelled";

export interface JobSummary {
  job_id: string;
  run_id: string;
  kind: JobKind;
  label: string;
  status: JobStatus;
  created_at: number;
  started_at: number | null;
  finished_at: number | null;
  progress_pct: number;
  message: string;
  error: string | null;
}

export interface JobDetail extends JobSummary {
  config?: Record<string, unknown>;
  result?: unknown;
}

// Paper sessions use the flat REST detail and shared WS/SSE update contract.
export interface PaperSessionRequest extends Omit<BacktestConfig, "execution_mode"> {
  canonical_symbol: string;
  label: string;
  auto_resume: boolean;
  max_quote_age_secs: number;
  execution_mode: "confirmed_close_live_quote";
}

export type PaperAction = "pause" | "resume" | "flatten" | "stop" | "flatten-and-stop";

export interface PaperFill {
  fill_id: string;
  chart_ts?: number;
  bar_ts: number;
  decision_ts: number;
  fill_ts: number;
  side: "BUY" | "SELL" | "FLATTEN";
  qty: number;
  signal_bar_close: number;
  quote_price: number;
  bid?: number | null;
  ask?: number | null;
  fill_price: number;
  commission_fee: number;
  slippage_cost: number;
  realized_pnl?: number | null;
  cash_after: number;
  position_after: number;
  quote_age_secs?: number | null;
  reason?: string | null;
}

export interface PaperEquityPoint {
  ts: number;
  date_iso: string;
  equity: number;
  cash: number;
  position_qty: number;
  mark_price: number;
  drawdown: number;
  ml_prob?: number | null;
  signal?: number | null;
}

export interface PaperSession {
  session_id: string;
  label: string;
  status: string;
  canonical_symbol: string;
  interval: string;
  strategy: string;
  session_type: string;
  adjustment: string;
  effective_adjustment: string;
  live_transport: string;
  execution_mode: "confirmed_close_live_quote";
  auto_resume: boolean | number;
  starting_capital: number;
  cash: number;
  position_qty: number;
  avg_entry_price?: number | null;
  realized_pnl: number;
  total_fees: number;
  last_processed_bar_ts?: number | null;
  last_signal: number;
  last_ml_prob?: number | null;
  last_quote_price?: number | null;
  last_quote_ts?: number | null;
  pending_flatten?: boolean | number;
  equity?: number;
  unrealized_pnl?: number;
  error_message?: string | null;
  created_at: number;
  updated_at: number;
  data_provenance?: DataProvenance | null;
  feed_delay_sec?: number | null;
  pit_disclosures?: string[];
}

export interface PaperSessionDetail extends PaperSession {
  recent?: boolean;
  fills: PaperFill[];
  equity_points: PaperEquityPoint[];
  events: Array<{event_id: number; ts: number; event_type: string; detail_json?: string | null}>;
  bars: Array<{timestamp: number; open: number; high: number; low: number; close: number; volume?: number | null}>;
}

export interface PaperUpdateEvent {
  type: "paper_update";
  session_id: string;
  session: PaperSessionDetail;
}
