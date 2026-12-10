export type ThemeMode = "dark" | "light";
export type AppMode = "backtest" | "sweep" | "history";

export interface DatasetInfo {
  id: string;
  ticker: string;
  name: string;
  filename: string | null;
  format: string;
  cached: boolean;
  source: "local" | "yfinance";
  rows: number | null;
  start_date: string | null;
  end_date: string | null;
}

export interface StrategyParamOption {
  value: string;
  label: string;
}

export interface StrategyParamSchema {
  name: string;
  label: string;
  type: "integer" | "number" | "select" | "boolean";
  default: number | string | boolean;
  min?: number;
  max?: number;
  step?: number;
  options?: StrategyParamOption[];
  group: string;
  visible_when?: Record<string, string[]>;
}

export interface StrategySchema {
  id: "MACrossover" | "RSIMeanReversion" | "MLHybridStrategy";
  name: string;
  category: string;
  description: string;
  params: StrategyParamSchema[];
}

export interface BacktestConfig {
  dataset_id: string;
  strategy: "MACrossover" | "RSIMeanReversion" | "MLHybridStrategy";
  start_date: string | null;
  end_date: string | null;
  starting_capital: number;
  commission_pct: number;
  slippage_bps: number;
  params: Record<string, number | string | boolean>;
  save_to_history?: boolean;
  run_label?: string | null;
}

export interface BacktestMetrics {
  total_return: number;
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
  exit_date: string;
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
  holding_days: number;
  status: string;
}

export interface BacktestMetadata {
  dataset_id: string;
  ticker: string;
  strategy: string;
  strategy_label: string;
  requested_start_date: string;
  requested_end_date: string;
  effective_start_date: string;
  effective_end_date: string;
  simulated_days: number;
  starting_capital: number;
  commission_pct: number;
  slippage_bps: number;
  params: Record<string, number | string | boolean | null>;
  runtime_ms: number;
}

export interface HpoTrialRow {
  trial_id: number;
  is_best: boolean;
  hidden_dim: number;
  learning_rate: number;
  dropout: number;
  num_layers: number;
  filters: number | null;
  seq_len: number | null;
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
  budget: string;
  n_trials: number;
  metric: string;
  best_trial_id: number;
  best_score: number;
  best_params: Record<string, number | null>;
  trials: HpoTrialRow[];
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

export interface MlDiagnostics {
  model_type: string;
  model_label: string;
  feature_set: string;
  feature_count: number;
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
  hpo?: HpoDiagnostics | null;
  cross_validation?: CvDiagnostics | null;
}

export interface BacktestResultPayload {
  metrics: BacktestMetrics;
  equity_curve: EquityPoint[];
  trades: TradeRecord[];
  metadata: BacktestMetadata;
  ml_diagnostics: MlDiagnostics | null;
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
  strategy: "MACrossover" | "RSIMeanReversion" | "MLHybridStrategy";
  default_x: string;
  default_y: string;
  axes: SweepAxisOption[];
}

export interface SweepRequest {
  dataset_id: string;
  strategy: "MACrossover" | "RSIMeanReversion" | "MLHybridStrategy";
  start_date: string | null;
  end_date: string | null;
  starting_capital: number;
  commission_pct: number;
  slippage_bps: number;
  params: Record<string, number | string | boolean>;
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
    dataset_id: string;
    ticker: string;
    strategy: string;
    start_date: string;
    end_date: string;
    simulated_days: number;
    total_cells: number;
    valid_cells: number;
    runtime_ms: number;
    base_params: Record<string, number | string | boolean>;
  };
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
