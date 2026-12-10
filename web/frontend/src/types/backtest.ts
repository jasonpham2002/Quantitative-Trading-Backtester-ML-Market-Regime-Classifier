export type ThemeMode = "dark" | "light";

export interface DatasetInfo {
  id: string;
  ticker: string;
  name: string;
  filename: string;
  format: string;
  rows: number;
  start_date: string;
  end_date: string;
}

export interface StrategyParamOption {
  value: string;
  label: string;
}

export interface StrategyParamSchema {
  name: string;
  label: string;
  type: "integer" | "number" | "select";
  default: number | string;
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
  params: Record<string, number | string>;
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
  close: number;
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
  params: Record<string, number | string | null>;
  runtime_ms: number;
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
