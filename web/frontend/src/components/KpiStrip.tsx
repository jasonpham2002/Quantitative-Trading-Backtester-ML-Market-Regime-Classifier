import type { BacktestMetrics } from "../types/backtest";

interface KpiStripProps {
  metrics: BacktestMetrics | null;
}

function formatPct(value: number, signed = true): string {
  const pct = value * 100;
  const sign = signed && pct > 0 ? "+" : "";
  return `${sign}${pct.toFixed(2)}%`;
}

function formatUsdCompact(value: number): string {
  return new Intl.NumberFormat("en-US", {
    style: "currency",
    currency: "USD",
    maximumFractionDigits: 0,
  }).format(value);
}

export function KpiStrip({ metrics }: KpiStripProps) {
  if (!metrics) {
    return (
      <section className="kpi-strip" aria-label="Performance KPIs">
        {[
          "Total return",
          "Sharpe ratio",
          "Max drawdown",
          "Win rate",
          "Profit factor",
          "Total trades",
        ].map((label) => (
          <div key={label} className="kpi-card">
            <div className="kpi-card__label">{label}</div>
            <div className="kpi-card__value">—</div>
            <div className="kpi-card__sub">Awaiting run</div>
          </div>
        ))}
      </section>
    );
  }

  const returnClass =
    metrics.total_return > 0
      ? "kpi-card__value--pos"
      : metrics.total_return < 0
      ? "kpi-card__value--neg"
      : "";

  const sharpeClass =
    metrics.sharpe_ratio >= 1.0
      ? "kpi-card__value--pos"
      : metrics.sharpe_ratio < 0
      ? "kpi-card__value--neg"
      : "";

  const pfDisplay = metrics.profit_factor_infinite
    ? "∞"
    : metrics.profit_factor !== null
    ? metrics.profit_factor.toFixed(2)
    : "0.00";

  const pfClass =
    metrics.profit_factor_infinite || (metrics.profit_factor !== null && metrics.profit_factor >= 1.2)
      ? "kpi-card__value--pos"
      : metrics.profit_factor !== null && metrics.profit_factor < 1.0 && metrics.total_trades > 0
      ? "kpi-card__value--neg"
      : "";

  return (
    <section className="kpi-strip" aria-label="Performance KPIs">
      <div className="kpi-card">
        <div className="kpi-card__label">Total return</div>
        <div className={`kpi-card__value ${returnClass}`}>{formatPct(metrics.total_return)}</div>
        <div
          className="kpi-card__sub mono"
          title={`${formatUsdCompact(metrics.final_equity)} · B&H ${formatPct(metrics.benchmark_return)}`}
        >
          {formatUsdCompact(metrics.final_equity)} · B&amp;H {(metrics.benchmark_return * 100).toFixed(1)}%
        </div>
      </div>

      <div className="kpi-card">
        <div className="kpi-card__label">Sharpe ratio</div>
        <div className={`kpi-card__value ${sharpeClass}`}>{metrics.sharpe_ratio.toFixed(2)}</div>
        <div className="kpi-card__sub mono">
          B&amp;H Sharpe {metrics.benchmark_sharpe.toFixed(2)}
        </div>
      </div>

      <div className="kpi-card">
        <div className="kpi-card__label">Max drawdown</div>
        <div className="kpi-card__value kpi-card__value--neg">
          {formatPct(metrics.max_drawdown, false)}
        </div>
        <div className="kpi-card__sub mono">
          B&amp;H {formatPct(metrics.benchmark_max_drawdown, false)}
        </div>
      </div>

      <div className="kpi-card">
        <div className="kpi-card__label">Win rate</div>
        <div
          className={`kpi-card__value ${
            metrics.total_trades === 0
              ? ""
              : metrics.win_rate >= 0.5
              ? "kpi-card__value--pos"
              : "kpi-card__value--neg"
          }`}
        >
          {(metrics.win_rate * 100).toFixed(1)}%
        </div>
        <div className="kpi-card__sub mono">
          {metrics.winning_trades}W / {metrics.losing_trades}L
        </div>
      </div>

      <div className="kpi-card">
        <div className="kpi-card__label">Profit factor</div>
        <div className={`kpi-card__value ${pfClass}`}>{pfDisplay}</div>
        <div className="kpi-card__sub mono">Fees {formatUsdCompact(metrics.total_fees)}</div>
      </div>

      <div className="kpi-card">
        <div className="kpi-card__label">Total trades</div>
        <div className="kpi-card__value">{metrics.total_trades}</div>
        <div className="kpi-card__sub mono">
          {metrics.closed_trades} closed
          {metrics.open_positions > 0 ? ` · ${metrics.open_positions} open` : ""}
        </div>
      </div>
    </section>
  );
}
