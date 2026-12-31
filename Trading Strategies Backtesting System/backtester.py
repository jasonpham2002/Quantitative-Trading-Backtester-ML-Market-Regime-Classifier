import math
from market_calendar import annualize_return, get_annualization_factor
import pandas as pd
import numpy as np
from strategy import Strategy, MACrossover, RSIMeanReversion, MLHybridStrategy
import matplotlib.pyplot as plt

VALID_EXECUTION_MODES = ("same_bar_close_legacy", "next_bar_open")


def compute_affordable_buy(cash, price, commission, qty_step, min_order_notional):
    """Size against the actual notional plus fee and return nonnegative cash."""
    steps = math.floor((cash / (price * (1 + commission))) / qty_step)
    # Division can straddle an exact lot; check adjacent lots using the deducted cost.
    for lots in (steps + 1, steps, steps - 1):
        qty = lots if qty_step == 1 else lots * qty_step
        if qty <= 0:
            continue
        notional = qty * price
        fee = notional * commission
        cost = notional + fee
        remaining = cash - cost
        tolerance = 4 * math.ulp(max(cash, cost))
        meets_minimum = notional >= min_order_notional - 4 * math.ulp(min_order_notional)
        if math.isfinite(cost) and remaining >= -tolerance and meets_minimum:
            return qty, fee, cost, max(0.0, remaining)
    return 0, 0.0, 0.0, cash


class Backtest:
    """
    BacktestingEngine simulating bar-by-bar trading execution, portfolio cash tracking,
    transaction logging, risk-adjusted performance metric calculations, and visualizations.
    """
    def __init__(
        self,
        asset_data,
        strategy,
        starting_cash=100000,
        commission=0.0,
        slippage=0.0,
        *,
        annualization_factor: float | None = None,
        annualization_basis: str | None = None,
        execution_mode: str = "same_bar_close_legacy",
        fractional_qty_allowed: bool = False,
        qty_step: float = 1.0,
        min_order_notional: float = 0.0,
        fallback_half_spread_bps: float = 0.0,
    ):
        if execution_mode not in VALID_EXECUTION_MODES:
            raise ValueError(
                f"Unsupported execution_mode {execution_mode!r}; allowed: {list(VALID_EXECUTION_MODES)}"
            )
        if annualization_factor is None:
            annualization_factor, annualization_basis = get_annualization_factor(
                getattr(strategy, "calendar_id", None), getattr(strategy, "bar_interval", "1D"),
                getattr(strategy, "session_type", "regular"),
            )
        ann = float(annualization_factor)
        if not math.isfinite(ann) or ann <= 0:
            raise ValueError(f"annualization_factor must be finite and > 0 (got {annualization_factor!r})")
        q_step = float(qty_step)
        if not math.isfinite(q_step) or q_step <= 0:
            raise ValueError(f"qty_step must be finite and > 0 (got {qty_step!r})")
        if not fractional_qty_allowed and not q_step.is_integer():
            raise ValueError("qty_step must be a whole number when fractional_qty_allowed is false")
        min_notional = float(min_order_notional)
        if not math.isfinite(min_notional) or min_notional < 0:
            raise ValueError(f"min_order_notional must be finite and >= 0 (got {min_order_notional!r})")
        half_spread = float(fallback_half_spread_bps) / 10_000.0
        if not math.isfinite(half_spread) or half_spread < 0:
            raise ValueError(f"fallback_half_spread_bps must be finite and >= 0 (got {fallback_half_spread_bps!r})")

        self.current_cash = starting_cash
        self.starting_cash = starting_cash
        self.commission = float(commission)
        self.slippage = float(slippage)
        if not math.isfinite(float(starting_cash)) or starting_cash < 0:
            raise ValueError("starting_cash must be finite and >= 0")
        if not math.isfinite(self.commission) or self.commission < 0:
            raise ValueError("commission must be finite and >= 0")
        if not math.isfinite(self.slippage) or self.slippage < 0:
            raise ValueError("slippage must be finite and >= 0")
        effective_spread = half_spread if execution_mode == "next_bar_open" else 0.0
        if self.slippage + effective_spread >= 1:
            raise ValueError("slippage plus applied half-spread must be less than 100%")
        self.annualization_factor = ann
        self.annualization_basis = annualization_basis or f"nominal {ann:g} bars/yr"
        self.execution_mode = execution_mode
        self.fractional_qty_allowed = bool(fractional_qty_allowed)
        self.qty_step = q_step
        self.min_order_notional = min_notional
        self.fallback_half_spread = half_spread
        self.fallback_half_spread_bps = float(fallback_half_spread_bps)
        self.pending_unfilled_final_signal = None

        self.trade_history = {}
        self.cur_own_stocks = 0
        self.money_invested = 0
        self.strat = strategy
        ticker = getattr(strategy, 'ticker', None)
        self.data = Strategy._extract_single_ticker(asset_data, ticker=ticker)
        self.tot_net_worth = {}
        self.trade_profits = []
        self.trades_list = []
        self.total_fees = 0.0

    @staticmethod
    def _compute_holding_durations(entry_date, exit_date, entry_idx, exit_idx):
        """Computes holding_bars (int), holding_hours (float), and holding_days (int)."""
        holding_bars = int(max(exit_idx - entry_idx, 0))
        try:
            e_ts = pd.Timestamp(entry_date)
            x_ts = pd.Timestamp(exit_date)
            if (e_ts.tzinfo is None) != (x_ts.tzinfo is None):
                e_ts = e_ts.tz_localize("UTC") if e_ts.tzinfo is None else e_ts.tz_convert("UTC")
                x_ts = x_ts.tz_localize("UTC") if x_ts.tzinfo is None else x_ts.tz_convert("UTC")
            delta = x_ts - e_ts
            secs = max(delta.total_seconds(), 0.0)
            holding_days = int(max(delta.days, 0))
            holding_hours = round(secs / 3600.0, 4)
        except Exception:
            holding_days = holding_bars
            holding_hours = round(float(holding_bars) * 24.0, 4)
        return holding_bars, holding_hours, holding_days

    @staticmethod
    def _compute_holding_days(entry_date, exit_date, entry_idx, exit_idx):
        """Computes calendar holding days for datetime indices, falling back to bar count."""
        _, _, h_days = Backtest._compute_holding_durations(entry_date, exit_date, entry_idx, exit_idx)
        return h_days

    def _compute_buy_qty(self, unit_cost: float) -> float | int:
        if unit_cost <= 0 or self.current_cash <= 0:
            return 0
        raw_max = self.current_cash / unit_cost
        if not self.fractional_qty_allowed:
            if self.qty_step == 1.0:
                return int(self.current_cash // unit_cost)
            steps = math.floor(raw_max / self.qty_step)
            qty = float(steps * self.qty_step)
            return qty
        steps = math.floor(raw_max / self.qty_step)
        qty = steps * self.qty_step
        if qty * unit_cost > self.current_cash:
            qty = max(0.0, (steps - 1) * self.qty_step)
        return qty

    def _compute_elapsed_years(self) -> float | None:
        if not isinstance(self.tot_net_worth, pd.Series) or len(self.tot_net_worth) < 2:
            return None
        try:
            s_ts = pd.Timestamp(self.tot_net_worth.index[0])
            e_ts = pd.Timestamp(self.tot_net_worth.index[-1])
            if (s_ts.tzinfo is None) != (e_ts.tzinfo is None):
                s_ts = s_ts.tz_localize("UTC") if s_ts.tzinfo is None else s_ts.tz_convert("UTC")
                e_ts = e_ts.tz_localize("UTC") if e_ts.tzinfo is None else e_ts.tz_convert("UTC")
            secs = (e_ts - s_ts).total_seconds()
            if secs <= 0:
                return None
            return secs / (365.25 * 86400.0)
        except Exception:
            return None

    def run(self):
        """Executes simulation bar-by-bar across the historical price series."""
        self.current_cash = self.starting_cash
        self.trade_history = {}
        self.cur_own_stocks = 0
        self.money_invested = 0
        self.tot_net_worth = {}
        self.trade_profits = []
        self.trades_list = []
        self.total_fees = 0.0
        self.pending_unfilled_final_signal = None
        open_trade = None
        trade_counter = 0

        self.strat.generate_signal()
        self.strat.execute_trade()
        self.strat.calculate_return()

        if self.data is not self.strat.data:
            for col in self.strat.data.columns:
                self.data[col] = self.strat.data[col]

        if self.execution_mode == "next_bar_open":
            if "Open" not in self.data.columns:
                raise ValueError("execution_mode='next_bar_open' requires an 'Open' price column.")
            open_vals = pd.to_numeric(self.data["Open"], errors="coerce").to_numpy(dtype=float)
            if len(open_vals) > 0 and (not np.all(np.isfinite(open_vals)) or np.any(open_vals <= 0)):
                raise ValueError("execution_mode='next_bar_open' requires finite positive Open prices on every bar.")

        close_vals = pd.to_numeric(self.data["Close"], errors="coerce").to_numpy(dtype=float)
        if not np.all(np.isfinite(close_vals)) or np.any(close_vals <= 0):
            raise ValueError("Backtest requires finite positive Close prices on every bar.")

        applied_spread = self.fallback_half_spread if self.execution_mode == "next_bar_open" else 0.0
        zero_cost = (
            self.commission == 0.0
            and self.slippage == 0.0
            and applied_spread == 0.0
            and not self.fractional_qty_allowed
            and self.qty_step == 1.0
            and self.min_order_notional == 0.0
        )
        eff_slip = self.slippage + applied_spread

        pending_pos = 0
        pending_signal_meta = None
        n_bars = len(self.data)

        for bar_idx, (index, row) in enumerate(self.data.iterrows()):
            pos = int(row.get('position', 0) or 0)
            close_price = float(row['Close'])

            if self.execution_mode == "next_bar_open":
                exec_pos = pending_pos
                fill_base = float(row['Open'])
                pending_pos = pos
                if pos != 0:
                    pending_signal_meta = {
                        "bar_index": int(bar_idx),
                        "date": index.isoformat() if hasattr(index, "isoformat") else str(index),
                        "position": int(pos),
                        "signal": int(row.get("signal", 0) or 0),
                    }
            else:
                exec_pos = pos
                fill_base = close_price

            # Buy signal (entry or flip from flat)
            if exec_pos == 1 and self.cur_own_stocks == 0:
                buy_price = fill_base if zero_cost else fill_base * (1.0 + eff_slip)
                if self.execution_mode == "next_bar_open":
                    new_shares, entry_fee, cost, remaining_cash = compute_affordable_buy(
                        self.current_cash, buy_price, self.commission, self.qty_step, self.min_order_notional
                    )
                elif zero_cost:
                    can_afford = self.current_cash >= fill_base
                    new_shares = int(self.current_cash // fill_base) if can_afford else 0
                    entry_fee = 0.0
                    cost = new_shares * fill_base
                else:
                    unit_cost = buy_price * (1.0 + self.commission)
                    new_shares = self._compute_buy_qty(unit_cost)
                    entry_notional = new_shares * buy_price
                    if entry_notional < self.min_order_notional:
                        new_shares = 0
                        entry_notional = 0.0
                    entry_fee = entry_notional * self.commission
                    cost = entry_notional + entry_fee

                if new_shares > 0:
                    self.cur_own_stocks += new_shares
                    self.current_cash = remaining_cash if self.execution_mode == "next_bar_open" else self.current_cash - cost
                    self.money_invested = cost
                    self.total_fees += entry_fee
                    open_trade = {
                        "entry_date": index,
                        "entry_idx": bar_idx,
                        "entry_price": float(buy_price),
                        "entry_fee": float(entry_fee),
                        "shares": float(new_shares) if self.fractional_qty_allowed or self.qty_step != 1.0 else int(new_shares),
                    }
                    self.trade_history[index] = {
                        "Action": "Buy",
                        "Shares": open_trade["shares"],
                        "Price": float(buy_price),
                        "Fees": float(entry_fee),
                        "Money spent": float(cost)
                    }

            # Sell signal (exit to cash)
            elif exec_pos == -1 and self.cur_own_stocks > 0:
                sell_price = fill_base if zero_cost else fill_base * (1.0 - eff_slip)
                if zero_cost:
                    proceeds = self.cur_own_stocks * fill_base
                    exit_fee = 0.0
                    net_proceeds = proceeds
                else:
                    proceeds = self.cur_own_stocks * sell_price
                    exit_fee = proceeds * self.commission
                    net_proceeds = proceeds - exit_fee

                profit = net_proceeds - self.money_invested
                self.current_cash += net_proceeds
                self.total_fees += exit_fee
                self.trade_profits.append(profit)
                self.trade_history[index] = {
                    "Action": "Sell",
                    "Shares": self.cur_own_stocks,
                    "Price": float(sell_price),
                    "Fees": float(exit_fee),
                    "Money gained": float(net_proceeds),
                    "Profit": float(profit)
                }

                if open_trade is not None:
                    trade_counter += 1
                    total_trade_fees = open_trade["entry_fee"] + float(exit_fee)
                    gross_pnl = (float(sell_price) - open_trade["entry_price"]) * open_trade["shares"]
                    ret_pct = (profit / self.money_invested) if self.money_invested > 0 else 0.0
                    h_bars, h_hours, h_days = self._compute_holding_durations(
                        open_trade["entry_date"], index, open_trade["entry_idx"], bar_idx
                    )
                    self.trades_list.append({
                        "trade_id": trade_counter,
                        "entry_date": open_trade["entry_date"],
                        "exit_date": index,
                        "side": "Long",
                        "entry_price": open_trade["entry_price"],
                        "exit_price": float(sell_price),
                        "shares": open_trade["shares"],
                        "entry_fee": open_trade["entry_fee"],
                        "exit_fee": float(exit_fee),
                        "fees": float(total_trade_fees),
                        "gross_pnl": float(gross_pnl),
                        "net_pnl": float(profit),
                        "return_pct": float(ret_pct),
                        "holding_bars": h_bars,
                        "holding_hours": h_hours,
                        "holding_days": h_days,
                        "status": "Closed",
                    })
                    open_trade = None

                self.cur_own_stocks = 0
                self.money_invested = 0

            # Calculate total mark-to-market net worth each bar at Close
            self.tot_net_worth[index] = self.cur_own_stocks * close_price + self.current_cash

        if self.execution_mode == "next_bar_open" and pending_pos != 0 and n_bars > 0:
            self.pending_unfilled_final_signal = pending_signal_meta

        # If a position remains open at the end of the simulation, record its mark-to-market profit
        if self.cur_own_stocks > 0 and len(self.data) > 0:
            final_close = float(self.data['Close'].iloc[-1])
            unrealized_profit = (self.cur_own_stocks * final_close) - self.money_invested
            self.trade_profits.append(unrealized_profit)
            if open_trade is not None:
                trade_counter += 1
                final_idx = self.data.index[-1]
                gross_pnl = (final_close - open_trade["entry_price"]) * open_trade["shares"]
                ret_pct = (unrealized_profit / self.money_invested) if self.money_invested > 0 else 0.0
                h_bars, h_hours, h_days = self._compute_holding_durations(
                    open_trade["entry_date"], final_idx, open_trade["entry_idx"], len(self.data) - 1
                )
                self.trades_list.append({
                    "trade_id": trade_counter,
                    "entry_date": open_trade["entry_date"],
                    "exit_date": final_idx,
                    "side": "Long",
                    "entry_price": open_trade["entry_price"],
                    "exit_price": final_close,
                    "shares": open_trade["shares"],
                    "entry_fee": open_trade["entry_fee"],
                    "exit_fee": 0.0,
                    "fees": open_trade["entry_fee"],
                    "gross_pnl": float(gross_pnl),
                    "net_pnl": float(unrealized_profit),
                    "return_pct": float(ret_pct),
                    "holding_bars": h_bars,
                    "holding_hours": h_hours,
                    "holding_days": h_days,
                    "status": "Open (MTM)",
                })

        # Maintain proper DatetimeIndex
        self.tot_net_worth = pd.Series(self.tot_net_worth)

    def get_trades_dataframe(self):
        """Returns a structured DataFrame of round-trip and open MTM trades."""
        columns = [
            "trade_id", "entry_date", "exit_date", "side",
            "entry_price", "exit_price", "shares",
            "entry_fee", "exit_fee", "fees",
            "gross_pnl", "net_pnl", "return_pct",
            "holding_bars", "holding_hours", "holding_days", "status"
        ]
        if not self.trades_list:
            return pd.DataFrame(columns=columns)
        return pd.DataFrame(self.trades_list, columns=columns)

    def get_equity_dataframe(self):
        """Returns daily equity, benchmark equity, drawdowns, OHLCV prices, and signals."""
        if not isinstance(self.tot_net_worth, pd.Series) or self.tot_net_worth.empty:
            return pd.DataFrame(columns=[
                "equity", "benchmark_equity", "drawdown", "benchmark_drawdown",
                "open", "high", "low", "close", "volume", "signal", "position"
            ])

        equity = self.tot_net_worth.astype(float)
        running_max = equity.cummax()
        drawdown = (equity - running_max) / running_max.replace(0, np.nan)
        drawdown = drawdown.fillna(0.0)

        close = self.data["Close"].reindex(equity.index).astype(float)
        open_p = self.data["Open"].reindex(equity.index).astype(float) if "Open" in self.data else close.copy()
        high_p = self.data["High"].reindex(equity.index).astype(float) if "High" in self.data else close.copy()
        low_p = self.data["Low"].reindex(equity.index).astype(float) if "Low" in self.data else close.copy()
        volume = self.data["Volume"].reindex(equity.index).fillna(0.0).astype(float) if "Volume" in self.data else pd.Series(0.0, index=equity.index)

        # Clamp OHLC bounds so candlesticks never invert on synthetic/partial datasets
        high_p = np.maximum(high_p, np.maximum(open_p, close))
        low_p = np.minimum(low_p, np.minimum(open_p, close))

        if len(close) > 0 and close.iloc[0] > 0:
            benchmark_equity = float(self.starting_cash) * (close / float(close.iloc[0]))
        else:
            benchmark_equity = pd.Series(float(self.starting_cash), index=equity.index)

        bench_max = benchmark_equity.cummax()
        benchmark_drawdown = (benchmark_equity - bench_max) / bench_max.replace(0, np.nan)
        benchmark_drawdown = benchmark_drawdown.fillna(0.0)

        signal = self.data["signal"].reindex(equity.index).fillna(0).astype(int) if "signal" in self.data else pd.Series(0, index=equity.index)
        position = self.data["position"].reindex(equity.index).fillna(0).astype(int) if "position" in self.data else pd.Series(0, index=equity.index)

        return pd.DataFrame({
            "equity": equity,
            "benchmark_equity": benchmark_equity,
            "drawdown": drawdown,
            "benchmark_drawdown": benchmark_drawdown,
            "open": open_p,
            "high": high_p,
            "low": low_p,
            "close": close,
            "volume": volume,
            "signal": signal,
            "position": position,
        }, index=equity.index)

    def cal_metrics(self):
        """
        Calculates core portfolio performance metrics:
        - Total Return (%)
        - Sharpe Ratio (annualized using the session and interval factor)
        - Max Drawdown (%)
        - Win Rate (%)
        - Profit Factor
        - Buy & Hold Baseline Return (%)
        """
        profits = pd.Series(self.trade_profits) if len(self.trade_profits) > 0 else pd.Series([0])

        # Total return
        tot_returns = (self.tot_net_worth.iloc[-1] - self.starting_cash) / self.starting_cash if self.starting_cash else 0.0

        # Sharpe ratio (annualized via nominal bar frequency)
        bar_returns = self.tot_net_worth.pct_change().dropna()
        if bar_returns.std() > 0:
            sharpe_ratio = np.sqrt(self.annualization_factor) * (bar_returns.mean() / bar_returns.std())
        else:
            sharpe_ratio = 0.0

        # Annualized return (elapsed calendar years for contiguous series)
        elapsed_years = self._compute_elapsed_years()
        if elapsed_years is not None and elapsed_years > 0 and (1.0 + tot_returns) > 0:
            annualized_return = annualize_return(tot_returns, 1.0 / elapsed_years)
        elif len(bar_returns) > 0 and (1.0 + tot_returns) > 0:
            annualized_return = annualize_return(tot_returns, self.annualization_factor / len(bar_returns))
        else:
            annualized_return = 0.0

        # Max drawdown
        running_max = self.tot_net_worth.cummax()
        drawdown = (self.tot_net_worth - running_max) / running_max
        max_drawdown = drawdown.min() if self.starting_cash else 0.0

        # Win rate
        num_win = (profits > 0).sum()
        tot_trades = len(self.trade_profits)
        win_rate = (num_win / tot_trades) if tot_trades > 0 else 0.0

        # Profit factor
        tot_win = profits[profits > 0].sum()
        tot_lose = abs(profits[profits < 0].sum())
        if tot_lose > 0:
            profit_factor = tot_win / tot_lose
        elif tot_win > 0:
            profit_factor = np.inf
        else:
            profit_factor = 0.0

        # Buy & Hold baseline
        buy_hold = (self.data['Close'].iloc[-1] - self.data['Close'].iloc[0]) / self.data['Close'].iloc[0]

        return {
            "Total returns": tot_returns,
            "Annualized return": annualized_return,
            "Sharpe Ratio": sharpe_ratio,
            "Max drawdown": max_drawdown,
            "Win rate": win_rate,
            "Profit factor": profit_factor,
            "Baseline score (buy-hold)": buy_hold
        }

    def plot_result(self, strategy_name="Strategy"):
        """Plots equity curve and price chart with active signal shading."""
        fig, axes = plt.subplots(2, 1, figsize=(12, 10), sharex=True)

        # 1. Equity Curve
        axes[0].plot(self.tot_net_worth.index, self.tot_net_worth.values, label=f"{strategy_name} Net Worth", color="blue", linewidth=1.5)
        axes[0].axhline(self.starting_cash, color="gray", linestyle="--", alpha=0.7, label="Initial Capital")
        axes[0].set_title(f"{strategy_name} - Equity Curve", fontsize=14, fontweight="bold")
        axes[0].set_ylabel("Portfolio Value ($)")
        axes[0].legend(loc="upper left")
        axes[0].grid(True, alpha=0.3)

        # 2. Price Chart with Trade Signals
        axes[1].plot(self.data.index, self.data['Close'].values, label="Asset Close Price", color="black", linewidth=1.2)
        axes[1].fill_between(
            self.data.index,
            self.data['Close'].min(),
            self.data['Close'].max(),
            where=(self.data['signal'] == 1),
            facecolor='green',
            alpha=0.25,
            label="In Trade (Long)"
        )
        axes[1].set_title("Asset Price with Strategy Positions", fontsize=14, fontweight="bold")
        axes[1].set_ylabel("Price ($)")
        axes[1].set_xlabel("Date")
        axes[1].legend(loc="upper left")
        axes[1].grid(True, alpha=0.3)

        plt.tight_layout()
        plt.show()

    def plot_drawdown(self, strategy_name="Strategy"):
        """Plots drawdown severity curve over time."""
        running_max = self.tot_net_worth.cummax()
        drawdown = (self.tot_net_worth - running_max) / running_max

        plt.figure(figsize=(12, 4))
        plt.plot(drawdown.index, drawdown * 100, label="Drawdown", color="crimson", linewidth=1.2)
        plt.fill_between(drawdown.index, drawdown * 100, 0, facecolor="crimson", alpha=0.3)
        plt.title(f"{strategy_name} - Drawdown Severity Curve", fontsize=14, fontweight="bold")
        plt.ylabel("Drawdown (%)")
        plt.xlabel("Date")
        plt.grid(True, alpha=0.3)
        plt.legend(loc="lower left")
        plt.tight_layout()
        plt.show()
