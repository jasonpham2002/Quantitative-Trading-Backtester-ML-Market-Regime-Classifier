import pandas as pd
import numpy as np
from strategy import Strategy, MACrossover, RSIMeanReversion, MLHybridStrategy
import matplotlib.pyplot as plt

class Backtest:
    """
    BacktestingEngine simulating daily trading execution, portfolio cash tracking,
    transaction logging, risk-adjusted performance metric calculations, and visualizations.
    """
    def __init__(self, asset_data, strategy, starting_cash=100000, commission=0.0, slippage=0.0):
        self.current_cash = starting_cash
        self.starting_cash = starting_cash
        self.commission = float(commission)
        self.slippage = float(slippage)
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
    def _compute_holding_days(entry_date, exit_date, entry_idx, exit_idx):
        """Computes calendar holding days for datetime indices, falling back to bar count."""
        try:
            delta = pd.Timestamp(exit_date) - pd.Timestamp(entry_date)
            return int(max(delta.days, 0))
        except Exception:
            return int(max(exit_idx - entry_idx, 0))

    def run(self):
        """Executes simulation day-by-day across the historical price series."""
        self.current_cash = self.starting_cash
        self.trade_history = {}
        self.cur_own_stocks = 0
        self.money_invested = 0
        self.tot_net_worth = {}
        self.trade_profits = []
        self.trades_list = []
        self.total_fees = 0.0
        open_trade = None
        trade_counter = 0

        self.strat.generate_signal()
        self.strat.execute_trade()
        self.strat.calculate_return()

        if self.data is not self.strat.data:
            for col in self.strat.data.columns:
                self.data[col] = self.strat.data[col]

        zero_cost = (self.commission == 0.0 and self.slippage == 0.0)

        for bar_idx, (index, row) in enumerate(self.data.iterrows()):
            pos = row.get('position', 0)
            close_price = float(row['Close'])

            # Buy signal (entry or flip from flat)
            if pos == 1 and self.cur_own_stocks == 0:
                buy_price = close_price if zero_cost else close_price * (1.0 + self.slippage)
                if zero_cost:
                    can_afford = self.current_cash >= close_price
                    new_shares = int(self.current_cash // close_price) if can_afford else 0
                    entry_fee = 0.0
                    cost = new_shares * close_price
                else:
                    unit_cost = buy_price * (1.0 + self.commission)
                    new_shares = int(self.current_cash // unit_cost) if unit_cost > 0 else 0
                    entry_notional = new_shares * buy_price
                    entry_fee = entry_notional * self.commission
                    cost = entry_notional + entry_fee

                if new_shares > 0:
                    self.cur_own_stocks += new_shares
                    self.current_cash -= cost
                    self.money_invested = cost
                    self.total_fees += entry_fee
                    open_trade = {
                        "entry_date": index,
                        "entry_idx": bar_idx,
                        "entry_price": float(buy_price),
                        "entry_fee": float(entry_fee),
                        "shares": int(new_shares),
                    }
                    self.trade_history[index] = {
                        "Action": "Buy",
                        "Shares": new_shares,
                        "Price": float(buy_price),
                        "Fees": float(entry_fee),
                        "Money spent": float(cost)
                    }

            # Sell signal (exit to cash)
            elif pos == -1 and self.cur_own_stocks > 0:
                sell_price = close_price if zero_cost else close_price * (1.0 - self.slippage)
                if zero_cost:
                    proceeds = self.cur_own_stocks * close_price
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
                        "holding_days": self._compute_holding_days(
                            open_trade["entry_date"], index, open_trade["entry_idx"], bar_idx
                        ),
                        "status": "Closed",
                    })
                    open_trade = None

                self.cur_own_stocks = 0
                self.money_invested = 0

            # Calculate total mark-to-market net worth each day
            self.tot_net_worth[index] = self.cur_own_stocks * close_price + self.current_cash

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
                    "holding_days": self._compute_holding_days(
                        open_trade["entry_date"], final_idx, open_trade["entry_idx"], len(self.data) - 1
                    ),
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
            "gross_pnl", "net_pnl", "return_pct", "holding_days", "status"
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
        - Sharpe Ratio (annualized, 252 trading days)
        - Max Drawdown (%)
        - Win Rate (%)
        - Profit Factor
        - Buy & Hold Baseline Return (%)
        """
        profits = pd.Series(self.trade_profits) if len(self.trade_profits) > 0 else pd.Series([0])

        # Total return
        tot_returns = (self.tot_net_worth.iloc[-1] - self.starting_cash) / self.starting_cash

        # Sharpe ratio
        daily_returns = self.tot_net_worth.pct_change().dropna()
        if daily_returns.std() > 0:
            sharpe_ratio = np.sqrt(252) * (daily_returns.mean() / daily_returns.std())
        else:
            sharpe_ratio = 0.0

        # Max drawdown
        running_max = self.tot_net_worth.cummax()
        drawdown = (self.tot_net_worth - running_max) / running_max
        max_drawdown = drawdown.min()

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
