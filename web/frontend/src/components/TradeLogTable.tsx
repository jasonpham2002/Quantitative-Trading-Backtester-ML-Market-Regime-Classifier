import { useMemo, useState } from "react";
import { ArrowDown, ArrowUp, ArrowUpDown, Download } from "lucide-react";
import type { TradeRecord } from "../types/backtest";
import { formatChartTimestamp, formatHoldingDuration, isIntradayInterval } from "../utils/chartTime";

interface TradeLogTableProps {
  trades: TradeRecord[];
  ticker: string;
  strategy: string;
  interval?: string;
}

type FilterMode = "all" | "winners" | "losers" | "open";
type SortField = keyof TradeRecord;
type SortDir = "asc" | "desc";

function formatUsd(val: number, signed = false): string {
  const abs = Math.abs(val);
  const formatted = new Intl.NumberFormat("en-US", {
    style: "currency",
    currency: "USD",
    minimumFractionDigits: 2,
    maximumFractionDigits: 2,
  }).format(abs);
  if (val < 0) return `-${formatted}`;
  if (signed && val > 0) return `+${formatted}`;
  return formatted;
}

function escapeCsv(val: string | number): string {
  const s = String(val);
  if (s.includes(",") || s.includes('"') || s.includes("\n")) {
    return `"${s.replace(/"/g, '""')}"`;
  }
  return s;
}

export function TradeLogTable({ trades, ticker, strategy, interval }: TradeLogTableProps) {
  const isIntraday = isIntradayInterval(interval);
  const [filterMode, setFilterMode] = useState<FilterMode>("all");
  const [search, setSearch] = useState("");
  const [sortField, setSortField] = useState<SortField>("trade_id");
  const [sortDir, setSortDir] = useState<SortDir>("asc");

  const filteredAndSorted = useMemo(() => {
    const q = search.trim().toLowerCase();
    const filtered = trades.filter((t) => {
      if (filterMode === "winners" && t.net_pnl <= 0) return false;
      if (filterMode === "losers" && t.net_pnl > 0) return false;
      if (filterMode === "open" && t.status === "Closed") return false;
      if (q) {
        const hay = `${t.trade_id} ${t.entry_date} ${t.exit_date} ${t.side} ${t.status}`.toLowerCase();
        if (!hay.includes(q)) return false;
      }
      return true;
    });

    const sorted = [...filtered].sort((a, b) => {
      const av = a[sortField];
      const bv = b[sortField];
      let cmp = 0;
      if (typeof av === "number" && typeof bv === "number") {
        cmp = av - bv;
      } else {
        cmp = String(av).localeCompare(String(bv));
      }
      return sortDir === "asc" ? cmp : -cmp;
    });
    return sorted;
  }, [trades, filterMode, search, sortField, sortDir]);

  const toggleSort = (field: SortField) => {
    if (sortField === field) {
      setSortDir((d) => (d === "asc" ? "desc" : "asc"));
    } else {
      setSortField(field);
      setSortDir(field === "trade_id" ? "asc" : "desc");
    }
  };

  const renderSortIcon = (field: SortField) => {
    if (sortField !== field) return <ArrowUpDown size={12} style={{ opacity: 0.45 }} />;
    return sortDir === "asc" ? <ArrowUp size={12} /> : <ArrowDown size={12} />;
  };

  const handleExportCsv = () => {
    const headers: Array<keyof TradeRecord> = [
      "trade_id",
      "entry_date",
      "exit_date",
      "side",
      "entry_price",
      "exit_price",
      "shares",
      "entry_fee",
      "exit_fee",
      "fees",
      "gross_pnl",
      "net_pnl",
      "return_pct",
      "holding_bars",
      "holding_hours",
      "holding_days",
      "status",
    ];
    const rows = [
      headers.join(","),
      ...filteredAndSorted.map((row) => headers.map((h) => escapeCsv(row[h] ?? "")).join(",")),
    ];
    const blob = new Blob([rows.join("\n")], { type: "text/csv;charset=utf-8;" });
    const url = URL.createObjectURL(blob);
    const link = document.createElement("a");
    link.href = url;
    link.download = `${ticker}_${strategy}_trades.csv`.toLowerCase();
    document.body.appendChild(link);
    link.click();
    document.body.removeChild(link);
    URL.revokeObjectURL(url);
  };

  const winnerCount = trades.filter((t) => t.net_pnl > 0).length;
  const loserCount = trades.filter((t) => t.net_pnl <= 0).length;
  const openCount = trades.filter((t) => t.status !== "Closed").length;

  return (
    <div>
      <div className="table-toolbar">
        <div className="filter-pills" role="group" aria-label="Trade filter">
          <button
            type="button"
            className={`filter-pill ${filterMode === "all" ? "filter-pill--active" : ""}`}
            onClick={() => setFilterMode("all")}
          >
            All ({trades.length})
          </button>
          <button
            type="button"
            className={`filter-pill ${filterMode === "winners" ? "filter-pill--active" : ""}`}
            onClick={() => setFilterMode("winners")}
          >
            Winners ({winnerCount})
          </button>
          <button
            type="button"
            className={`filter-pill ${filterMode === "losers" ? "filter-pill--active" : ""}`}
            onClick={() => setFilterMode("losers")}
          >
            Losers ({loserCount})
          </button>
          {openCount > 0 && (
            <button
              type="button"
              className={`filter-pill ${filterMode === "open" ? "filter-pill--active" : ""}`}
              onClick={() => setFilterMode("open")}
            >
              Open MTM ({openCount})
            </button>
          )}
        </div>

        <div className="table-actions">
          <input
            type="search"
            className="search-input"
            placeholder="Filter by date or status..."
            aria-label="Search trades"
            value={search}
            onChange={(e) => setSearch(e.target.value)}
          />
          <button
            type="button"
            className="btn-secondary"
            onClick={handleExportCsv}
            disabled={filteredAndSorted.length === 0}
          >
            <Download size={14} />
            <span>Export CSV</span>
          </button>
        </div>
      </div>

      {filteredAndSorted.length === 0 ? (
        <div className="empty-state">No simulated trades match the current filter.</div>
      ) : (
        <div className="table-wrap">
          <table className="trade-table">
            <thead>
              <tr>
                <th className="num" onClick={() => toggleSort("trade_id")}>
                  # {renderSortIcon("trade_id")}
                </th>
                <th onClick={() => toggleSort("entry_date")}>
                  Entry {renderSortIcon("entry_date")}
                </th>
                <th onClick={() => toggleSort("exit_date")}>
                  Exit {renderSortIcon("exit_date")}
                </th>
                <th onClick={() => toggleSort("side")}>Side {renderSortIcon("side")}</th>
                <th className="num" onClick={() => toggleSort("entry_price")}>
                  Entry $ {renderSortIcon("entry_price")}
                </th>
                <th className="num" onClick={() => toggleSort("exit_price")}>
                  Exit $ {renderSortIcon("exit_price")}
                </th>
                <th className="num" onClick={() => toggleSort("shares")}>
                  Shares {renderSortIcon("shares")}
                </th>
                <th className="num" onClick={() => toggleSort("fees")}>
                  Fees {renderSortIcon("fees")}
                </th>
                <th className="num" onClick={() => toggleSort("net_pnl")}>
                  Net P&amp;L {renderSortIcon("net_pnl")}
                </th>
                <th className="num" onClick={() => toggleSort("return_pct")}>
                  Return {renderSortIcon("return_pct")}
                </th>
                <th className="num" onClick={() => toggleSort(isIntraday ? "holding_bars" : "holding_days")}>
                  {isIntraday ? "Hold" : "Days"} {renderSortIcon(isIntraday ? "holding_bars" : "holding_days")}
                </th>
                <th onClick={() => toggleSort("status")}>Status {renderSortIcon("status")}</th>
              </tr>
            </thead>
            <tbody>
              {filteredAndSorted.map((t) => {
                const isPos = t.net_pnl > 0;
                const isNeg = t.net_pnl < 0;
                return (
                  <tr key={t.trade_id}>
                    <td className="num">{t.trade_id}</td>
                    <td className="mono">{formatChartTimestamp({ date: t.entry_date, timestamp: t.entry_timestamp }, isIntraday)}</td>
                    <td className="mono">{formatChartTimestamp({ date: t.exit_date, timestamp: t.exit_timestamp }, isIntraday)}</td>
                    <td>
                      <span className="badge badge--pos">{t.side}</span>
                    </td>
                    <td className="num">${t.entry_price.toFixed(2)}</td>
                    <td className="num">${t.exit_price.toFixed(2)}</td>
                    <td className="num">{t.shares.toLocaleString()}</td>
                    <td className="num">${t.fees.toFixed(2)}</td>
                    <td className="num">
                      <span className={`badge ${isPos ? "badge--pos" : isNeg ? "badge--neg" : "badge--neutral"}`}>
                        {formatUsd(t.net_pnl, true)}
                      </span>
                    </td>
                    <td
                      className="num"
                      style={{ color: isPos ? "var(--pos)" : isNeg ? "var(--neg)" : "var(--ink)" }}
                    >
                      {t.return_pct > 0 ? "+" : ""}
                      {(t.return_pct * 100).toFixed(2)}%
                    </td>
                    <td
                      className="num mono"
                      title={`Bars: ${t.holding_bars ?? "-"} · Hours: ${t.holding_hours ?? "-"} · Days: ${t.holding_days}`}
                    >
                      {formatHoldingDuration(t, isIntraday)}
                    </td>
                    <td>
                      <span
                        className={`badge ${
                          t.status === "Closed" ? "badge--neutral" : "badge--warn"
                        }`}
                      >
                        {t.status}
                      </span>
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
}
