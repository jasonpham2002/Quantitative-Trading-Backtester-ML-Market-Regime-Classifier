import type { Time, UTCTimestamp } from "lightweight-charts";

export const INTRADAY_INTERVALS = new Set(["1m", "5m", "15m", "1h", "4h"]);
export const ALL_INTERVALS = ["1m", "5m", "15m", "1h", "4h", "1D", "1W"] as const;

export function isIntradayInterval(interval?: string | null): boolean {
  if (!interval) return false;
  return INTRADAY_INTERVALS.has(interval);
}

/**
 * Safely parses date-only ("YYYY-MM-DD") or ISO-8601 UTC ("YYYY-MM-DDTHH:MM:SSZ")
 * strings (or Unix seconds) into epoch milliseconds.
 * Never appends "T00:00:00Z" blindly to an ISO datetime string.
 */
export function parseTimeMs(dateStr?: string | null, timestampSec?: number | null): number {
  if (typeof timestampSec === "number" && Number.isFinite(timestampSec)) {
    return timestampSec * 1000;
  }
  if (!dateStr) return NaN;
  const s = dateStr.trim();
  if (/^\d{4}-\d{2}-\d{2}$/.test(s)) {
    return Date.parse(`${s}T00:00:00Z`);
  }
  return Date.parse(s);
}

/**
 * Converts a series point into a Lightweight Charts v5 `Time`:
 * - Intraday: numeric Unix seconds (`UTCTimestamp`)
 * - Daily / Weekly: `"YYYY-MM-DD"` string (or `UTCTimestamp` when mixed with intraday)
 */
export function toChartTime(
  pt: { date: string; timestamp?: number | null; exchange_date?: string | null },
  useUnixSeconds: boolean,
): Time {
  if (useUnixSeconds) {
    if (typeof pt.timestamp === "number" && Number.isFinite(pt.timestamp)) {
      return Math.floor(pt.timestamp) as UTCTimestamp;
    }
    const ms = parseTimeMs(pt.date);
    return (Number.isFinite(ms) ? Math.floor(ms / 1000) : 0) as UTCTimestamp;
  }
  const d = pt.date.length >= 10 ? pt.date.slice(0, 10) : pt.date;
  return d as Time;
}

/**
 * Normalizes any Lightweight Charts `Time` value into a deterministic lookup key
 * so crosshair hover tooltips work cleanly for both string dates and Unix seconds.
 */
export function chartTimeKey(t: Time | null | undefined): string {
  if (t == null) return "";
  if (typeof t === "number") return `ts:${Math.floor(t)}`;
  if (typeof t === "string") return `d:${t}`;
  if (typeof t === "object" && "year" in t && "month" in t && "day" in t) {
    const m = String(t.month).padStart(2, "0");
    const d = String(t.day).padStart(2, "0");
    return `d:${t.year}-${m}-${d}`;
  }
  return String(t);
}

/**
 * Formats a point's date/timestamp cleanly for tooltips and table cells.
 */
export function formatChartTimestamp(
  pt: { date: string; timestamp?: number | null; exchange_date?: string | null },
  isIntraday: boolean,
): string {
  if (!isIntraday) {
    return pt.date.length >= 10 ? pt.date.slice(0, 10) : pt.date;
  }
  if (pt.date.includes("T")) {
    return pt.date.replace("T", " ").replace(/:00Z$/, " UTC").replace(/Z$/, " UTC");
  }
  if (typeof pt.timestamp === "number" && Number.isFinite(pt.timestamp)) {
    const iso = new Date(pt.timestamp * 1000).toISOString();
    return iso.slice(0, 16).replace("T", " ") + " UTC";
  }
  return pt.date;
}

/**
 * Formats trade holding duration for daily/weekly vs intraday runs.
 */
export function formatHoldingDuration(
  trade: { holding_days: number; holding_bars?: number | null; holding_hours?: number | null },
  isIntraday: boolean,
): string {
  if (isIntraday) {
    const bars = trade.holding_bars ?? 0;
    const hrs = trade.holding_hours;
    if (typeof hrs === "number" && Number.isFinite(hrs)) {
      return `${bars}b (${hrs < 10 ? hrs.toFixed(1) : Math.round(hrs)}h)`;
    }
    return `${bars}b`;
  }
  return `${trade.holding_days}d`;
}
