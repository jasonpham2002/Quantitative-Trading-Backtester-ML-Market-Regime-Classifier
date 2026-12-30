import type {
  LiveBarEvent,
  LiveConnectionState,
  LiveQuoteEvent,
  LiveStreamStatusEvent,
  PaperUpdateEvent,
} from "../types/backtest";

export type QuoteListener = (quote: LiveQuoteEvent) => void;
export type BarListener = (bar: LiveBarEvent) => void;
export type StateListener = (state: LiveConnectionState, consecutiveFailures: number) => void;
export type StatusListener = (event: LiveStreamStatusEvent) => void;
export type PaperListener = (event: PaperUpdateEvent) => void;

interface BarBucket {
  symbol: string;
  interval: string;
  session_type: string;
  listeners: Set<BarListener>;
}

const DEFAULT_UNSUBSCRIBE_GRACE_MS = 150;
const DEFAULT_BACKOFF_BASE_MS = 500;
const DEFAULT_BACKOFF_MAX_MS = 15000;
const DEFAULT_JITTER_MS = 250;
const QUALIFIED_SYMBOL_RE = /^[A-Z0-9._-]{1,20}:[A-Z0-9._!&^-]{1,24}$/;

export class LiveWsClient {
  private ws: WebSocket | null = null;
  private state: LiveConnectionState = "idle";
  private reconnectAttempt = 0;
  private consecutiveConnectFailures = 0;
  private reconnectTimer: number | null = null;
  private idleCloseTimer: number | null = null;
  private openedOnceOnCurrentSocket = false;
  private disabledByServer = false;

  private readonly quoteBuckets = new Map<string, Set<QuoteListener>>();
  private readonly barBuckets = new Map<string, BarBucket>();
  private readonly activeQuoteKeys = new Set<string>();
  private readonly activeBarKeys = new Set<string>();
  private readonly paperBuckets = new Map<string, Set<PaperListener>>();
  private readonly activePaperKeys = new Set<string>();
  private readonly unsubTimers = new Map<string, number>();

  private readonly stateListeners = new Set<StateListener>();
  private readonly statusListeners = new Set<StatusListener>();
  private readonly unsubscribeGraceMs: number;

  constructor(options?: { unsubscribeGraceMs?: number }) {
    this.unsubscribeGraceMs = options?.unsubscribeGraceMs ?? DEFAULT_UNSUBSCRIBE_GRACE_MS;
  }

  getState(): LiveConnectionState {
    return this.state;
  }

  getConsecutiveFailures(): number {
    return this.consecutiveConnectFailures;
  }

  onStateChange(listener: StateListener): () => void {
    this.stateListeners.add(listener);
    listener(this.state, this.consecutiveConnectFailures);
    return () => {
      this.stateListeners.delete(listener);
    };
  }

  onStatus(listener: StatusListener): () => void {
    this.statusListeners.add(listener);
    return () => {
      this.statusListeners.delete(listener);
    };
  }

  subscribeQuotes(symbol: string, listener: QuoteListener): () => void {
    const sym = symbol.trim().toUpperCase();
    if (!sym) return () => {};
    if (sym.includes("..") || !QUALIFIED_SYMBOL_RE.test(sym)) {
      this.emitStatus({
        type: "error",
        code: "INVALID_SYMBOL",
        symbol: sym,
        detail: "Live subscriptions require an exchange-qualified symbol (EXCHANGE:SYMBOL).",
      });
      return () => {};
    }
    this.disabledByServer = false;
    this.cancelTimer(`q:${sym}`);
    this.cancelIdleClose();

    let set = this.quoteBuckets.get(sym);
    if (!set) {
      set = new Set<QuoteListener>();
      this.quoteBuckets.set(sym, set);
    }
    set.add(listener);

    if (!this.activeQuoteKeys.has(sym)) {
      this.activeQuoteKeys.add(sym);
      if (this.ws && this.ws.readyState === WebSocket.OPEN) {
        this.sendJson({ action: "subscribe_quotes", symbols: [sym] });
      } else {
        this.ensureConnected();
      }
    } else if (!this.ws || this.ws.readyState === WebSocket.CLOSED) {
      this.ensureConnected();
    }

    let removed = false;
    return () => {
      if (removed) return;
      removed = true;
      const bucket = this.quoteBuckets.get(sym);
      if (!bucket) return;
      bucket.delete(listener);
      if (bucket.size === 0) {
        this.scheduleUnsubscribe(`q:${sym}`, () => {
          const cur = this.quoteBuckets.get(sym);
          if (cur && cur.size > 0) return;
          this.quoteBuckets.delete(sym);
          if (this.activeQuoteKeys.delete(sym) && this.ws && this.ws.readyState === WebSocket.OPEN) {
            this.sendJson({ action: "unsubscribe_quotes", symbols: [sym] });
          }
          this.maybeScheduleIdleClose();
        });
      }
    };
  }

  subscribeBars(
    symbol: string,
    interval: string,
    sessionType: string,
    listener: BarListener
  ): () => void {
    const sym = symbol.trim().toUpperCase();
    const iv = interval.trim();
    const sess = sessionType.trim().toLowerCase();
    if (!sym) return () => {};
    if (sym.includes("..") || !QUALIFIED_SYMBOL_RE.test(sym)) {
      this.emitStatus({
        type: "error",
        code: "INVALID_SYMBOL",
        symbol: sym,
        detail: "Live subscriptions require an exchange-qualified symbol (EXCHANGE:SYMBOL).",
      });
      return () => {};
    }
    const key = `${sym}|${iv}|${sess}`;
    this.disabledByServer = false;
    this.cancelTimer(`b:${key}`);
    this.cancelIdleClose();

    let bucket = this.barBuckets.get(key);
    if (!bucket) {
      bucket = { symbol: sym, interval: iv, session_type: sess, listeners: new Set<BarListener>() };
      this.barBuckets.set(key, bucket);
    }
    bucket.listeners.add(listener);

    if (!this.activeBarKeys.has(key)) {
      this.activeBarKeys.add(key);
      if (this.ws && this.ws.readyState === WebSocket.OPEN) {
        this.sendJson({ action: "subscribe_bars", symbol: sym, interval: iv, session_type: sess });
      } else {
        this.ensureConnected();
      }
    } else if (!this.ws || this.ws.readyState === WebSocket.CLOSED) {
      this.ensureConnected();
    }

    let removed = false;
    return () => {
      if (removed) return;
      removed = true;
      const curBucket = this.barBuckets.get(key);
      if (!curBucket) return;
      curBucket.listeners.delete(listener);
      if (curBucket.listeners.size === 0) {
        this.scheduleUnsubscribe(`b:${key}`, () => {
          const check = this.barBuckets.get(key);
          if (check && check.listeners.size > 0) return;
          this.barBuckets.delete(key);
          if (this.activeBarKeys.delete(key) && this.ws && this.ws.readyState === WebSocket.OPEN) {
            this.sendJson({
              action: "unsubscribe_bars",
              symbol: sym,
              interval: iv,
              session_type: sess,
            });
          }
          this.maybeScheduleIdleClose();
        });
      }
    };
  }

  subscribePaper(sessionId: string, listener: PaperListener): () => void {
    if (!sessionId) return () => {};
    this.disabledByServer = false;
    this.cancelTimer(`p:${sessionId}`);
    this.cancelIdleClose();
    let listeners = this.paperBuckets.get(sessionId);
    if (!listeners) {
      listeners = new Set<PaperListener>();
      this.paperBuckets.set(sessionId, listeners);
    }
    listeners.add(listener);
    if (!this.activePaperKeys.has(sessionId)) {
      this.activePaperKeys.add(sessionId);
      if (this.ws?.readyState === WebSocket.OPEN) {
        this.sendJson({ action: "subscribe_paper", session_id: sessionId });
      } else {
        this.ensureConnected();
      }
    } else if (!this.ws || this.ws.readyState === WebSocket.CLOSED) {
      this.ensureConnected();
    }
    let removed = false;
    return () => {
      if (removed) return;
      removed = true;
      const bucket = this.paperBuckets.get(sessionId);
      if (!bucket) return;
      bucket.delete(listener);
      if (bucket.size === 0) {
        this.scheduleUnsubscribe(`p:${sessionId}`, () => {
          if (this.paperBuckets.get(sessionId)?.size) return;
          this.paperBuckets.delete(sessionId);
          if (this.activePaperKeys.delete(sessionId)) {
            this.sendJson({ action: "unsubscribe_paper", session_id: sessionId });
          }
          this.maybeScheduleIdleClose();
        });
      }
    };
  }

  private hasActiveSubscriptions(): boolean {
    return this.activeQuoteKeys.size > 0 || this.activeBarKeys.size > 0 || this.activePaperKeys.size > 0;
  }

  private setState(next: LiveConnectionState): void {
    if (this.state === next && next !== "reconnecting") return;
    this.state = next;
    for (const cb of Array.from(this.stateListeners)) {
      cb(this.state, this.consecutiveConnectFailures);
    }
  }

  private emitStatus(ev: LiveStreamStatusEvent): void {
    for (const cb of Array.from(this.statusListeners)) {
      cb(ev);
    }
  }

  private buildWsUrl(): string {
    const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
    return `${proto}//${window.location.host}/api/live/ws`;
  }

  private sendJson(payload: Record<string, unknown>): void {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) return;
    try {
      this.ws.send(JSON.stringify(payload));
    } catch {
      // swallow send errors; onclose will handle reconnect
    }
  }

  private ensureConnected(): void {
    if (this.disabledByServer) return;
    if (!this.hasActiveSubscriptions()) return;
    if (this.ws && (this.ws.readyState === WebSocket.OPEN || this.ws.readyState === WebSocket.CONNECTING)) {
      return;
    }
    this.clearReconnectTimer();
    this.openedOnceOnCurrentSocket = false;
    this.setState(this.reconnectAttempt > 0 ? "reconnecting" : "connecting");

    let sock: WebSocket;
    try {
      sock = new WebSocket(this.buildWsUrl());
    } catch {
      this.consecutiveConnectFailures += 1;
      this.scheduleReconnect();
      return;
    }
    this.ws = sock;

    sock.onopen = () => {
      if (this.ws !== sock) return;
      this.openedOnceOnCurrentSocket = true;
      this.reconnectAttempt = 0;
      this.consecutiveConnectFailures = 0;
      this.setState("connected");

      // Send one symbol per frame so a capacity error on one entry does not block valid symbols.
      for (const sym of Array.from(this.activeQuoteKeys)) {
        this.sendJson({
          action: "subscribe_quotes",
          symbols: [sym],
        });
      }
      for (const key of Array.from(this.activeBarKeys)) {
        const b = this.barBuckets.get(key);
        if (b) {
          this.sendJson({
            action: "subscribe_bars",
            symbol: b.symbol,
            interval: b.interval,
            session_type: b.session_type,
          });
        }
      }
      for (const sessionId of this.activePaperKeys) {
        this.sendJson({ action: "subscribe_paper", session_id: sessionId });
      }
    };

    sock.onmessage = (ev: MessageEvent) => {
      if (this.ws !== sock || typeof ev.data !== "string") return;
      let msg: Record<string, unknown>;
      try {
        msg = JSON.parse(ev.data) as Record<string, unknown>;
      } catch {
        return;
      }
      const mtype = msg.type;
      if (mtype === "quote") {
        const sym = String(msg.symbol || "").trim().toUpperCase();
        const price = msg.price;
        if (typeof price !== "number" || !Number.isFinite(price) || price <= 0) return;
        const listeners = this.quoteBuckets.get(sym);
        if (!listeners) return;
        const q = msg as unknown as LiveQuoteEvent;
        for (const cb of Array.from(listeners)) {
          cb(q);
        }
      } else if (mtype === "bar") {
        const sym = String(msg.symbol || "").trim().toUpperCase();
        const iv = String(msg.interval || "").trim();
        const sess = String(msg.session_type || "").trim().toLowerCase();
        const key = `${sym}|${iv}|${sess}`;
        const bucket = this.barBuckets.get(key);
        if (!bucket) return;
        const b = msg as unknown as LiveBarEvent;
        for (const cb of Array.from(bucket.listeners)) {
          cb(b);
        }
      } else if (mtype === "paper_update") {
        const event = msg as unknown as PaperUpdateEvent;
        if (!event.session || event.session.session_id !== event.session_id) return;
        for (const cb of this.paperBuckets.get(event.session_id) ?? []) {
          cb(event);
        }
      } else if (mtype === "error") {
        if (msg.code === "LIVE_DISABLED") {
          this.disabledByServer = true;
          this.setState("disabled");
        }
        this.emitStatus(msg as unknown as LiveStreamStatusEvent);
      } else if (mtype === "stream_status" || mtype === "bar_warning") {
        this.emitStatus(msg as unknown as LiveStreamStatusEvent);
      }
    };

    sock.onerror = () => {
      // handled cleanly by onclose
    };

    sock.onclose = () => {
      if (this.ws !== sock) return;
      this.ws = null;
      if (this.disabledByServer) {
        this.setState("disabled");
        return;
      }
      if (!this.hasActiveSubscriptions()) {
        this.reconnectAttempt = 0;
        this.consecutiveConnectFailures = 0;
        this.setState("idle");
        return;
      }
      if (!this.openedOnceOnCurrentSocket) {
        this.consecutiveConnectFailures += 1;
      }
      this.scheduleReconnect();
    };
  }

  private scheduleReconnect(): void {
    if (this.disabledByServer || !this.hasActiveSubscriptions()) {
      this.setState(this.disabledByServer ? "disabled" : "idle");
      return;
    }
    this.clearReconnectTimer();
    const exp = Math.min(DEFAULT_BACKOFF_MAX_MS, DEFAULT_BACKOFF_BASE_MS * Math.pow(2, this.reconnectAttempt));
    this.reconnectAttempt += 1;
    const delayMs = exp + Math.floor(Math.random() * DEFAULT_JITTER_MS);
    this.setState("reconnecting");
    this.reconnectTimer = window.setTimeout(() => {
      this.reconnectTimer = null;
      this.ensureConnected();
    }, delayMs);
  }

  private scheduleUnsubscribe(key: string, fn: () => void): void {
    this.cancelTimer(key);
    const id = window.setTimeout(() => {
      this.unsubTimers.delete(key);
      fn();
    }, this.unsubscribeGraceMs);
    this.unsubTimers.set(key, id);
  }

  private cancelTimer(key: string): void {
    const id = this.unsubTimers.get(key);
    if (id !== undefined) {
      window.clearTimeout(id);
      this.unsubTimers.delete(key);
    }
  }

  private clearReconnectTimer(): void {
    if (this.reconnectTimer !== null) {
      window.clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
  }

  private cancelIdleClose(): void {
    if (this.idleCloseTimer !== null) {
      window.clearTimeout(this.idleCloseTimer);
      this.idleCloseTimer = null;
    }
  }

  private maybeScheduleIdleClose(): void {
    if (this.hasActiveSubscriptions()) return;
    this.cancelIdleClose();
    this.idleCloseTimer = window.setTimeout(() => {
      this.idleCloseTimer = null;
      if (this.hasActiveSubscriptions()) return;
      this.clearReconnectTimer();
      const sock = this.ws;
      this.ws = null;
      this.reconnectAttempt = 0;
      this.consecutiveConnectFailures = 0;
      if (sock) {
        try {
          sock.close(1000, "idle");
        } catch {
          // ignore close errors
        }
      }
      this.setState(this.disabledByServer ? "disabled" : "idle");
    }, this.unsubscribeGraceMs);
  }
}

export const liveWsClient = new LiveWsClient();
