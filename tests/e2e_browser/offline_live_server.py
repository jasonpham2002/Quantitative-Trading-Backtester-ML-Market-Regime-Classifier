"""Loopback-only Phase 7 fixture; never imported by the production application."""
from __future__ import annotations

import argparse
import asyncio
import copy
from dataclasses import asdict, replace
import datetime as dt
import json
import os
from pathlib import Path
import sys
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[2]
for directory in (ROOT / "web/backend", ROOT / "tests", ROOT / "Trading Strategies Backtesting System"):
    sys.path.insert(0, str(directory))


def serve(root: Path, port: int):
    # Set every import-time storage location before importing any app modules.
    for key, suffix in (("QUANT_RUNS_DB_PATH", "runs.db"), ("QUANT_TV_CACHE_ROOT", "cache"),
                        ("MPLCONFIGDIR", "mpl"), ("XDG_CACHE_HOME", "xdg")):
        os.environ[key] = str(root / suffix)
    import numpy as np
    import pandas as pd
    import uvicorn
    import app
    import paper_engine
    import paper_strategy
    from tv_provider import ConnectionBudget, ProviderConfig
    from tv_stub_support import make_stub_cache, to_session_frame
    from tv_symbols import AmbiguousSymbolError

    clock = [dt.datetime(2026, 12, 29, 16, 0, 1, tzinfo=dt.timezone.utc).timestamp()]
    if (root / "clock.json").exists():
        clock[0] = json.loads((root / "clock.json").read_text())
    paper_engine.time = SimpleNamespace(time=lambda: clock[0])
    counters = dict(warmups=0, quote_created=0, bar_created=0, stopped=0)
    close = 100 + np.sin(np.arange(120) / 3)
    daily = to_session_frame(pd.DataFrame(dict(Open=close, High=close+1, Low=close-1,
                                              Close=close, Volume=np.full(120, 1000))), start="2024-01-02")
    cache = make_stub_cache(root / "cache", {"AMEX:SPY": daily, "NASDAQ:AAPL": daily})
    base_resolver = cache.provider.resolver

    class Resolver:
        def resolve(self, raw, **kwargs):
            if raw.upper() == "SPY":
                spy = base_resolver.resolve("AMEX:SPY")
                raise AmbiguousSymbolError(raw, [asdict(spy), asdict(replace(spy, canonical_symbol="LSE:SPY", provider_exchange="LSE"))])
            return replace(base_resolver.resolve(raw, **kwargs), feed_delay_sec=0)

        resolve_offline = resolve

        def search(self, query, limit=15, **kwargs):
            return [self.resolve(symbol) for symbol in ("AMEX:SPY", "NASDAQ:AAPL") if query.upper() in symbol][:limit]

    class Subscription:
        def __init__(self, kind, symbol, callback):
            self.kind, self.symbol, self.callback = kind, symbol, callback
            self.done = asyncio.Event()

        def __aiter__(self):
            return self

        async def __anext__(self):
            await self.done.wait()
            raise StopAsyncIteration

        async def stop(self):
            if not self.done.is_set():
                counters["stopped"] += 1
            self.done.set()

    subscriptions = []

    def bar(timestamp, price=100):
        return dict(timestamp=int(timestamp), open=price, high=price+1, low=price-1,
                    close=price, volume=100)

    initial = int(clock[0]) - 121

    class Provider:
        resolver = Resolver()
        budget = ConnectionBudget(max_connections=12)
        config = ProviderConfig(data_server="prodata")

        async def _subscribe(self, kind, symbol, callback):
            ident = self.resolver.resolve(symbol)
            lease = await self.budget.async_acquire_slots(1, category="stream", timeout=5)
            subscription = Subscription(kind, ident.canonical_symbol, callback)
            subscriptions.append(subscription)
            counters[f"{kind}_created"] += 1
            return subscription, lease, "prodata", ident

        async def async_subscribe_quotes(self, symbol, *, callback, **kwargs):
            return await self._subscribe("quote", symbol, callback)

        async def async_subscribe_bars(self, symbol, *, callback, **kwargs):
            return await self._subscribe("bar", symbol, callback)

        async def async_get_historical(self, symbol, **kwargs):
            frame = pd.DataFrame([dict(Open=100, High=101, Low=99, Close=100, Volume=100)],
                                 index=pd.to_datetime([initial], unit="s", utc=True))
            return SimpleNamespace(df=frame, last_bar_complete_upstream=True,
                                   data_server="prodata", feed_delay_sec=0)

    async def warmup(config, provider):
        counters["warmups"] += 1
        return dict(bars=[bar(initial)], session_date="2026-12-29", strategy_last_ts=initial,
                    data_provenance=dict(provider="tradingview", feed_delay_sec=900,
                                         coverage_report=dict(issues=[dict(code="OFFLINE_COVERAGE_WARNING", message="Synthetic incomplete coverage")]),
                                         warnings=["Offline PIT fixture"])), {"weights.bin": b"phase7-frozen"}, []

    async def reconcile(config, state, provider):
        return copy.deepcopy(state)

    def decide(config, state, artifacts, current):
        assert artifacts["weights.bin"] == b"phase7-frozen"
        assert all(item["timestamp"] < current["timestamp"] for item in state["bars"])
        state["bars"].append(current)
        state["strategy_last_ts"] = current["timestamp"]
        state["last_ml_prob"] = .75
        return int(current["close"] >= 100)

    paper_strategy.warmup, paper_strategy.reconcile, paper_strategy.decide = warmup, reconcile, decide
    cache.provider.resolver = Provider.resolver
    application = app.create_app(db_path=root / "runs.db", cache_root=root / "cache", cache=cache,
                                 resolver=Provider.resolver, live_provider=Provider(),
                                 live_lock_path=root / "live_owner.lock",
                                 live_kwargs=dict(clock_fn=lambda: dt.datetime.fromtimestamp(clock[0], dt.timezone.utc),
                                                  stale_threshold_sec=3600, stale_check_interval_sec=3600))

    @application.get("/__test/status")
    async def status():
        return dict(pid=os.getpid(), counters=counters, clock=clock[0],
                    live=application.state.live_manager.get_status())

    @application.post("/__test/emit")
    async def emit(body: dict):
        clock[0] = max(clock[0], body.get("clock", clock[0]))
        (root / "clock.json").write_text(json.dumps(clock[0]))
        event = body["event"]
        for subscription in subscriptions:
            if not subscription.done.is_set() and subscription.kind == body["kind"] and subscription.symbol == event["symbol"]:
                subscription.callback(event)
                if body.get("duplicate"):
                    subscription.callback(event)
        await asyncio.sleep(.1)
        return dict(ok=True)

    @application.post("/__test/drop")
    async def drop():
        for subscriber in list(application.state.live_manager._subscribers.values()):
            if subscriber.kind == "ws":
                subscriber.close()
        return dict(ok=True)

    # The production SPA catch-all is already registered by create_app.
    test_routes = [route for route in application.router.routes if getattr(route, "path", "").startswith("/__test/")]
    application.router.routes[:] = test_routes + [route for route in application.router.routes if route not in test_routes]
    uvicorn.run(application, host="127.0.0.1", port=port, workers=1, log_level="warning")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--port", type=int, required=True)
    args = parser.parse_args()
    serve(args.root, args.port)
