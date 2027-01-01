"""Measure local paper transactions and exercise the simulated stream and slot budget."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import os
from pathlib import Path
import statistics
import sys
import tempfile
import time
import unittest


def main(root):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    for key, name in (("QUANT_RUNS_DB_PATH", "runs.db"), ("QUANT_TV_CACHE_ROOT", "cache"),
                      ("MPLCONFIGDIR", "mpl"), ("XDG_CACHE_HOME", "xdg")):
        os.environ[key] = str(root / name)
    from tests.test_paper_trading_and_parity import PaperTests, NOW, bar
    from tests.test_live_streaming import TestLiveStreamingHub
    from tv_provider import ConnectionBudget

    result = {}

    class Transactions(PaperTests):
        async def test_bars(self):
            sid = await self.create()
            transaction = self.store.paper_transaction
            elapsed = []

            @contextmanager
            def measured():
                start = time.perf_counter()
                with transaction() as conn:
                    yield conn
                elapsed.append(1000 * (time.perf_counter() - start))

            self.store.paper_transaction = measured
            for i in range(100):
                self.clock = NOW + i * 60
                self.signal = 1 - i % 2
                await self.engine.process_event(sid, bar(self.clock - 61))
                await self.quote(sid)
            self.assertEqual(self.engine.detail(sid)["status"], "RUNNING")
            self.assertGreaterEqual(len(elapsed), 100)
            result["paper_tx_ms"] = dict(
                n=len(elapsed), median=statistics.median(elapsed),
                p95=statistics.quantiles(elapsed, n=20)[18], maximum=max(elapsed),
                at_least_2=sum(t >= 2 for t in elapsed),
            )

    budget = ConnectionBudget()

    def hold(_):
        with budget.acquire_slots():
            time.sleep(.005)

    with ThreadPoolExecutor(8) as pool:
        list(pool.map(hold, range(80)))
    result["budget"] = budget.snapshot()
    if result["budget"]["peak_total"] != 4 or result["budget"]["in_use_total"]:
        raise RuntimeError(result["budget"])
    for case in (Transactions("test_bars"),
                 TestLiveStreamingHub("test_02_sustained_5000_events_five_reconnects")):
        start = time.perf_counter()
        if not unittest.TextTestRunner().run(case).wasSuccessful():
            raise SystemExit(1)
        result[case.id() + "_seconds"] = time.perf_counter() - start
    print(json.dumps(result))


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        main(Path(tmp))
