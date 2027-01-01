"""Deterministic mock / failure-injection tests for streaming cleanup & callback isolation (C-06).

NOTE: Classification = VERIFIED — DETERMINISTIC MOCK / FAILURE INJECTION.
This suite deliberately injects failures that cannot be reliably induced over the live network.
It is NOT classified as live empirical verification.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
import sys
import unittest

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "scripts"))

import phase0_probes as probes  # noqa: E402

try:
    from tradingview._trampoline import callback_trampoline  # type: ignore[import-not-found]
except Exception:  # pragma: no cover
    callback_trampoline = None


class _FakeSubscription:
    def __init__(
        self,
        items: list[object],
        *,
        callback: object | None = None,
        stop_error: BaseException | None = None,
        stop_delay: float = 0.0,
        iter_error: BaseException | None = None,
        hang_iter: bool = False,
        call_cb_on_start: bool = False,
        cb_items: list[object] | None = None,
    ) -> None:
        self._items = list(items)
        self._callback = callback
        self._stop_error = stop_error
        self._stop_delay = stop_delay
        self._iter_error = iter_error
        self._hang_iter = hang_iter
        self._stopped = asyncio.Event()
        self.stop_calls = 0
        if call_cb_on_start and callable(callback):
            for x in (cb_items if cb_items is not None else self._items):
                try:
                    callback(x)
                except Exception:
                    pass

    async def stop(self) -> None:
        self.stop_calls += 1
        if self._stop_delay > 0:
            await asyncio.sleep(self._stop_delay)
        if self._stop_error is not None:
            raise self._stop_error
        self._stopped.set()

    def __aiter__(self) -> "_FakeSubscription":
        return self

    async def __anext__(self) -> object:
        if self._iter_error is not None:
            err = self._iter_error
            self._iter_error = None
            raise err
        if self._items:
            await asyncio.sleep(0)
            return self._items.pop(0)
        if self._hang_iter:
            await asyncio.sleep(30.0)
        raise StopAsyncIteration


class TestStreamingFailurePaths(unittest.TestCase):
    """All 11 streaming setup, teardown, iterator, cancellation, and callback-exception paths."""

    def test_01_bar_setup_raises_cleans_up_quote_sub(self) -> None:
        qsub = _FakeSubscription(["q1"])

        async def _sq(_syms: object, callback: object = None) -> _FakeSubscription:
            return qsub

        async def _sb(_syms: object, interval: object = None, callback: object = None) -> _FakeSubscription:
            raise RuntimeError("bar subscribe failed")

        res = asyncio.run(
            probes.run_streaming_probe_session(
                subscribe_quotes_fn=_sq, subscribe_bars_fn=_sb,
                symbol="BINANCE:BTCUSDT", interval="1m", duration_sec=0.05, post_stop_wait_sec=0.0,
            )
        )["report"]
        self.assertEqual(res["resources_acquired"], ["quote_sub"])
        self.assertIn("bar subscribe failed", res["setup_error"])
        self.assertEqual(res["stop_completed"], ["quote_sub"])
        self.assertEqual(qsub.stop_calls, 1)
        self.assertEqual(res["leaked_python_tasks"], 0)

    def test_02_bar_setup_times_out_cleans_up_quote_sub(self) -> None:
        qsub = _FakeSubscription(["q1"])

        async def _sq(_syms: object, callback: object = None) -> _FakeSubscription:
            return qsub

        async def _sb(_syms: object, interval: object = None, callback: object = None) -> _FakeSubscription:
            await asyncio.sleep(5.0)
            return _FakeSubscription([])

        res = asyncio.run(
            probes.run_streaming_probe_session(
                subscribe_quotes_fn=_sq, subscribe_bars_fn=_sb,
                symbol="BINANCE:BTCUSDT", interval="1m",
                setup_timeout_sec=0.05, duration_sec=0.05, post_stop_wait_sec=0.0,
            )
        )["report"]
        self.assertEqual(res["resources_acquired"], ["quote_sub"])
        self.assertIn("TimeoutError", res["setup_error"])
        self.assertEqual(res["stop_completed"], ["quote_sub"])
        self.assertEqual(res["leaked_python_tasks"], 0)

    def test_03_cancel_during_bar_setup_cleans_up_quote_sub(self) -> None:
        qsub = _FakeSubscription(["q1"])

        async def _sq(_syms: object, callback: object = None) -> _FakeSubscription:
            return qsub

        async def _sb(_syms: object, interval: object = None, callback: object = None) -> _FakeSubscription:
            raise asyncio.CancelledError()

        res = asyncio.run(
            probes.run_streaming_probe_session(
                subscribe_quotes_fn=_sq, subscribe_bars_fn=_sb,
                symbol="BINANCE:BTCUSDT", interval="1m", duration_sec=0.05, post_stop_wait_sec=0.0,
            )
        )["report"]
        self.assertTrue(res["cancelled_during_run"])
        self.assertEqual(res["stop_completed"], ["quote_sub"])
        self.assertEqual(res["leaked_python_tasks"], 0)

    def test_04_quote_stop_raises_still_stops_bar_sub(self) -> None:
        qsub = _FakeSubscription(["q1"], stop_error=RuntimeError("qstop boom"))
        bsub = _FakeSubscription(["b1"])

        async def _sq(_syms: object, callback: object = None) -> _FakeSubscription:
            return qsub

        async def _sb(_syms: object, interval: object = None, callback: object = None) -> _FakeSubscription:
            return bsub

        res = asyncio.run(
            probes.run_streaming_probe_session(
                subscribe_quotes_fn=_sq, subscribe_bars_fn=_sb,
                symbol="BINANCE:BTCUSDT", interval="1m", duration_sec=0.05, post_stop_wait_sec=0.0,
            )
        )["report"]
        self.assertEqual(res["stop_attempted"], ["quote_sub", "bar_sub"])
        self.assertEqual(res["stop_completed"], ["bar_sub"])
        self.assertIn("qstop boom", res["stop_errors"]["quote_sub"])
        self.assertEqual(bsub.stop_calls, 1)
        self.assertEqual(res["leaked_python_tasks"], 0)

    def test_05_quote_stop_times_out_still_stops_bar_sub(self) -> None:
        qsub = _FakeSubscription(["q1"], stop_delay=2.0)
        bsub = _FakeSubscription(["b1"])

        async def _sq(_syms: object, callback: object = None) -> _FakeSubscription:
            return qsub

        async def _sb(_syms: object, interval: object = None, callback: object = None) -> _FakeSubscription:
            return bsub

        res = asyncio.run(
            probes.run_streaming_probe_session(
                subscribe_quotes_fn=_sq, subscribe_bars_fn=_sb,
                symbol="BINANCE:BTCUSDT", interval="1m",
                duration_sec=0.02, stop_timeout_sec=0.05, post_stop_wait_sec=0.0,
            )
        )["report"]
        self.assertEqual(res["stop_attempted"], ["quote_sub", "bar_sub"])
        self.assertEqual(res["stop_completed"], ["bar_sub"])
        self.assertIn("TimeoutError", res["stop_errors"]["quote_sub"])
        self.assertEqual(res["leaked_python_tasks"], 0)

    def test_06_bar_stop_raises_cleans_up_iterators(self) -> None:
        qsub = _FakeSubscription(["q1"])
        bsub = _FakeSubscription(["b1"], stop_error=RuntimeError("bstop boom"))

        async def _sq(_syms: object, callback: object = None) -> _FakeSubscription:
            return qsub

        async def _sb(_syms: object, interval: object = None, callback: object = None) -> _FakeSubscription:
            return bsub

        res = asyncio.run(
            probes.run_streaming_probe_session(
                subscribe_quotes_fn=_sq, subscribe_bars_fn=_sb,
                symbol="BINANCE:BTCUSDT", interval="1m", duration_sec=0.02, post_stop_wait_sec=0.0,
            )
        )["report"]
        self.assertEqual(res["stop_completed"], ["quote_sub"])
        self.assertIn("bstop boom", res["stop_errors"]["bar_sub"])
        self.assertEqual(res["iter_tasks_finished_cleanly"], ["quote_iter", "bar_iter"])
        self.assertEqual(res["leaked_python_tasks"], 0)

    def test_07_bar_stop_times_out_records_error_and_cleans_iters(self) -> None:
        qsub = _FakeSubscription(["q1"])
        bsub = _FakeSubscription(["b1"], stop_delay=2.0)

        async def _sq(_syms: object, callback: object = None) -> _FakeSubscription:
            return qsub

        async def _sb(_syms: object, interval: object = None, callback: object = None) -> _FakeSubscription:
            return bsub

        res = asyncio.run(
            probes.run_streaming_probe_session(
                subscribe_quotes_fn=_sq, subscribe_bars_fn=_sb,
                symbol="BINANCE:BTCUSDT", interval="1m",
                duration_sec=0.02, stop_timeout_sec=0.05, post_stop_wait_sec=0.0,
            )
        )["report"]
        self.assertEqual(res["stop_completed"], ["quote_sub"])
        self.assertIn("TimeoutError", res["stop_errors"]["bar_sub"])
        self.assertEqual(res["leaked_python_tasks"], 0)

    def test_08_iterator_drain_raises_records_error_and_cleans_all(self) -> None:
        qsub = _FakeSubscription(["q1"], iter_error=RuntimeError("drain crash"))
        bsub = _FakeSubscription(["b1"])

        async def _sq(_syms: object, callback: object = None) -> _FakeSubscription:
            return qsub

        async def _sb(_syms: object, interval: object = None, callback: object = None) -> _FakeSubscription:
            return bsub

        res = asyncio.run(
            probes.run_streaming_probe_session(
                subscribe_quotes_fn=_sq, subscribe_bars_fn=_sb,
                symbol="BINANCE:BTCUSDT", interval="1m", duration_sec=0.02, post_stop_wait_sec=0.0,
            )
        )["report"]
        self.assertEqual(res["stop_completed"], ["quote_sub", "bar_sub"])
        self.assertIn("drain crash", res["iter_errors"]["quote_iter"])
        self.assertIn("bar_iter", res["iter_tasks_finished_cleanly"])
        self.assertEqual(res["leaked_python_tasks"], 0)

    def test_09_cancel_while_iterators_active_cancels_hanging_tasks(self) -> None:
        qsub = _FakeSubscription(["q1"], hang_iter=True)
        bsub = _FakeSubscription(["b1"], hang_iter=True)

        async def _sq(_syms: object, callback: object = None) -> _FakeSubscription:
            return qsub

        async def _sb(_syms: object, interval: object = None, callback: object = None) -> _FakeSubscription:
            return bsub

        async def _run() -> dict:
            t = asyncio.create_task(
                probes.run_streaming_probe_session(
                    subscribe_quotes_fn=_sq, subscribe_bars_fn=_sb,
                    symbol="BINANCE:BTCUSDT", interval="1m",
                    duration_sec=5.0, iter_drain_timeout_sec=0.05, post_stop_wait_sec=0.0,
                )
            )
            await asyncio.sleep(0.05)
            t.cancel()
            return (await t)["report"]

        res = asyncio.run(_run())
        self.assertTrue(res["cancelled_during_run"])
        self.assertEqual(res["stop_completed"], ["quote_sub", "bar_sub"])
        self.assertEqual(sorted(res["iter_tasks_cancelled"]), ["bar_iter", "quote_iter"])
        self.assertEqual(res["leaked_python_tasks"], 0)

    def test_10_callback_exception_counters_and_real_trampoline_bug(self) -> None:
        async def _sq(_syms: object, callback: object = None) -> _FakeSubscription:
            return _FakeSubscription(
                ["q1", "q2", "q3"],
                callback=callback,
                call_cb_on_start=True,
                cb_items=["q1", "q2", "q3"],
            )

        res = asyncio.run(
            probes.run_callback_exception_probe(
                subscribe_quotes_fn=_sq, symbol="BINANCE:BTCUSDT", wait_sec=0.05
            )
        )
        self.assertEqual(res["cb_invocations"], 3)
        self.assertEqual(res["cb_exceptions_raised"], 1)
        self.assertTrue(res["first_exc_fired"])
        self.assertEqual(res["cb_subsequent_invocations_after_exc"], 2)
        self.assertTrue(res["subsequent_delivery_observed"])
        self.assertTrue(res["stop_ok"])
        self.assertEqual(res["leaked_python_tasks"], 0)

        # Directly reproduce the real upstream tradingview/_trampoline.py bug on Python 3.14!
        if callback_trampoline is not None:
            def _boom(_x: object) -> None:
                raise RuntimeError("boom")

            with self.assertRaises(TypeError) as ctx:
                callback_trampoline(_boom, "item")
            self.assertIn("UnraisableHookArgs", str(ctx.exception))

    def test_11_exception_before_second_iterator_task_cleans_up_both_subs(self) -> None:
        from unittest.mock import patch

        qsub = _FakeSubscription(["q1"])
        bsub = _FakeSubscription(["b1"])

        async def _sq(_syms: object, callback: object = None) -> _FakeSubscription:
            return qsub

        async def _sb(_syms: object, interval: object = None, callback: object = None) -> _FakeSubscription:
            return bsub

        real_create_task = asyncio.create_task
        calls = 0

        def _flaky_create_task(coro: object, *args: object, **kwargs: object) -> asyncio.Task:
            nonlocal calls
            calls += 1
            if calls == 2:
                coro.close()  # type: ignore[attr-defined]
                raise RuntimeError("second create_task failed")
            return real_create_task(coro, *args, **kwargs)  # type: ignore[arg-type]

        async def _run() -> dict:
            with patch.object(asyncio, "create_task", side_effect=_flaky_create_task):
                return (
                    await probes.run_streaming_probe_session(
                        subscribe_quotes_fn=_sq, subscribe_bars_fn=_sb,
                        symbol="BINANCE:BTCUSDT", interval="1m", duration_sec=0.05, post_stop_wait_sec=0.0,
                    )
                )["report"]

        res = asyncio.run(_run())
        self.assertIn("second create_task failed", res["setup_error"])
        self.assertEqual(res["stop_completed"], ["quote_sub", "bar_sub"])
        self.assertEqual(res["iter_tasks_created"], ["quote_iter"])
        self.assertEqual(res["leaked_python_tasks"], 0)


if __name__ == "__main__":
    unittest.main()
