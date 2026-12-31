"""Regression checks for the local prefetch verifier."""
import datetime as dt
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import verify_phase7_prefetch as prefetch


class PrefetchTests(unittest.TestCase):
    def test_context_partition_is_required(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(prefetch, "SYMBOLS", ()), \
                patch.object(prefetch, "MarketDataCache") as factory:
            cache = factory.return_value
            cache._calendar_meta_path.side_effect = lambda _, year, importance: Path(tmp) / str(year)
            cache._validate_aux_pointer.return_value = pd.DataFrame({"country": ["US"]})
            for year in range(2021, 2027):
                (Path(tmp) / str(year)).write_text('{"snapshot_sha256":"fixture"}')
            with self.assertRaisesRegex(FileNotFoundError, "2027"):
                prefetch.verify(Path(tmp), dt.date(2021, 12, 31), dt.date(2026, 11, 30), dt.date(2026, 12, 30))

    def test_cli_cache_precedence(self):
        args = ["verify", "--start", "2021-12-31", "--hourly-start", "2026-11-30", "--end", "2026-12-30"]
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {"QUANT_TV_CACHE_ROOT": tmp}), \
                patch.object(prefetch, "verify", return_value={}) as verify:
            for extra, expected in [([], Path(tmp).resolve()), (["--cache-root", "data"], Path("data"))]:
                with patch.object(sys, "argv", args + extra):
                    prefetch.main()
                self.assertEqual(verify.call_args.kwargs["cache_root"], expected)
