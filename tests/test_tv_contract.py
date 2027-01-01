"""Phase 0 binding contract, strict mock-validator, and runtime Probe 2 offline tests.

Separates:
  1. Source-level contract checks against the read-only pinned `tradingview-rs` checkout
     (`5794fe4a6f0cfc94383d588f59a389b2ab193389`).
  2. Offline runtime binding contract checks against the installed `tradingview-rs 0.4.7`
     module (distinguishing `missing_module` vs broken native/ABI load failure!).
  3. Strict mock validators (`validate_binding_call`, `validate_mock_return`,
     `assert_valid_pagination_stop`) enforcing exact `0.4.7` stub signatures and shapes.
"""

from __future__ import annotations

import ast
import asyncio
import base64
import csv
import hashlib
import importlib.metadata
import inspect
import io
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest
from typing import Any
from urllib.parse import unquote, urlparse

import numpy as np
import pandas as pd

REPO_ROOT = Path(__file__).resolve().parent.parent
APPROVED_WHEELS_PATH = REPO_ROOT / "docs" / "tradingview-rs" / "approved_wheels.json"
TV_RS_ROOT = Path(os.environ.get("TV_RS_ROOT", "/Users/jasonpham/tradingview-rs/tradingview-rs"))
EXPECTED_TV_RS_COMMIT = "5794fe4a6f0cfc94383d588f59a389b2ab193389"
EXPECTED_TV_RS_VERSION = "0.4.7"

if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
if str(REPO_ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "scripts"))

import phase0_probes  # noqa: E402
from tests.fixtures.synthetic_ohlcv import make_equal_quarter_fundamentals  # noqa: E402

# Distinguish genuinely absent package from a broken native wheel/ABI error.
TV_IMPORT_STATUS: str
TV_IMPORT_ERROR: str | None = None
try:
    import tradingview as tv  # type: ignore[import-not-found]
except ModuleNotFoundError as _exc:
    if getattr(_exc, "name", None) == "tradingview":
        tv = None  # type: ignore[assignment]
        TV_IMPORT_STATUS = "missing_module"
        TV_IMPORT_ERROR = f"{type(_exc).__name__}: {_exc}"
    else:
        tv = None  # type: ignore[assignment]
        TV_IMPORT_STATUS = "broken_native_binding"
        TV_IMPORT_ERROR = f"{type(_exc).__name__}: {_exc}"
except (ImportError, OSError) as _exc:
    tv = None  # type: ignore[assignment]
    TV_IMPORT_STATUS = "broken_native_binding"
    TV_IMPORT_ERROR = f"{type(_exc).__name__}: {_exc}"
else:
    TV_IMPORT_STATUS = "installed_ok"


EXPECTED_PAGINATION_STOPS: frozenset[str] = frozenset(
    {
        "reached_from",
        "reached_max_bars",
        "max_pages",
        "end_of_history",
        "bar_limit",
        "no_more_data",
        "timeout",
        "connection_closed",
    }
)

EXPECTED_ENUM_NAMES: tuple[str, ...] = (
    "Interval",
    "FinancialPeriod",
    "EconomicImportance",
    "DataServer",
    "MarketAdjustment",
    "SessionType",
)

EXPECTED_EXCEPTIONS: tuple[str, ...] = (
    "TradingViewError",
    "AuthenticationError",
    "SymbolNotFoundError",
    "ConnectionError",
    "TimeoutError",
    "RateLimitError",
    "ProtocolError",
    "IncompleteHistoryError",
)

ALLOWED_INTERVALS: tuple[str, ...] = ("1m", "5m", "15m", "1h", "4h", "1D", "1W")
BLACKLISTED_INTERVALS: tuple[str, ...] = ("3h",)

REQUIRED_LOWERCASE_FUND_IDS: tuple[str, ...] = (
    "total_revenue",
    "earnings_per_share_diluted",
    "net_margin",
    "return_on_equity",
    "free_cash_flow",
    "total_debt",
    "total_equity",
)

# Exact parameter contracts derived from pinned tradingview-py 0.4.7 __init__.pyi
_BINDING_CALL_SPECS: dict[str, dict[str, Any]] = {
    "TradingViewClient": {
        "positional": [("auth_token", False)],
        "kwonly": {"server"},
        "enum_args": {"server": "DataServer"},
    },
    "from_cookies": {
        "positional": [("cookies_json", True)],
        "kwonly": {"server"},
        "enum_args": {"server": "DataServer"},
    },
    "export_cookies": {"positional": [], "kwonly": set(), "enum_args": {}},
    "get_tradingview_token": {"positional": [], "kwonly": set(), "enum_args": {}},
    "get_historical": {
        "positional": [
            ("symbol", True),
            ("exchange", True),
            ("interval", False),
            ("n_bars", False),
            ("with_replay", False),
            ("as_dataframe", False),
        ],
        "kwonly": {
            "server", "from_timestamp", "max_bars", "max_pages",
            "page_size", "page_delay", "adjustment", "session_type",
            "currency", "allow_partial", "drop_incomplete_last_bar",
        },
        "enum_args": {
            "interval": "Interval",
            "server": "DataServer",
            "adjustment": "MarketAdjustment",
            "session_type": "SessionType",
        },
    },
    "get_historical_batch": {
        "positional": [
            ("symbols", True),
            ("interval", False),
            ("n_bars", False),
            ("max_concurrency", False),
            ("as_dataframe", False),
        ],
        "kwonly": {
            "server", "from_timestamp", "max_bars", "max_pages",
            "page_size", "page_delay", "adjustment", "session_type",
            "currency", "allow_partial", "drop_incomplete_last_bar",
        },
        "enum_args": {
            "interval": "Interval",
            "server": "DataServer",
            "adjustment": "MarketAdjustment",
            "session_type": "SessionType",
        },
    },
    "get_fundamental": {
        "positional": [
            ("symbol", True),
            ("exchange", True),
            ("fund_id", True),
            ("period", False),
            ("n_bars", False),
            ("as_dataframe", False),
        ],
        "kwonly": {"server"},
        "enum_args": {"period": "FinancialPeriod", "server": "DataServer"},
    },
    "get_economic_calendar": {
        "positional": [
            ("countries", False),
            ("from_timestamp", False),
            ("to_timestamp", False),
            ("min_importance", False),
            ("as_dataframe", False),
        ],
        "kwonly": set(),
        "enum_args": {"min_importance": "EconomicImportance"},
    },
    "subscribe_quotes": {
        "positional": [("symbols", True), ("callback", False)],
        "kwonly": {"server"},
        "enum_args": {"server": "DataServer"},
    },
    "subscribe_bars": {
        "positional": [("symbols", True), ("interval", False), ("callback", False)],
        "kwonly": {"server"},
        "enum_args": {"interval": "Interval", "server": "DataServer"},
    },
}


def _pep376_sha256_b64(raw: bytes) -> str:
    return base64.urlsafe_b64encode(hashlib.sha256(raw).digest()).rstrip(b"=").decode("ascii")


def verify_installed_distribution_provenance(
    *,
    dist_version: str,
    mod_path: Path,
    ext_path: Path,
    expected_prefix: Path,
    direct_url_raw: str | None,
    record_text: str | None,
    site_packages_root: Path,
    approved_manifest: dict[str, Any],
    expected_version: str = EXPECTED_TV_RS_VERSION,
    expected_commit: str = EXPECTED_TV_RS_COMMIT,
) -> dict[str, Any]:
    """Strictly verifies installed tradingview-rs provenance against an independent manifest (C-10)."""
    if dist_version != expected_version:
        raise AssertionError(f"Distribution version {dist_version!r} != expected {expected_version!r}")

    pref_res = expected_prefix.resolve()
    mod_res = mod_path.resolve()
    ext_res = ext_path.resolve()
    if not mod_res.is_relative_to(pref_res):
        raise AssertionError(f"Module path {mod_res} escapes expected prefix {pref_res}")
    if not ext_res.is_relative_to(pref_res):
        raise AssertionError(f"Native extension {ext_res} escapes expected prefix {pref_res}")

    if not direct_url_raw:
        raise AssertionError("Missing direct_url.json provenance metadata")
    try:
        du = json.loads(direct_url_raw)
    except json.JSONDecodeError as exc:
        raise AssertionError(f"Malformed direct_url.json: {exc}") from exc
    if not isinstance(du, dict) or not du:
        raise AssertionError("direct_url.json must be a non-empty JSON object")

    matched_build: dict[str, Any] | None = None
    route: str
    if "vcs_info" in du:
        vcs = du.get("vcs_info")
        if not isinstance(vcs, dict) or vcs.get("vcs") != "git":
            raise AssertionError(f"Unsupported vcs_info in direct_url.json: {vcs!r}")
        if vcs.get("commit_id") != expected_commit:
            raise AssertionError(f"VCS commit_id {vcs.get('commit_id')!r} != expected {expected_commit!r}")
        route = "vcs_git"
    elif "archive_info" in du:
        ai = du.get("archive_info")
        if not isinstance(ai, dict):
            raise AssertionError(f"Malformed archive_info in direct_url.json: {ai!r}")
        hashes = ai.get("hashes") or {}
        wheel_sha = hashes.get("sha256")
        if not wheel_sha and isinstance(ai.get("hash"), str) and ai["hash"].startswith("sha256="):
            wheel_sha = ai["hash"].split("=", 1)[1]
        if not wheel_sha or not isinstance(wheel_sha, str) or len(wheel_sha) != 64:
            raise AssertionError(f"Missing or malformed wheel sha256 in direct_url.json: {du!r}")
        approved = [
            b for b in approved_manifest.get("approved_builds", [])
            if b.get("wheel_sha256") == wheel_sha and b.get("source_commit") == expected_commit
        ]
        if not approved:
            raise AssertionError(
                f"Installed wheel sha256={wheel_sha!r} is NOT approved for commit {expected_commit} "
                f"in approved_wheels.json"
            )
        matched_build = approved[0]
        url = str(du.get("url") or "")
        if url.startswith("file://"):
            wheel_file = Path(unquote(urlparse(url).path))
            if wheel_file.is_file():
                actual_file_sha = hashlib.sha256(wheel_file.read_bytes()).hexdigest()
                if actual_file_sha != wheel_sha:
                    raise AssertionError(
                        f"Local wheel file {wheel_file} sha256 {actual_file_sha} != direct_url {wheel_sha}"
                    )
        route = "approved_local_wheel"
    else:
        raise AssertionError(f"Unsupported direct_url.json provenance (neither vcs_info nor archive_info): {du!r}")

    # Verify installed native extension against PEP 376 RECORD digest + size
    if not record_text:
        raise AssertionError("Missing PEP 376 RECORD metadata")
    sp_res = site_packages_root.resolve()
    ext_rel = ext_res.relative_to(sp_res).as_posix()
    rec_entry = None
    for row in csv.reader(io.StringIO(record_text)):
        if row and row[0] == ext_rel:
            rec_entry = row
            break
    if rec_entry is None or len(rec_entry) < 3 or not rec_entry[1].startswith("sha256="):
        raise AssertionError(f"Native extension {ext_rel!r} missing valid sha256 entry in RECORD")
    ext_bytes = ext_res.read_bytes()
    actual_b64 = _pep376_sha256_b64(ext_bytes)
    expected_b64 = rec_entry[1].split("=", 1)[1]
    if actual_b64 != expected_b64 or str(len(ext_bytes)) != str(rec_entry[2]):
        raise AssertionError(
            f"Native extension RECORD integrity mismatch for {ext_rel}: "
            f"actual=({actual_b64}, {len(ext_bytes)}) != RECORD=({expected_b64}, {rec_entry[2]})"
        )

    actual_ext_hex = hashlib.sha256(ext_bytes).hexdigest()
    if matched_build is not None and matched_build.get("native_ext_sha256"):
        if actual_ext_hex != matched_build["native_ext_sha256"]:
            raise AssertionError(
                f"Native extension sha256 {actual_ext_hex} != approved manifest "
                f"{matched_build['native_ext_sha256']}"
            )

    return {
        "route": route,
        "version": dist_version,
        "commit": expected_commit,
        "native_ext_sha256": actual_ext_hex,
        "build_id": matched_build["build_id"] if matched_build else None,
    }


def assert_valid_pagination_stop(value: str | None) -> None:
    """Strict mock validator rejecting invented PaginationStop aliases."""
    if value is not None and value not in EXPECTED_PAGINATION_STOPS:
        raise AssertionError(
            f"Invalid PaginationStop {value!r}; allowed: {sorted(EXPECTED_PAGINATION_STOPS)} + [None]"
        )


def validate_binding_call(method_name: str, args: tuple[Any, ...] = (), kwargs: dict[str, Any] | None = None) -> None:
    """Strict validator rejecting arbitrary unsupported kwargs, missing mandatory args,
    keyword-only args passed positionally, duplicate bindings, invalid enum types,
    and blacklisted `Interval.ThreeHours`.
    """
    kw = dict(kwargs or {})
    if method_name not in _BINDING_CALL_SPECS:
        raise AssertionError(f"Unknown binding method {method_name!r}")
    spec = _BINDING_CALL_SPECS[method_name]
    pos_spec: list[tuple[str, bool]] = spec["positional"]
    kwonly_spec: set[str] = spec["kwonly"]
    enum_args: dict[str, str] = spec["enum_args"]

    if len(args) > len(pos_spec):
        raise AssertionError(
            f"{method_name} received {len(args)} positional args (max {len(pos_spec)}); "
            f"keyword-only params {sorted(kwonly_spec)} cannot be passed positionally"
        )

    bound: dict[str, Any] = {}
    for (pname, _req), val in zip(pos_spec, args):
        bound[pname] = val

    pos_names = {p for p, _ in pos_spec}
    allowed_kw = pos_names | kwonly_spec
    unknown_kw = set(kw.keys()) - allowed_kw
    if unknown_kw:
        raise AssertionError(f"{method_name} received unsupported kwarg(s): {sorted(unknown_kw)}")

    for k, v in kw.items():
        if k in bound:
            raise AssertionError(f"{method_name} received duplicate argument {k!r} (positional and keyword)")
        bound[k] = v

    missing = [pname for pname, req in pos_spec if req and pname not in bound]
    if missing:
        raise AssertionError(f"{method_name} missing mandatory argument(s): {missing}")

    if tv is not None:
        for arg_name, enum_name in enum_args.items():
            if arg_name in bound and bound[arg_name] is not None:
                expected_cls = getattr(tv, enum_name)
                val = bound[arg_name]
                if not isinstance(val, expected_cls):
                    raise AssertionError(
                        f"{method_name}.{arg_name} must be {enum_name} (or None), got {type(val).__name__}: {val!r}"
                    )
                if enum_name == "Interval" and val == tv.Interval.ThreeHours:
                    raise AssertionError(
                        f"{method_name}.{arg_name}: Interval.ThreeHours is blacklisted due to upstream ThreeHours->TwoHours bug"
                    )


def assert_valid_binding_kwargs(method_name: str, kwargs: dict[str, Any]) -> None:
    """Backward-compatible wrapper around validate_binding_call."""
    validate_binding_call(method_name, (), kwargs)


def validate_mock_return(method_name: str, result: Any) -> None:
    """Strict mock-return contract validator matching tradingview-rs 0.4.7 types."""
    if tv is None:
        raise AssertionError("tradingview runtime required for return-contract validation")
    if method_name == "get_historical":
        if not isinstance(result, tv.HistoricalSeries):
            raise AssertionError(f"get_historical mock must return HistoricalSeries, got {type(result).__name__}")
        assert_valid_pagination_stop(result.pagination_stop)
    elif method_name == "get_historical_batch":
        if not isinstance(result, tv.HistoricalBatch) or not isinstance(result, dict):
            raise AssertionError(f"get_historical_batch mock must return HistoricalBatch(dict), got {type(result).__name__}")
        if not hasattr(result, "failed") or not isinstance(result.failed, dict):
            raise AssertionError("HistoricalBatch mock must expose dict `.failed`")
        for key, val in result.items():
            if ":" not in key:
                raise AssertionError(f"HistoricalBatch key {key!r} must be canonical EXCHANGE:SYMBOL")
            if not isinstance(val, tv.HistoricalSeries):
                raise AssertionError(f"HistoricalBatch[{key!r}] must be HistoricalSeries, got {type(val).__name__}")
            assert_valid_pagination_stop(val.pagination_stop)
    elif method_name == "get_fundamental":
        if not isinstance(result, tv.FundamentalSeries):
            raise AssertionError(f"get_fundamental mock must return FundamentalSeries, got {type(result).__name__}")
    elif method_name == "get_economic_calendar":
        if not isinstance(result, list) or not all(isinstance(x, tv.EconomicEvent) for x in result):
            raise AssertionError("get_economic_calendar mock must return list[EconomicEvent]")


@unittest.skipUnless(TV_RS_ROOT.exists(), "Read-only tradingview-rs source checkout not present")
class TestTradingViewSourceContracts(unittest.TestCase):
    """VERIFIED — SOURCE checks against read-only tradingview-rs @ 5794fe4a."""

    def test_upstream_checkout_commit_and_versions_match_pin(self) -> None:
        gp = subprocess.run(
            ["git", "-C", str(TV_RS_ROOT), "rev-parse", "HEAD"],
            capture_output=True,
            text=True,
            timeout=10,
            check=True,
        )
        self.assertEqual(gp.stdout.strip(), EXPECTED_TV_RS_COMMIT)
        core_toml = (TV_RS_ROOT / "crates" / "tradingview" / "Cargo.toml").read_text()
        py_toml = (TV_RS_ROOT / "crates" / "tradingview-py" / "Cargo.toml").read_text()
        py_proj = (TV_RS_ROOT / "crates" / "tradingview-py" / "pyproject.toml").read_text()
        self.assertIn('version = "0.5.0"', core_toml)
        self.assertIn('version = "0.4.7"', py_toml)
        self.assertIn('version = "0.4.7"', py_proj)

    def test_stub_pagination_stop_exact_8_literals(self) -> None:
        pyi = (TV_RS_ROOT / "crates" / "tradingview-py" / "python" / "tradingview" / "__init__.pyi").read_text()
        m = re.search(r"PaginationStop:\s*TypeAlias\s*=\s*Literal\[(.*?)\]", pyi, re.S)
        self.assertIsNotNone(m, "PaginationStop Literal not found in __init__.pyi")
        found = set(re.findall(r'"([^"]+)"', m.group(1)))  # type: ignore[union-attr]
        self.assertEqual(found, EXPECTED_PAGINATION_STOPS)

        result_rs = (TV_RS_ROOT / "crates" / "tradingview" / "src" / "historical" / "result.rs").read_text()
        rs_block = re.search(r"pub fn as_str\(&self\) -> &'static str \{(.*?)\n    \}", result_rs, re.S)
        self.assertIsNotNone(rs_block)
        rs_found = set(re.findall(r'=>\s*"([^"]+)"', rs_block.group(1)))  # type: ignore[union-attr]
        self.assertEqual(rs_found, EXPECTED_PAGINATION_STOPS)

    def test_stub_signatures_and_no_timeout_secs(self) -> None:
        pyi = (TV_RS_ROOT / "crates" / "tradingview-py" / "python" / "tradingview" / "__init__.pyi").read_text()
        self.assertNotIn("timeout_secs", pyi)
        tree = ast.parse(pyi)
        client_cls = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "TradingViewClient")
        methods: dict[str, ast.FunctionDef | ast.AsyncFunctionDef] = {
            n.name: n for n in client_cls.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
        }

        def _args(fn: ast.FunctionDef | ast.AsyncFunctionDef) -> list[str]:
            return [a.arg for a in fn.args.args]

        def _kwonly(fn: ast.FunctionDef | ast.AsyncFunctionDef) -> list[str]:
            return [a.arg for a in fn.args.kwonlyargs]

        self.assertEqual(_args(methods["__init__"]), ["self", "auth_token"])
        self.assertEqual(_kwonly(methods["__init__"]), ["server"])
        self.assertEqual(_args(methods["from_cookies"]), ["cls", "cookies_json"])
        self.assertEqual(_kwonly(methods["from_cookies"]), ["server"])
        self.assertEqual(_args(methods["export_cookies"]), ["self"])
        self.assertEqual(_args(methods["get_tradingview_token"]), ["self"])
        self.assertEqual(_args(methods["get_historical"])[:6], ["self", "symbol", "exchange", "interval", "n_bars", "with_replay"])
        self.assertIn("drop_incomplete_last_bar", _kwonly(methods["get_historical"]))
        self.assertNotIn("to_timestamp", _kwonly(methods["get_historical"]))
        self.assertEqual(_args(methods["get_historical_batch"])[:5], ["self", "symbols", "interval", "n_bars", "max_concurrency"])
        self.assertEqual(_args(methods["get_fundamental"])[:6], ["self", "symbol", "exchange", "fund_id", "period", "n_bars"])
        self.assertEqual(_args(methods["get_economic_calendar"])[:5], ["self", "countries", "from_timestamp", "to_timestamp", "min_importance"])
        self.assertEqual(_args(methods["subscribe_quotes"])[:3], ["self", "symbols", "callback"])
        self.assertEqual(_args(methods["subscribe_bars"])[:4], ["self", "symbols", "interval", "callback"])
        self.assertIn("stop", {n.name for n in next(c for c in tree.body if isinstance(c, ast.ClassDef) and c.name == "QuoteSubscription").body if isinstance(n, ast.AsyncFunctionDef)})
        self.assertIn("stop", {n.name for n in next(c for c in tree.body if isinstance(c, ast.ClassDef) and c.name == "BarSubscription").body if isinstance(n, ast.AsyncFunctionDef)})

    def test_upstream_known_defects_still_present_in_source(self) -> None:
        enums_rs = (TV_RS_ROOT / "crates" / "tradingview-py" / "src" / "models" / "enums.rs").read_text()
        self.assertIn("Interval::ThreeHours => tradingview::models::Interval::TwoHours", enums_rs)
        pyclass_attrs = re.findall(r"#\[pyclass\(([^)]+)\)\]\s*#\[derive[^\]]+\]\s*pub enum (\w+)", enums_rs)
        self.assertEqual(len(pyclass_attrs), 6)
        for attrs, name in pyclass_attrs:
            self.assertIn(name, EXPECTED_ENUM_NAMES)
            self.assertNotIn("hash", attrs)

        streaming_rs = (TV_RS_ROOT / "crates" / "tradingview-py" / "src" / "streaming.rs").read_text()
        ws_rs = (TV_RS_ROOT / "crates" / "tradingview" / "src" / "live" / "websocket.rs").read_text()
        client_rs = (TV_RS_ROOT / "crates" / "tradingview-py" / "src" / "client.rs").read_text()
        self.assertIn("self.handle_events(TradingViewDataEvent::OnQuoteData, message);", streaming_rs)
        self.assertIn("handler.handle_quote_data(&message.p);", ws_rs)
        self.assertIn("unwrap_or_else(|| chrono::Utc::now().timestamp())", streaming_rs)
        self.assertIn("mpsc::channel::<QuoteTick>(1024)", client_rs)
        self.assertIn("mpsc::channel::<CandleUpdate>(1024)", client_rs)
        sub_bars_body = client_rs.split("pub fn subscribe_bars")[1].split("pub fn get_fundamental")[0]
        self.assertNotIn("session_type", sub_bars_body)
        self.assertNotIn("adjustment", sub_bars_body)

    def test_fundamental_registry_is_case_sensitive_lowercase_source(self) -> None:
        """NOTE: Local lowercase string check alone does NOT prove registry membership.
        Source check verifies binary_search_by sensitivity; live Probe 3 verifies actual upstream IDs."""
        reg_rs = (TV_RS_ROOT / "crates" / "tradingview" / "src" / "fundamental" / "registry.rs").read_text()
        self.assertIn("binary_search_by", reg_rs)
        for fid in REQUIRED_LOWERCASE_FUND_IDS:
            self.assertEqual(fid, fid.lower())
        for iv in BLACKLISTED_INTERVALS:
            self.assertNotIn(iv, ALLOWED_INTERVALS)

    def test_exceptions_and_historical_batch_source_contract(self) -> None:
        errors_rs = (TV_RS_ROOT / "crates" / "tradingview-py" / "src" / "errors.rs").read_text()
        for exc_name in EXPECTED_EXCEPTIONS:
            self.assertRegex(errors_rs, rf'm\.add\(\s*"{exc_name}"')
        batch_py = (TV_RS_ROOT / "crates" / "tradingview-py" / "python" / "tradingview" / "_batch.py").read_text()
        self.assertIn("class HistoricalBatch(dict[str, Any]):", batch_py)
        self.assertIn("self.failed = dict(failed or {})", batch_py)

    def test_synthetic_equal_quarter_fixture_preserves_duplicates(self) -> None:
        pts = make_equal_quarter_fundamentals()
        self.assertEqual(len(pts), 8)
        self.assertEqual(pts[1]["value"], pts[2]["value"])
        self.assertEqual(pts[4]["value"], pts[5]["value"])
        self.assertEqual(pts[5]["value"], pts[6]["value"])
        self.assertEqual(len({p["timestamp"] for p in pts}), 8)


class TestTradingViewRuntimeContracts(unittest.TestCase):
    """VERIFIED — OFFLINE RUNTIME checks against installed tradingview-rs 0.4.7.

    NEVER skips silently when tradingview fails to load due to ABI/dyld error.
    """

    def setUp(self) -> None:
        if TV_IMPORT_STATUS == "broken_native_binding":
            self.fail(f"Broken native tradingview binding (NOT an optional skip!): {TV_IMPORT_ERROR}")
        if TV_IMPORT_STATUS != "installed_ok":
            self.skipTest(f"BLOCKED: tradingview-rs 0.4.7 not installed ({TV_IMPORT_ERROR})")

    def test_distribution_version_provenance_and_module_origin(self) -> None:
        dist = importlib.metadata.distribution("tradingview-rs")
        manifest = json.loads(APPROVED_WHEELS_PATH.read_text())
        mod_path = Path(tv.__file__).resolve()
        ext_path = Path(tv._tradingview.__file__).resolve()
        site_packages_root = mod_path.parent.parent
        res = verify_installed_distribution_provenance(
            dist_version=dist.version,
            mod_path=mod_path,
            ext_path=ext_path,
            expected_prefix=Path(sys.prefix),
            direct_url_raw=dist.read_text("direct_url.json"),
            record_text=dist.read_text("RECORD"),
            site_packages_root=site_packages_root,
            approved_manifest=manifest,
        )
        self.assertEqual(res["version"], EXPECTED_TV_RS_VERSION)
        self.assertEqual(res["commit"], EXPECTED_TV_RS_COMMIT)
        self.assertIn(res["route"], ("approved_local_wheel", "vcs_git"))

    def test_all_6_enums_empirically_unhashable_and_not_dict_keys(self) -> None:
        """Records exact empirical runtime behavior: ALL 6 PyO3 enums raise TypeError."""
        for enum_name in EXPECTED_ENUM_NAMES:
            cls = getattr(tv, enum_name)
            member = next(v for k, v in vars(cls).items() if not k.startswith("_") and isinstance(v, cls))
            with self.assertRaises(TypeError) as ctx_h:
                _ = hash(member)
            self.assertIn("unhashable type", str(ctx_h.exception))
            with self.assertRaises(TypeError) as ctx_d:
                _ = {member: "canonical"}
            self.assertIn("unhashable type", str(ctx_d.exception))

    def test_public_method_signatures_and_auth_cookie_contracts(self) -> None:
        # Runtime signatures exposed by PyO3 (note __init__ exposes (*args, **kwargs))
        sig_fc = inspect.signature(tv.TradingViewClient.from_cookies)
        self.assertEqual(list(sig_fc.parameters.keys()), ["cookies_json", "server"])
        self.assertEqual(sig_fc.parameters["server"].kind, inspect.Parameter.KEYWORD_ONLY)

        sig_gh = inspect.signature(tv.TradingViewClient.get_historical)
        self.assertEqual(
            list(sig_gh.parameters.keys())[:7],
            ["self", "symbol", "exchange", "interval", "n_bars", "with_replay", "as_dataframe"],
        )
        self.assertIn("drop_incomplete_last_bar", sig_gh.parameters)
        self.assertEqual(sig_gh.parameters["drop_incomplete_last_bar"].kind, inspect.Parameter.KEYWORD_ONLY)
        self.assertNotIn("timeout_secs", sig_gh.parameters)
        self.assertNotIn("to_timestamp", sig_gh.parameters)

        sig_gb = inspect.signature(tv.TradingViewClient.get_historical_batch)
        self.assertEqual(sig_gb.parameters["max_concurrency"].default, 4)

        sig_gf = inspect.signature(tv.TradingViewClient.get_fundamental)
        self.assertEqual(list(sig_gf.parameters.keys())[:7], ["self", "symbol", "exchange", "fund_id", "period", "n_bars", "as_dataframe"])
        self.assertEqual(sig_gf.parameters["n_bars"].default, 20)

        sig_ec = inspect.signature(tv.TradingViewClient.get_economic_calendar)
        self.assertEqual(list(sig_ec.parameters.keys())[:6], ["self", "countries", "from_timestamp", "to_timestamp", "min_importance", "as_dataframe"])

        sig_sq = inspect.signature(tv.TradingViewClient.subscribe_quotes)
        self.assertEqual(list(sig_sq.parameters.keys()), ["self", "symbols", "callback", "server"])
        sig_sb = inspect.signature(tv.TradingViewClient.subscribe_bars)
        self.assertEqual(list(sig_sb.parameters.keys()), ["self", "symbols", "interval", "callback", "server"])

        self.assertTrue(callable(tv.QuoteSubscription.stop))
        self.assertTrue(callable(tv.BarSubscription.stop))

        # Getter-only auth_token and safe synthetic cookies round-trip (zero real secrets)
        c = tv.TradingViewClient(server=tv.DataServer.ProData)
        self.assertIsNone(c.auth_token)
        self.assertFalse(c.is_authenticated)
        self.assertEqual(c.server, tv.DataServer.ProData)
        with self.assertRaises(AttributeError):
            c.auth_token = "mutated"  # type: ignore[misc]
        with self.assertRaises(tv.AuthenticationError):
            c.export_cookies()

        async def _check_anon_token() -> None:
            with self.assertRaises(tv.AuthenticationError):
                await c.get_tradingview_token()

        asyncio.run(_check_anon_token())

        fc = tv.TradingViewClient.from_cookies(
            json.dumps({"session": "SYNTH_SESS", "session_signature": "SYNTH_SIG"}),
            server=tv.DataServer.ProData,
        )
        exported = json.loads(fc.export_cookies())
        self.assertEqual(exported["session"], "SYNTH_SESS")
        self.assertEqual(exported["session_signature"], "SYNTH_SIG")
        self.assertFalse(fc.is_authenticated)  # No auth_token yet until token refresh

        with self.assertRaises(ValueError):
            tv.TradingViewClient.from_cookies("not-json")
        with self.assertRaises(tv.AuthenticationError):
            tv.TradingViewClient.from_cookies(json.dumps({"session": "", "session_signature": ""}))

    def test_strict_mock_validators_catch_all_invalid_patterns(self) -> None:
        # Valid calls pass
        validate_binding_call("TradingViewClient", (), {"server": tv.DataServer.ProData})
        validate_binding_call("get_historical", ("SPY", "AMEX"), {"interval": tv.Interval.OneDay, "drop_incomplete_last_bar": True})
        validate_binding_call("get_historical_batch", ([("SPY", "AMEX")],), {"max_concurrency": 4})
        validate_binding_call("get_fundamental", ("AAPL", "NASDAQ", "total_revenue"), {"period": tv.FinancialPeriod.FiscalQuarter})
        validate_binding_call("get_economic_calendar", (), {"countries": ["US"], "min_importance": tv.EconomicImportance.Medium})

        # Arbitrary unsupported kwarg rejected
        with self.assertRaises(AssertionError):
            validate_binding_call("get_historical", ("SPY", "AMEX"), {"bogus_kwarg": 123})
        with self.assertRaises(AssertionError):
            validate_binding_call("TradingViewClient", (), {"timeout_secs": 10})
        with self.assertRaises(AssertionError):
            validate_binding_call("get_historical", ("SPY", "AMEX"), {"to_timestamp": 999})
        # Missing mandatory arg rejected
        with self.assertRaises(AssertionError):
            validate_binding_call("get_historical", ("SPY",), {})
        # Keyword-only arg passed positionally rejected
        with self.assertRaises(AssertionError):
            validate_binding_call("TradingViewClient", ("tok", tv.DataServer.ProData), {})
        # Duplicate positional+keyword rejected
        with self.assertRaises(AssertionError):
            validate_binding_call("get_historical", ("SPY", "AMEX"), {"symbol": "AAPL"})
        # Invalid enum & blacklisted Interval.ThreeHours rejected
        with self.assertRaises(AssertionError):
            validate_binding_call("get_historical", ("SPY", "AMEX"), {"interval": "1D"})
        with self.assertRaises(AssertionError):
            validate_binding_call("get_historical", ("SPY", "AMEX"), {"interval": tv.Interval.ThreeHours})
        # Invalid PaginationStop rejected
        for s in EXPECTED_PAGINATION_STOPS:
            assert_valid_pagination_stop(s)
        assert_valid_pagination_stop(None)
        for bad in ("target_reached", "server_limit", "max_bars", "error"):
            with self.assertRaises(AssertionError):
                assert_valid_pagination_stop(bad)
        # Invalid return shapes rejected
        good_hs = tv.HistoricalSeries("SPY", "AMEX", tv.Interval.OneDay, [tv.Bar(1735689600, 1, 2, 0.5, 1.5, 10)], pagination_stop="reached_from")
        validate_mock_return("get_historical", good_hs)
        with self.assertRaises(AssertionError):
            validate_mock_return("get_historical", {"bars": []})
        bad_stop_hs = tv.HistoricalSeries("SPY", "AMEX", tv.Interval.OneDay, [], pagination_stop="target_reached")
        with self.assertRaises(AssertionError):
            validate_mock_return("get_historical", bad_stop_hs)
        good_batch = tv.HistoricalBatch({"AMEX:SPY": good_hs}, failed={"BAD:SYM": "SymbolNotFoundError"})
        validate_mock_return("get_historical_batch", good_batch)
        with self.assertRaises(AssertionError):
            validate_mock_return("get_historical_batch", {"AMEX:SPY": good_hs})
        with self.assertRaises(AssertionError):
            validate_mock_return("get_historical_batch", tv.HistoricalBatch({"SPY": good_hs}, failed={}))

    def test_historical_series_to_pandas_without_polars(self) -> None:
        with self.assertRaises(ModuleNotFoundError):
            __import__("polars")
        bars = [
            tv.Bar(1735689600, 100.0, 102.0, 99.0, 101.0, 0.0),
            tv.Bar(1735776000, 101.0, 103.0, 100.0, 102.5, float("nan")),
            tv.Bar(1735776000, 101.5, 104.0, 100.5, 103.0, 500.0),
        ]
        series = tv.HistoricalSeries("SPY", "AMEX", tv.Interval.OneDay, bars, pagination_stop="reached_from")
        df = series.to_pandas()
        self.assertIsInstance(df, pd.DataFrame)
        self.assertEqual(list(df.columns), ["timestamp", "open", "high", "low", "close", "volume"])
        self.assertEqual(str(df["timestamp"].dtype), "int64")
        self.assertEqual(len(df), 3)
        self.assertEqual(float(df["volume"].iloc[0]), 0.0)
        self.assertTrue(np.isnan(df["volume"].iloc[1]))
        # Duplicates are preserved natively; caller deduplicates explicitly
        self.assertEqual(int(df["timestamp"].duplicated().sum()), 1)

    def test_fundamental_series_to_pandas_preserves_equal_quarters(self) -> None:
        pts = [
            tv.FundamentalPoint(1711843200, 100.0, 0),
            tv.FundamentalPoint(1719705600, 105.0, 1),
            tv.FundamentalPoint(1727654400, 105.0, 2),
        ]
        fs = tv.FundamentalSeries("AAPL", "NASDAQ", "total_revenue", tv.FinancialPeriod.FiscalQuarter, pts)
        df = fs.to_pandas()
        self.assertIsInstance(df, pd.DataFrame)
        self.assertEqual(list(df.columns), ["symbol", "exchange", "fund_id", "period", "timestamp", "value", "index"])
        self.assertEqual(len(df), 3)
        self.assertEqual(float(df["value"].iloc[1]), 105.0)
        self.assertEqual(float(df["value"].iloc[2]), 105.0)

    def test_symbol_info_batch_and_exception_hierarchy(self) -> None:
        si = tv.SymbolInfo(
            "AMEX:SPY", "SPY", "AMEX",
            listed_exchange="ARCA",
            description="SPDR S&P 500 ETF TRUST",
            market_type="fund",
            currency_code="USD",
            timezone="America/New_York",
            session="0930-1600",
            pricescale=100,
            minmov=1,
            delay=0,
        )
        self.assertAlmostEqual(si.tick_size, 0.01)
        self.assertAlmostEqual(si.tick_size_at(500.0), 0.01)
        d = si.to_dict()
        self.assertEqual(d["id"], "AMEX:SPY")
        self.assertEqual(d["delay"], 0)

        b = tv.HistoricalBatch({"AMEX:SPY": "ok"}, failed={"BAD:SYM": "SymbolNotFoundError: missing"})
        self.assertIsInstance(b, dict)
        self.assertEqual(b["AMEX:SPY"], "ok")
        self.assertIn("BAD:SYM", b.failed)

        for exc_name in EXPECTED_EXCEPTIONS:
            cls = getattr(tv, exc_name)
            self.assertTrue(issubclass(cls, tv.TradingViewError), f"{exc_name} must inherit TradingViewError")


class TestWheelProvenanceEnforcement(unittest.TestCase):
    """C-10: Negative & positive tests proving unapproved/tampered wheels are rejected."""

    def _make_fake_env(self, root: Path, *, wheel_bytes: bytes = b"PK_FAKE_WHEEL", ext_bytes: bytes = b"ELF_FAKE_SO") -> dict[str, Any]:
        pref = root / "venv"
        sp = pref / "lib" / "python3.14" / "site-packages"
        pkg = sp / "tradingview"
        pkg.mkdir(parents=True)
        mod = pkg / "__init__.py"
        ext = pkg / "_tradingview.abi3.so"
        mod.write_text("")
        ext.write_bytes(ext_bytes)
        whl = root / "tradingview_rs-0.4.7-cp310-abi3-macosx_11_0_arm64.whl"
        whl.write_bytes(wheel_bytes)
        whl_sha = hashlib.sha256(wheel_bytes).hexdigest()
        ext_sha = hashlib.sha256(ext_bytes).hexdigest()
        record = f"tradingview/_tradingview.abi3.so,sha256={_pep376_sha256_b64(ext_bytes)},{len(ext_bytes)}\n"
        du = json.dumps({"archive_info": {"hashes": {"sha256": whl_sha}}, "url": f"file://{whl}"})
        manifest = {
            "approved_builds": [
                {
                    "build_id": "test-approved",
                    "wheel_sha256": whl_sha,
                    "native_ext_sha256": ext_sha,
                    "source_commit": EXPECTED_TV_RS_COMMIT,
                }
            ]
        }
        return {
            "dist_version": EXPECTED_TV_RS_VERSION,
            "mod_path": mod,
            "ext_path": ext,
            "expected_prefix": pref,
            "direct_url_raw": du,
            "record_text": record,
            "site_packages_root": sp,
            "approved_manifest": manifest,
        }

    def test_01_valid_approved_local_build_passes(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            kw = self._make_fake_env(Path(td))
            res = verify_installed_distribution_provenance(**kw)
            self.assertEqual(res["route"], "approved_local_wheel")
            self.assertEqual(res["build_id"], "test-approved")

    def test_02_unrelated_wheel_checksum_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            kw = self._make_fake_env(Path(td))
            kw["direct_url_raw"] = json.dumps({"archive_info": {"hashes": {"sha256": "a" * 64}}, "url": "file:///tmp/other.whl"})
            with self.assertRaises(AssertionError) as ctx:
                verify_installed_distribution_provenance(**kw)
            self.assertIn("NOT approved", str(ctx.exception))

    def test_03_missing_checksum_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            kw = self._make_fake_env(Path(td))
            kw["direct_url_raw"] = json.dumps({"archive_info": {}, "url": "file:///tmp/other.whl"})
            with self.assertRaises(AssertionError) as ctx:
                verify_installed_distribution_provenance(**kw)
            self.assertIn("Missing or malformed wheel sha256", str(ctx.exception))

    def test_04_wrong_vcs_commit_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            kw = self._make_fake_env(Path(td))
            kw["direct_url_raw"] = json.dumps({"vcs_info": {"vcs": "git", "commit_id": "0" * 40}, "url": "https://example.com/r.git"})
            with self.assertRaises(AssertionError) as ctx:
                verify_installed_distribution_provenance(**kw)
            self.assertIn("commit_id", str(ctx.exception))

    def test_05_module_origin_prefix_trap_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            kw = self._make_fake_env(root)
            evil = root / "venv-evil" / "lib" / "tradingview" / "__init__.py"
            evil.parent.mkdir(parents=True)
            evil.write_text("")
            kw["mod_path"] = evil
            with self.assertRaises(AssertionError) as ctx:
                verify_installed_distribution_provenance(**kw)
            self.assertIn("escapes expected prefix", str(ctx.exception))

    def test_06_malformed_direct_url_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            kw = self._make_fake_env(Path(td))
            kw["direct_url_raw"] = "{not-json"
            with self.assertRaises(AssertionError):
                verify_installed_distribution_provenance(**kw)
            kw["direct_url_raw"] = "{}"
            with self.assertRaises(AssertionError):
                verify_installed_distribution_provenance(**kw)

    def test_07_tampered_native_extension_record_and_manifest_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            kw = self._make_fake_env(Path(td))
            kw["ext_path"].write_bytes(b"TAMPERED_BINARY")
            with self.assertRaises(AssertionError) as ctx:
                verify_installed_distribution_provenance(**kw)
            self.assertIn("RECORD integrity mismatch", str(ctx.exception))
            # Even if RECORD is re-signed, approved manifest native_ext_sha256 must catch it
            kw["record_text"] = f"tradingview/_tradingview.abi3.so,sha256={_pep376_sha256_b64(b'TAMPERED_BINARY')},15\n"
            with self.assertRaises(AssertionError) as ctx2:
                verify_installed_distribution_provenance(**kw)
            self.assertIn("approved manifest", str(ctx2.exception))


class TestSymbolSearchIdentityVerification(unittest.TestCase):
    """C-11: Deterministic negative & positive tests for candidate-to-historical identity."""

    def test_01_wrong_exchange_pair_rejected(self) -> None:
        cands = [{"symbol": "SPY", "exchange": "Pyth", "source_id": "PYTH", "prefix": "PYTH"}]
        sel = phase0_probes.select_exact_candidate(cands, expected_symbol="SPY", expected_exchange_id="AMEX")
        self.assertEqual(sel["status"], "wrong_exchange_pair")
        self.assertIsNone(sel["selected"])

    def test_02_exchange_on_unrelated_symbol_rejected(self) -> None:
        cands = [
            {"symbol": "QQQ", "exchange": "AMEX", "source_id": "AMEX", "prefix": None},
            {"symbol": "SPY", "exchange": "Pyth", "source_id": "PYTH", "prefix": "PYTH"},
        ]
        sel = phase0_probes.select_exact_candidate(cands, expected_symbol="SPY", expected_exchange_id="AMEX")
        self.assertEqual(sel["status"], "wrong_exchange_pair")

    def test_03_multiple_exchanges_bare_ticker_ambiguous(self) -> None:
        cands = [
            {"symbol": "BTCUSD", "exchange": "Bitstamp", "source_id": "BITSTAMP", "prefix": "BITSTAMP"},
            {"symbol": "BTCUSD", "exchange": "Coinbase", "source_id": "COINBASE", "prefix": "COINBASE"},
        ]
        sel = phase0_probes.select_exact_candidate(cands, expected_symbol="BTCUSD", expected_exchange_id=None)
        self.assertEqual(sel["status"], "ambiguous_candidates")

    def test_04_coinbase_btcusd_vs_binance_btcusdt_separated(self) -> None:
        cands = [{"symbol": "BTCUSDT", "exchange": "Binance", "source_id": "BINANCE", "prefix": "BINANCE"}]
        sel = phase0_probes.select_exact_candidate(cands, expected_symbol="BTCUSD", expected_exchange_id="COINBASE")
        self.assertEqual(sel["status"], "missing_candidate")

    def test_05_misleading_rank0_btcusd_selects_exact_coinbase(self) -> None:
        cands = [
            {"symbol": "BTCUSD", "exchange": "Bitstamp", "source_id": "BITSTAMP", "prefix": "BITSTAMP"},
            {"symbol": "BTCUSD", "exchange": "CRYPTO", "source_id": "CRYPTO", "prefix": None},
            {"symbol": "BTCUSD", "exchange": "Coinbase", "source_id": "COINBASE", "prefix": "COINBASE"},
        ]
        sel = phase0_probes.select_exact_candidate(cands, expected_symbol="BTCUSD", expected_exchange_id="COINBASE")
        self.assertEqual(sel["status"], "ok")
        self.assertEqual(sel["matched_rank"], 2)
        self.assertTrue(sel["rank0_was_different_exchange"])
        self.assertEqual(sel["selected"]["canonical_id"], "COINBASE:BTCUSD")

    def test_06_fxcm_prefix_source_conflict_flagged(self) -> None:
        cands = [{"symbol": "EURUSD", "exchange": "FXCM", "source_id": "FXCM", "prefix": "FX"}]
        sel = phase0_probes.select_exact_candidate(cands, expected_symbol="EURUSD", expected_exchange_id="FXCM")
        self.assertEqual(sel["status"], "prefix_source_conflict")
        self.assertTrue(sel["selected"]["prefix_differs_from_source_id"])

    def test_07_display_exchange_vs_canonical_identity_separated(self) -> None:
        cands = [{"symbol": "EURUSD", "exchange": "ICE", "source_id": "FX_IDC", "prefix": "FX_IDC"}]
        sel = phase0_probes.select_exact_candidate(cands, expected_symbol="EURUSD", expected_exchange_id="FX_IDC")
        self.assertEqual(sel["status"], "ok")
        self.assertTrue(sel["selected"]["display_exchange_differs_from_canonical"])
        ver = phase0_probes.verify_historical_response_identity(
            {"canonical_id": "AMEX:SPY", "request_exchange": "AMEX"},
            {"id": "AMEX:SPY", "exchange": "Cboe One", "delay": 0},
            5,
        )
        self.assertEqual(ver["status"], "ok")
        self.assertTrue(ver["feed_display_differs_from_canonical_exchange"])

    def test_08_highlighted_or_malformed_symbol_rejected(self) -> None:
        for bad_sym in ("<em>SPY</em>", "SPY/USD", "SPY USD", "../SPY"):
            with self.assertRaises(ValueError):
                phase0_probes.extract_candidate_identity({"symbol": bad_sym, "source_id": "AMEX"})

    def test_09_returned_symbol_info_mismatch_rejected(self) -> None:
        ver = phase0_probes.verify_historical_response_identity(
            {"canonical_id": "NASDAQ:AAPL", "request_exchange": "NASDAQ"},
            {"id": "TSX:AAPL", "exchange": "TSX", "delay": 0},
            5,
        )
        self.assertEqual(ver["status"], "returned_identity_mismatch")

    def test_10_same_exchange_spot_vs_futures_requires_type_disambiguation(self) -> None:
        cands = [
            {"symbol": "BTCUSD", "exchange": "Coinbase", "source_id": "COINBASE", "prefix": "COINBASE", "type": "spot"},
            {"symbol": "BTCUSD", "exchange": "Coinbase", "source_id": "COINBASE", "prefix": None, "type": "futures"},
        ]
        sel_amb = phase0_probes.select_exact_candidate(cands, expected_symbol="BTCUSD", expected_exchange_id="COINBASE")
        self.assertEqual(sel_amb["status"], "ambiguous_candidates")
        sel_spot = phase0_probes.select_exact_candidate(cands, expected_symbol="BTCUSD", expected_exchange_id="COINBASE", expected_type="spot")
        self.assertEqual(sel_spot["status"], "ok")
        self.assertEqual(sel_spot["selected"]["canonical_id"], "COINBASE:BTCUSD")


if __name__ == "__main__":
    unittest.main()
