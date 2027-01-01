"""Phase 7 guard for active sources; frozen evidence remains unchanged."""

from __future__ import annotations

import ast
import json
import os
from pathlib import Path
import re
import tempfile
import unittest


REPO_ROOT = Path(__file__).resolve().parent.parent
FORBIDDEN = "yfinance"
SOURCE_SUFFIXES = {".py", ".ipynb", ".txt", ".ts", ".tsx"}


def active_sources(root: Path):
    for name in ("README.md", "PROJECT_OVERVIEW.md", "data/README.md",
                 "Market_Regime_Prediction/README.md", "web/README.md",
                 "Trading Strategies Backtesting System/README.md"):
        if (root / name).is_file():
            yield root / name
    for directory, dirs, files in os.walk(root):
        parent = Path(directory)
        dirs[:] = sorted(
            name for name in dirs
            if not name.startswith(".")
            and name not in {"node_modules", "__pycache__", "dist", "build"}
            and (parent / name).relative_to(root).as_posix()
            not in {"docs", "data", "tests/fixtures"}
        )
        for name in sorted(files):
            path = parent / name
            if path.suffix in SOURCE_SUFFIXES and not path.is_symlink():
                yield path


def source_violations(path: Path) -> list[str]:
    text = path.read_text(encoding="utf-8")
    if path.suffix == ".ipynb":
        cells = json.loads(text)["cells"]
        sources = ["".join(cell["source"]) for cell in cells if cell["cell_type"] == "code"]
        text = "\n".join("".join(cell["source"]) for cell in cells)
    else:
        sources = [text] if path.suffix == ".py" else []
    violations = []
    # This guard must name the removed dependency to detect reintroduction.
    if path.resolve() != Path(__file__).resolve() and re.search(r"\byfinance\b", text, re.IGNORECASE):
        violations.append("removed dependency reference")
    for source in sources:
        for node in ast.walk(ast.parse(source, filename=str(path))):
            modules = []
            if isinstance(node, ast.Import):
                modules = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                modules = [node.module or ""]
            elif isinstance(node, ast.Call) and node.args:
                func = node.func
                if (isinstance(func, ast.Name) and func.id == "__import__") or (
                    isinstance(func, ast.Attribute) and func.attr == "import_module"
                ):
                    arg = node.args[0]
                    if isinstance(arg, ast.Constant) and isinstance(arg.value, str):
                        modules = [arg.value]
            if any(module.split(".")[0].lower() == FORBIDDEN for module in modules):
                violations.append(f"removed dependency import at line {node.lineno}")
    return violations


class TestNoYfinanceGuard(unittest.TestCase):
    def test_active_repository_sources(self):
        violations = []
        scanned = set()
        for path in active_sources(REPO_ROOT):
            scanned.add(path.relative_to(REPO_ROOT).as_posix())
            violations.extend(f"{path.relative_to(REPO_ROOT)}: {v}" for v in source_violations(path))
        self.assertTrue({"requirements.txt", "requirements-migration-phase0.txt",
                         "Trading Strategies Backtesting System/TradingNotebook.ipynb",
                         "web/frontend/src/types/backtest.ts"}.issubset(scanned))
        self.assertEqual(violations, [])

    def test_detects_imports_notebooks_manifests_and_frontend_references(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name, source in {
                "direct.py": "import yfinance as yf\n",
                "submodule.py": "from yfinance.ticker import Ticker\n",
                "dynamic.py": r'__import__("y\x66inance")',
                "importlib.py": r'importlib.import_module("y\x66inance.ticker")',
                "requirements.txt": "yfinance>=1.0\n",
                "frontend.ts": 'import yf from "yfinance";\n',
                "component.tsx": 'const source = "yfinance";\n',
                "notebook.ipynb": json.dumps({"cells": [
                    {"cell_type": "code", "source": ["import yfinance\n"]},
                ]}),
            }.items():
                with self.subTest(name=name):
                    path = root / name
                    path.write_text(source)
                    self.assertTrue(source_violations(path))
            allowed = root / "allowed.py"
            allowed.write_text("import tradingview\n")
            self.assertEqual(source_violations(allowed), [])

    def test_excludes_only_artifacts_and_frozen_evidence(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in ("docs/history.txt", "tests/fixtures/frozen.py", "data/frozen.txt",
                         ".venv/lib/dependency.py", "web/frontend/node_modules/dependency/index.ts",
                         "scripts/active.py", "tests/active.py", "web/frontend/src/active.ts"):
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("")
            self.assertEqual(
                {path.relative_to(root).as_posix() for path in active_sources(root)},
                {"scripts/active.py", "tests/active.py", "web/frontend/src/active.ts"},
            )


if __name__ == "__main__":
    unittest.main()
