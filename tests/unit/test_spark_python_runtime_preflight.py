from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts/smoke/spark_python_runtime_preflight.py"
SPEC = importlib.util.spec_from_file_location("spark_python_runtime_preflight", SCRIPT)
assert SPEC is not None and SPEC.loader is not None
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


def test_preflight_accepts_python_311() -> None:
    MODULE.require_python((3, 11, 0))


def test_preflight_rejects_python_310_clearly() -> None:
    with pytest.raises(RuntimeError, match=r"requires Python >=3\.11"):
        MODULE.require_python((3, 10, 99))
