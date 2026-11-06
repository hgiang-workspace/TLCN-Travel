"""Offline safety checks; the real disposable run requires explicit authorization."""

from __future__ import annotations

import sys
from argparse import Namespace
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from scripts.smoke.phase3c_candidate_snapshot_smoke import (
    WRITE_TOKEN,
    _namespace,
    cleanup,
    execute,
)


def _args(namespace="phase3c_012345abcdef"):
    return Namespace(
        namespace=namespace,
        build_id="sha256:" + "c" * 64,
        existing_table=None,
        snapshot_id=None,
    )


def test_disposable_namespace_is_strictly_isolated():
    assert _namespace("phase3c_012345abcdef") == "phase3c_012345abcdef"
    for unsafe in ("silver_v2", "integration_test", "phase3c_bad", "phase3c_0123;drop"):
        with pytest.raises(ValueError, match="namespace"):
            _namespace(unsafe)


def test_execute_and_cleanup_fail_before_spark_without_authorization(monkeypatch):
    monkeypatch.delenv("PHASE3C_ALLOW_DISPOSABLE_WRITES", raising=False)
    with pytest.raises(PermissionError, match="not explicitly authorized"):
        execute(None, _args())
    with pytest.raises(PermissionError, match="not explicitly authorized"):
        cleanup(None, _args())


def test_authorization_token_is_not_a_default(monkeypatch):
    monkeypatch.setenv("PHASE3C_ALLOW_DISPOSABLE_WRITES", WRITE_TOKEN + "-wrong")
    with pytest.raises(PermissionError):
        execute(None, _args())
