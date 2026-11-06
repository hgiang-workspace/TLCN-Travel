"""Opt-in live checks for snapshot-pinned enrichment reads."""

from __future__ import annotations

import os

import pytest

from travel_intelligence.api.config import ApiSettings
from travel_intelligence.api.database import TrinoDatabase
from travel_intelligence.sentiment.reuse_read import (
    IcebergSnapshotPin,
    TrinoSnapshotReader,
)


def _snapshot(name: str) -> int:
    value = os.getenv(name)
    if not value:
        pytest.skip(f"{name} is required for the opt-in live snapshot test")
    return int(value)


def test_explicit_silver_snapshots_are_queryable_read_only():
    reader = TrinoSnapshotReader(TrinoDatabase(ApiSettings.from_env()))
    pins = (
        IcebergSnapshotPin(
            "review_sentiment", _snapshot("TRAVEL_TEST_REVIEW_SNAPSHOT")
        ),
        IcebergSnapshotPin(
            "review_aspect_sentiment", _snapshot("TRAVEL_TEST_ASPECT_SNAPSHOT")
        ),
        IcebergSnapshotPin(
            "review_enrichment_run", _snapshot("TRAVEL_TEST_RUN_SNAPSHOT")
        ),
    )
    assert all(reader.verify(pin).queryable for pin in pins)
