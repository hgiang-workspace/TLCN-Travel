"""Explicitly pinned, read-only legacy prediction adapter for v2 migration."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

from travel_intelligence.sentiment.reuse import (
    EnrichmentRun,
    LegacyAspectSegment,
    LegacySentiment,
)
from travel_intelligence.sentiment.reuse_read import (
    IcebergSnapshotPin,
    SnapshotConsistencyError,
    SnapshotVerification,
)

_TABLES = {
    "review_sentiment",
    "review_aspect_sentiment",
    "review_enrichment_run",
}


class PinnedLegacyMigrationReader:
    """Read only an explicitly supplied Iceberg snapshot; never select latest."""

    def __init__(self, database: Any) -> None:
        self.database = database

    @staticmethod
    def _validate(pin: IcebergSnapshotPin, expected: str | None = None) -> None:
        if pin.table not in _TABLES or (expected is not None and pin.table != expected):
            raise SnapshotConsistencyError("legacy snapshot table is not allowlisted")
        if isinstance(pin.snapshot_id, bool) or pin.snapshot_id <= 0:
            raise SnapshotConsistencyError("legacy snapshot ID must be positive")

    def verify(self, pin: IcebergSnapshotPin) -> SnapshotVerification:
        self._validate(pin)
        rows = self.database.fetch_all(
            f'SELECT snapshot_id FROM travel.silver."{pin.table}$snapshots" '
            "WHERE snapshot_id = ?",
            (pin.snapshot_id,),
        )
        if len(rows) != 1 or int(rows[0]["snapshot_id"]) != pin.snapshot_id:
            raise SnapshotConsistencyError("pinned legacy snapshot is unavailable")
        return SnapshotVerification(
            f"travel.silver.{pin.table}", str(pin.snapshot_id), True
        )

    def sentiments(self, pin: IcebergSnapshotPin) -> Iterator[LegacySentiment]:
        self._validate(pin, "review_sentiment")
        rows = self.database.fetch_all(
            "SELECT review_sentiment_id, review_id, source_record_sk, source_id, "
            "batch_id, source_row_index, review_text_hash, sentiment_label, "
            "confidence, model_id, model_fingerprint, config_fingerprint, "
            "processing_run_id, source_release_id "
            "FROM travel.silver.review_sentiment FOR VERSION AS OF ? "
            "WHERE source_id = 'tripadvisor'",
            (pin.snapshot_id,),
        )
        for row in rows:
            yield LegacySentiment(**row)

    def aspects(self, pin: IcebergSnapshotPin) -> Iterator[LegacyAspectSegment]:
        self._validate(pin, "review_aspect_sentiment")
        rows = self.database.fetch_all(
            "SELECT aspect_sentiment_id, review_sentiment_id, review_id, "
            "source_record_sk, aspect, sentiment_label, confidence, "
            "segment_text_hash, segment_ordinal, processing_run_id, model_id, "
            "model_fingerprint, config_fingerprint "
            "FROM travel.silver.review_aspect_sentiment FOR VERSION AS OF ? "
            "WHERE source_id = 'tripadvisor'",
            (pin.snapshot_id,),
        )
        for row in rows:
            yield LegacyAspectSegment(**row)

    def runs(self, pin: IcebergSnapshotPin) -> Iterator[EnrichmentRun]:
        self._validate(pin, "review_enrichment_run")
        rows = self.database.fetch_all(
            "SELECT processing_run_id, source_id, source_release_id, status, "
            "model_id, model_fingerprint, config_fingerprint, "
            "expected_review_count, actual_review_count, expected_aspect_count, "
            "actual_aspect_count, review_snapshot_id, aspect_snapshot_id, "
            "started_at, finished_at "
            "FROM travel.silver.review_enrichment_run FOR VERSION AS OF ? "
            "WHERE source_id = 'tripadvisor'",
            (pin.snapshot_id,),
        )
        for row in rows:
            yield EnrichmentRun(**row)


__all__ = ["PinnedLegacyMigrationReader"]
