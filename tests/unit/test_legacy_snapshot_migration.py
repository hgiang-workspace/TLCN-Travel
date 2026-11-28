from types import SimpleNamespace

import pytest

from travel_intelligence.sentiment.legacy_snapshot_migration import (
    PinnedLegacyMigrationReader,
)
from travel_intelligence.sentiment.reuse_read import (
    IcebergSnapshotPin,
    SnapshotConsistencyError,
)


class FakeDatabase:
    def __init__(self, rows):
        self.rows = rows
        self.calls = []

    def fetch_all(self, sql, parameters=()):
        self.calls.append((sql, parameters))
        return self.rows


def test_verification_requires_the_exact_snapshot():
    database = FakeDatabase([{"snapshot_id": 17}])
    reader = PinnedLegacyMigrationReader(database)

    result = reader.verify(IcebergSnapshotPin("review_sentiment", 17))

    assert result.snapshot_or_hash == "17"
    assert database.calls[0][1] == (17,)
    assert "WHERE snapshot_id = ?" in database.calls[0][0]


def test_reader_has_no_unpinned_or_latest_fallback():
    reader = PinnedLegacyMigrationReader(FakeDatabase([]))

    with pytest.raises(SnapshotConsistencyError):
        reader.verify(IcebergSnapshotPin("review_sentiment", 0))
    with pytest.raises(SnapshotConsistencyError):
        tuple(reader.sentiments(SimpleNamespace(table="other", snapshot_id=1)))
