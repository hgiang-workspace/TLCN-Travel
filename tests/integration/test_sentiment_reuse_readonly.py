"""Legacy adapter retirement must fail before database access."""

from unittest.mock import Mock

import pytest

from travel_intelligence.sentiment.reuse_read import TrinoSnapshotReader


def test_legacy_prediction_reader_cannot_query_removed_catalog():
    database = Mock()
    with pytest.raises(RuntimeError, match="RETIRED"):
        TrinoSnapshotReader(database)
    database.fetch_all.assert_not_called()
