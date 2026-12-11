from unittest.mock import Mock

import pytest

from travel_intelligence.gold.inputs import resolve_silver_inputs
from travel_intelligence.gold.tripadvisor_mvp import REQUIRED_SILVER_SNAPSHOTS


def database(*, drift=False, builds=None, empty=False, owner="build"):
    db = Mock()
    calls = {}

    def fetch(sql, parameters=()):
        if "$refs" in sql:
            table = sql.split('"')[1].split("$")[0]
            calls[table] = calls.get(table, 0) + 1
            return [{"snapshot_id": 2 if drift and calls[table] > 1 else 1}]
        if "DISTINCT" in sql:
            return builds if builds is not None else [{"silver_build_id": "build"}]
        if "count(*)" in sql:
            return [{"n": 0 if empty else 1}]
        if "$snapshots" in sql:
            return [{"summary": {"silver.build-id": owner}}]
        raise AssertionError(sql)

    db.fetch_all.side_effect = fetch
    return db


def test_current_inputs_frozen_without_env_pins():
    build, pins = resolve_silver_inputs(database())
    assert build == "build"
    assert pins == dict.fromkeys(REQUIRED_SILVER_SNAPSHOTS, 1)


def test_empty_tables_require_actual_snapshot_ownership():
    assert resolve_silver_inputs(database(empty=True))[0] == "build"
    with pytest.raises(ValueError, match="ownership"):
        resolve_silver_inputs(database(empty=True, owner="foreign"))


@pytest.mark.parametrize(
    "builds",
    [
        [],
        [{"silver_build_id": None}],
        [{"silver_build_id": "a"}, {"silver_build_id": "b"}],
    ],
)
def test_missing_or_ambiguous_build_fails_closed(builds):
    with pytest.raises(ValueError, match="one Silver build"):
        resolve_silver_inputs(database(builds=builds))


def test_pointer_drift_never_reselects_latest():
    with pytest.raises(ValueError, match="changed"):
        resolve_silver_inputs(database(drift=True))
