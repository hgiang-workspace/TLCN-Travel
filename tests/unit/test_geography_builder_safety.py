"""Standalone geography verification regressions; no live Spark/database writes."""

import sys
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from scripts.gold import build_dim_geography as builder
from travel_intelligence.gold.geography import GeographyError, plan_scd2
from travel_intelligence.silver.province import load_travel_geography_taxonomy


@pytest.fixture
def history():
    taxonomy = load_travel_geography_taxonomy()
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    rows = list(plan_scd2((), taxonomy, effective_at=start).inserts)
    # Two successive attribute changes on a required node: 66 rows, 64 current.
    i = next(
        i for i, row in enumerate(rows) if row["geo_id"] == "vn-travel-geo:phu-quoc"
    )
    for ordinal in (1, 2):
        old = rows[i]
        boundary = (start + timedelta(days=ordinal)).replace(tzinfo=None)
        rows[i] = {**old, "is_current": False, "effective_to_utc": boundary}
        rows.append(
            {
                **old,
                "geography_sk": 64 + ordinal,
                "geo_name": f"Changed {ordinal}",
                "effective_from_utc": boundary,
            }
        )
        i = len(rows) - 1
    return taxonomy, rows


def counts(rows):
    return {
        "total_rows": len(rows),
        "current_rows": sum(row["is_current"] for row in rows),
        "historical_rows": sum(not row["is_current"] for row in rows),
        "distinct_geo_id": len({row["geo_id"] for row in rows}),
    }


@pytest.mark.parametrize("versions", [1, 2])
def test_trino_accepts_65_plus_rows_and_counts_required_nodes_once(
    monkeypatch, history, versions
):
    taxonomy, rows = history
    if versions == 1:
        rows = deepcopy(rows[:-1])
        rows[-1]["is_current"] = True
        rows[-1]["effective_to_utc"] = None
    before = deepcopy(rows)
    db = Mock()
    db.fetch_all.return_value = rows
    monkeypatch.setattr(builder, "TrinoDatabase", lambda _: db)
    result = builder._verify_trino(
        321, counts(rows), {r.geo_id for r in taxonomy.geographies}
    )
    assert result == {
        "total_rows": 64 + versions,
        "current_rows": 64,
        "distinct_geo_id": 64,
        "required_nodes": 4,
    }
    assert rows == before
    assert db.fetch_all.call_args.args[1] == (321,)
    assert "FOR VERSION AS OF ?" in db.fetch_all.call_args.args[0]


@pytest.mark.parametrize(
    "defect",
    ["duplicate_sk", "overlap", "invalid_flag", "missing_current", "count_mismatch"],
)
def test_invalid_trino_state_fails_closed(monkeypatch, history, defect):
    taxonomy, rows = history
    expected = counts(rows)
    if defect == "duplicate_sk":
        rows[-1]["geography_sk"] = rows[0]["geography_sk"]
    elif defect == "overlap":
        rows[-1]["effective_from_utc"] = rows[-2]["effective_from_utc"]
    elif defect == "invalid_flag":
        rows[-1]["is_current"] = False
    elif defect == "missing_current":
        rows = rows[:-1]
    else:
        expected["total_rows"] += 1
    monkeypatch.setattr(
        builder, "TrinoDatabase", lambda _: Mock(fetch_all=lambda *a: rows)
    )
    with pytest.raises((GeographyError, RuntimeError)):
        builder._verify_trino(321, expected, {r.geo_id for r in taxonomy.geographies})


def test_removed_geo_history_and_new_current_geo_are_preserved(monkeypatch, history):
    taxonomy, rows = history
    prior = rows[0]
    rows[0] = {
        **prior,
        "is_current": False,
        "effective_to_utc": prior["effective_from_utc"] + timedelta(days=1),
    }
    rows.append({**prior, "geography_sk": 100, "geo_id": "fixture:new-geo"})
    current = {r["geo_id"] for r in rows if r["is_current"]}
    # Choose a non-required node for removal.
    assert prior["geo_id"] not in {
        "vn-travel-geo:phu-quoc",
        "vn-travel-geo:vung-tau",
        "vn-travel-geo:ho-chi-minh",
        "vn-travel-geo:thua-thien-hue",
    }
    monkeypatch.setattr(
        builder, "TrinoDatabase", lambda _: Mock(fetch_all=lambda *a: rows)
    )
    assert builder._verify_trino(321, counts(rows), current)["distinct_geo_id"] == 65


def test_skip_identical_reads_main_ref_with_non_monotonic_ids(
    monkeypatch, history, capsys
):
    taxonomy, _ = history
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    existing = plan_scd2((), taxonomy, effective_at=start).inserts
    spark = Mock()
    spark.catalog.tableExists.return_value = True
    spark.sql.return_value.collect.return_value = [SimpleNamespace(snapshot_id=20)]
    monkeypatch.setitem(
        sys.modules,
        "scripts.smoke.spark_iceberg_smoke",
        SimpleNamespace(build_spark=lambda: spark),
    )
    monkeypatch.setattr(
        builder,
        "parse_args",
        lambda: SimpleNamespace(
            taxonomy="configs/geography/province_aliases.yaml",
            effective_at="2026-02-01T00:00:00Z",
            execute_writes=True,
        ),
    )
    monkeypatch.setattr(builder, "_schema_matches", lambda _: True)
    monkeypatch.setattr(builder, "_rows", lambda _: existing)
    monkeypatch.setattr(builder, "_snapshot_ids", lambda _: {900, 20})
    transition = Mock()
    monkeypatch.setattr(builder, "_write_transition", transition)
    verify = Mock(return_value=counts(existing))
    monkeypatch.setattr(builder, "_verify", verify)
    monkeypatch.setattr(builder, "_verify_trino", Mock(return_value={}))
    builder.main()
    verify.assert_called_once_with(spark, 20)
    transition.assert_called_once_with(spark, ())
    spark.sql.assert_called_once_with(
        f"SELECT snapshot_id FROM {builder.TABLE}.refs WHERE name = 'main'"
    )
    spark.stop.assert_called_once()
    assert '"status": "SKIP_IDENTICAL"' in capsys.readouterr().out


@pytest.mark.parametrize("rows", [[], [SimpleNamespace(snapshot_id=None)]])
def test_missing_current_snapshot_fails_without_numeric_fallback(rows):
    spark = Mock()
    spark.sql.return_value.collect.return_value = rows
    with pytest.raises(RuntimeError, match="current geography snapshot"):
        builder._current_snapshot_id(spark)


def test_readonly_preflight_reports_main_snapshot_without_commits_or_extra_scans(
    monkeypatch, history, capsys
):
    import json

    taxonomy, _ = history
    existing = plan_scd2(
        (), taxonomy, effective_at=datetime(2026, 1, 1, tzinfo=timezone.utc)
    ).inserts
    spark = Mock()
    spark.catalog.tableExists.return_value = True
    spark.sql.return_value.collect.return_value = [SimpleNamespace(snapshot_id=20)]
    monkeypatch.setitem(
        sys.modules,
        "scripts.smoke.spark_iceberg_smoke",
        SimpleNamespace(build_spark=lambda: spark),
    )
    monkeypatch.setattr(
        builder,
        "parse_args",
        lambda: SimpleNamespace(
            taxonomy="configs/geography/province_aliases.yaml",
            effective_at="2026-02-01T00:00:00Z",
            execute_writes=False,
        ),
    )
    monkeypatch.setattr(builder, "_schema_matches", lambda _: True)
    read = Mock(return_value=existing)
    monkeypatch.setattr(builder, "_rows", read)
    write, verify, trino = Mock(), Mock(), Mock()
    monkeypatch.setattr(builder, "_write_transition", write)
    monkeypatch.setattr(builder, "_verify", verify)
    monkeypatch.setattr(builder, "_verify_trino", trino)
    builder.main()
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "SKIP_IDENTICAL"
    assert report["current_snapshot_id"] == 20
    assert report["existing_row_count"] == 64
    assert report["writes_authorized"] is False
    read.assert_called_once_with(spark)
    spark.sql.assert_called_once_with(
        f"SELECT snapshot_id FROM {builder.TABLE}.refs WHERE name = 'main'"
    )
    write.assert_not_called()
    verify.assert_not_called()
    trino.assert_not_called()
    spark.stop.assert_called_once()
