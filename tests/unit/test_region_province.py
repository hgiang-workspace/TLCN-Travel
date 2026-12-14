"""Reference CSV validation and Dagster registration, without a live catalog."""

import csv
from datetime import date
from pathlib import Path
from unittest.mock import Mock

import pytest

from scripts.gold import load_region_province as loader

ROOT = Path(__file__).resolve().parents[2]


def write_csv(path, table, rows, *, encoding="utf-8"):
    with path.open("w", encoding=encoding, newline="") as output:
        writer = csv.DictWriter(output, fieldnames=loader.COLUMNS[table])
        writer.writeheader()
        writer.writerows(rows)
    return path


def province_csv_rows():
    with (ROOT / "configs/geography/province.csv").open(encoding="utf-8") as source:
        return list(csv.DictReader(source))


def test_actual_csvs_have_expected_identity_dates_and_nulls():
    region, region_source = loader.read_input("region")
    province, province_source = loader.read_input("province")
    assert {r["region_id"]: r["name"] for r in region} == loader.REGIONS
    assert len(province) == len({r["province_id"] for r in province}) == 63
    assert sum(r["province_id"] == "kien-giang" for r in province) == 1
    assert {r["valid_from"] for r in province} == {date(2008, 8, 1)}
    assert {r["valid_to"] for r in province} == {None}
    assert region_source["source_csv"] == str(ROOT / "configs/geography/region.csv")
    assert province_source["source_csv"] == str(ROOT / "configs/geography/province.csv")


@pytest.mark.parametrize("defect", ["missing", "extra", "duplicate", "blank", "name"])
def test_invalid_regions_are_rejected(tmp_path, defect):
    rows = [{"region_id": k, "name": v} for k, v in loader.REGIONS.items()]
    if defect == "missing":
        rows.pop()
    elif defect == "extra":
        rows.append({"region_id": "other", "name": "Khác"})
    elif defect == "duplicate":
        rows.append(rows[0])
    elif defect == "blank":
        rows[0]["name"] = " "
    else:
        rows[0]["name"] = "Nam"
    with pytest.raises(ValueError):
        loader.read_input("region", write_csv(tmp_path / "region.csv", "region", rows))


@pytest.mark.parametrize(
    "defect",
    [
        "missing",
        "extra",
        "duplicate",
        "no-kien-giang",
        "phu-quoc",
        "name",
        "prefix",
        "blank-region",
        "blank-name",
        "wrong-start",
    ],
)
def test_initial_province_release_rules(tmp_path, defect):
    rows = province_csv_rows()
    if defect == "missing":
        rows.pop()
    elif defect == "extra":
        rows.append(dict(rows[0], province_id="new-id"))
    elif defect == "duplicate":
        rows[1] = rows[0]
    elif defect == "no-kien-giang":
        next(r for r in rows if r["province_id"] == "kien-giang")["province_id"] = (
            "other"
        )
    elif defect == "phu-quoc":
        rows[0]["province_id"] = "phu-quoc"
    elif defect == "name":
        rows[0]["name"] = "Phú Quốc"
    elif defect == "prefix":
        rows[0]["province_id"] = "vn63:ha-noi"
    elif defect == "blank-region":
        rows[0]["region_id"] = " "
    elif defect == "blank-name":
        rows[0]["name"] = ""
    else:
        rows[0]["valid_from"] = "2025-07-01"
    with pytest.raises(ValueError):
        loader.read_input(
            "province", write_csv(tmp_path / "province.csv", "province", rows)
        )


@pytest.mark.parametrize("column", ["valid_from", "valid_to"])
@pytest.mark.parametrize("value", ["01/08/2008", "2008-8-01", "2008-02-30", "NULL"])
def test_dates_must_be_strict_iso(tmp_path, column, value):
    rows = province_csv_rows()
    rows[0][column] = value
    with pytest.raises(ValueError, match="YYYY-MM-DD"):
        loader.read_input(
            "province", write_csv(tmp_path / "province.csv", "province", rows)
        )


def test_bom_supported_and_valid_to_is_a_date(tmp_path):
    rows = province_csv_rows()
    rows[0]["valid_to"] = "2025-06-30"
    path = write_csv(tmp_path / "province.csv", "province", rows, encoding="utf-8-sig")
    actual, _ = loader.read_input("province", path)
    assert actual[0]["valid_to"] == date(2025, 6, 30)


@pytest.mark.parametrize(
    "text",
    [
        "name,region_id\nBắc,north\n",
        "region_id,name\nnorth\n",
        "region_id,name\nnorth,Bắc,extra\n",
    ],
)
def test_bad_header_or_record_width(tmp_path, text):
    path = tmp_path / "region.csv"
    path.write_text(text, encoding="utf-8")
    with pytest.raises(ValueError):
        loader.read_input("region", path)


def test_generic_validation_accepts_future_province_version():
    row = dict(
        province_id="new-province",
        name="Tỉnh mới",
        region_id="north",
        valid_from=date(2025, 7, 1),
        valid_to=None,
    )
    loader.validate_rows("province", [row])
    with pytest.raises(ValueError, match="63 unique"):
        loader.validate_initial_provinces([row])


def test_missing_table_directs_operator_to_bootstrap_without_ddl():
    spark = Mock()
    spark.catalog.tableExists.return_value = False
    with pytest.raises(
        ValueError, match=r"Missing travel.gold_v2.region; run .*bootstrap"
    ):
        loader.require_table(spark, "region")
    spark.sql.assert_not_called()


def test_registration_dependency_selection_and_default_config(monkeypatch):
    dg = pytest.importorskip("dagster", reason="use the existing Dagster runtime")

    from orchestration.dagster.definitions import defs
    from orchestration.dagster.resources import ObservationResource

    monkeypatch.setattr(
        ObservationResource,
        "discover_tables",
        lambda _: (
            ("gold_v2", "region"),
            ("gold_v2", "province"),
        ),
    )
    definitions = defs()
    dg.Definitions.validate_loadable(definitions)
    job = definitions.resolve_job_def("load_region_province")
    region, province = [
        dg.AssetKey(["iceberg", "gold_v2", name]) for name in ("region", "province")
    ]
    assert job.asset_layer.executable_asset_keys == {region, province}
    assert len(job.graph.node_defs) == 2
    dg.validate_run_config(job, {})
    assets = [a for a in definitions.assets if isinstance(a, dg.AssetsDefinition)]
    assert sum(region in a.keys for a in assets) == 1
    assert sum(province in a.keys for a in assets) == 1
    assert next(a for a in assets if province in a.keys).asset_deps[province] == {
        region
    }
    assert next(a for a in assets if region in a.keys).asset_deps[region] == set()


def test_skipped_materialization_keeps_version_and_reports_zero_updates(
    monkeypatch, capfd
):
    dg = pytest.importorskip("dagster", reason="use the existing Dagster runtime")

    from orchestration.dagster import gold_assets
    from orchestration.dagster.jobs import load_region_province

    calls = []
    version = "sha256:" + "a" * 64

    def builder(context, script, args):
        assert script == "load_region_province.py"
        table = args[1]
        calls.append(table)
        return {
            "target": f"travel.gold_v2.{table}",
            "status": "already_present",
            "spark_snapshot_verified": True,
            "data_version": version,
            "row_count": 3 if table == "region" else 63,
            "rows_updated": 0,
            "snapshot_id": 123,
            "source_csv": str(ROOT / "configs/geography" / f"{table}.csv"),
            "source_sha256": version,
            "build_inputs": {"logic_version": loader.LOGIC_VERSION},
        }

    monkeypatch.setattr(gold_assets, "_run_builder", builder)
    definitions = dg.Definitions(
        assets=gold_assets.REGION_PROVINCE_ASSETS, jobs=[load_region_province]
    )
    result = definitions.resolve_job_def("load_region_province").execute_in_process()
    assert result.success and calls == ["region", "province"]
    for event in result.get_asset_materialization_events():
        materialization = event.materialization
        assert materialization.tags["dagster/data_version"] == version
        assert materialization.metadata["rows_updated"].value == 0
        assert materialization.metadata["status"].value == "already_present"
    assert "Thành công, không có dữ liệu mới được cập nhật" in capfd.readouterr().err
