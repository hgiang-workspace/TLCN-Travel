"""Destination validation, reference checks and migration guards without live writes."""

import csv
from contextlib import nullcontext
from copy import deepcopy
from datetime import date
from types import SimpleNamespace

import pytest

from scripts.gold import load_destination as loader
from scripts.setup import migrate_destination_province as migration


def destination(key=1, *, province="kien-giang", name="Kiên Giang"):
    return {
        "destination_id": key,
        "name": name,
        "destination_type": "province",
        "province_id": province,
    }


def legacy(key=1):
    row = destination(key)
    row.pop("province_id")
    return {**row, "parent_destination_id": None}


def province(key="kien-giang", start=date(2008, 8, 1)):
    return {
        "province_id": key,
        "name": "Tỉnh",
        "region_id": "south",
        "valid_from": start,
        "valid_to": None,
    }


def write_csv(path, rows):
    with path.open("w", encoding="utf-8-sig", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=loader.COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    return path


def schema(fields):
    return SimpleNamespace(
        fields=[
            SimpleNamespace(
                name=name,
                dataType=SimpleNamespace(simpleString=lambda t=kind: t),
                nullable=nullable,
            )
            for name, kind, nullable in fields
        ]
    )


class Row(SimpleNamespace):
    def asDict(self):
        return vars(self).copy()


class Frame:
    def __init__(self, spark, rows, fields):
        self.spark, self.rows, self.schema = spark, deepcopy(rows), schema(fields)

    def collect(self):
        return [Row(**row) for row in self.rows]

    def select(self, *columns):
        fields = [
            (f.name, f.dataType.simpleString(), f.nullable)
            for f in self.schema.fields
            if f.name in columns
        ]
        return Frame(
            self.spark, [{c: row[c] for c in columns} for row in self.rows], fields
        )

    def createOrReplaceTempView(self, name):
        self.spark.views[name] = deepcopy(self.rows)


class Spark:
    """Small stateful double; never starts Spark or connects to a catalog."""

    def __init__(self, rows, *, old=False):
        self.rows = {
            loader.TARGET: deepcopy(rows),
            loader.PROVINCE_TARGET: [province()],
        }
        tail = migration.OLD_COLUMN if old else ("province_id", "string", False)
        self.fields = {loader.TARGET: [*migration.BASE_SCHEMA, tail]}
        self.snapshots = {
            loader.TARGET: 10 if rows else None,
            loader.PROVINCE_TARGET: 1,
        }
        self.views, self.statements = {}, []
        self.after_merge = None
        self.catalog = SimpleNamespace(
            tableExists=lambda name: name in self.rows,
            refreshTable=lambda name: None,
        )
        self.read = self

    def option(self, *args):
        return self

    def table(self, name):
        return Frame(self, self.rows[name], self.fields.get(name, []))

    def createDataFrame(self, rows, expected):
        fields = [
            (f.name, f.dataType.simpleString(), f.nullable) for f in expected.fields
        ]
        return Frame(self, rows, fields)

    def sql(self, statement):
        if statement.startswith("SELECT snapshot_id"):
            target = statement.split("FROM ")[1].split(".refs")[0]
            snapshot = self.snapshots[target]
            return Frame(
                self, [] if snapshot is None else [{"snapshot_id": snapshot}], []
            )
        self.statements.append(statement)
        if "ADD COLUMN province_id" in statement:
            self.fields[loader.TARGET].append(("province_id", "string", True))
            for row in self.rows[loader.TARGET]:
                row["province_id"] = None
        elif "DROP COLUMN parent_destination_id" in statement:
            self.fields[loader.TARGET].remove(migration.OLD_COLUMN)
            for row in self.rows[loader.TARGET]:
                row.pop("parent_destination_id")
        elif statement.startswith("MERGE INTO"):
            view = statement.split(" USING ")[1].split()[0]
            existing = {r["destination_id"]: r for r in self.rows[loader.TARGET]}
            for row in self.views[view]:
                if row["destination_id"] in existing:
                    existing[row["destination_id"]].update(row)
                else:
                    self.rows[loader.TARGET].append(deepcopy(row))
            self.snapshots[loader.TARGET] = (self.snapshots[loader.TARGET] or 0) + 1
            if self.after_merge:
                callback, self.after_merge = self.after_merge, None
                callback()
        else:
            raise AssertionError(f"Unexpected SQL: {statement}")


@pytest.fixture
def runtime(monkeypatch):
    from scripts.silver import commit_weather

    monkeypatch.setattr(commit_weather, "table_write_lock", lambda *args: nullcontext())

    def require(spark, table):
        target = f"travel.gold_v2.{table}"
        if not spark.catalog.tableExists(target):
            raise ValueError(f"Missing {target}; run bootstrap")
        if table == "destination":
            expected = [*migration.BASE_SCHEMA, ("province_id", "string", False)]
            if spark.fields[target] != expected:
                raise ValueError(f"Schema conflict: {target}")
            return schema(expected)

    def require_column(spark):
        assert all(r["province_id"] for r in spark.rows[loader.TARGET])
        spark.statements.append("REQUIRE province_id")
        spark.fields[loader.TARGET] = [
            (name, kind, False if name == "province_id" else nullable)
            for name, kind, nullable in spark.fields[loader.TARGET]
        ]

    monkeypatch.setattr(loader, "require_table", require)
    monkeypatch.setattr(migration, "require_table", require)
    monkeypatch.setattr(migration, "require_province_column", require_column)
    return Spark


def test_actual_csv_has_unique_destination_ids_and_valid_province_codes():
    from scripts.gold.load_region_province import read_input

    rows, _ = loader.read_input()
    provinces, _ = read_input("province")
    loader.validate_provinces(rows, provinces)
    assert len({r["destination_id"] for r in rows}) == len(rows)
    assert len({r["province_id"] for r in rows}) < len(rows)


@pytest.mark.parametrize("value", ["", "0", "-1", "1.5", str(2**63), "abc"])
def test_invalid_ids_fail_before_spark(tmp_path, value):
    with pytest.raises(ValueError, match="positive BIGINT"):
        loader.read_input(write_csv(tmp_path / "destination.csv", [destination(value)]))


@pytest.mark.parametrize("column", ["name", "destination_type", "province_id"])
def test_blank_required_values_rejected(tmp_path, column):
    row = destination()
    row[column] = " "
    with pytest.raises(ValueError, match="required"):
        loader.read_input(write_csv(tmp_path / "destination.csv", [row]))


def test_duplicate_destination_ids_rejected_but_shared_province_allowed():
    with pytest.raises(ValueError, match="Duplicate destination_id"):
        loader.validate_rows([destination(), destination()])
    loader.validate_rows([destination(), destination(2, name="Phú Quốc")])


def test_header_only_rejected_before_starting_spark(tmp_path):
    with pytest.raises(ValueError, match="destination.csv chưa có dữ liệu"):
        loader.read_input(write_csv(tmp_path / "destination.csv", []))


def test_bom_and_integer_ids(tmp_path):
    rows, _ = loader.read_input(
        write_csv(tmp_path / "destination.csv", [destination()])
    )
    assert type(rows[0]["destination_id"]) is int


def test_foreign_key_validation_before_any_merge(runtime):
    spark = runtime([destination()])
    with pytest.raises(ValueError, match="Missing province_id"):
        loader.merge_rows(spark, [destination(province="unknown")])
    assert spark.statements == []
    assert spark.rows[loader.TARGET] == [destination()]


def test_retained_rows_also_need_valid_province(runtime):
    spark = runtime([destination(), destination(2, province="unknown")])
    with pytest.raises(ValueError, match="Missing province_id"):
        loader.merge_rows(spark, [destination()])
    assert spark.statements == []


@pytest.mark.parametrize("missing", ["table", "snapshot", "rows"])
def test_missing_province_data_blocks_writes(runtime, missing):
    spark = runtime([destination()])
    if missing == "table":
        del spark.rows[loader.PROVINCE_TARGET]
    elif missing == "snapshot":
        spark.snapshots[loader.PROVINCE_TARGET] = None
    else:
        spark.rows[loader.PROVINCE_TARGET] = []
    with pytest.raises(ValueError, match="province"):
        loader.merge_rows(spark, [destination(2)])
    assert spark.statements == []


def test_old_destination_schema_directs_to_migration(runtime):
    spark = runtime([legacy()], old=True)
    with pytest.raises(ValueError, match="migrate_destination_province.py"):
        loader.merge_rows(spark, [destination()])
    assert spark.statements == []


def test_merge_preserves_absent_ids_and_rerun_skips_without_snapshot(runtime):
    spark = runtime([destination(), destination(2, name="Phú Quốc")])
    incoming = [destination(1, name="Tên mới"), destination(3, name="Hà Tiên")]
    report = loader.merge_rows(spark, incoming)
    assert report["rows_updated"] == 2 and report["row_count"] == 3
    assert {r["destination_id"] for r in spark.rows[loader.TARGET]} == {1, 2, 3}
    before, statements = report["snapshot_id"], len(spark.statements)
    rerun = loader.merge_rows(spark, list(reversed(incoming)))
    assert rerun["status"] == "already_present" and rerun["rows_updated"] == 0
    assert rerun["snapshot_id"] == before
    assert rerun["data_version"] == report["data_version"]
    assert len(spark.statements) == statements
    assert rerun["build_inputs"]["province_snapshot_id"] == 1


def test_type_and_province_change_updates_existing_id(runtime):
    spark = runtime([destination()])
    spark.rows[loader.PROVINCE_TARGET].append(province("an-giang"))
    changed = {**destination(province="an-giang"), "destination_type": "city"}
    loader.merge_rows(spark, [changed])
    assert spark.rows[loader.TARGET] == [changed]


def test_province_versions_are_not_arbitrarily_selected(runtime):
    spark = runtime([destination()])
    spark.rows[loader.PROVINCE_TARGET].append(province(start=date(2025, 7, 1)))
    report = loader.merge_rows(spark, [destination()])
    assert report["status"] == "already_present"
    assert spark.statements == []


def test_migration_plan_has_no_writes(runtime):
    spark = runtime([legacy()], old=True)
    report = migration.migrate(spark, [destination()])
    assert report["state"] == "PLAN" and report["rows_to_backfill"] == 1
    assert spark.statements == []
    assert spark.rows[loader.TARGET] == [legacy()]


def test_migration_requires_mapping_for_every_retained_id(runtime):
    spark = runtime([legacy(), legacy(2)], old=True)
    with pytest.raises(ValueError, match="existing ID 2"):
        migration.migrate(spark, [destination()], execute=True)
    assert spark.statements == []


def test_migration_checks_references_before_ddl(runtime):
    spark = runtime([legacy()], old=True)
    with pytest.raises(ValueError, match="Missing province_id"):
        migration.migrate(spark, [destination(province="unknown")], execute=True)
    assert spark.statements == []


def test_migration_preserves_business_values_and_second_run_has_no_writes(runtime):
    spark = runtime([legacy(), legacy(2)], old=True)
    incoming = [destination(name="Đổi sau bằng job"), destination(2)]
    report = migration.migrate(spark, incoming, execute=True)
    assert report["state"] == "VERIFIED" and report["row_count"] == 2
    assert spark.rows[loader.TARGET] == [destination(), destination(2)]
    snapshot, statements = report["snapshot_after"], len(spark.statements)
    rerun = migration.migrate(spark, incoming, execute=True)
    assert rerun["state"] == "ALREADY_MIGRATED" and not rerun["data_writes"]
    assert rerun["snapshot_after"] == snapshot
    assert len(spark.statements) == statements


def test_retry_after_backfill_commit_skips_second_merge(runtime):
    spark = runtime([legacy()], old=True)

    def fail():
        raise RuntimeError("injected failure after commit")

    spark.after_merge = fail
    with pytest.raises(RuntimeError, match="after commit"):
        migration.migrate(spark, [destination()], execute=True)
    snapshot = spark.snapshots[loader.TARGET]
    report = migration.migrate(spark, [destination()], execute=True)
    assert report["state"] == "VERIFIED" and not report["data_writes"]
    assert report["snapshot_after"] == snapshot
    assert sum(s.startswith("MERGE") for s in spark.statements) == 1


def test_verification_failure_keeps_old_column_and_optional_new_column(runtime):
    spark = runtime([legacy()], old=True)
    spark.after_merge = lambda: spark.rows[loader.TARGET][0].update(name="unexpected")
    with pytest.raises(ValueError, match="Migration changed"):
        migration.migrate(spark, [destination()], execute=True)
    assert migration.OLD_COLUMN in spark.fields[loader.TARGET]
    assert ("province_id", "string", True) in spark.fields[loader.TARGET]
    assert not any(s.startswith(("DROP", "REQUIRE")) for s in spark.statements)


def test_snapshot_changed_before_merge_aborts(runtime, monkeypatch):
    spark = runtime([destination()])
    original = loader.current_snapshot
    checks = 0

    def changed(session, target):
        nonlocal checks
        if target == loader.TARGET:
            checks += 1
            if checks > 1:
                return 99
        return original(session, target)

    monkeypatch.setattr(loader, "current_snapshot", changed)
    with pytest.raises(ValueError, match="Snapshot changed"):
        loader.merge_rows(spark, [destination(name="new")])
    assert spark.statements == []


def test_dagster_job_selects_destination_and_asset_depends_on_province(monkeypatch):
    dg = pytest.importorskip("dagster")
    from orchestration.dagster.definitions import defs
    from orchestration.dagster.resources import ObservationResource

    monkeypatch.setattr(ObservationResource, "discover_tables", lambda _: ())
    loaded = defs()
    dg.Definitions.validate_loadable(loaded)
    job = loaded.resolve_job_def("load_destination")
    key = dg.AssetKey(["iceberg", "gold_v2", "destination"])
    assert job.asset_layer.executable_asset_keys == {key}
    dg.validate_run_config(job, {})
    asset = next(a for a in loaded.assets if hasattr(a, "keys") and key in a.keys)
    assert asset.asset_deps[key] == {dg.AssetKey(["iceberg", "gold_v2", "province"])}
    assert asset.metadata_by_key[key]["merge_key"] == "destination_id"
