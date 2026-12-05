"""Isolated v3 writer; preserve acknowledged v1/v2 namespaces and serving."""

from scripts.gold.build_conformed_m1 import same, schema_signature
from travel_intelligence.gold.conformed_compact_contracts import CALENDARS, NAMESPACE
from travel_intelligence.gold.conformed_m1 import VOLATILE


def write_compact_frames(spark, frames, schemas, release, tables, keys):
    from pyspark.sql import functions as F

    actions = {}
    for table in tables:
        name, target = table.name, table.qualified_name(NAMESPACE)
        frame = frames[name]
        if not frame.limit(1).count():
            raise ValueError(f"Unexpected empty active B2B table: {name}")
        columns = [c for c in frame.columns if c not in VOLATILE]
        if not spark.catalog.tableExists(target):
            actions[name] = (frame, "written")
            continue
        existing = spark.table(target)
        if schema_signature(existing.schema) != schema_signature(schemas[name]):
            raise ValueError(f"Existing v3 schema differs: {target}")
        if name in CALENDARS:
            pk = list(keys[name])
            if existing.groupBy(*pk).count().where(F.col("count") > 1).limit(1).count():
                raise ValueError(f"Duplicate global date key: {target}")
            actual = existing.join(frame.select(*pk), pk, "inner")
            expected = frame.join(existing.select(*pk), pk, "inner")
            if not same(actual, expected, columns):
                raise ValueError(f"Calendar overlap differs: {target}")
            pending = frame.join(existing.select(*pk), pk, "left_anti")
            actions[name] = (
                pending,
                "extended" if pending.limit(1).count() else "already_present",
            )
        else:
            actual = existing.where(F.col("release_id") == release)
            if actual.limit(1).count():
                if not same(actual, frame, columns):
                    raise ValueError(f"Existing v3 release differs: {target}")
                actions[name] = (frame.limit(0), "already_present")
            else:
                actions[name] = (frame, "written")
    # All table schemas and existing scoped payloads pass before any mutation.
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS travel.{NAMESPACE}")
    pins = {}
    for table in tables:
        name, target = table.name, table.qualified_name(NAMESPACE)
        spark.sql(table.create_sql(NAMESPACE))
        pending, status = actions[name]
        if status != "already_present":
            pending.select(*frames[name].columns).writeTo(target).append()
        spark.catalog.refreshTable(target)
        refs = spark.sql(
            f"SELECT snapshot_id FROM {target}.refs WHERE name = 'main'"
        ).collect()
        if len(refs) != 1:
            raise ValueError(f"Missing committed v3 snapshot: {target}")
        snapshot = str(refs[0]["snapshot_id"])
        actual = spark.read.option("snapshot-id", snapshot).table(target)
        if name in CALENDARS:
            actual = actual.join(
                frames[name].select(*keys[name]), list(keys[name]), "inner"
            )
        else:
            actual = actual.where(F.col("release_id") == release)
        if not same(
            actual, frames[name], [c for c in frames[name].columns if c not in VOLATILE]
        ):
            raise ValueError(f"v3 readback differs: {target}")
        pins[name] = {
            "table": target,
            "snapshot_id": snapshot,
            "status": status,
            "row_count": frames[name].count(),
            "spark_snapshot_verified": True,
        }
    return pins
