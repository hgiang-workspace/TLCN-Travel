"""Explicit-namespace writer for new candidates; accepted writers stay frozen."""

from scripts.gold.build_conformed_m1 import same, schema_signature
from travel_intelligence.gold.conformed_m1 import VOLATILE


def write_versioned_frames(
    spark, frames, schemas, release, tables, keys, *, namespace, calendars
):
    from pyspark.sql import functions as F

    actions = {}
    for table in tables:
        name, target = table.name, table.qualified_name(namespace)
        frame = frames[name]
        if not frame.limit(1).count():
            raise ValueError(f"Unexpected empty candidate table: {target}")
        columns = [c for c in frame.columns if c not in VOLATILE]
        if not spark.catalog.tableExists(target):
            actions[name] = (frame, "written")
            continue
        existing = spark.table(target)
        if schema_signature(existing.schema) != schema_signature(schemas[name]):
            raise ValueError(f"Existing candidate schema differs: {target}")
        if name in calendars:
            pk = list(keys[name])
            if existing.groupBy(*pk).count().where(F.col("count") > 1).limit(1).count():
                raise ValueError(f"Duplicate calendar key: {target}")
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
                    raise ValueError(f"Existing candidate release differs: {target}")
                actions[name] = (frame.limit(0), "already_present")
            else:
                actions[name] = (frame, "written")
    # Every table passes schema/content checks before any CREATE or append.
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS travel.{namespace}")
    pins = {}
    for table in tables:
        name, target = table.name, table.qualified_name(namespace)
        spark.sql(table.create_sql(namespace))
        pending, status = actions[name]
        if status != "already_present":
            pending.select(*frames[name].columns).writeTo(target).append()
        spark.catalog.refreshTable(target)
        refs = spark.sql(
            f"SELECT snapshot_id FROM {target}.refs WHERE name = 'main'"
        ).collect()
        if len(refs) != 1:
            raise ValueError(f"Missing committed snapshot: {target}")
        snapshot = str(refs[0]["snapshot_id"])
        actual = spark.read.option("snapshot-id", snapshot).table(target)
        actual = (
            actual.join(frames[name].select(*keys[name]), list(keys[name]), "inner")
            if name in calendars
            else actual.where(F.col("release_id") == release)
        )
        if not same(
            actual, frames[name], [c for c in frames[name].columns if c not in VOLATILE]
        ):
            raise ValueError(f"Candidate readback differs: {target}")
        pins[name] = {
            "table": target,
            "snapshot_id": snapshot,
            "status": status,
            "row_count": frames[name].count(),
            "spark_snapshot_verified": True,
        }
    return pins
