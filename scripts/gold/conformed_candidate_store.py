"""Parameterized candidate writer for M2 onward; never publishes a product."""

from scripts.gold.build_conformed_m1 import same, schema_signature
from travel_intelligence.gold.conformed_contracts import CALENDARS, NAMESPACE
from travel_intelligence.gold.conformed_m1 import VOLATILE


def empty_marker_snapshot(spark, target, release):
    rows = spark.sql(
        f"SELECT snapshot_id FROM {target}.snapshots "
        f"WHERE summary['gold.conformed.empty-release-id'] = '{release}' "
        "ORDER BY committed_at DESC LIMIT 1"
    ).collect()
    return str(rows[0]["snapshot_id"]) if rows else None


def write_frames(spark, frames, schemas, release, tables, keys):
    from pyspark.sql import functions as F

    actions = {}
    for table in tables:
        name, target = table.name, table.qualified_name(NAMESPACE)
        frame = frames[name]
        count = frame.count()
        columns = [c for c in frame.columns if c not in VOLATILE]
        if not spark.catalog.tableExists(target):
            actions[name] = (frame, "written", None)
            continue
        existing = spark.table(target)
        if schema_signature(existing.schema) != schema_signature(schemas[name]):
            raise ValueError(f"Existing candidate schema differs: {target}")
        if name in CALENDARS:
            pk = list(keys[name])
            if existing.groupBy(*pk).count().where(F.col("count") > 1).limit(1).count():
                raise ValueError(f"Duplicate global calendar key: {target}")
            overlap = existing.join(frame.select(*pk), pk, "inner")
            expected = frame.join(existing.select(*pk), pk, "inner")
            if not same(overlap, expected, columns):
                raise ValueError(f"Global calendar content conflicts: {target}")
            missing = frame.join(existing.select(*pk), pk, "left_anti")
            actions[name] = (
                missing,
                "extended" if missing.limit(1).count() else "already_present",
                None,
            )
        else:
            scoped = existing.where(F.col("release_id") == release)
            if scoped.limit(1).count():
                if not same(scoped, frame, columns):
                    raise ValueError(f"Existing release content differs: {target}")
                actions[name] = (frame.limit(0), "already_present", None)
            elif count == 0:
                marker = empty_marker_snapshot(spark, target, release)
                actions[name] = (
                    frame,
                    "already_present" if marker else "written",
                    marker,
                )
            else:
                actions[name] = (frame, "written", None)

    # No table mutation occurs until every existing schema and overlap passed.
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS travel.{NAMESPACE}")
    pins = {}
    for table in tables:
        name, target = table.name, table.qualified_name(NAMESPACE)
        spark.sql(table.create_sql(NAMESPACE))
        frame, status, marker = actions[name]
        if status != "already_present":
            if frame.limit(1).count():
                frame.select(*frames[name].columns).writeTo(target).append()
            else:
                # Existing Silver writer uses the same Iceberg API for empty inputs.
                iceberg = (
                    spark._jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(
                        spark._jsparkSession,
                        target,
                    )
                )
                iceberg.newAppend().set(
                    "gold.conformed.empty-release-id", release
                ).commit()
        spark.catalog.refreshTable(target)
        if marker is None:
            refs = spark.sql(
                f"SELECT snapshot_id FROM {target}.refs WHERE name = 'main'"
            ).collect()
            if len(refs) != 1:
                raise ValueError(f"Missing committed candidate snapshot: {target}")
            snapshot = str(refs[0]["snapshot_id"])
        else:
            snapshot = marker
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
            raise ValueError(f"Candidate read-after-write mismatch: {target}")
        pins[name] = {
            "table": target,
            "snapshot_id": snapshot,
            "status": status,
            "row_count": frames[name].count(),
            "spark_snapshot_verified": True,
        }
    return pins


def verification_sql(pins, release, tables, keys, references):
    def relation(name):
        pin = pins[name]
        where = "" if name in CALENDARS else f" WHERE release_id = '{release}'"
        return (
            f"(SELECT * FROM {pin['table']} "
            f"FOR VERSION AS OF {pin['snapshot_id']}{where})"
        )

    counts = []
    for table in tables:
        name = table.name
        pk = ", ".join(keys[name])
        expression = pk if len(keys[name]) == 1 else f"ROW({pk})"
        counts.append(
            f"SELECT '{name}' AS table_name, count(*) AS records, "
            f"count(DISTINCT {expression}) AS unique_keys FROM {relation(name)} x"
        )
    foreign_keys = []
    for child, local, parent, remote in references:
        scope = "" if parent in CALENDARS else " AND c.release_id = p.release_id"
        foreign_keys.append(
            f"SELECT '{child}.{local}' AS reference_name, "
            f"count_if(c.{local} IS NOT NULL AND p.{remote} IS NULL) AS orphan_keys "
            f"FROM {relation(child)} c LEFT JOIN {relation(parent)} p "
            f"ON c.{local}=p.{remote}{scope}"
        )
    return (
        "\nUNION ALL\n".join(counts) + ";",
        "\nUNION ALL\n".join(foreign_keys) + ";",
    )
