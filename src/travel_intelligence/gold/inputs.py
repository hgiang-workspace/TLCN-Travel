"""Resolve and freeze current Silver inputs using read-only catalog reads."""

from travel_intelligence.gold.tripadvisor_mvp import REQUIRED_SILVER_SNAPSHOTS


def resolve_silver_inputs(database):
    """Resolve once, then verify pointers; never let downstream re-select latest.

    Nonempty source tables may contain other sources/builds. TripAdvisor lineage
    determines its one build. Empty observation tables inherit that build only
    when their candidate-owned snapshot summary proves ownership.
    """
    pins = {}
    for table in sorted(REQUIRED_SILVER_SNAPSHOTS):
        rows = database.fetch_all(
            f'SELECT snapshot_id FROM travel.silver_v2."{table}$refs" '
            "WHERE name = 'main'"
        )
        if (
            len(rows) != 1
            or isinstance(rows[0]["snapshot_id"], bool)
            or not isinstance(rows[0]["snapshot_id"], int)
        ):
            raise ValueError(f"No unambiguous Silver main snapshot: {table}")
        pins[table] = rows[0]["snapshot_id"]
        if pins[table] <= 0:
            raise ValueError(f"Invalid Silver main snapshot: {table}")
    rows = database.fetch_all(
        "SELECT DISTINCT silver_build_id FROM travel.silver_v2.source_record "
        f"FOR VERSION AS OF {pins['source_record']} WHERE source_id = ?",
        ("tripadvisor",),
    )
    if len(rows) != 1 or not rows[0].get("silver_build_id"):
        raise ValueError("TripAdvisor source records do not identify one Silver build")
    build = rows[0]["silver_build_id"]
    for table, pin in pins.items():
        if table == "source_record":
            continue
        # Zero-row tables need snapshot ownership evidence, not guessed IDs.
        counts = database.fetch_all(
            f"SELECT count(*) AS n FROM travel.silver_v2.{table} "
            f"FOR VERSION AS OF {pin} WHERE silver_build_id = ?",
            (build,),
        )
        if counts[0]["n"] == 0:
            summaries = database.fetch_all(
                f'SELECT summary FROM travel.silver_v2."{table}$snapshots" '
                "WHERE snapshot_id = ?",
                (pin,),
            )
            if (
                len(summaries) != 1
                or summaries[0]["summary"].get("silver.build-id") != build
            ):
                # DQ rows may legitimately belong solely to other sources.
                if table != "data_quality_issue":
                    raise ValueError(f"No Silver build ownership evidence: {table}")
        current = database.fetch_all(
            f'SELECT snapshot_id FROM travel.silver_v2."{table}$refs" '
            "WHERE name = 'main'"
        )
        if len(current) != 1 or current[0]["snapshot_id"] != pin:
            raise ValueError(f"Silver main changed during input resolution: {table}")
    current = database.fetch_all(
        'SELECT snapshot_id FROM travel.silver_v2."source_record$refs" '
        "WHERE name = 'main'"
    )
    if len(current) != 1 or current[0]["snapshot_id"] != pins["source_record"]:
        raise ValueError("Silver source_record changed during input resolution")
    return build, pins
