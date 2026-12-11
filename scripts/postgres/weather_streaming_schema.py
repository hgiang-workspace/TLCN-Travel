"""Check or initialize the PostgreSQL schema for the weather stream."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path

SCHEMA = "weather_streaming"
REPO = Path(__file__).resolve().parents[2]
SCHEMA_SQL = REPO / "infra/compose/postgres/init/schema/weather_streaming.sql"
VARCHAR = "character varying"
TIMESTAMPTZ = "timestamp with time zone"

COLUMNS = {
    "cities": {
        "city_id": VARCHAR,
        "city_name": VARCHAR,
        "latitude": "double precision",
        "longitude": "double precision",
        "timezone": VARCHAR,
    },
    "hourly_forecast": {
        "city_id": VARCHAR,
        "forecast_time": TIMESTAMPTZ,
        "temperature_2m": "real",
        "relative_humidity_2m": "real",
        "apparent_temperature": "real",
        "precipitation": "real",
        "precipitation_probability": "real",
        "wind_speed_10m": "real",
        "weather_code": "smallint",
        "weather_description": VARCHAR,
        "travel_weather_score": "real",
        "event_id": "text",
        "fetched_at": TIMESTAMPTZ,
        "processed_at": TIMESTAMPTZ,
    },
    "daily_forecast": {
        "city_id": VARCHAR,
        "forecast_date": "date",
        "temperature_2m_max": "real",
        "temperature_2m_min": "real",
        "precipitation_sum": "real",
        "precipitation_probability_max": "real",
        "wind_speed_10m_max": "real",
        "uv_index_max": "real",
        "weather_code": "smallint",
        "sunrise": TIMESTAMPTZ,
        "sunset": TIMESTAMPTZ,
        "travel_weather_score": "real",
        "event_id": "text",
        "fetched_at": TIMESTAMPTZ,
        "processed_at": TIMESTAMPTZ,
    },
    "producer_state": {
        "record_key": VARCHAR,
        "city_id": VARCHAR,
        "dataset_type": VARCHAR,
        "last_payload": "jsonb",
        "published_at": TIMESTAMPTZ,
        "expires_at": TIMESTAMPTZ,
    },
    "ingestion_status": {
        "city_id": VARCHAR,
        "last_checked_at": TIMESTAMPTZ,
        "last_success_at": TIMESTAMPTZ,
        "last_published_at": TIMESTAMPTZ,
        "status": VARCHAR,
        "error_message": "text",
    },
}

PRIMARY_KEYS = {
    "cities": ("city_id",),
    "hourly_forecast": ("city_id", "forecast_time"),
    "daily_forecast": ("city_id", "forecast_date"),
    "producer_state": ("record_key",),
    "ingestion_status": ("city_id",),
}

CITY_FK = f"FOREIGN KEY (city_id) REFERENCES {SCHEMA}.cities(city_id)"
CITY_STATUS_FK = (
    f"FOREIGN KEY (city_id) REFERENCES {SCHEMA}.ingestion_status(city_id) "
    "DEFERRABLE INITIALLY DEFERRED"
)


def build_sql(*, apply: bool) -> str:
    statements = ["BEGIN;" if apply else "BEGIN READ ONLY;"]
    statements.append("SET LOCAL search_path TO pg_catalog;")
    if apply:
        statements.append(SCHEMA_SQL.read_text(encoding="utf-8"))

    expected = {}

    for table, columns in COLUMNS.items():
        primary_key = PRIMARY_KEYS[table]
        constraints = [f"PRIMARY KEY ({', '.join(primary_key)})"]
        if table != "cities":
            constraints.append(CITY_FK)

        expected_columns = {
            name: [sql_type, name in primary_key or name == "city_id"]
            for name, sql_type in columns.items()
        }
        expected[table] = {
            "columns": expected_columns,
            "keys": sorted(
                [*constraints, CITY_STATUS_FK] if table == "cities" else constraints
            ),
        }

    expected_json = json.dumps(expected)
    statements.append(f"""
DO $verify$
DECLARE
    expected jsonb := $spec${expected_json}$spec$::jsonb;
    item record;
    table_oid oid;
    actual_columns jsonb;
    actual_keys jsonb;
BEGIN
    FOR item IN SELECT key AS table_name, value FROM jsonb_each(expected) LOOP
        SELECT cls.oid INTO table_oid
        FROM pg_class AS cls
        JOIN pg_namespace AS ns ON ns.oid = cls.relnamespace
        WHERE ns.nspname = '{SCHEMA}' AND cls.relname = item.table_name
            AND cls.relkind = 'r';
        IF table_oid IS NULL THEN
            RAISE EXCEPTION 'Missing table {SCHEMA}.%', item.table_name;
        END IF;

        SELECT jsonb_object_agg(
            attname, jsonb_build_array(format_type(atttypid, atttypmod), attnotnull)
        ) INTO actual_columns
        FROM pg_attribute
        WHERE attrelid = table_oid AND attnum > 0 AND NOT attisdropped;
        IF actual_columns IS DISTINCT FROM item.value->'columns' THEN
            RAISE EXCEPTION '{SCHEMA}.% has incompatible columns', item.table_name
                USING DETAIL = format('Expected %s, found %s',
                    item.value->'columns', actual_columns);
        END IF;

        SELECT jsonb_agg(definition ORDER BY definition COLLATE "C") INTO actual_keys
        FROM (
            SELECT pg_get_constraintdef(oid) AS definition
            FROM pg_constraint
            WHERE conrelid = table_oid AND contype IN ('p', 'f')
        ) AS keys;
        IF actual_keys IS DISTINCT FROM item.value->'keys' THEN
            RAISE EXCEPTION '{SCHEMA}.% has incompatible keys', item.table_name
                USING DETAIL = format('Expected %s, found %s',
                    item.value->'keys', actual_keys);
        END IF;
    END LOOP;
END;
$verify$;
COMMIT;
\\echo '{SCHEMA}: verified all {len(COLUMNS)} tables'
""")
    return "\n".join(statements)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument(
        "--check", action="store_true", help="Verify in a read-only transaction"
    )
    mode.add_argument(
        "--apply", action="store_true", help="Initialize and verify the schema"
    )
    parser.add_argument(
        "--database", required=True, help="Existing PostgreSQL database name"
    )
    parser.add_argument(
        "--compose", action="store_true", help="Use the Compose postgres service"
    )
    args = parser.parse_args()

    psql = ["psql", "-X", "-qAt", "--no-password", "-v", "ON_ERROR_STOP=1"]
    if args.compose:
        command = [
            "docker",
            "compose",
            "--env-file",
            str(REPO / ".env"),
            "-f",
            str(REPO / "infra/compose/compose.lakehouse.yaml"),
            "exec",
            "-T",
            "postgres",
            "sh",
            "-c",
            'exec "$@" --username "${POSTGRES_USER:-postgres}"',
            "sh",
            *psql,
            "--dbname",
            args.database,
        ]
    else:
        command = [*psql, "--dbname", args.database]

    try:
        return subprocess.run(
            command, input=build_sql(apply=args.apply), text=True
        ).returncode
    except FileNotFoundError as error:
        print(
            f"Required file or executable is unavailable: {error.filename}",
            file=sys.stderr,
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
