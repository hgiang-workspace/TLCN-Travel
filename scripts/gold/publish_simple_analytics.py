"""Prepare V5 serving pins and reconcile projections; never change active pins."""

import argparse
import hashlib
import json
import os
import re
import tempfile
from pathlib import Path

from scripts.gold.build_conformed_simple import prepare
from scripts.gold.publish_business_analytics import read_csv, read_json
from scripts.gold.verify_simple_evidence import verify
from travel_intelligence.api.analytics_sources import relation
from travel_intelligence.common.analytics_release import (
    SCHEMA,
    V3_TABLES,
    release_from_manifest,
)

EXPECTED = {"weather": 5166, "trends": 5248, "events": 57}
HEADER = [
    "dataset",
    "previous_release_id",
    "candidate_release_id",
    "previous_rows",
    "candidate_rows",
    "previous_only_rows",
    "candidate_only_rows",
    "previous_duplicate_keys",
    "candidate_duplicate_keys",
]


def candidate(root):
    inputs, _ = prepare(root, "artifacts/gold-b2b-v4-write.json")
    write = read_json(root / "artifacts/gold-b2b-v5-write.json")
    evidence = verify(
        write,
        read_json(root / "artifacts/gold-b2b-v5-rerun.json"),
        read_csv(
            root / "artifacts/gold-b2b-v5-counts.csv",
            ["table_name", "records", "unique_keys"],
        ),
        read_csv(
            root / "artifacts/gold-b2b-v5-fk.csv", ["reference_name", "orphan_keys"]
        ),
        read_csv(
            root / "artifacts/gold-b2b-v5-native.csv", ["reference_name", "orphan_keys"]
        ),
        read_csv(root / "artifacts/gold-b2b-v5-queries.csv", ["query_name", "records"]),
        inputs,
    )
    if read_json(root / "artifacts/gold-b2b-v5-smoke.json") != evidence:
        raise ValueError("V5 Gold acceptance differs from current recipe")
    raw = {
        "schema_version": SCHEMA,
        "namespace": write["namespace"],
        "release_id": evidence["gold_release_id"],
        "snapshots": {
            n: write["table_snapshots"][n]["snapshot_id"] for n in sorted(V3_TABLES)
        },
    }
    release_from_manifest(raw)
    return raw


def literal_relation(kind, release):
    """Render only validated snapshot/release parameters for owner-run Trino CLI."""
    sql, values = relation(kind, release)
    parts = sql.split("?")
    if len(parts) != len(values) + 1:
        raise ValueError("Unexpected analytics parameter layout")
    bound = []
    for value in values:
        if type(value) is int and 0 < value <= 9223372036854775807:
            bound.append(str(value))
        elif isinstance(value, str) and re.fullmatch(r"sha256:[0-9a-f]{64}", value):
            bound.append("'" + value + "'")
        else:
            raise ValueError("Unapproved analytics CLI parameter")
    return parts[0] + "".join(
        v + part for v, part in zip(bound, parts[1:], strict=True)
    )


def reconciliation_sql(previous, target):
    old, new = release_from_manifest(previous), release_from_manifest(target)
    checks = []
    for kind in EXPECTED:
        key = {
            "weather": "ROW(source_point_sk, period_start)",
            "trends": "ROW(normalization_group, period_start)",
            "events": "event_occurrence_sk",
        }[kind]
        checks.append(f"""SELECT * FROM (
            WITH previous_rows AS (SELECT * FROM {literal_relation(kind, old)}),
                 candidate_rows AS (SELECT * FROM {literal_relation(kind, new)})
            SELECT '{kind}' AS dataset,
                '{old.release_id}' AS previous_release_id,
                '{new.release_id}' AS candidate_release_id,
                (SELECT count(*) FROM previous_rows) AS previous_rows,
                (SELECT count(*) FROM candidate_rows) AS candidate_rows,
                (SELECT count(*) FROM (SELECT * FROM previous_rows EXCEPT
                    SELECT * FROM candidate_rows) diff) AS previous_only_rows,
                (SELECT count(*) FROM (SELECT * FROM candidate_rows EXCEPT
                    SELECT * FROM previous_rows) diff) AS candidate_only_rows,
                (SELECT count(*) - count(DISTINCT {key}) FROM previous_rows)
                    AS previous_duplicate_keys,
                (SELECT count(*) - count(DISTINCT {key}) FROM candidate_rows)
                    AS candidate_duplicate_keys
            ) checked_projection""")
    return "\nUNION ALL\n".join(checks) + ";\n"


def verify_reconciliation(rows, previous, target):
    if len(rows) != 3 or {r["dataset"] for r in rows} != set(EXPECTED):
        raise ValueError("Incomplete V5 projection comparison")
    for row in rows:
        expected = str(EXPECTED[row["dataset"]])
        if (
            row["previous_release_id"] != previous["release_id"]
            or row["candidate_release_id"] != target["release_id"]
            or row["previous_rows"] != expected
            or row["candidate_rows"] != expected
            or any(row[c] != "0" for c in HEADER[-4:])
        ):
            raise ValueError("Projection values or grains differ: " + row["dataset"])
    return {
        "status": "PASS",
        "gold_release_id": target["release_id"],
        "compared": EXPECTED,
        "all_projected_values_equal": True,
        "api_cutover_performed": False,
    }


def atomic_text(path, text):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=path.parent, delete=False
        ) as stream:
            temporary = Path(stream.name)
            stream.write(text)
        os.replace(temporary, path)
    finally:
        if temporary and temporary.exists():
            temporary.unlink()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expected-release-id", required=True)
    parser.add_argument("--verify-reconcile", action="store_true")
    args = parser.parse_args(argv)
    root = Path(__file__).resolve().parents[2]
    target = candidate(root)
    if target["release_id"] != args.expected_release_id:
        raise ValueError("Expected release differs from accepted V5")
    previous = read_json(root / "configs/serving/business_analytics.json")
    release_from_manifest(previous)
    sql = reconciliation_sql(previous, target)
    output = root / "artifacts/business-analytics-v5-candidate.json"
    sql_file = root / "artifacts/api-v5-projections.sql"
    if args.verify_reconcile:
        if (
            read_json(output) != target
            or sql_file.read_text(encoding="utf-8-sig") != sql
        ):
            raise ValueError("Prepared candidate/SQL changed before cutover")
        evidence = verify_reconciliation(
            read_csv(root / "artifacts/api-v5-projections.csv", HEADER),
            previous,
            target,
        )
        atomic_text(
            root / "artifacts/api-v5-reconcile-smoke.json",
            json.dumps(evidence, indent=2) + "\n",
        )
        print(json.dumps(evidence, indent=2))
    else:
        atomic_text(output, json.dumps(target, indent=2) + "\n")
        atomic_text(sql_file, sql)
        print(
            json.dumps(
                {
                    "status": "PREPARED",
                    "candidate": str(output),
                    "sql_sha256": hashlib.sha256(sql.encode()).hexdigest(),
                    "api_cutover_performed": False,
                },
                ensure_ascii=True,
            )
        )


if __name__ == "__main__":
    main()
