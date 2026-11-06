#!/usr/bin/env python3
"""Read-only Trino verification for an explicitly pinned Phase 3C smoke run."""

from __future__ import annotations

import argparse
import json
import re

from travel_intelligence.api.config import ApiSettings
from travel_intelligence.api.database import TrinoDatabase

NAMESPACE_PATTERN = re.compile(r"phase3c_[0-9a-f]{12}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--nonempty-snapshot", type=int, required=True)
    parser.add_argument("--empty-snapshot", type=int)
    parser.add_argument("--build-id", required=True)
    args = parser.parse_args()
    if NAMESPACE_PATTERN.fullmatch(args.namespace) is None:
        parser.error("namespace must match phase3c_[0-9a-f]{12}")
    database = TrinoDatabase(ApiSettings.from_env())
    nonempty_table = f"travel.{args.namespace}.source_record"
    empty_table = f"travel.{args.namespace}.data_quality_issue"
    nonempty_snapshot = database.fetch_all(
        f'SELECT snapshot_id FROM travel.{args.namespace}."source_record$snapshots" '
        "WHERE snapshot_id = ?",
        (args.nonempty_snapshot,),
    )
    nonempty_rows = database.fetch_all(
        f"SELECT count(*) AS row_count, count_if(silver_build_id = ?) AS owned_rows "
        f"FROM {nonempty_table} FOR VERSION AS OF ?",
        (args.build_id, args.nonempty_snapshot),
    )
    result = {
        "namespace": args.namespace,
        "nonempty_snapshot_queryable": len(nonempty_snapshot) == 1,
        "nonempty": nonempty_rows[0],
        "empty_snapshot_id": args.empty_snapshot,
    }
    if args.empty_snapshot is not None:
        empty_snapshot = database.fetch_all(
            "SELECT snapshot_id, summary FROM "
            f'travel.{args.namespace}."data_quality_issue$snapshots" '
            "WHERE snapshot_id = ?",
            (args.empty_snapshot,),
        )
        empty_rows = database.fetch_all(
            f"SELECT count(*) AS row_count FROM {empty_table} FOR VERSION AS OF ?",
            (args.empty_snapshot,),
        )
        result["empty_snapshot_queryable"] = len(empty_snapshot) == 1
        result["empty_snapshot_summary"] = (
            empty_snapshot[0].get("summary") if empty_snapshot else None
        )
        result["empty"] = empty_rows[0]
    print(json.dumps(result, ensure_ascii=False, sort_keys=True, default=str))


if __name__ == "__main__":
    main()
