"""Verify owner V5 artifacts only; no engine access or serving publication."""

import argparse
import json
import re
from pathlib import Path

from scripts.gold.build_conformed_simple import COUNTS, prepare
from scripts.gold.publish_business_analytics import read_csv, read_json
from travel_intelligence.gold.conformed_business_queries import EXPECTED_QUERY_COUNTS
from travel_intelligence.gold.conformed_m1 import fingerprint
from travel_intelligence.gold.conformed_simple_contracts import REFERENCES
from travel_intelligence.gold.conformed_slim_contracts import INLINE_REFERENCE_NAMES


def verify(write, rerun, counts, fks, native, queries, inputs):
    release = fingerprint(inputs)
    for report in (write, rerun):
        if (
            report.get("mode") != "WRITE"
            or report.get("release_id") != release
            or report.get("build_inputs") != inputs
            or report.get("table_counts") != COUNTS
            or report.get("namespace") != "travel.gold_candidate_conformed_v5"
            or report.get("spark_schema_verified") is not True
            or report.get("logical_keys_verified") is not True
            or report.get("parent_gold_verified") is not True
            or report.get("parent_data_modified") is not False
            or report.get("api_cutover_performed") is not False
            or set(report.get("table_content_fingerprints", {})) != set(COUNTS)
            or set(report.get("table_snapshots", {})) != set(COUNTS)
        ):
            raise ValueError("V5 acknowledgement differs from current recipe")
        for name, pin in report["table_snapshots"].items():
            if (
                pin.get("table") != report["namespace"] + "." + name
                or pin.get("row_count") != COUNTS[name]
                or not isinstance(pin.get("snapshot_id"), str)
                or not re.fullmatch(r"[1-9][0-9]{0,18}", pin["snapshot_id"])
                or int(pin["snapshot_id"]) > 9223372036854775807
                or pin.get("spark_snapshot_verified") is not True
            ):
                raise ValueError("V5 snapshot acknowledgement differs")
    if write["table_content_fingerprints"] != rerun["table_content_fingerprints"]:
        raise ValueError("V5 content changed on rerun")
    for name, pin in write["table_snapshots"].items():
        if (
            rerun["table_snapshots"][name]["snapshot_id"] != pin["snapshot_id"]
            or rerun["table_snapshots"][name]["status"] != "already_present"
        ):
            raise ValueError("V5 snapshot changed on rerun")
    if (
        len(counts) != len(COUNTS)
        or {r["table_name"] for r in counts} != set(COUNTS)
        or any(
            r["records"] != str(COUNTS[r["table_name"]])
            or r["unique_keys"] != r["records"]
            for r in counts
        )
    ):
        raise ValueError("V5 count/key mismatch")
    for evidence, expected in (
        (fks, {f"{child}.{local}" for child, local, _, _ in REFERENCES}),
        (native, set(INLINE_REFERENCE_NAMES)),
    ):
        if (
            len(evidence) != len(expected)
            or {r["reference_name"] for r in evidence} != expected
            or any(r["orphan_keys"] != "0" for r in evidence)
        ):
            raise ValueError(
                "V5 FK/native identity evidence is incomplete or has orphans"
            )
    if (
        len(queries) != len(EXPECTED_QUERY_COUNTS)
        or {r["query_name"] for r in queries} != set(EXPECTED_QUERY_COUNTS)
        or any(
            r["records"] != str(EXPECTED_QUERY_COUNTS[r["query_name"]]) for r in queries
        )
    ):
        raise ValueError("V5 query changed grain")
    return {
        "status": "PASS",
        "gold_release_id": release,
        "table_count": 16,
        "dimensions": 6,
        "facts": 8,
        "bridges": 2,
        "fk_checks": len(REFERENCES),
        "native_reference_checks": 4,
        "query_checks": 10,
        "same_snapshot_rerun_verified": True,
        "parent_data_modified": False,
        "api_cutover_performed": False,
        "scope": "v5_inline_review_aspects_and_transport_operator",
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.parse_args()
    inputs, _ = prepare(Path.cwd(), "artifacts/gold-b2b-v4-write.json")
    evidence = verify(
        read_json("artifacts/gold-b2b-v5-write.json"),
        read_json("artifacts/gold-b2b-v5-rerun.json"),
        read_csv(
            "artifacts/gold-b2b-v5-counts.csv", ["table_name", "records", "unique_keys"]
        ),
        read_csv("artifacts/gold-b2b-v5-fk.csv", ["reference_name", "orphan_keys"]),
        read_csv("artifacts/gold-b2b-v5-native.csv", ["reference_name", "orphan_keys"]),
        read_csv("artifacts/gold-b2b-v5-queries.csv", ["query_name", "records"]),
        inputs,
    )
    print(json.dumps(evidence, indent=2))


if __name__ == "__main__":
    main()
