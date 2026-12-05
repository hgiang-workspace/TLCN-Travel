"""Publish local analytics pins only after count, FK and idempotency evidence."""

import argparse
import csv
import hashlib
import json
import os
import tempfile
from pathlib import Path

from travel_intelligence.common.analytics_release import COUNTS, manifest_from_write
from travel_intelligence.gold.conformed_business_queries import EXPECTED_QUERY_COUNTS
from travel_intelligence.gold.conformed_compact_contracts import REFERENCES


def read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8-sig"))


def read_csv(path, fields):
    with Path(path).open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        if reader.fieldnames != fields:
            raise ValueError("Unexpected Trino verification header")
        return list(reader)


def verify_evidence(write, rerun, counts, references, queries):
    manifest = manifest_from_write(write)
    if set(write.get("table_content_fingerprints", {})) != set(COUNTS):
        raise ValueError("Incomplete table content fingerprints")
    if manifest_from_write(rerun) != manifest:
        raise ValueError("Rerun release or snapshot pins differ")
    if write.get("table_content_fingerprints") != rerun.get(
        "table_content_fingerprints"
    ):
        raise ValueError("Rerun content fingerprints differ")
    for name, pin in write["table_snapshots"].items():
        actual = rerun["table_snapshots"][name]
        if (
            actual["snapshot_id"] != pin["snapshot_id"]
            or actual["status"] != "already_present"
        ):
            raise ValueError("Rerun changed snapshot: " + name)
    if len(counts) != len(COUNTS) or {r["table_name"] for r in counts} != set(COUNTS):
        raise ValueError("Incomplete Trino count evidence")
    for row in counts:
        expected = str(COUNTS[row["table_name"]])
        if row["records"] != expected or row["unique_keys"] != expected:
            raise ValueError("Trino count/key mismatch")
    expected_refs = {f"{child}.{local}" for child, local, _, _ in REFERENCES}
    if (
        len(references) != len(expected_refs)
        or {r["reference_name"] for r in references} != expected_refs
        or any(r["orphan_keys"] != "0" for r in references)
    ):
        raise ValueError("Trino FK evidence is incomplete or contains orphans")
    if (
        len(queries) != len(EXPECTED_QUERY_COUNTS)
        or {r["query_name"] for r in queries} != set(EXPECTED_QUERY_COUNTS)
        or any(
            r["records"] != str(EXPECTED_QUERY_COUNTS[r["query_name"]]) for r in queries
        )
    ):
        raise ValueError("Business query verification is incomplete or changed grain")
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write-report", default="artifacts/gold-b2b-v3-write.json")
    parser.add_argument("--rerun-report", default="artifacts/gold-b2b-v3-rerun.json")
    parser.add_argument("--counts", default="artifacts/gold-b2b-v3-counts.csv")
    parser.add_argument("--fks", default="artifacts/gold-b2b-v3-fk.csv")
    parser.add_argument("--queries", default="artifacts/gold-b2b-v3-queries.csv")
    parser.add_argument("--expected-release-id", required=True)
    parser.add_argument("--output", default="configs/serving/business_analytics.json")
    args = parser.parse_args()
    write = read_json(args.write_report)
    manifest = verify_evidence(
        write,
        read_json(args.rerun_report),
        read_csv(args.counts, ["table_name", "records", "unique_keys"]),
        read_csv(args.fks, ["reference_name", "orphan_keys"]),
        read_csv(args.queries, ["query_name", "records"]),
    )
    if manifest["release_id"] != args.expected_release_id:
        raise ValueError("Expected release does not match verified evidence")
    root = Path(__file__).resolve().parents[2]
    for relative, expected in write["build_inputs"]["code_sha256"].items():
        path = (root / relative).resolve()
        if (
            not path.is_relative_to(root)
            or hashlib.sha256(path.read_bytes()).hexdigest() != expected
        ):
            raise ValueError("Recipe changed after WRITE: " + relative)
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=output.parent, delete=False
        ) as stream:
            temporary = Path(stream.name)
            json.dump(manifest, stream, indent=2, ensure_ascii=True, allow_nan=False)
            stream.write("\n")
        os.replace(temporary, output)
    finally:
        if temporary and temporary.exists():
            temporary.unlink()
    print(json.dumps({"status": "PUBLISHED_LOCAL_PINS", **manifest}, indent=2))


if __name__ == "__main__":
    main()
