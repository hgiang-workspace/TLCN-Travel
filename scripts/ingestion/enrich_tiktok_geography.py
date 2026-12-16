"""Add catalog IDs to TikTok cleaned/reviewed snapshots without changing originals."""

import argparse
import hashlib
import json
import logging
import os
import tempfile
from collections import Counter
from pathlib import Path

from travel_intelligence.ingestion.tiktok_geography import (
    ALIASES,
    DESTINATIONS,
    FIELDS,
    PROVINCES,
    load_geography,
)
from travel_intelligence.ingestion.tiktok_reviewed import adapt_reviewed_tiktok_snapshot


def write_output(path, data):
    """Publish a readable complete file; refuse to overwrite different content."""
    if path.exists():
        if path.read_bytes() != data:
            raise FileExistsError(
                f"Output differs; choose a new output directory: {path}"
            )
        return "already_present"
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, name = tempfile.mkstemp(dir=path.parent)
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(name, 0o644)
        try:
            os.link(name, path)
        except FileExistsError:
            if path.read_bytes() != data:
                raise
            return "already_present"
        return "written"
    finally:
        Path(name).unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cleaned", required=True, type=Path)
    parser.add_argument("--reviewed", required=True, type=Path)
    parser.add_argument("--output-dir", required=True, type=Path)
    parser.add_argument("--provinces", type=Path, default=PROVINCES)
    parser.add_argument("--destinations", type=Path, default=DESTINATIONS)
    parser.add_argument("--province-aliases", type=Path, default=ALIASES)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    geography = load_geography(args.provinces, args.destinations, args.province_aliases)
    inputs = [args.cleaned.resolve(), args.reviewed.resolve()]
    raw = [path.read_bytes() for path in inputs]
    adapt_reviewed_tiktok_snapshot(inputs[1], inputs[0])
    documents = [json.loads(data.decode("utf-8-sig")) for data in raw]
    outputs = []
    for source, document in zip(inputs, documents):
        document["associations"] = [
            geography.enrich(row) for row in document["associations"]
        ]
        document["metadata"]["geography_mapping"] = geography.metadata
        stem = source.stem.removesuffix("_with_geography")
        target = (args.output_dir / f"{stem}_with_geography.json").resolve()
        if target in inputs:
            raise ValueError("Geography output must not overwrite either input")
        data = (
            json.dumps(document, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
        ).encode()
        if target.exists() and target.read_bytes() != data:
            raise FileExistsError(
                f"Output already exists with different content: {target}"
            )
        outputs.append((target, data))
    if outputs[0][0] == outputs[1][0]:
        raise ValueError("Cleaned and reviewed output names must be different")
    if any(path.read_bytes() != data for path, data in zip(inputs, raw)):
        raise ValueError("TikTok input changed during enrichment")
    writes = {str(path): write_output(path, data) for path, data in outputs}
    batch = adapt_reviewed_tiktok_snapshot(outputs[1][0], outputs[0][0])
    counts, unmapped, by_video = Counter(), Counter(), {}
    for row in documents[1]["associations"]:
        counts["province_mapped"] += row["province_id"] is not None
        counts["destination_mapped"] += row["destination_id"] is not None
        if row["province_id"] is None or row["destination_id"] is None:
            unmapped[row["province"]] += 1
        by_video.setdefault(row["video_id"], set()).add(tuple(row[k] for k in FIELDS))
    print(
        json.dumps(
            {
                "videos": batch.accepted_records,
                "comments": batch.nested_review_count,
                "associations": batch.association_count,
                **counts,
                "unmapped_provinces": unmapped,
                "videos_with_multiple_scopes": sum(
                    len(pairs) > 1 for pairs in by_video.values()
                ),
                "geography_mapping": geography.metadata,
                "input_hashes": {
                    str(p): hashlib.sha256(data).hexdigest()
                    for p, data in zip(inputs, raw)
                },
                "outputs": writes,
                "batch_id": batch.batch_id,
            },
            ensure_ascii=False,
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
