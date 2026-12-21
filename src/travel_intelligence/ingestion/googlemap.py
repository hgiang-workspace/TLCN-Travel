"""Preserve the original Maps observations and the exact alias export in one batch."""

import hashlib
import json
from pathlib import Path

from .adapters import (
    BronzeAdapterResult,
    BronzeRow,
    _ingested_timestamp,
    batch_id_for,
    canonical_json,
    payload_hash,
)
from .json_snapshot import _reject_duplicate_keys

SOURCE = "googlemap"
KIND = "attraction_observation"


def adapt_googlemap(path, mapping, ingested_at):
    raw, aliases = path.read_bytes(), mapping.read_bytes()
    inventory = canonical_json(
        [hashlib.sha256(b).hexdigest() for b in (raw, aliases)]
    ).encode()
    version = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    batch = batch_id_for(inventory, SOURCE, version)
    stamp = _ingested_timestamp(ingested_at)
    rows = []

    def append(file, payload, uri, collected=None):
        digest = payload_hash(payload)
        rows.append(
            BronzeRow(
                source_row_index=len(rows),
                source_id=SOURCE,
                record_type=KIND,
                source_record_id=f"{digest}:{len(rows)}",
                source_uri=uri,
                batch_id=batch,
                ingested_at=stamp,
                source_collected_at_raw=collected,
                source_file=str(file),
                payload_hash=digest,
                payload_json=canonical_json(payload),
            )
        )

    for line in raw.decode("utf-8-sig").splitlines():
        if not line.strip():
            continue
        item = json.loads(line, object_pairs_hook=_reject_duplicate_keys)
        if (
            not item["entity_id"]
            or item["entity_type"] != "ATTRACTION"
            or not item["contexts"]
        ):
            raise ValueError("Expected attraction with geographic context")
        append(path, item, item["source_url"], item["crawled_at"])
    if not rows or not aliases.strip():
        raise ValueError("Missing Maps observations or enrichment export")
    append(
        mapping, {"mapping_csv": aliases.decode("utf-8")}, mapping.resolve().as_uri()
    )
    return BronzeAdapterResult(
        source_id=SOURCE,
        record_type=KIND,
        nested_field=None,
        source_file=str(path),
        input_records=len(rows),
        accepted_records=len(rows),
        rejected_records=0,
        nested_review_count=0,
        warnings=(),
        errors=(),
        batch_id=batch,
        input_sha256=hashlib.sha256(inventory).hexdigest(),
        rows=tuple(rows),
    )
