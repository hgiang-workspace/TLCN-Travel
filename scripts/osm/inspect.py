"""Preview OSM Bronze/Silver, render WKT, or export a bounded GeoJSON sample."""

import sys
from pathlib import Path

# This file is an executable CLI, not Python's standard-library inspect module.
if __name__ == "__main__" and not __package__:
    sys.path[0] = str(Path(__file__).resolve().parents[2])

import argparse
import base64
import json
import os
from io import BytesIO

import pyarrow.parquet as pq
from shapely import from_wkb
from shapely.geometry import mapping

from travel_intelligence.ingestion.osm import object_store


def parquet_rows(source, limit, osm_type=None):
    count = 0
    for batch in pq.ParquetFile(source).iter_batches(batch_size=min(limit, 1000)):
        for row in batch.to_pylist():
            payload = json.loads(row["payload_json"])
            if osm_type and payload["osm_type"] != osm_type:
                continue
            payload["geometry"] = (
                base64.b64decode(payload["geometry"], validate=True)
                if payload["geometry"]
                else None
            )
            yield payload
            count += 1
            if count >= limit:
                return


def read_rows(args):
    if args.parquet:
        yield from parquet_rows(args.parquet, args.limit, args.osm_type)
    elif args.manifest_key:
        with object_store() as store:
            manifest = json.loads(store.get(args.manifest_key))
            remaining = args.limit
            for key in manifest["parquet_keys"]:
                for row in parquet_rows(
                    BytesIO(store.get(key)), remaining, args.osm_type
                ):
                    yield row
                    remaining -= 1
                if remaining <= 0:
                    break
    else:
        import trino.dbapi

        conn = trino.dbapi.connect(
            host=os.getenv("TRINO_HOST", "localhost"),
            port=int(os.getenv("TRINO_PORT", "8080")),
            user=os.getenv("TRINO_USER", "osm_inspect"),
            catalog="travel",
            schema="silver_v2",
        )
        try:
            cursor = conn.cursor()
            where = f" WHERE osm_type = '{args.osm_type}'" if args.osm_type else ""
            cursor.execute(
                f"SELECT * FROM travel.silver_v2.osm_place{where} "
                f"ORDER BY osm_type, osm_id LIMIT {args.limit}"
            )
            columns = [column[0] for column in cursor.description]
            for row in cursor:
                yield dict(zip(columns, row, strict=True))
        finally:
            conn.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--parquet", type=Path)
    source.add_argument("--manifest-key")
    source.add_argument("--silver", action="store_true")
    parser.add_argument("--format", choices=["rows", "wkt", "geojson"], default="rows")
    parser.add_argument("--limit", type=int, default=10)
    parser.add_argument("--osm-type", choices=["node", "way", "relation"])
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if not 1 <= args.limit <= 10_000:
        parser.error("--limit must be between 1 and 10000")
    output = []
    for row in read_rows(args):
        binary = row.pop("geometry", None)
        geometry = from_wkb(bytes(binary)) if binary is not None else None
        if args.format == "geojson":
            output.append(
                {
                    "type": "Feature",
                    "id": f"{row['osm_type']}/{row['osm_id']}",
                    "geometry": mapping(geometry) if geometry is not None else None,
                    "properties": row,
                }
            )
        else:
            row["geometry_wkt" if args.format == "wkt" else "geometry_wkb_hex"] = (
                (geometry.wkt if args.format == "wkt" else bytes(binary).hex())
                if binary is not None
                else None
            )
            output.append(row)
    body = json.dumps(
        {"type": "FeatureCollection", "features": output}
        if args.format == "geojson"
        else output,
        ensure_ascii=False,
        indent=2,
        default=str,
    )
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(body + "\n")
    else:
        print(body)


if __name__ == "__main__":
    main()
