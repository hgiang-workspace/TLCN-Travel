"""List destination coverage or export a bounded WGS84 sample via Trino."""

import sys
from pathlib import Path

if __name__ == "__main__" and not __package__:
    sys.path[0] = str(Path(__file__).resolve().parents[2])

import argparse
import json
import os
from contextlib import closing

import trino.dbapi
from shapely import from_wkb
from shapely.geometry import mapping

COVERAGE = """
SELECT d.destination_id, d.name, d.province_id, b.boundary_source, b.boundary_source_id,
       b.boundary_version, b.boundary_method, b.boundary_status,
       b.geometry IS NOT NULL AS has_geometry,
       coalesce(c.places, 0) AS places
FROM travel.gold_v2.destination d
LEFT JOIN travel.gold_v2.destination_boundary b ON b.destination_id = d.destination_id
LEFT JOIN (
    SELECT destination_id, count(*) AS places FROM travel.gold_v2.osm_place_destination
    WHERE assignment_status = 'assigned' GROUP BY destination_id
) c ON c.destination_id = d.destination_id
ORDER BY d.destination_id
"""


def query(conn, sql):
    cursor = conn.cursor()
    cursor.execute(sql)
    keys = [column[0] for column in cursor.description]
    return [dict(zip(keys, row, strict=True)) for row in cursor]


def sample(conn, destination, limit):
    scopes = query(
        conn,
        f"""
        SELECT b.destination_id, d.name, b.geometry, b.boundary_source,
               b.boundary_source_id,
               b.boundary_method, b.boundary_status, b.boundary_version
        FROM travel.gold_v2.destination_boundary b
        JOIN travel.gold_v2.destination d ON d.destination_id = b.destination_id
        WHERE b.destination_id = {destination}""",
    )
    if not scopes or not scopes[0]["geometry"]:
        raise ValueError(f"Missing boundary for destination {destination}")
    yield scopes[0]
    yield from query(
        conn,
        f"""
        SELECT m.destination_id, m.assignment_method, o.osm_type, o.osm_id, o.name,
               o.category, o.subcategory, o.address, o.longitude, o.latitude, o.geometry
        FROM travel.gold_v2.osm_place_destination m
        JOIN travel.silver_v2.osm_place o
          ON m.osm_type = o.osm_type AND m.osm_id = o.osm_id
        WHERE m.destination_id = {destination} AND m.assignment_status = 'assigned'
        AND o.geometry IS NOT NULL
        ORDER BY o.name IS NULL, o.osm_type, o.osm_id LIMIT {limit}""",
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--destination", type=int, action="append")
    parser.add_argument("--limit", type=int, default=50)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if not 1 <= args.limit <= 10000:
        parser.error("Expected --limit between 1 and 10000")
    with closing(
        trino.dbapi.connect(
            host=os.getenv("TRINO_HOST", "localhost"),
            port=int(os.getenv("TRINO_PORT", "8080")),
            user=os.getenv("TRINO_USER", "osm_inspect"),
            catalog="travel",
            schema="gold_v2",
        )
    ) as conn:
        if args.destination:
            features = []
            for dest in dict.fromkeys(args.destination):
                for row in sample(conn, dest, args.limit):
                    geom = from_wkb(bytes(row.pop("geometry")))
                    row["layer"] = "place" if "osm_id" in row else "boundary"
                    features.append(
                        {
                            "type": "Feature",
                            "geometry": mapping(geom),
                            "properties": row,
                        }
                    )
            result = {
                "type": "FeatureCollection",
                "features": features,
                "attribution": (
                    "© OpenStreetMap contributors, Geofabrik (ODbL 1.0). "
                    "Government of Viet Nam / HDX via geoBoundaries (CC BY 3.0 IGO)."
                ),
            }
        else:
            result = query(conn, COVERAGE)
    body = json.dumps(result, ensure_ascii=False, allow_nan=False)
    if args.output:
        args.output.write_text(body + "\n")
    else:
        print(body)


if __name__ == "__main__":
    main()
