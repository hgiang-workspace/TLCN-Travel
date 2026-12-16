"""Read the OSM assignment and its exact Iceberg input snapshots."""

import json
from typing import Annotated, get_args

from fastapi import APIRouter, HTTPException, Path, Query, Request

from travel_intelligence.api.database import GoldReadinessError
from travel_intelligence.api.schemas import (
    OsmBoundary,
    OsmCategory,
    OsmDestinations,
    OsmDetail,
    OsmPage,
    OsmPlace,
    OsmSummary,
    OsmType,
)

router = APIRouter(prefix="/api/osm", tags=["OpenStreetMap"])
MAX_ID = 2**63 - 1
ObjectId = Annotated[int, Path(ge=1, le=MAX_ID)]
FIELDS = """
    p.osm_type, p.osm_id, p.name, p.name_vi, p.name_en, p.category, p.subcategory,
    p.latitude, p.longitude, p.address
"""
GEOMETRY = "to_geojson_geometry(ST_GeomFromBinary({}.geometry)) AS geometry"
PLACE_ORDER = """
    lower(coalesce(nullif(trim(p.name_vi), ''), nullif(trim(p.name), ''),
                   nullif(trim(p.name_en), ''))) NULLS LAST, p.osm_type, p.osm_id
"""
Subcategory = Annotated[str | None, Query(max_length=255)]
Search = Annotated[str | None, Query(max_length=120)]


def fetch(request, sql, params=()):
    try:
        return request.app.state.database.fetch_all(sql, params)
    except GoldReadinessError as exc:
        raise HTTPException(503, "OSM data unavailable") from exc


def release(request):
    rows = fetch(
        request,
        """
        SELECT s.snapshot_id, s.summary['geo.inputs'] AS inputs
        FROM travel.gold_v2."osm_place_destination$refs" r
        JOIN travel.gold_v2."osm_place_destination$snapshots" s
          ON s.snapshot_id = r.snapshot_id
        WHERE r.name = 'main'
    """,
    )
    try:
        pins = json.loads(rows[0]["inputs"])["snapshots"]
        return {
            "links": rows[0]["snapshot_id"],
            "places": int(pins["travel.silver_v2.osm_place"]),
            "boundary": int(pins["travel.gold_v2.destination_boundary"]),
            "destinations": int(pins["travel.gold_v2.destination"]),
            "provinces": int(pins["travel.gold_v2.province"]),
        }
    except (IndexError, KeyError, TypeError, ValueError) as exc:
        raise HTTPException(503, "Missing OSM release metadata") from exc


@router.get("/destinations", response_model=OsmDestinations)
def destinations(request: Request):
    v = release(request)
    items = fetch(
        request,
        """
        SELECT d.destination_id, d.name, d.destination_type, d.province_id,
               p.name AS province_name, p.region_id, r.name AS region_name,
               b.boundary_status
        FROM travel.gold_v2.destination FOR VERSION AS OF ? d
        JOIN travel.gold_v2.province FOR VERSION AS OF ? p
          ON d.province_id = p.province_id AND p.valid_to IS NULL
        JOIN travel.gold_v2.region r ON r.region_id = p.region_id
        LEFT JOIN travel.gold_v2.destination_boundary FOR VERSION AS OF ? b
          ON b.destination_id = d.destination_id
        ORDER BY d.name, d.destination_id
    """,
        (v["destinations"], v["provinces"], v["boundary"]),
    )
    return {"items": items}


def assigned(v, destination_id):
    # A place can belong to both the province and a local destination.
    params = [v["places"], v["links"], v["boundary"]]
    scope = ""
    if destination_id is not None:
        scope = "AND m.destination_id = ?"
        params.append(destination_id)
    return (
        f"""
        FROM travel.silver_v2.osm_place FOR VERSION AS OF ? p
        JOIN (
            SELECT DISTINCT m.osm_type, m.osm_id
            FROM travel.gold_v2.osm_place_destination FOR VERSION AS OF ? m
            JOIN travel.gold_v2.destination_boundary FOR VERSION AS OF ? b
              ON b.destination_id = m.destination_id
            WHERE m.assignment_status = 'assigned' AND b.boundary_status = 'approved'
            {scope}
        ) a ON a.osm_type = p.osm_type AND a.osm_id = p.osm_id
    """,
        params,
    )


def filtered_places(request, destination_id, category, subcategory, search):
    source, params = assigned(release(request), destination_id)
    filters = ["TRUE"]
    if category:
        filters.append("p.category = ?")
        params.append(category)
    if subcategory:
        filters.append("p.subcategory = ?")
        params.append(subcategory)
    if search and search.strip():
        filters.append(
            "("
            + " OR ".join(
                f"strpos(lower(p.{field}), lower(?)) > 0"
                for field in ("name_vi", "name", "name_en")
            )
            + ")"
        )
        params.extend([search.strip()] * 3)
    return f"{source} WHERE {' AND '.join(filters)}", params


@router.get("/destinations/{destination_id}/places", response_model=list[OsmPlace])
def destination_places(
    request: Request,
    destination_id: ObjectId,
    category: OsmCategory | None = None,
    subcategory: Subcategory = None,
    search: Search = None,
):
    """Return all matching cards and map points for one destination."""
    source, params = filtered_places(
        request, destination_id, category, subcategory, search
    )
    return fetch(request, f"SELECT {FIELDS} {source} ORDER BY {PLACE_ORDER}", params)


@router.get("/places", response_model=OsmPage)
def places(
    request: Request,
    destination_id: Annotated[int | None, Query(ge=1, le=MAX_ID)] = None,
    category: OsmCategory | None = None,
    subcategory: Subcategory = None,
    search: Search = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 30,
    offset: Annotated[int, Query(ge=0, le=2**31 - 1)] = 0,
):
    source, params = filtered_places(
        request, destination_id, category, subcategory, search
    )
    # Keep rank 1 to return the true total even for an out-of-range offset.
    rows = fetch(
        request,
        f"""
        WITH ranked AS (
            SELECT {FIELDS}, count(*) OVER () AS total,
                   row_number() OVER (ORDER BY {PLACE_ORDER}) AS rn
            {source}
        )
        SELECT * FROM ranked WHERE rn = 1 OR rn BETWEEN ? AND ? ORDER BY rn
    """,
        [*params, offset + 1, offset + limit],
    )
    return {
        "items": [r for r in rows if r["rn"] > offset],
        "total": rows[0]["total"] if rows else 0,
        "limit": limit,
        "offset": offset,
    }


@router.get(
    "/places/{osm_type}/{osm_id}",
    response_model=OsmDetail,
    response_model_exclude_unset=True,
)
def detail(
    request: Request,
    osm_type: OsmType,
    osm_id: ObjectId,
    include_geometry: bool = False,
):
    extra = ", " + GEOMETRY.format("p") if include_geometry else ""
    rows = fetch(
        request,
        f"""
        SELECT {FIELDS}, p.tags, p.osm_updated_at, p.collected_at {extra}
        FROM travel.silver_v2.osm_place FOR VERSION AS OF ? p
        WHERE p.osm_type = ? AND p.osm_id = ?
    """,
        (release(request)["places"], osm_type, osm_id),
    )
    if not rows:
        raise HTTPException(404, "Unknown OSM place")
    row = rows[0]
    if row.get("geometry"):
        row["geometry"] = json.loads(row["geometry"])
    return row


@router.get("/destinations/{destination_id}/summary", response_model=OsmSummary)
def summary(request: Request, destination_id: ObjectId):
    v = release(request)
    source, params = assigned(v, destination_id)
    rows = fetch(
        request,
        f"""
        SELECT p.category, p.subcategory, count(*) AS "count",
               count_if(p.latitude IS NOT NULL AND p.longitude IS NOT NULL) AS located
        {source} GROUP BY 1,2 ORDER BY 1,2
    """,
        params,
    )
    if not rows and not fetch(
        request,
        """
        SELECT destination_id FROM travel.gold_v2.destination FOR VERSION AS OF ?
        WHERE destination_id = ?
    """,
        (v["destinations"], destination_id),
    ):
        raise HTTPException(404, "Unknown destination")
    counts = dict.fromkeys(get_args(OsmCategory), 0)
    for row in rows:
        counts[row["category"]] += row["count"]
    return {
        "destination_id": destination_id,
        "total": sum(counts.values()),
        "with_coordinates": sum(r["located"] for r in rows),
        "categories": counts,
        "subcategories": rows,
    }


@router.get("/destinations/{destination_id}/boundary", response_model=OsmBoundary)
def boundary(request: Request, destination_id: ObjectId):
    v = release(request)
    rows = fetch(
        request,
        f"""
        SELECT d.destination_id, d.name, b.latitude, b.longitude, b.boundary_source,
               b.boundary_source_id, b.boundary_method, b.boundary_version,
               {GEOMETRY.format("b")}
        FROM travel.gold_v2.destination_boundary FOR VERSION AS OF ? b
        JOIN travel.gold_v2.destination FOR VERSION AS OF ? d
          ON d.destination_id = b.destination_id
        WHERE b.destination_id = ? AND b.boundary_status = 'approved'
          AND b.geometry IS NOT NULL
    """,
        (v["boundary"], v["destinations"], destination_id),
    )
    if not rows:
        raise HTTPException(404, "No approved destination boundary")
    props = rows[0]
    geometry = json.loads(props.pop("geometry"))
    return {"type": "Feature", "properties": props, "geometry": geometry}
