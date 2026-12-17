"""Read canonical places without reclassifying or running entity resolution."""

import json
from collections import defaultdict
from typing import Annotated, get_args

from fastapi import APIRouter, HTTPException, Path, Query, Request

from travel_intelligence.api.database import GoldReadinessError
from travel_intelligence.api.explore_search import RETRIEVAL_LIMIT, retrieve_matches
from travel_intelligence.api.schemas import (
    ExploreDetail,
    ExplorePage,
    ExploreProvinces,
    ExploreSemanticResult,
    ExploreSummary,
    OsmCategory,
)
from travel_intelligence.qdrant.search import SemanticQueryError, SemanticUnavailable

router = APIRouter(prefix="/api/explore", tags=["Explore places"])
TABLES = {
    "places": "travel.silver_v2.place",
    "mapping": "travel.silver_v2.place_source_mapping",
    "provinces": "travel.gold_v2.province",
    "regions": "travel.gold_v2.region",
    "tripadvisor": "travel.silver_v2.tripadvisor_place",
    "booking": "travel.silver_v2.booking_place",
    "reviews": "travel.silver_v2.tripadvisor_review",
    "foody": "travel.silver_v2.foody_places",
}
Province = Annotated[str | None, Query(min_length=1, max_length=128)]
Search = Annotated[str | None, Query(max_length=120)]
Subcategory = Annotated[str | None, Query(max_length=255)]
FIELDS = """
    p.place_id, p.name, p.category, p.subcategory, p.province_id,
    g.name AS province_name, p.latitude, p.longitude, p.address
"""
ORDER = (
    "has_photos DESC, has_comments DESC, "
    "lower(nullif(trim(name), '')) NULLS LAST, place_id"
)


def fetch(request, sql, params=()):
    try:
        return request.app.state.database.fetch_all(sql, params)
    except GoldReadinessError as exc:
        raise HTTPException(503, "Dữ liệu địa điểm tạm thời chưa sẵn sàng") from exc


def release(request):
    if hasattr(request.state, "explore_pins"):
        return request.state.explore_pins
    parts = []
    for key, table in TABLES.items():
        schema, name = table.removeprefix("travel.").split(".")
        parts.append(
            f"SELECT '{key}' AS input_name, snapshot_id "
            f"FROM travel.{schema}.\"{name}$refs\" WHERE name='main'"
        )
    rows = fetch(request, " UNION ALL ".join(parts))
    pins = {r["input_name"]: r["snapshot_id"] for r in rows}
    if (
        len(rows) != len(TABLES)
        or set(pins) != set(TABLES)
        or any(type(sid) is not int or sid <= 0 for sid in pins.values())
    ):
        raise HTTPException(503, "Thiếu snapshot địa điểm hoặc danh mục địa lý")
    request.state.explore_pins = pins
    return pins


def versions(pins):
    return {TABLES[k]: str(sid) for k, sid in pins.items()}


def ranking(request, pins):
    def load_sources():
        return fetch(
            request,
            """
            WITH reviewed AS (
                SELECT DISTINCT place_id
                FROM travel.silver_v2.tripadvisor_review FOR VERSION AS OF ?
                WHERE nullif(trim(coalesce(title, '') || ' ' || coalesce(content, '')),
                             '') IS NOT NULL
            )
            SELECT m.place_id, m.source, m.source_key,
                   coalesce(t.source_url, b.source_url) AS source_url,
                   (r.place_id IS NOT NULL OR coalesce(f.source_review_count, 0)>0)
                       AS has_comments
            FROM travel.silver_v2.place_source_mapping FOR VERSION AS OF ? m
            JOIN travel.silver_v2.place FOR VERSION AS OF ? p
              ON p.place_id=m.place_id AND p.merged_into_place_id IS NULL
            LEFT JOIN travel.silver_v2.tripadvisor_place FOR VERSION AS OF ? t
              ON m.source='tripadvisor' AND m.source_key=t.place_id
            LEFT JOIN travel.silver_v2.booking_place FOR VERSION AS OF ? b
              ON m.source='booking' AND m.source_key=b.place_id
            LEFT JOIN reviewed r ON m.source='tripadvisor' AND m.source_key=r.place_id
            LEFT JOIN travel.silver_v2.foody_places FOR VERSION AS OF ? f
              ON m.source='foody' AND m.source_key=f.place_id
        """,
            [
                pins[k]
                for k in (
                    "reviews",
                    "mapping",
                    "places",
                    "tripadvisor",
                    "booking",
                    "foody",
                )
            ],
        )

    return request.app.state.place_media.ranking(
        tuple(sorted(pins.items())), load_sources
    )


def source_records(request, pins, place_ids):
    if not place_ids:
        return []
    return fetch(
        request,
        f"""
        SELECT m.place_id, m.source, m.source_key,
               coalesce(t.source_url, b.source_url) AS source_url
        FROM travel.silver_v2.place_source_mapping FOR VERSION AS OF ? m
        LEFT JOIN travel.silver_v2.tripadvisor_place FOR VERSION AS OF ? t
          ON m.source='tripadvisor' AND m.source_key=t.place_id
        LEFT JOIN travel.silver_v2.booking_place FOR VERSION AS OF ? b
          ON m.source='booking' AND m.source_key=b.place_id
        WHERE m.place_id IN ({", ".join("?" for _ in place_ids)})
        ORDER BY m.place_id, m.source, m.source_key
    """,
        [pins["mapping"], pins["tripadvisor"], pins["booking"], *place_ids],
    )


def attach_photos(request, pins, items):
    groups = defaultdict(list)
    for record in source_records(request, pins, [p["place_id"] for p in items]):
        groups[record["place_id"]].append(record)
    for item in items:
        records = groups[item["place_id"]]
        item["sources"] = sorted({r["source"] for r in records})
        item["photos"] = request.app.state.place_media.photos(request, records)
    return items


def filtered(request, pins, province_id, category, subcategory, search):
    if province_id:
        exists = fetch(
            request,
            """
            SELECT province_id FROM travel.gold_v2.province FOR VERSION AS OF ?
            WHERE province_id=? AND valid_to IS NULL
        """,
            [pins["provinces"], province_id],
        )
        if not exists:
            raise HTTPException(404, "Không tìm thấy tỉnh/thành")
    conditions = ["p.merged_into_place_id IS NULL"]
    params = [pins["places"], pins["provinces"]]
    for column, value in (
        ("province_id", province_id),
        ("category", category),
        ("subcategory", subcategory),
    ):
        if value is not None:
            conditions.append(f"p.{column}=?")
            params.append(value)
    if search and search.strip():
        conditions.append("strpos(lower(p.name), lower(?)) > 0")
        params.append(search.strip())
    return (
        f"""
        SELECT {FIELDS}
        FROM travel.silver_v2.place FOR VERSION AS OF ? p
        LEFT JOIN travel.gold_v2.province FOR VERSION AS OF ? g
          ON p.province_id=g.province_id AND g.valid_to IS NULL
        WHERE {" AND ".join(conditions)}
    """,
        params,
    )


@router.get("/provinces", response_model=ExploreProvinces)
def provinces(request: Request):
    pins = release(request)
    rows = fetch(
        request,
        """
        SELECT g.province_id, g.name AS province_name, g.region_id,
               r.name AS region_name, coalesce(p.n, 0) AS place_count
        FROM travel.gold_v2.province FOR VERSION AS OF ? g
        JOIN travel.gold_v2.region FOR VERSION AS OF ? r ON r.region_id=g.region_id
        LEFT JOIN (
            SELECT province_id, count(*) AS n
            FROM travel.silver_v2.place FOR VERSION AS OF ?
            WHERE merged_into_place_id IS NULL GROUP BY province_id
        ) p ON p.province_id=g.province_id
        WHERE g.valid_to IS NULL ORDER BY g.name, g.province_id
    """,
        [pins["provinces"], pins["regions"], pins["places"]],
    )
    return {"items": rows, "data_version": versions(pins)}


@router.get("/places", response_model=ExplorePage)
def places(
    request: Request,
    province_id: Province = None,
    category: OsmCategory | None = None,
    subcategory: Subcategory = None,
    search: Search = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 30,
    offset: Annotated[int, Query(ge=0)] = 0,
):
    pins = release(request)
    source, params = filtered(request, pins, province_id, category, subcategory, search)
    with_photos, with_comments = ranking(request, pins)
    rows = fetch(
        request,
        f"""
        WITH filtered AS ({source}), image_places AS (
            SELECT place_id FROM UNNEST(CAST(? AS ARRAY(VARCHAR))) t(place_id)
        ), commented_places AS (
            SELECT place_id FROM UNNEST(CAST(? AS ARRAY(VARCHAR))) t(place_id)
        ), ranked AS (
            SELECT f.*, i.place_id IS NOT NULL AS has_photos,
                   c.place_id IS NOT NULL AS has_comments
            FROM filtered f
            LEFT JOIN image_places i ON i.place_id=f.place_id
            LEFT JOIN commented_places c ON c.place_id=f.place_id
        ), numbered AS (
            SELECT r.*, row_number() OVER (ORDER BY {ORDER}) AS rn FROM ranked r
        ), page AS (
            SELECT * FROM numbered WHERE rn > ? AND rn <= ?
        )
        SELECT page.*, t.total
        FROM (SELECT count(*) AS total FROM filtered) t
        LEFT JOIN page ON true
        ORDER BY page.rn
    """,
        [*params, list(with_photos), list(with_comments), offset, offset + limit],
    )
    return {
        "items": attach_photos(
            request,
            pins,
            [
                {k: v for k, v in row.items() if k not in {"rn", "total", "has_photos"}}
                for row in rows
                if row["place_id"] is not None
            ],
        ),
        "total": rows[0]["total"] if rows else 0,
        "limit": limit,
        "offset": offset,
        "data_version": versions(pins),
    }


@router.get("/search", response_model=ExploreSemanticResult)
def semantic_places(
    request: Request,
    q: Annotated[str, Query(min_length=1, max_length=500)],
    province_id: Province = None,
    category: OsmCategory | None = None,
    subcategory: Subcategory = None,
):
    if not q.strip():
        raise HTTPException(422, "Vui lòng nhập nội dung tìm kiếm")
    service = request.app.state.semantic_search
    if service is None:
        raise HTTPException(503, "Tìm kiếm theo nhu cầu tạm thời chưa sẵn sàng")
    pins = release(request)
    source, params = filtered(request, pins, province_id, category, subcategory, None)
    settings = request.app.state.settings
    try:
        matches = retrieve_matches(
            service,
            request.app.state.database,
            settings,
            pins,
            source,
            params,
            q.strip(),
        )
        items = []
        if matches.scores:
            ids = sorted(matches.scores)
            items = fetch(
                request,
                f"SELECT * FROM ({source}) e "
                f"WHERE place_id IN ({', '.join('?' for _ in ids)})",
                [*params, *ids],
            )
            if len(items) != len(ids) or {p["place_id"] for p in items} != set(ids):
                raise GoldReadinessError(
                    "Canonical semantic places are ambiguous or missing"
                )
            _, comments = ranking(request, pins)
            for item in items:
                item["has_comments"] = item["place_id"] in comments
                item["semantic_score"] = matches.scores[item["place_id"]]
            attach_photos(request, pins, items)
            items.sort(
                key=lambda p: (
                    -p["semantic_score"],
                    -bool(p["photos"]),
                    -p["has_comments"],
                    not bool(p["name"] and p["name"].strip()),
                    (p["name"] or "").lower(),
                    p["place_id"],
                )
            )
    except SemanticQueryError as exc:
        raise HTTPException(422, "Truy vấn quá dài hoặc không hợp lệ") from exc
    except (SemanticUnavailable, GoldReadinessError) as exc:
        raise HTTPException(
            503, "Tìm kiếm theo nhu cầu tạm thời chưa sẵn sàng"
        ) from exc
    metadata = matches.metadata
    data_version = versions(pins)
    data_version.update(
        {
            f"travel.silver_v2.{key}": str(value)
            for key, value in metadata["silver_snapshots"].items()
        }
    )
    data_version["travel.silver_v2.source_record"] = str(
        settings.tripadvisor_source_record_snapshot
    )
    data_version["travel.gold_v2.dim_place"] = str(
        settings.tripadvisor_dim_place_snapshot
    )
    return {
        "items": items,
        "total": len(items),
        "data_version": data_version,
        "active_generation": metadata["active_generation"],
        "corpus_build_id": metadata["silver_build_id"],
        "model_id": metadata["model_id"],
        "model_fingerprint": metadata["model_fingerprint"],
        "retrieval_limit": RETRIEVAL_LIMIT,
        "retrieval_limited": matches.limited,
        "unmapped_source_records": matches.unmapped,
        "ambiguous_source_records": matches.ambiguous,
    }


@router.get("/summary", response_model=ExploreSummary)
def summary(request: Request, province_id: Province = None, search: Search = None):
    pins = release(request)
    source, params = filtered(request, pins, province_id, None, None, search)
    rows = fetch(
        request,
        f"""
        SELECT category, subcategory, count(*) AS "count",
               count_if(latitude BETWEEN -90 AND 90 AND longitude BETWEEN -180 AND 180)
                   AS located
        FROM ({source}) GROUP BY category, subcategory ORDER BY category, subcategory
    """,
        params,
    )
    counts = dict.fromkeys(get_args(OsmCategory), 0)
    for row in rows:
        if row["category"] is not None:
            counts[row["category"]] += row["count"]
    return {
        "total": sum(r["count"] for r in rows),
        "with_coordinates": sum(r["located"] for r in rows),
        "unclassified": sum(r["count"] for r in rows if r["category"] is None),
        "categories": counts,
        "subcategories": [{k: v for k, v in r.items() if k != "located"} for r in rows],
        "data_version": versions(pins),
    }


@router.get(
    "/places/{place_id}",
    response_model=ExploreDetail,
    response_model_exclude_unset=True,
)
def detail(
    request: Request,
    place_id: Annotated[str, Path(min_length=1, max_length=128)],
    include_geometry: bool = False,
):
    pins = release(request)
    geometry = (
        ", to_geojson_geometry(ST_GeomFromBinary(p.geometry)) AS geometry"
        if include_geometry
        else ""
    )
    rows = fetch(
        request,
        f"""
        SELECT {FIELDS} {geometry}
        FROM travel.silver_v2.place FOR VERSION AS OF ? requested
        JOIN travel.silver_v2.place FOR VERSION AS OF ? p
          ON p.place_id=coalesce(requested.merged_into_place_id, requested.place_id)
        LEFT JOIN travel.gold_v2.province FOR VERSION AS OF ? g
          ON g.province_id=p.province_id AND g.valid_to IS NULL
        WHERE requested.place_id=? AND p.merged_into_place_id IS NULL
    """,
        [pins["places"], pins["places"], pins["provinces"], place_id],
    )
    if not rows:
        raise HTTPException(404, "Không tìm thấy địa điểm")
    row = dict(rows[0])
    sources = source_records(request, pins, [row["place_id"]])
    _, with_comments = ranking(request, pins)
    if row.get("geometry"):
        row["geometry"] = json.loads(row["geometry"])
    return {
        **row,
        "sources": sorted({r["source"] for r in sources}),
        "source_records": [
            {"source": r["source"], "source_key": r["source_key"]} for r in sources
        ],
        "photos": request.app.state.place_media.photos(request, sources),
        "has_comments": row["place_id"] in with_comments,
        "redirected_from": place_id if place_id != row["place_id"] else None,
        "data_version": versions(pins),
    }
