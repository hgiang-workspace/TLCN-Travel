"""Read-only price/rating data from the verified Foody Gold release."""

import os
import re
from math import fsum
from typing import Literal

from fastapi import APIRouter, HTTPException, Request

from travel_intelligence.api.database import GoldReadinessError
from travel_intelligence.gold.foody_map import aggregate, province_summary

router = APIRouter(prefix="/api/v1/foody", tags=["foody"])
BUILD_ID = "sha256:9c7598cf30aefa1cb6e5000610b736db96c9353c18d8a9c4028ea2675e4d746c"
SNAPSHOT_ID = 3808340575916343607
PROVINCE_BUILD_ID = (
    "sha256:afe650df55eb1d09572ea36290c3866d432f52d4e44815104b2934f5e3d9c655"
)
PROVINCE_SNAPSHOT_ID = 5295054978923173198


@router.get("/map")
def map_data(request: Request):
    build = os.environ.get("FOODY_MAP_BUILD_ID", "")
    snapshot = os.environ.get("FOODY_MAP_SNAPSHOT_ID", "")
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", build) or not snapshot.isdigit():
        raise HTTPException(status_code=503, detail="Foody map release is not pinned")
    sql = """
        SELECT observation_sk, province_id, province_name, region_id, region_name,
               name, address, source_url, review_count, rating_source, rating_valid,
               price_min_source, price_max_source, price_valid,
               latitude, longitude, location_status, boundary_sha256
        FROM travel.gold_v2.fact_foody_map_place
        FOR VERSION AS OF ? WHERE gold_build_id = ?
        ORDER BY province_id, name, observation_sk
    """
    try:
        charts = getattr(request.app.state, "five_fact_charts", None)
        rows = (
            charts.foody_map(snapshot, build)
            if charts
            else request.app.state.database.fetch_all(sql, [int(snapshot), build])
        )
    except GoldReadinessError as exc:
        raise HTTPException(status_code=503, detail="Foody map unavailable") from exc
    if not rows:
        raise HTTPException(status_code=503, detail="Foody map build is empty")
    boundaries = {r["boundary_sha256"] for r in rows}
    if len(boundaries) != 1:
        raise HTTPException(status_code=503, detail="Inconsistent map boundary version")
    return {
        "items": province_summary(rows),
        "places": rows,
        "totals": aggregate(rows),
        "gold_build_id": build,
        "gold_snapshot_id": snapshot,
        "boundary_sha256": next(iter(boundaries)),
        "boundary_year": 2020,
        "source": "foody",
        "price_measure": "mean_source_range_not_actual_spend",
        **(charts.metadata("fact_place_observation") if charts else {}),
    }


def geography_totals(items):
    rated = sum(row["rated_place_count"] for row in items)
    rating_sum = (
        fsum(row["rating_sum"] for row in items if row["rating_sum"] is not None)
        if rated
        else None
    )
    return {
        "province_count": len(items),
        "place_count": sum(row["place_count"] for row in items),
        "rated_place_count": rated,
        "rating_sum": rating_sum,
        "rating_mean": rating_sum / rated if rated else None,
        "priced_place_count": sum(row["priced_place_count"] for row in items),
    }


@router.get("/geography")
def geography(
    request: Request, region: Literal["north", "central", "south"] | None = None
):
    sql = """
        SELECT province_id, province_name, region_id, region_name,
               place_count, rated_place_count, rating_sum, priced_place_count,
               silver_build_id, silver_snapshot_id, mapping_sha256,
               geography_version
        FROM travel.gold_v2.fact_foody_province
        FOR VERSION AS OF ?
        WHERE gold_build_id = ?
        ORDER BY province_id
    """
    try:
        charts = getattr(request.app.state, "five_fact_charts", None)
        items = (
            charts.foody_geography(PROVINCE_SNAPSHOT_ID, PROVINCE_BUILD_ID)
            if charts
            else request.app.state.database.fetch_all(
                sql, [PROVINCE_SNAPSHOT_ID, PROVINCE_BUILD_ID]
            )
        )
    except GoldReadinessError as exc:
        raise HTTPException(
            status_code=503, detail="Foody Gold is unavailable"
        ) from exc
    if not items:
        raise HTTPException(status_code=503, detail="Foody geography release is empty")
    if region is not None:
        items = [row for row in items if row["region_id"] == region]
    items = [
        dict(
            row,
            rating_mean=(
                row["rating_sum"] / row["rated_place_count"]
                if row["rated_place_count"]
                else None
            ),
        )
        for row in items
    ]
    for row in items:
        if "silver_snapshot_id" in row:
            row["silver_snapshot_id"] = str(row["silver_snapshot_id"])
    regions = []
    for key in ("north", "central", "south"):
        group = [row for row in items if row["region_id"] == key]
        if group:
            regions.append(
                {
                    "region_id": key,
                    "region_name": group[0]["region_name"],
                    **geography_totals(group),
                }
            )
    return {
        "items": items,
        "regions": regions,
        "totals": geography_totals(items),
        "region_filter": region,
        "gold_build_id": PROVINCE_BUILD_ID,
        # Snapshot IDs exceed JavaScript's safe integer range.
        "gold_snapshot_id": str(PROVINCE_SNAPSHOT_ID),
        "source": "foody",
        "geography_version": "vn63-2024-12-31",
        "geography_scope": "historical_source_label_rollup_not_verified_location",
        "count_scope": "source_observations_not_market_coverage",
        **(charts.metadata("fact_place_observation") if charts else {}),
    }


@router.get("/price-rating")
def price_rating(request: Request):
    sql = """
        SELECT observation_sk, name, address, province_raw, city_raw,
               district_raw, rating_source, rating_scale, review_count,
               price_min_source, price_max_source, price_midpoint_vnd,
               currency, source_url
        FROM travel.gold_v2.fact_foody_price_rating
        FOR VERSION AS OF ?
        WHERE gold_build_id = ?
        ORDER BY province_raw, name, observation_sk
    """
    try:
        charts = getattr(request.app.state, "five_fact_charts", None)
        items = (
            charts.foody_price(SNAPSHOT_ID, BUILD_ID)
            if charts
            else request.app.state.database.fetch_all(sql, [SNAPSHOT_ID, BUILD_ID])
        )
    except GoldReadinessError as exc:
        raise HTTPException(
            status_code=503, detail="Foody Gold is unavailable"
        ) from exc
    return {
        "items": items,
        "record_count": len(items),
        "gold_build_id": BUILD_ID,
        "gold_snapshot_id": SNAPSHOT_ID,
        "source": "foody",
        "price_measure": "range_midpoint_not_actual_spend",
        "geography_scope": "source_labels_not_canonical_mapping",
        "verification_scope": "source_schema_policy_not_individual_page_verification",
        **(charts.metadata("fact_place_observation") if charts else {}),
    }
