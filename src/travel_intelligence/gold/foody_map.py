"""Foody map measures and conservative source-coordinate screening."""

import math
from collections import defaultdict


def finite(value):
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
    )


def in_ring(x, y, ring):
    inside = False
    for a, b in zip(ring, ring[1:]):
        ax, ay = a[:2]
        bx, by = b[:2]
        if (ay > y) != (by > y):
            crossing = ax + (y - ay) * (bx - ax) / (by - ay)
            if x < crossing:
                inside = not inside
    return inside


def in_geometry(x, y, geometry):
    polygons = (
        [geometry["coordinates"]]
        if geometry["type"] == "Polygon"
        else geometry["coordinates"]
    )
    return any(
        in_ring(x, y, p[0]) and not any(in_ring(x, y, hole) for hole in p[1:])
        for p in polygons
    )


def project_record(source, province, geometry):
    """Keep raw values; usability flags do not imply page/location verification."""
    low, high = source["price_min_source"], source["price_max_source"]
    price_valid = bool(
        source.get("price_unit_verified", True)
        and source["currency"] == "VND"
        and finite(low)
        and finite(high)
        and 0 <= low <= high
    )
    rating = source["rating_source"]
    rating_valid = bool(
        source.get("rating_scale_verified", True)
        and source["rating_scale"] == 10
        and finite(rating)
        and 0 <= rating <= 10
    )
    lat, lon = source["latitude"], source["longitude"]
    if (
        not finite(lat)
        or not finite(lon)
        or not (-90 <= lat <= 90 and -180 <= lon <= 180)
    ):
        location_status = "missing_or_invalid_coordinates"
        lat, lon = None, None
    else:
        location_status = (
            "inside_source_province_boundary"
            if in_geometry(lon, lat, geometry)
            else "outside_or_boundary_uncertain"
        )
    return {
        **{
            k: source[k]
            for k in (
                "observation_sk",
                "silver_build_id",
                "name",
                "address",
                "source_url",
                "province_raw",
                "city_raw",
                "bronze_manifest_key",
                "source_payload_hash",
                "review_count",
            )
        },
        **{
            k: province[k]
            for k in (
                "province_id",
                "province_name",
                "region_id",
                "region_name",
            )
        },
        "price_min_source": low if finite(low) else None,
        "price_max_source": high if finite(high) else None,
        "price_valid": price_valid,
        "rating_source": rating if finite(rating) else None,
        "rating_valid": rating_valid,
        "latitude": lat,
        "longitude": lon,
        "location_status": location_status,
    }


def aggregate(items):
    priced = [r for r in items if r["price_valid"]]
    rated = [r for r in items if r["rating_valid"]]
    low = math.fsum(r["price_min_source"] for r in priced) if priced else None
    high = math.fsum(r["price_max_source"] for r in priced) if priced else None
    ratings = math.fsum(r["rating_source"] for r in rated) if rated else None
    return {
        "place_count": len(items),
        "priced_place_count": len(priced),
        "rated_place_count": len(rated),
        "rating_sum": ratings,
        "rating_mean": ratings / len(rated) if rated else None,
        "price_min_sum": low,
        "price_max_sum": high,
        "price_min_mean": low / len(priced) if priced else None,
        "price_max_mean": high / len(priced) if priced else None,
        "price_midpoint_mean": (low / 2 + high / 2) / len(priced) if priced else None,
        "mapped_place_count": sum(
            r["location_status"] == "inside_source_province_boundary" for r in items
        ),
    }


def province_summary(items):
    groups = defaultdict(list)
    for row in items:
        groups[row["province_id"]].append(row)
    return [
        {
            **{
                k: group[0][k]
                for k in (
                    "province_id",
                    "province_name",
                    "region_id",
                    "region_name",
                )
            },
            **aggregate(group),
        }
        for _, group in sorted(groups.items())
    ]
