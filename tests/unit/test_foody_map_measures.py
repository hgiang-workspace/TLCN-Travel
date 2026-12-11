from travel_intelligence.gold.foody_map import aggregate, in_geometry, project_record

POLYGON = {
    "type": "Polygon",
    "coordinates": [
        [[0, 0], [10, 0], [10, 10], [0, 10], [0, 0]],
        [[4, 4], [6, 4], [6, 6], [4, 6], [4, 4]],
    ],
}


def test_geometry_excludes_holes_and_outside():
    assert in_geometry(2, 2, POLYGON)
    assert not in_geometry(5, 5, POLYGON)
    assert not in_geometry(20, 2, POLYGON)
    assert in_geometry(
        2,
        2,
        {
            "type": "MultiPolygon",
            "coordinates": [
                POLYGON["coordinates"],
            ],
        },
    )


def test_price_means_use_all_valid_prices_independent_of_rating():
    rows = [
        dict(
            price_valid=True,
            rating_valid=False,
            rating_source=None,
            price_min_source=100,
            price_max_source=300,
            location_status="unknown",
        ),
        dict(
            price_valid=True,
            rating_valid=True,
            rating_source=8,
            price_min_source=300,
            price_max_source=500,
            location_status="unknown",
        ),
        dict(
            price_valid=False,
            rating_valid=True,
            rating_source=6,
            price_min_source=None,
            price_max_source=None,
            location_status="unknown",
        ),
    ]
    totals = aggregate(rows)
    assert totals["place_count"] == 3
    assert totals["priced_place_count"] == 2
    assert totals["price_min_mean"] == 200
    assert totals["price_max_mean"] == 400
    assert totals["price_midpoint_mean"] == 300
    assert totals["rating_mean"] == 7
    assert aggregate([])["price_midpoint_mean"] is None


def test_coordinate_mismatch_does_not_invent_location_or_drop_source():
    source = dict.fromkeys(
        (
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
    )
    source.update(
        price_min_source=100,
        price_max_source=300,
        price_unit_verified=True,
        currency="VND",
        rating_source=None,
        rating_scale_verified=True,
        rating_scale=10,
        latitude=50,
        longitude=50,
    )
    province = dict.fromkeys(
        ("province_id", "province_name", "region_id", "region_name")
    )
    row = project_record(source, province, POLYGON)
    assert row["location_status"] == "outside_or_boundary_uncertain"
    assert row["price_valid"] and not row["rating_valid"]
    source.pop("price_unit_verified")
    source.pop("rating_scale_verified")
    assert project_record(source, province, POLYGON) == row
    source["latitude"] = float("nan")
    assert project_record(source, province, POLYGON)["latitude"] is None
