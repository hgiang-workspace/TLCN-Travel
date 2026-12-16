"""Small read-only Explore contract and parameter safety checks."""

from unittest.mock import Mock

from fastapi.testclient import TestClient

from travel_intelligence.api.database import TrinoUnavailableError
from travel_intelligence.api.main import create_app

PINS = [
    {"input_name": key, "snapshot_id": index}
    for index, key in enumerate(
        (
            "places",
            "mapping",
            "provinces",
            "regions",
            "tripadvisor",
            "booking",
            "reviews",
            "foody",
        ),
        1,
    )
]
PLACE = {
    "place_id": "canonical-1",
    "name": "Địa điểm thật",
    "category": None,
    "subcategory": None,
    "province_id": None,
    "province_name": None,
    "latitude": None,
    "longitude": None,
    "address": None,
    "has_comments": False,
}


def test_parameters_are_validated_before_accessing_trino():
    db = Mock()
    client = TestClient(create_app(database=db))
    for query in ("limit=101", "offset=-1", "category=other", "search=" + "a" * 121):
        assert client.get("/api/explore/places?" + query).status_code == 422
    db.fetch_all.assert_not_called()


def test_pagination_uses_bound_values_and_keeps_total_on_an_empty_page():
    db = Mock()
    db.fetch_all.side_effect = [
        PINS,
        [],
        [{**PLACE, "place_id": None, "sources": [], "rn": None, "total": 12}],
    ]
    term = "Núi 100% '"
    response = TestClient(create_app(database=db)).get(
        "/api/explore/places",
        params={"search": term, "offset": 30},
    )
    assert response.status_code == 200
    result = response.json()
    assert result["items"] == [] and result["total"] == 12
    assert result["data_version"]["travel.silver_v2.place"] == "1"
    sql, params = db.fetch_all.call_args.args
    assert term not in sql and term in params
    assert params == [1, 3, term, [], [], 30, 60]
    assert "p.merged_into_place_id IS NULL" in sql
    assert "ORDER BY has_photos DESC, has_comments DESC" in sql
    assert "FROM ranked r" in sql


def test_null_category_is_kept_and_sources_do_not_duplicate_places():
    db = Mock()
    db.fetch_all.side_effect = [
        PINS,
        [],
        [{**PLACE, "sources": ["osm", "tripadvisor"], "rn": 1, "total": 1}],
        [
            {
                "place_id": "canonical-1",
                "source": s,
                "source_key": "node:10",
                "source_url": None,
            }
            for s in ("osm", "tripadvisor")
        ],
    ]
    response = TestClient(create_app(database=db)).get("/api/explore/places")
    assert response.status_code == 200
    assert response.json()["items"] == [
        {**PLACE, "sources": ["osm", "tripadvisor"], "photos": []}
    ]


def test_summary_preserves_unclassified_and_missing_coordinates():
    db = Mock()
    db.fetch_all.side_effect = [
        PINS,
        [
            {"category": "attraction", "subcategory": "park", "count": 2, "located": 1},
            {
                "category": "accommodation",
                "subcategory": "hotel",
                "count": 1,
                "located": 1,
            },
            {
                "category": "food_and_drink",
                "subcategory": "cafe",
                "count": 2,
                "located": 2,
            },
            {"category": None, "subcategory": None, "count": 3, "located": 0},
        ],
    ]
    result = TestClient(create_app(database=db)).get("/api/explore/summary").json()
    assert result["total"] == 8 and result["unclassified"] == 3
    assert result["with_coordinates"] == 4
    assert result["categories"] == {
        "attraction": 2,
        "accommodation": 1,
        "food_and_drink": 2,
    }


def test_detail_resolves_merged_id_and_geometry_is_opt_in():
    db = Mock()
    db.fetch_all.side_effect = [
        PINS,
        [{**PLACE, "geometry": '{"type":"Point","coordinates":[108.4,11.9]}'}],
        [{"source": "osm", "source_key": "node:10"}],
        [],
    ]
    result = TestClient(create_app(database=db)).get(
        "/api/explore/places/old-id?include_geometry=true"
    )
    assert result.status_code == 200
    assert result.json()["place_id"] == "canonical-1"
    assert result.json()["redirected_from"] == "old-id"
    assert result.json()["geometry"]["coordinates"] == [108.4, 11.9]


def test_missing_inputs_and_unknown_province_are_reported_safely():
    db = Mock()
    db.fetch_all.side_effect = TrinoUnavailableError("internal connection details")
    response = TestClient(create_app(database=db)).get("/api/explore/places")
    assert response.status_code == 503 and "internal connection" not in response.text
    db.fetch_all.side_effect = [PINS, []]
    assert (
        TestClient(create_app(database=db))
        .get("/api/explore/places?province_id=unknown")
        .status_code
        == 404
    )
    db.fetch_all.side_effect = [PINS, []]
    assert (
        TestClient(create_app(database=db))
        .get("/api/explore/places/missing")
        .status_code
        == 404
    )
