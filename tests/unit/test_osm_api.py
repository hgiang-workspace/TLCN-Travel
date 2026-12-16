"""Smoke checks for the OSM read-only routes. Live counts are checked in Trino."""

import json
from unittest.mock import Mock

from fastapi.testclient import TestClient

from travel_intelligence.api.database import TrinoUnavailableError
from travel_intelligence.api.main import create_app

PINS = {
    "snapshot_id": 5,
    "inputs": json.dumps(
        {
            "snapshots": {
                "travel.silver_v2.osm_place": "1",
                "travel.gold_v2.destination_boundary": "2",
                "travel.gold_v2.destination": "3",
                "travel.gold_v2.province": "4",
            }
        }
    ),
}


def test_validation_and_read_failure():
    db = Mock()
    client = TestClient(create_app(database=db))
    for path in (
        "places?limit=101",
        "places?category=x",
        "places?offset=-1",
        "places/x/1",
    ):
        assert client.get("/api/osm/" + path).status_code == 422
    db.fetch_all.assert_not_called()
    db.fetch_all.side_effect = TrinoUnavailableError("internal error")
    response = client.get("/api/osm/destinations")
    assert response.status_code == 503
    assert "internal error" not in response.text


def test_empty_page_and_bound_values():
    db = Mock()
    db.fetch_all.side_effect = [[PINS], [{"rn": 1, "total": 2}]]
    client = TestClient(create_app(database=db))
    term = "Núi 100% '"
    response = client.get("/api/osm/places", params={"search": term, "offset": 30})
    assert response.json() == {"total": 2, "items": [], "limit": 30, "offset": 30}
    sql, params = db.fetch_all.call_args.args
    assert term in params and term not in sql
    assert (
        "assignment_status = 'assigned'" in sql
        and "boundary_status = 'approved'" in sql
    )


def test_unavailable_boundary_and_unknown_pair():
    db = Mock()
    db.fetch_all.side_effect = [[PINS], [], [PINS], []]
    client = TestClient(create_app(database=db))
    assert client.get("/api/osm/destinations/67/boundary").status_code == 404
    assert client.get("/api/osm/places/node/1").status_code == 404
    assert db.fetch_all.call_args.args[1] == (1, "node", 1)


def test_all_places_scoped_to_destination():
    db = Mock()
    client = TestClient(create_app(database=db))
    assert client.get("/api/osm/destinations/0/places").status_code == 422
    rows = [
        dict.fromkeys(("name", "name_en", "name_vi", "address"))
        | {
            "osm_type": "node",
            "osm_id": i,
            "category": "attraction",
            "subcategory": "park",
            "latitude": 11.9,
            "longitude": 108.4,
        }
        for i in range(1, 102)
    ]
    db.fetch_all.side_effect = [[PINS], rows]
    response = client.get(
        "/api/osm/destinations/37/places",
        params={"category": "attraction", "subcategory": "park"},
    )
    assert response.json() == rows
    sql, params = db.fetch_all.call_args.args
    assert "m.destination_id = ?" in sql and "LIMIT" not in sql.upper()
    assert params == [1, 5, 2, 37, "attraction", "park"]
