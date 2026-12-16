import json
from types import SimpleNamespace

from fastapi import FastAPI
from fastapi.testclient import TestClient

from travel_intelligence.api.database import GoldReadinessError
from travel_intelligence.api.routes.transport import BUILD_ID, SNAPSHOT_ID, router


class Database:
    def __init__(self):
        self.calls = []
        self.fail = False

    def fetch_all(self, sql, parameters=()):
        self.calls.append((sql, parameters))
        if self.fail:
            raise GoldReadinessError("offline")
        if "$refs" in sql:
            return [{"snapshot_id": 123}]
        if "$snapshots" in sql:
            return [
                {
                    "input_version": "sha256:test",
                    "screening_methods": json.dumps(
                        {"bus": "bus_v4", "train": "rail_v3", "flight": "flight_v3"}
                    ),
                }
            ]
        return [
            {
                "offer_sk": "one",
                "requested_destination": "Đà Lạt",
                "price_vnd": 200000,
                "duration_min": 300,
            }
        ]


def client(source):
    app = FastAPI()
    app.include_router(router)
    app.state.settings = SimpleNamespace(transport_data_source=source)
    app.state.database = Database()
    return TestClient(app), app.state.database


def test_legacy_gold_release_is_preserved():
    http, db = client("gold")
    response = http.get("/api/v1/transport/dashboard")
    assert response.status_code == 200
    assert response.json()["gold_build_id"] == BUILD_ID
    assert db.calls[0][1] == [SNAPSHOT_ID, BUILD_ID]


def test_silver_uses_one_pinned_snapshot_and_metadata_method():
    http, db = client("silver")
    response = http.get("/api/v1/transport/dashboard")
    assert response.status_code == 200
    body = response.json()
    assert body["record_count"] == 1 and body["gold_snapshot_id"] is None
    assert body["silver_snapshot_id"] == "123" and body["data_layer"] == "silver_v2"
    sql, params = db.calls[-1]
    assert params == ["bus_v4", "rail_v3", "flight_v3", 123]
    assert "FOR VERSION AS OF ?" in sql
    assert "cardinality(quality_codes) = 0" in sql
    assert "route_screening_status = 'accepted'" in sql
    assert "destination_destination_id IS NOT NULL" not in sql


def test_silver_missing_snapshot_reports_503_without_silent_gold_fallback():
    http, db = client("silver")
    db.fail = True
    assert http.get("/api/v1/transport/dashboard").status_code == 503
    assert len(db.calls) == 1
