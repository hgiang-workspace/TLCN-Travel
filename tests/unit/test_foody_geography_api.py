from fastapi import FastAPI
from fastapi.testclient import TestClient

from travel_intelligence.api.routes.foody import (
    PROVINCE_BUILD_ID,
    PROVINCE_SNAPSHOT_ID,
    router,
)


def test_geography_weighting_nulls_filter_and_pins():
    class Database:
        def fetch_all(self, sql, parameters):
            assert "FOR VERSION AS OF ?" in sql
            assert parameters == [PROVINCE_SNAPSHOT_ID, PROVINCE_BUILD_ID]
            return [
                dict(province_id="a", region_id="north", region_name="North",
                     place_count=1, rated_place_count=1, rating_sum=10.0,
                     priced_place_count=0),
                dict(province_id="b", region_id="north", region_name="North",
                     place_count=9, rated_place_count=9, rating_sum=45.0,
                     priced_place_count=8),
                dict(province_id="c", region_id="south", region_name="South",
                     place_count=2, rated_place_count=0, rating_sum=None,
                     priced_place_count=0),
            ]

    app = FastAPI()
    app.include_router(router)
    app.state.database = Database()
    client = TestClient(app)
    result = client.get("/api/v1/foody/geography").json()
    assert result["totals"]["rating_mean"] == 5.5
    assert result["totals"]["place_count"] == 12
    assert result["items"][2]["rating_mean"] is None
    assert result["gold_snapshot_id"] == str(PROVINCE_SNAPSHOT_ID)
    filtered = client.get("/api/v1/foody/geography?region=south").json()
    assert filtered["totals"]["rating_mean"] is None
    assert filtered["totals"]["place_count"] == 2
    assert len(filtered["items"]) == 1
    assert client.get("/api/v1/foody/geography?region=invalid").status_code == 422
