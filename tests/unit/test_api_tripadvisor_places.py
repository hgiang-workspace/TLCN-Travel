from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest
from fastapi import HTTPException

from travel_intelligence.api.config import ApiSettings
from travel_intelligence.api.database import TrinoUnavailableError
from travel_intelligence.api.main import create_app
from travel_intelligence.api.routes.places import (
    _filters,
    analytics_aspects,
    analytics_overview,
    compare_places,
    get_place,
    get_place_aspects,
    list_geographies,
    list_places,
)


def settings() -> ApiSettings:
    return ApiSettings(
        trino_host="trino",
        trino_port=8080,
        trino_user="travel_api",
        trino_catalog="travel",
        trino_schema="gold_v2",
        trino_http_scheme="http",
        trino_request_timeout_seconds=10,
        cors_origins=("http://localhost:5173",),
    )


PLACE = {
    "place_id": "p1",
    "place_name": "Alpha Place",
    "place_type_raw": "hotel",
    "address_raw": None,
    "geo_id": "vn-travel-geo:ha-noi",
    "geo_name": "Hà Nội",
    "geo_kind": "city_destination",
    "source_rating": 4.5,
    "source_rating_scale": None,
    "source_review_count": 12,
    "eligible_review_count": 4,
    "positive_review_count": 2,
    "neutral_review_count": 1,
    "negative_review_count": 1,
    "positive_review_share": 0.5,
    "neutral_review_share": 0.25,
    "negative_review_share": 0.25,
}
ASPECT = {
    "place_id": "p1",
    "aspect_code": "service",
    "aspect_review_count": 4,
    "positive_review_count": 2,
    "neutral_review_count": 1,
    "negative_review_count": 1,
    "total_mention_count": 6,
    "positive_review_share": 0.5,
    "negative_review_share": 0.25,
}


class FakeDatabase:
    def __init__(self, failure: Exception | None = None):
        self.failure = failure
        self.calls: list[tuple[str, tuple[Any, ...]]] = []

    def fetch_all(self, sql, parameters=()):
        self.calls.append((sql, tuple(parameters)))
        if self.failure:
            raise self.failure
        if "total_places" in sql:
            return [
                {
                    "total_places": 1,
                    "places_with_eligible_reviews": 1,
                    "total_eligible_review_occurrences": 4,
                    "positive_review_count": 2,
                    "neutral_review_count": 1,
                    "negative_review_count": 1,
                    "places_with_source_rating": 1,
                    "average_source_rating": 4.5,
                }
            ]
        if "FROM travel.gold_v2.dim_geography" in sql:
            return [
                {
                    "geo_id": "vn-travel-geo:ha-noi",
                    "geo_name": "Hà Nội",
                    "geo_kind": "city_destination",
                    "place_count": 1,
                }
            ]
        if "GROUP BY a.aspect_code" in sql or "fact_place_aspect FOR VERSION" in sql:
            return [dict(ASPECT)]
        if "count(*) AS total" in sql:
            return [{"total": 1}]
        if "FROM d JOIN o" in sql:
            return [dict(PLACE)]
        raise AssertionError(sql)


def request(database=None):
    return SimpleNamespace(
        app=SimpleNamespace(
            state=SimpleNamespace(
                settings=settings(), database=database or FakeDatabase()
            )
        )
    )


def test_openapi_includes_six_tripadvisor_endpoints():
    paths = create_app(settings(), FakeDatabase()).openapi()["paths"]
    assert {
        "/api/v1/places",
        "/api/v1/places/{place_id}",
        "/api/v1/places/{place_id}/aspects",
        "/api/v1/analytics/overview",
        "/api/v1/analytics/aspects",
        "/api/v1/analytics/compare",
    } <= set(paths)


def test_list_filters_pagination_sorting_and_parameter_safety():
    database = FakeDatabase()
    result = list_places(
        request(database),
        q="x' OR 1=1 --",
        geo_id=["vn-travel-geo:ha-noi", "x' OR 1=1"],
        limit=1,
        offset=0,
        sort_by="source_rating",
        direction="asc",
    )
    assert result.total == 1 and result.items[0].place_id == "p1"
    sql, parameters = database.calls[-1]
    assert "ORDER BY o.source_rating ASC" in sql
    assert "x' OR" not in sql and "%x' OR 1=1 --%" in parameters
    assert "d.geo_id IN (?, ?)" in sql
    assert "x' OR" not in sql and "%x' OR 1=1 --%" in parameters
    assert _filters(q=None, place_type=None, geo_ids=[]) == ("TRUE", [])
    assert list_geographies(request()).items[0].place_count == 1


def test_detail_aspects_analytics_and_compare_order():
    req = request()
    assert get_place(req, "p1").eligible_review_count == 4
    assert get_place_aspects(req, "p1")[0].aspect_code == "service"
    overview = analytics_overview(req)
    assert overview.places_with_eligible_reviews == 1
    assert overview.total_eligible_review_occurrences == 4
    assert overview.positive_review_count == 2
    assert overview.neutral_review_count == 1
    assert overview.negative_review_count == 1
    assert overview.positive_review_share == 0.5
    assert overview.neutral_review_share == 0.25
    assert overview.negative_review_share == 0.25
    assert analytics_aspects(req)[0].negative_review_share == 0.25
    result = compare_places(req, ["p1", "missing"])
    assert [item.place_id for item in result] == ["p1", "missing"]
    assert result[1].known is False


def test_unknown_duplicate_and_database_failure_are_safe():
    class Unknown(FakeDatabase):
        def fetch_all(self, sql, parameters=()):
            if "FROM d JOIN o" in sql:
                return []
            return super().fetch_all(sql, parameters)

    with pytest.raises(HTTPException, match="Place not found") as missing:
        get_place(request(Unknown()), "missing")
    assert missing.value.status_code == 404
    with pytest.raises(HTTPException, match="must be unique") as duplicate:
        compare_places(request(), ["p1", "p1"])
    assert duplicate.value.status_code == 422
    with pytest.raises(HTTPException) as unavailable:
        list_places(request(FakeDatabase(TrinoUnavailableError("secret"))))
    assert unavailable.value.status_code == 503
    assert "secret" not in unavailable.value.detail


def test_overview_returns_null_shares_when_no_eligible_reviews():
    class EmptyOverview(FakeDatabase):
        def fetch_all(self, sql, parameters=()):
            if "total_places" in sql:
                return [
                    {
                        "total_places": 1,
                        "places_with_eligible_reviews": 0,
                        "total_eligible_review_occurrences": 0,
                        "positive_review_count": 0,
                        "neutral_review_count": 0,
                        "negative_review_count": 0,
                        "places_with_source_rating": 0,
                        "average_source_rating": None,
                    }
                ]
            return super().fetch_all(sql, parameters)

    overview = analytics_overview(request(EmptyOverview()))
    assert overview.positive_review_share is None
    assert overview.neutral_review_share is None
    assert overview.negative_review_share is None
