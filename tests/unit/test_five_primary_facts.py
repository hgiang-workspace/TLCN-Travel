"""Five main Facts are a business grouping, not deletion of supporting data."""

from fastapi import FastAPI
from fastapi.testclient import TestClient

from travel_intelligence.api.routes.analytics import router
from travel_intelligence.gold.analytical_model import (
    FACT_DISPLAY_FIELDS,
    PRIMARY_FACTS,
    analytical_model_catalog,
)
from travel_intelligence.gold.conformed_simple_contracts import TABLES, definitions


def test_five_primary_facts_preserve_all_distinct_supporting_grains():
    catalog = analytical_model_catalog()
    assert PRIMARY_FACTS == (
        "fact_search_interest_monthly",
        "fact_weather_monthly",
        "fact_place_observation",
        "fact_review_aspect_snapshot",
        "fact_transport_offer_snapshot",
    )
    groups = [
        {r["table"] for r in catalog[key]}
        for key in ("primary_facts", "supporting_tables", "secondary_facts")
    ]
    assert not any(groups[i] & groups[j] for i in range(3) for j in range(i))
    assert set.union(*groups) == {
        table.name for table in TABLES if table.name.startswith("fact_")
    }
    assert catalog["primary_fact_count"] == 5
    assert catalog["physical_fact_table_count"] == 8
    assert catalog["serving_sources_changed"] is False


def test_diagram_fields_are_bounded_without_inventing_schema_columns():
    contracts = {t.name: definitions(t) for t in TABLES}
    for name, fields in FACT_DISPLAY_FIELDS.items():
        assert 10 <= len(fields) <= 13
        assert len(fields) == len(set(fields))
        assert set(fields) <= contracts[name].keys()
    aspect = FACT_DISPLAY_FIELDS["fact_review_aspect_snapshot"]
    assert {"corpus_id", "taxonomy_version", "enrichment_generation_id"} <= set(aspect)
    assert "normalization_group" in FACT_DISPLAY_FIELDS[PRIMARY_FACTS[0]]


def test_catalog_does_not_need_database_or_claim_a_data_cutover():
    app = FastAPI()
    app.include_router(router)
    with TestClient(app) as client:
        response = client.get("/api/v1/analytics/model")
        assert response.status_code == 200
        assert response.json()["primary_fact_count"] == 5
        assert response.json()["event_association"]["direct_search_event_fk"] is False
        assert client.get("/api/v1/analytics/events").status_code == 503
