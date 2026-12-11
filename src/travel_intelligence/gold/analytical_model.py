"""Approved business roles over retained V5 tables; not a physical migration."""

from travel_intelligence.gold.conformed_simple_contracts import TABLES, definitions

MODEL_ID = "five-primary-facts-v1"
PRIMARY_FACTS = (
    "fact_search_interest_monthly",
    "fact_weather_monthly",
    "fact_place_observation",
    "fact_review_aspect_snapshot",
    "fact_transport_offer_snapshot",
)
SUPPORTING_TABLES = {
    "fact_review_corpus_snapshot": "review_denominator",
    "fact_comment_occurrence": "comment_evidence_and_text_processing",
}
SECONDARY_FACTS = {"fact_video_observation": "tiktok_engagement"}

# Diagram fields only. Full PK, native grain and quality remain in V5 contracts.
FACT_DISPLAY_FIELDS = {
    "fact_search_interest_monthly": (
        "search_interest_sk source_sk keyword_sk target_geography_sk "
        "period_start_date_sk normalization_group interest_score source_is_partial "
        "request_start request_end search_geo_raw geography_mapping_status"
    ).split(),
    "fact_weather_monthly": (
        "weather_month_sk source_sk geography_sk source_point_id weather_request_id "
        "period_start_date_sk temperature_mean_c rain_sum_mm expected_days "
        "valid_temperature_days valid_rain_days month_complete location_label_raw"
    ).split(),
    "fact_place_observation": (
        "place_observation_sk source_sk source_place_key geography_sk "
        "observed_date_sk rating rating_scale rating_valid price_min price_max "
        "currency price_valid source_url"
    ).split(),
    "fact_review_aspect_snapshot": (
        "review_aspect_sk source_sk source_place_key geography_sk corpus_id "
        "recorded_date_sk aspect_code taxonomy_version taxonomy_mapping_fingerprint "
        "enrichment_generation_id aspect_review_count mention_count "
        "geography_mapping_status"
    ).split(),
    "fact_transport_offer_snapshot": (
        "transport_offer_sk source_sk operator_sk transport_type "
        "origin_geography_sk destination_geography_sk departure_date_sk "
        "observed_at_utc price_vnd duration_min route_screening_status "
        "origin_mapping_status destination_mapping_status"
    ).split(),
}


def analytical_model_catalog() -> dict:
    """Expose table roles without claiming that all APIs serve these V5 tables."""
    contracts = {table.name: definitions(table) for table in TABLES}
    physical_facts = {name for name in contracts if name.startswith("fact_")}
    classified = set(PRIMARY_FACTS) | set(SUPPORTING_TABLES) | set(SECONDARY_FACTS)
    if classified != physical_facts:
        raise ValueError("V5 Fact roles must cover the retained physical model")
    for name, fields in FACT_DISPLAY_FIELDS.items():
        if not set(fields) <= contracts[name].keys():
            raise ValueError("Diagram field absent from V5 contract")
    return {
        "model_id": MODEL_ID,
        "scope": "business_roles_over_retained_v5_tables",
        "primary_fact_count": len(PRIMARY_FACTS),
        "primary_facts": [
            {"table": name, "diagram_fields": list(FACT_DISPLAY_FIELDS[name])}
            for name in PRIMARY_FACTS
        ],
        "supporting_tables": [
            {"table": name, "purpose": purpose}
            for name, purpose in SUPPORTING_TABLES.items()
        ],
        "secondary_facts": [
            {"table": name, "purpose": purpose}
            for name, purpose in SECONDARY_FACTS.items()
        ],
        "physical_fact_table_count": len(physical_facts),
        "serving_sources_changed": False,
        "event_association": {
            "table": "dim_event",
            "basis": "reported_geography_and_month_date_overlap",
            "direct_search_event_fk": False,
        },
    }
