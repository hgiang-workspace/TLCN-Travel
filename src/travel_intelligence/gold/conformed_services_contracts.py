"""M2 service contracts, extending the frozen M1 candidate without altering it."""

from travel_intelligence.gold.conformed_contracts import (
    KEYS as M1_KEYS,
)
from travel_intelligence.gold.conformed_contracts import (
    LINEAGE,
)
from travel_intelligence.gold.conformed_contracts import (
    REFERENCES as M1_REFERENCES,
)
from travel_intelligence.gold.conformed_contracts import (
    TABLES as M1_TABLES,
)
from travel_intelligence.gold.contracts import GOLD_TABLE_BY_NAME, GoldTable

VERSION = "gold-conformed-m2-v1"
SERVICE_TABLES = (
    GOLD_TABLE_BY_NAME["dim_entity"],
    GOLD_TABLE_BY_NAME["dim_domain"],
    GoldTable(
        "dim_source_place",
        "release x source-scoped place",
        f"""source_place_sk STRING NOT NULL, source_sk STRING NOT NULL,
        source_place_key STRING NOT NULL, identity_basis STRING NOT NULL,
        place_name_raw STRING, place_type_raw STRING, address_raw STRING,
        district_raw STRING, province_raw STRING, latitude DOUBLE,
        longitude DOUBLE, source_url STRING, {LINEAGE}""",
        "release_id",
    ),
    GoldTable(
        "dim_aspect",
        "release x aspect x taxonomy version and mapping",
        f"""aspect_sk STRING NOT NULL, aspect_code STRING NOT NULL,
        aspect_name STRING NOT NULL, taxonomy_version STRING NOT NULL,
        taxonomy_mapping_fingerprint STRING NOT NULL, {LINEAGE}""",
        "release_id",
    ),
    GoldTable(
        "dim_operator",
        "release x source-scoped operator name identity",
        f"""operator_sk STRING NOT NULL, source_sk STRING NOT NULL,
        operator_key STRING NOT NULL, operator_name_raw STRING NOT NULL,
        operator_display_name STRING NOT NULL, identity_basis STRING NOT NULL,
        {LINEAGE}""",
        "release_id",
    ),
    GoldTable(
        "dim_transport_mode",
        "release x controlled mode",
        f"""mode_sk STRING NOT NULL, mode_code STRING NOT NULL,
        mode_name STRING NOT NULL, {LINEAGE}""",
        "release_id",
    ),
    GoldTable(
        "fact_place_observation",
        "release x source place x source observation",
        f"""place_observation_sk STRING NOT NULL, source_sk STRING NOT NULL,
        source_place_sk STRING NOT NULL, entity_sk STRING, geography_sk STRING,
        domain_sk STRING, source_observation_id STRING NOT NULL,
        recorded_date_sk INT, observed_date_sk INT, observed_at_utc TIMESTAMP,
        time_basis STRING NOT NULL, geography_mapping_status STRING NOT NULL,
        rating DOUBLE, rating_scale DOUBLE, rating_valid BOOLEAN NOT NULL,
        source_review_count BIGINT, price_min DOUBLE, price_max DOUBLE,
        currency STRING, price_unit_raw STRING, price_valid BOOLEAN NOT NULL,
        latitude DOUBLE, longitude DOUBLE, coordinate_status STRING NOT NULL,
        source_record_sk STRING NOT NULL, source_url STRING, {LINEAGE}""",
        "release_id",
    ),
    GoldTable(
        "fact_review_corpus_snapshot",
        "release x source place x corpus",
        f"""review_corpus_sk STRING NOT NULL, source_sk STRING NOT NULL,
        source_place_sk STRING NOT NULL, entity_sk STRING, geography_sk STRING,
        domain_sk STRING, corpus_id STRING NOT NULL, recorded_date_sk INT,
        eligible_review_count BIGINT NOT NULL, dated_review_count BIGINT NOT NULL,
        review_identity_basis STRING NOT NULL, time_basis STRING NOT NULL,
        geography_mapping_status STRING NOT NULL, {LINEAGE}""",
        "release_id",
    ),
    GoldTable(
        "fact_review_aspect_snapshot",
        "release x source place x corpus x aspect x generation",
        f"""review_aspect_sk STRING NOT NULL, source_sk STRING NOT NULL,
        source_place_sk STRING NOT NULL, entity_sk STRING, geography_sk STRING,
        domain_sk STRING, aspect_sk STRING NOT NULL, corpus_id STRING NOT NULL,
        enrichment_generation_id STRING NOT NULL, recorded_date_sk INT,
        aspect_review_count BIGINT NOT NULL, mention_count BIGINT NOT NULL,
        review_identity_basis STRING NOT NULL, geography_mapping_status STRING NOT NULL,
        {LINEAGE}""",
        "release_id",
    ),
    GoldTable(
        "fact_transport_offer_snapshot",
        "release x source offer occurrence",
        f"""transport_offer_sk STRING NOT NULL, source_sk STRING NOT NULL,
        domain_sk STRING, source_offer_id STRING NOT NULL,
        requested_origin_raw STRING, requested_destination_raw STRING,
        operator_sk STRING,
        mode_sk STRING NOT NULL, origin_geography_sk STRING,
        destination_geography_sk STRING, departure_date_sk INT, observed_date_sk INT,
        observed_at_utc TIMESTAMP, service_code_raw STRING, vehicle_type_raw STRING,
        operator_name_raw STRING, pickup_raw STRING, dropoff_raw STRING,
        price_vnd DECIMAL(18,2) NOT NULL, duration_min INT NOT NULL,
        route_screening_status STRING NOT NULL, route_screening_method STRING NOT NULL,
        origin_mapping_status STRING NOT NULL,
        destination_mapping_status STRING NOT NULL,
        time_basis STRING NOT NULL, source_record_sk STRING NOT NULL,
        source_url STRING, {LINEAGE}""",
        "release_id",
    ),
)
TABLES = (*M1_TABLES, *SERVICE_TABLES)
TABLE_BY_NAME = {t.name: t for t in TABLES}
KEYS = {
    **M1_KEYS,
    "dim_entity": ("release_id", "entity_sk"),
    "dim_domain": ("release_id", "domain_sk"),
    "dim_source_place": ("release_id", "source_place_sk"),
    "dim_aspect": ("release_id", "aspect_sk"),
    "dim_operator": ("release_id", "operator_sk"),
    "dim_transport_mode": ("release_id", "mode_sk"),
    "fact_place_observation": ("release_id", "place_observation_sk"),
    "fact_review_corpus_snapshot": ("release_id", "review_corpus_sk"),
    "fact_review_aspect_snapshot": ("release_id", "review_aspect_sk"),
    "fact_transport_offer_snapshot": ("release_id", "transport_offer_sk"),
}
REFERENCES = [
    *M1_REFERENCES,
    ("dim_source_place", "source_sk", "dim_source", "source_sk"),
    ("dim_operator", "source_sk", "dim_source", "source_sk"),
    ("fact_transport_offer_snapshot", "source_sk", "dim_source", "source_sk"),
    ("fact_transport_offer_snapshot", "operator_sk", "dim_operator", "operator_sk"),
    ("fact_transport_offer_snapshot", "mode_sk", "dim_transport_mode", "mode_sk"),
    ("fact_transport_offer_snapshot", "domain_sk", "dim_domain", "domain_sk"),
]
for _table in (
    "fact_place_observation",
    "fact_review_corpus_snapshot",
    "fact_review_aspect_snapshot",
):
    REFERENCES.extend(
        (
            (_table, "source_sk", "dim_source", "source_sk"),
            (_table, "source_place_sk", "dim_source_place", "source_place_sk"),
            (_table, "entity_sk", "dim_entity", "entity_sk"),
            (_table, "geography_sk", "dim_geography", "geography_sk"),
            (_table, "domain_sk", "dim_domain", "domain_sk"),
            (_table, "recorded_date_sk", "dim_date", "date_sk"),
        )
    )
REFERENCES.extend(
    (
        ("fact_place_observation", "observed_date_sk", "dim_date", "date_sk"),
        ("fact_review_aspect_snapshot", "aspect_sk", "dim_aspect", "aspect_sk"),
    )
)
for _field in ("origin_geography_sk", "destination_geography_sk"):
    REFERENCES.append(
        ("fact_transport_offer_snapshot", _field, "dim_geography", "geography_sk")
    )
for _field in ("departure_date_sk", "observed_date_sk"):
    REFERENCES.append(("fact_transport_offer_snapshot", _field, "dim_date", "date_sk"))
