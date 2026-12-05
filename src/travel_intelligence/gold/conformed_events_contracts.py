"""M3 Events subset of the reviewed conformed proposal; no DDL on import."""

from travel_intelligence.gold.conformed_contracts import LINEAGE
from travel_intelligence.gold.conformed_services_contracts import KEYS as M2_KEYS
from travel_intelligence.gold.conformed_services_contracts import (
    REFERENCES as M2_REFERENCES,
)
from travel_intelligence.gold.conformed_services_contracts import TABLES as M2_TABLES
from travel_intelligence.gold.contracts import GoldTable

VERSION = "gold-conformed-m3-events-v1"
EVENT_TABLES = (
    GoldTable(
        "dim_event",
        "release x source event identity",
        f"""event_sk STRING NOT NULL, source_sk STRING NOT NULL,
        source_event_id STRING NOT NULL, event_name STRING NOT NULL,
        event_type_raw STRING, description_raw STRING, location_raw STRING,
        source_url STRING, {LINEAGE}""",
        "release_id",
    ),
    GoldTable(
        "fact_event_occurrence",
        "release x event x source occurrence",
        f"""event_occurrence_sk STRING NOT NULL, source_sk STRING NOT NULL,
        event_sk STRING NOT NULL, domain_sk STRING,
        source_occurrence_id STRING NOT NULL,
        venue_geography_sk STRING, geography_mapping_status STRING NOT NULL,
        start_date_sk INT, end_date_sk INT, collected_date_sk INT,
        date_precision_status STRING NOT NULL, time_basis STRING NOT NULL,
        event_count INT NOT NULL, source_record_sk STRING NOT NULL, {LINEAGE}""",
        "release_id",
    ),
)
TABLES = (*M2_TABLES, *EVENT_TABLES)
KEYS = {
    **M2_KEYS,
    "dim_event": ("release_id", "event_sk"),
    "fact_event_occurrence": ("release_id", "event_occurrence_sk"),
}
REFERENCES = [
    *M2_REFERENCES,
    ("dim_event", "source_sk", "dim_source", "source_sk"),
    ("fact_event_occurrence", "source_sk", "dim_source", "source_sk"),
    ("fact_event_occurrence", "event_sk", "dim_event", "event_sk"),
    ("fact_event_occurrence", "domain_sk", "dim_domain", "domain_sk"),
    ("fact_event_occurrence", "venue_geography_sk", "dim_geography", "geography_sk"),
    ("fact_event_occurrence", "start_date_sk", "dim_date", "date_sk"),
    ("fact_event_occurrence", "end_date_sk", "dim_date", "date_sk"),
    ("fact_event_occurrence", "collected_date_sk", "dim_date", "date_sk"),
]
