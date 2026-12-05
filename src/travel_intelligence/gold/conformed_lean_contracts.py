"""Lean B2B v2: one date dimension, no unused entity/domain/mode dimensions."""

import re

from travel_intelligence.gold.conformed_social_contracts import KEYS as V1_KEYS
from travel_intelligence.gold.conformed_social_contracts import (
    REFERENCES as V1_REFERENCES,
)
from travel_intelligence.gold.conformed_social_contracts import TABLES as V1_TABLES
from travel_intelligence.gold.contracts import GoldTable

VERSION = "gold-conformed-b2b-v2"
NAMESPACE = "gold_candidate_conformed_v2"
CALENDARS = {"dim_date"}
OMITTED = {"dim_month", "dim_entity", "dim_domain", "dim_transport_mode"}
MONTHLY = {"fact_search_interest_monthly", "fact_weather_monthly"}
NULL_ONLY_FIELDS = {"entity_sk", "domain_sk"}


def lean_contract(table):
    definitions = []
    for raw in re.split(r",\s*(?![^()]*\))", table.columns_sql.strip()):
        field = raw.strip().split()[0]
        if field in NULL_ONLY_FIELDS:
            continue
        if table.name in MONTHLY and field == "month_sk":
            raw = "period_start_date_sk INT NOT NULL"
        elif table.name == "fact_transport_offer_snapshot" and field == "mode_sk":
            raw = "transport_type STRING NOT NULL"
        definitions.append(raw.strip())
    return GoldTable(
        table.name, table.grain, ", ".join(definitions), table.partition_sql
    )


TABLES = tuple(lean_contract(t) for t in V1_TABLES if t.name not in OMITTED)
KEYS = {name: key for name, key in V1_KEYS.items() if name not in OMITTED}
REFERENCES = []
for child, local, parent, remote in V1_REFERENCES:
    if (
        child in OMITTED
        or local in NULL_ONLY_FIELDS
        or parent in OMITTED - {"dim_month"}
    ):
        continue
    if parent == "dim_month":
        REFERENCES.append((child, "period_start_date_sk", "dim_date", "date_sk"))
    else:
        REFERENCES.append((child, local, parent, remote))
