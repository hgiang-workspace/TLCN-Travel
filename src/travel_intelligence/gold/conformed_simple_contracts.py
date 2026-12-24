"""V5: inline review aspects and retain a clearly named transport dimension."""

from travel_intelligence.gold.conformed_slim_contracts import (
    BUSINESS_GRAINS as PARENT_GRAINS,
)
from travel_intelligence.gold.conformed_slim_contracts import CALENDARS as CALENDARS
from travel_intelligence.gold.conformed_slim_contracts import KEYS as PARENT_KEYS
from travel_intelligence.gold.conformed_slim_contracts import (
    REFERENCES as PARENT_REFERENCES,
)
from travel_intelligence.gold.conformed_slim_contracts import TABLES as PARENT_TABLES
from travel_intelligence.gold.conformed_slim_contracts import definitions
from travel_intelligence.gold.contracts import GoldTable

VERSION = "gold-conformed-b2b-v5"
NAMESPACE = "gold_candidate_conformed_v5"
OMITTED = {"dim_aspect"}
RENAMED = {"dim_operator": "dim_transport_operator"}
ASPECT_FACT = "fact_review_aspect_snapshot"
ASPECT_FIELDS = (
    "aspect_code",
    "aspect_name",
    "taxonomy_version",
    "taxonomy_mapping_fingerprint",
)
ASPECT_IDENTITY = (
    "aspect_code",
    "taxonomy_version",
    "taxonomy_mapping_fingerprint",
)
_parent = {t.name: t for t in PARENT_TABLES}


def simple_contract(table):
    fields = definitions(table)
    if table.name == "fact_transport_offer_snapshot":
        fields["duration_min"] = "duration_min INT"
    if table.name == ASPECT_FACT:
        fields.pop("aspect_sk")
        aspect = definitions(_parent["dim_aspect"])
        fields.update({field: aspect[field] for field in ASPECT_FIELDS})
    return GoldTable(
        RENAMED.get(table.name, table.name),
        table.grain,
        ", ".join(fields.values()),
        table.partition_sql,
    )


TABLES = tuple(simple_contract(t) for t in PARENT_TABLES if t.name not in OMITTED)
KEYS = {RENAMED.get(n, n): k for n, k in PARENT_KEYS.items() if n not in OMITTED}
REFERENCES = tuple(
    (RENAMED.get(child, child), local, RENAMED.get(parent, parent), remote)
    for child, local, parent, remote in PARENT_REFERENCES
    if child not in OMITTED and parent not in OMITTED
)
BUSINESS_GRAINS = {
    n: tuple(
        part for k in grain for part in (ASPECT_IDENTITY if k == "aspect_sk" else (k,))
    )
    for n, grain in PARENT_GRAINS.items()
}
