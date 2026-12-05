"""Loss-checked v1 business projection into the owner-requested lean B2B model."""

from datetime import date

from travel_intelligence.gold.conformed_lean_contracts import (
    CALENDARS,
    KEYS,
    MONTHLY,
    NULL_ONLY_FIELDS,
    OMITTED,
    REFERENCES,
    VERSION,
)
from travel_intelligence.gold.conformed_m1 import date_key, fingerprint
from travel_intelligence.gold.conformed_services import rows_fingerprint, unique
from travel_intelligence.gold.conformed_social import validate_social


def project_lean(full, *, build_inputs):
    release = fingerprint(build_inputs)
    validate_social(full, release)
    if full["dim_entity"]:
        raise ValueError(
            "Resolved canonical entities require a separate migration decision"
        )
    modes = {r["mode_sk"]: r["mode_code"] for r in full["dim_transport_mode"]}
    if set(modes.values()) != {"bus", "flight", "train"}:
        raise ValueError("Unexpected mode catalog; do not drop mode metadata silently")
    months = {r["month_sk"]: r["month_start"] for r in full["dim_month"]}
    tables = {}
    for name in KEYS:
        rows = []
        for original in full[name]:
            if any(original.get(k) is not None for k in NULL_ONLY_FIELDS):
                raise ValueError(
                    "Entity/domain assignments are not empty; review before omission"
                )
            row = {k: v for k, v in original.items() if k not in NULL_ONLY_FIELDS}
            if name in MONTHLY:
                month = row.pop("month_sk")
                start = months.get(month)
                if (
                    type(start) is not date
                    or start.day != 1
                    or month != start.year * 100 + start.month
                ):
                    raise ValueError(
                        "Monthly period key does not identify a first-of-month date"
                    )
                row["period_start_date_sk"] = date_key(start)
            if name == "fact_transport_offer_snapshot":
                row["transport_type"] = modes[row.pop("mode_sk")]
            if name not in CALENDARS:
                row["contract_version"] = VERSION
            rows.append(row)
        tables[name] = rows
    validate_lean(tables, release)
    return tables, {
        "model_version": VERSION,
        "table_counts": {k: len(v) for k, v in tables.items()},
        "table_content_fingerprints": {
            k: rows_fingerprint(v) for k, v in tables.items()
        },
        "lean_projection": {
            "omitted_tables": sorted(OMITTED),
            "single_calendar": "dim_date",
            "monthly_period_key": "period_start_date_sk=YYYYMM01",
            "monthly_grain_preserved": True,
            "omitted_entity_domain_fields_were_all_null": True,
            "transport_mode_values": sorted(modes.values()),
            "retained_table_row_counts_unchanged": all(
                len(v) == len(full[k]) for k, v in tables.items()
            ),
            "measure_values_changed": False,
        },
    }


def validate_lean(tables, release):
    if set(tables) != set(KEYS):
        raise ValueError("Unexpected lean candidate tables")
    dates = {r["date_sk"]: r for r in tables["dim_date"]}
    for name, rows in tables.items():
        unique(rows, KEYS[name], name)
        if name not in CALENDARS and any(r["release_id"] != release for r in rows):
            raise ValueError("Mixed lean release membership")
        if any(set(r) & NULL_ONLY_FIELDS for r in rows):
            raise ValueError("Unused entity/domain foreign keys remain")
    for child, local, parent, remote in REFERENCES:
        parent_keys = {r[remote] for r in tables[parent]}
        if any(
            r[local] is not None and r[local] not in parent_keys for r in tables[child]
        ):
            raise ValueError(f"Orphan FK: {child}.{local}")
    for name in MONTHLY:
        grain = (
            ("request_sk", "period_start_date_sk")
            if name == "fact_search_interest_monthly"
            else ("weather_point_sk", "weather_request_id", "period_start_date_sk")
        )
        unique(tables[name], grain, name + " monthly grain")
        for row in tables[name]:
            key = row["period_start_date_sk"]
            if dates[key]["calendar_date"].day != 1:
                raise ValueError("Monthly Fact period must reference day 1 in dim_date")
            if "month_sk" in row:
                raise ValueError("Legacy month FK remains")
    for row in tables["fact_transport_offer_snapshot"]:
        if row["transport_type"] not in {"bus", "flight", "train"} or "mode_sk" in row:
            raise ValueError("Invalid inline transport mode")
