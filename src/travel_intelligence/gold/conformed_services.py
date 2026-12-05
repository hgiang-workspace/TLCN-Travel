"""Source-aligned service Facts sharing one conformed candidate release."""

from __future__ import annotations

import calendar
import csv
import json
import re
import unicodedata
from collections import Counter, defaultdict
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

from travel_intelligence.gold.conformed_contracts import CALENDARS
from travel_intelligence.gold.conformed_contracts import KEYS as M1_KEYS
from travel_intelligence.gold.conformed_m1 import (
    VOLATILE,
    date_key,
    fingerprint,
    month_key,
    utc,
    validate_candidate,
)
from travel_intelligence.gold.conformed_services_contracts import (
    KEYS,
    REFERENCES,
    VERSION,
)
from travel_intelligence.gold.foody_map import finite, project_record
from travel_intelligence.silver.province import load_province_rules, normalize_province

META = (
    "release_id",
    "gold_run_id",
    "contract_version",
    "config_fingerprint",
    "source_release_id",
    "built_at",
)


def stable(value):
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, dict):
        return {k: stable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [stable(v) for v in value]
    return value


def rows_fingerprint(rows):
    return fingerprint(
        sorted(
            fingerprint(stable({k: v for k, v in row.items() if k not in VOLATILE}))
            for row in rows
        )
    )


def source_name(value):
    if value is None:
        return None
    text = " ".join(unicodedata.normalize("NFC", value).split())
    return text or None


def coordinates(lat, lon):
    if finite(lat) and finite(lon) and -90 <= lat <= 90 and -180 <= lon <= 180:
        return lat, lon, "source_coordinates_not_boundary_verified"
    return None, None, "missing_or_invalid_coordinates"


def load_service_context(root: Path):
    policy = json.loads(
        (root / "configs/gold/conformed_m2_policy.json").read_text(encoding="utf-8")
    )
    required = {
        "version": VERSION,
        "canonical_entity_policy": "null_without_verified_identity",
        "domain_assignment_policy": "catalog_only_fact_domains_null",
        "aspect_generation_policy": "exact_generation_of_each_review",
        "review_time_policy": "no_posted_date_inference",
        "train_operator_policy": "service_code_not_operator",
        "transport_contract_decision": "approved_raw_fact_fields",
        "historical_geography_version": "vn63-2024-12-31",
        "historical_geography_basis": (
            "source_label_reporting_not_verified_entity_location"
        ),
        "foody_mapping": "configs/geography/foody_province_63.csv",
        "foody_boundary": "artifacts/geography/vietnam-adm1-hdx-2020.geojson",
        "foody_crosswalk": "artifacts/geography/vietnam-adm1-hdx-2020-crosswalk.csv",
        "product_cutover": False,
    }
    if any(policy.get(k) != v for k, v in required.items()):
        raise ValueError("Unsupported M2 semantic policy")
    if (
        set(policy["domains"])
        != {"destination", "accommodation", "food_dining", "transportation"}
        or set(policy["transport_modes"]) != {"bus", "flight", "train"}
        or set(policy["aspect_labels"])
        != {"ambiance", "cleanliness", "food", "location", "price", "service", "speed"}
    ):
        raise ValueError("Controlled domain/mode/aspect catalog changed")
    mapping = list(
        csv.DictReader(
            (root / policy["foody_mapping"])
            .read_text(encoding="utf-8-sig")
            .splitlines()
        )
    )
    links = list(
        csv.DictReader(
            (root / policy["foody_crosswalk"])
            .read_text(encoding="utf-8-sig")
            .splitlines()
        )
    )
    shapes = {r["shape_id"]: r["province_id"] for r in links}
    geo = json.loads((root / policy["foody_boundary"]).read_text(encoding="utf-8"))
    geometries = {
        shapes[f["properties"]["shapeID"]]: f["geometry"] for f in geo["features"]
    }
    if (
        len(mapping) != 64
        or len({r["source_label"] for r in mapping}) != 64
        or len(links) != 63
        or len(shapes) != 63
        or len(geometries) != 63
        or set(geometries) != {r["province_id"] for r in mapping}
    ):
        raise ValueError("Historical Foody map registry/crosswalk is inconsistent")
    return {
        "policy": policy,
        "foody_mapping": {r["source_label"]: r for r in mapping},
        "geometries": geometries,
        "province_rules": load_province_rules(
            root / "configs/geography/province_aliases.yaml"
        ),
    }


def unique(rows, key, name):
    result = {}
    for row in rows:
        value = tuple(row[k] for k in key)
        if any(v is None for v in value) or value in result:
            raise ValueError(f"Missing/duplicate Silver key: {name}")
        result[value] = row
    return result


def build_services(base, service_inputs, *, context, build_inputs):
    """Extend newly recomputed M1 rows, never import old Gold rows or SKs."""
    tables = {name: [dict(r) for r in base.get(name, [])] for name in KEYS}
    release = fingerprint(build_inputs)
    core_meta = {k: tables["dim_source"][0][k] for k in META}
    if core_meta["release_id"] != release:
        raise ValueError(
            "Base Facts and service Facts must belong to the same NEW release"
        )
    core_meta["config_fingerprint"] = fingerprint(
        {
            "base": core_meta["config_fingerprint"],
            "services": build_inputs["service_config_sha256"],
        }
    )
    for name, rows in tables.items():
        if name not in CALENDARS:
            for row in rows:
                row["config_fingerprint"] = core_meta["config_fingerprint"]
    meta = {**core_meta, "contract_version": VERSION}
    policy = context["policy"]
    registries = {name: {} for name in KEYS}
    for name in ("dim_source", "dim_geography", "bridge_geography_alias"):
        registries[name] = {tuple(r[k] for k in KEYS[name]): r for r in tables[name]}

    def sk(kind, *parts):
        return fingerprint([kind, release, *parts])

    def register(name, row):
        key = tuple(row[k] for k in KEYS[name])
        prior = registries[name].get(key)
        if prior is not None and prior != row:
            raise ValueError(f"Conflicting dimension definition: {name}:{key}")
        registries[name][key] = row

    for name, rows in service_inputs.items():
        expected = build_inputs["silver_inputs"][name]["build_id"]
        if any(r["silver_build_id"] != expected for r in rows):
            raise ValueError(f"Mixed Silver build in {name}")
    for name in ("place_price_observation", "place_rating_aspect_observation"):
        if service_inputs[name]:
            raise ValueError(
                f"M2 inventory declared {name} empty; review grain before extending"
            )

    sources = {r["source_id"]: r["source_sk"] for r in tables["dim_source"]}
    for source in ("foody", "tripadvisor", "vexere"):
        key = sk("source", source)
        sources[source] = key
        register(
            "dim_source",
            {
                "source_sk": key,
                "source_id": source,
                "source_name": source,
                "source_type": "external_provider",
                "is_eligible": True,
                "exclusion_reason": None,
                **core_meta,
            },
        )
    for domain, label in policy["domains"].items():
        register(
            "dim_domain",
            {
                "domain_sk": sk("domain", domain),
                "domain_id": domain,
                "domain_name": label,
                "mapping_status": "catalog_only_no_fact_assignment",
                "is_active": True,
                **meta,
            },
        )
    for mode, label in policy["transport_modes"].items():
        register(
            "dim_transport_mode",
            {
                "mode_sk": sk("transport_mode", mode),
                "mode_code": mode,
                "mode_name": label,
                **meta,
            },
        )

    effective = max(r["valid_from"] for r in tables["dim_geography"])
    historical_version = policy["historical_geography_version"]

    def historical_geo(geo_id, label, level, parent_id=None):
        key = sk("geography", geo_id, historical_version)
        register(
            "dim_geography",
            {
                "geography_sk": key,
                "geo_id": geo_id,
                "geo_name": label,
                "geo_level": level,
                "parent_geo_id": parent_id,
                "coverage_tier": None,
                "resolution_status": "governed_reporting_catalog",
                "valid_from": effective,
                "valid_to": None,
                "is_current": True,
                "geography_version": historical_version,
                "geo_kind": "reporting_region"
                if level == "region"
                else "historical_province",
                "parent_geography_sk": sk("geography", parent_id, historical_version)
                if parent_id
                else None,
                "geography_basis": policy["historical_geography_basis"],
                **core_meta,
            },
        )
        return key

    for province in context["foody_mapping"].values():
        region_id = "vn63-region:" + province["region_id"]
        historical_geo(region_id, province["region_name"], "region")
        historical_geo(
            province["province_id"], province["province_name"], "province", region_id
        )
    travel = {r["geo_name"]: r["geography_sk"] for r in tables["dim_geography"]}

    def alias(source, label, key, role, namespace, version, basis):
        if not label:
            return
        mapping_id = sk("m2_geo_alias", source, label, role, namespace, version)
        register(
            "bridge_geography_alias",
            {
                "mapping_id": mapping_id,
                "source_sk": sources[source],
                "alias_namespace": namespace,
                "source_label": label,
                "source_geography_version": version,
                "role_code": role,
                "geography_sk": key,
                "mapping_status": "source_label_reporting_only"
                if key
                else "unresolved",
                "mapping_method": basis,
                "mapping_version": VERSION,
                "evidence_uri": "repo:" + policy["foody_mapping"]
                if source == "foody"
                else "repo:configs/geography/province_aliases.yaml",
                "evidence_hash": build_inputs["resource_sha256"][
                    policy["foody_mapping"]
                    if source == "foody"
                    else "configs/geography/province_aliases.yaml"
                ],
                **core_meta,
            },
        )

    def resolve_travel(source, value, role):
        normalized = normalize_province(value, context["province_rules"])
        key = travel.get(normalized["province_canonical"])
        alias(
            source,
            value,
            key,
            role,
            "source_label",
            context["province_rules"].version,
            normalized["province_match_method"],
        )
        return key, "source_label_reporting_only" if key else "unresolved"

    dates = {r["date_sk"]: r for r in tables["dim_date"]}
    months = {r["month_sk"]: r for r in tables["dim_month"]}

    def day_key(value, timestamp=False):
        if value is None:
            return None
        if timestamp:
            value = (utc(value) + timedelta(hours=7)).date()
        if type(value) is not date or not 2020 <= value.year <= 2100:
            raise ValueError("Expected supported source DATE, not inferred/crawl time")
        key = date_key(value)
        dates[key] = {
            "date_sk": key,
            "calendar_date": value,
            "calendar_year": value.year,
            "calendar_quarter": (value.month - 1) // 3 + 1,
            "calendar_month": value.month,
            "month_start": value.replace(day=1),
            "contract_version": core_meta["contract_version"],
            "built_at": core_meta["built_at"],
        }
        return key

    def place_row(
        source, key, identity, name, kind, address, district, province, lat, lon, url
    ):
        place_sk = sk("source_place", source, key)
        register(
            "dim_source_place",
            {
                "source_place_sk": place_sk,
                "source_sk": sources[source],
                "source_place_key": key,
                "identity_basis": identity,
                "place_name_raw": name,
                "place_type_raw": kind,
                "address_raw": address,
                "district_raw": district,
                "province_raw": province,
                "latitude": lat,
                "longitude": lon,
                "source_url": url,
                **meta,
            },
        )
        return place_sk

    def observation(source, place_sk, obs_id, source_record, geo, geo_status, **values):
        row = {
            "place_observation_sk": sk("place_observation", source, obs_id),
            "source_sk": sources[source],
            "source_place_sk": place_sk,
            "entity_sk": None,
            "geography_sk": geo,
            "domain_sk": None,
            "source_observation_id": obs_id,
            "recorded_date_sk": None,
            "observed_date_sk": None,
            "observed_at_utc": None,
            "time_basis": "source_observation_time_unknown",
            "geography_mapping_status": geo_status,
            "rating": None,
            "rating_scale": None,
            "rating_valid": False,
            "source_review_count": None,
            "price_min": None,
            "price_max": None,
            "currency": None,
            "price_unit_raw": None,
            "price_valid": False,
            "latitude": None,
            "longitude": None,
            "coordinate_status": "unknown",
            "source_record_sk": source_record,
            "source_url": None,
            **meta,
            **values,
        }
        tables["fact_place_observation"].append(row)

    foody_counts = Counter()
    unique(service_inputs["foody_place_observation"], ("observation_sk",), "foody")
    for row in service_inputs["foody_place_observation"]:
        label = row["province_raw"] or row["city_raw"]
        province = context["foody_mapping"].get(label)
        if not province:
            raise ValueError(
                "Foody label is absent from the pinned historical crosswalk"
            )
        projected = project_record(
            row, province, context["geometries"][province["province_id"]]
        )
        geo_sk = sk("geography", province["province_id"], historical_version)
        alias(
            "foody",
            label,
            geo_sk,
            "place_reporting_province",
            "source_province_label",
            historical_version,
            province["mapping_basis"],
        )
        url = row["source_url"]
        place = place_row(
            "foody",
            url or row["source_record_sk"],
            "source_url" if url else "observation_scoped",
            row["name"],
            row["entity_type_raw"],
            row["address"],
            row["district_raw"],
            row["province_raw"],
            projected["latitude"],
            projected["longitude"],
            url,
        )
        observation(
            "foody",
            place,
            row["observation_sk"],
            row["source_record_sk"],
            geo_sk,
            "source_label_reporting_only",
            rating=projected["rating_source"],
            rating_scale=row["rating_scale"],
            rating_valid=projected["rating_valid"],
            source_review_count=row["review_count"],
            price_min=projected["price_min_source"],
            price_max=projected["price_max_source"],
            currency=row["currency"],
            price_valid=projected["price_valid"],
            latitude=projected["latitude"],
            longitude=projected["longitude"],
            coordinate_status=projected["location_status"],
            source_url=url,
        )
        foody_counts["places"] += 1
        foody_counts["priced"] += projected["price_valid"]
        foody_counts["rated"] += projected["rating_valid"]
        foody_counts["priced_and_rated"] += (
            projected["price_valid"] and projected["rating_valid"]
        )
        foody_counts["mapped"] += (
            projected["location_status"] == "inside_source_province_boundary"
        )

    records = {
        k[0]: r
        for k, r in unique(
            service_inputs["source_record"], ("source_record_sk",), "records"
        ).items()
    }
    mappings = {
        k[0]: r
        for k, r in unique(
            service_inputs["source_record_place"], ("source_record_sk",), "record_place"
        ).items()
    }
    current = [r for r in service_inputs["source_place"] if r["is_current"]]
    places = {
        k[0]: r for k, r in unique(current, ("place_id",), "current_places").items()
    }
    trip_places = {}
    for place_id, row in places.items():
        if row["source_id"] != "tripadvisor":
            raise ValueError("Source-place provider mismatch")
        record = records.get(row["first_seen_source_record_sk"])
        if record is None or record["source_id"] != "tripadvisor":
            raise ValueError("Source place has no matching source record")
        lat, lon, coordinate_status = coordinates(row["latitude"], row["longitude"])
        place = place_row(
            "tripadvisor",
            place_id,
            "validated_source_place_id",
            row["place_name"],
            row["place_type_raw"],
            row["address_raw"],
            row["district_raw"],
            row["province_raw"],
            lat,
            lon,
            record["source_uri"],
        )
        geo, status = resolve_travel(
            "tripadvisor", row["province_raw"], "place_reporting_geography"
        )
        trip_places[place_id] = (place, geo, status, lat, lon, coordinate_status)

    def check_place(record_sk, place_id):
        mapping = mappings.get(record_sk)
        if (
            record_sk not in records
            or place_id not in trip_places
            or mapping is None
            or mapping["place_id"] != place_id
            or mapping["mapping_status"] != "resolved"
        ):
            raise ValueError(
                "Unresolved/inconsistent review or rating source-place mapping"
            )
        return trip_places[place_id]

    unique(
        service_inputs["place_rating_observation"],
        ("rating_observation_sk",),
        "ratings",
    )
    for row in service_inputs["place_rating_observation"]:
        place, geo, status, lat, lon, coordinate_status = check_place(
            row["source_record_sk"], row["place_id"]
        )
        rating = row["rating"] if finite(row["rating"]) else None
        scale = row["rating_scale"] if finite(row["rating_scale"]) else None
        # The current input declares unvalidated_scale. Preserve it, do not infer /5.
        valid = bool(
            row["quality_status"] == "valid"
            and rating is not None
            and scale is not None
            and scale > 0
            and 0 <= rating <= scale
        )
        observed = (
            utc(row["observed_at_utc"]) if row["observed_at_utc"] is not None else None
        )
        observation(
            "tripadvisor",
            place,
            row["rating_observation_sk"],
            row["source_record_sk"],
            geo,
            status,
            rating=rating,
            rating_scale=scale,
            rating_valid=valid,
            source_review_count=row["review_count"],
            latitude=lat,
            longitude=lon,
            coordinate_status=coordinate_status,
            source_url=records[row["source_record_sk"]]["source_uri"],
            observed_at_utc=observed,
            observed_date_sk=day_key(observed, True),
            time_basis="source_observed_timestamp"
            if observed
            else "source_observation_time_unknown",
        )

    reviews = {
        k[0]: r
        for k, r in unique(service_inputs["review"], ("review_sk",), "reviews").items()
    }
    corpus = fingerprint(
        [
            "review_occurrence_corpus",
            build_inputs["silver_inputs"]["review"],
            sorted((k, r["enrichment_generation_id"]) for k, r in reviews.items()),
        ]
    )
    review_counts, dated_counts = Counter(), Counter()
    for row in reviews.values():
        place, *_ = check_place(row["source_record_sk"], row["place_id"])
        review_counts[place] += 1
        dated_counts[place] += row["review_created_at_utc"] is not None
    identity_basis = "distinct_silver_review_sk_occurrence_not_global_people"
    for place, geo, status, *_ in trip_places.values():
        tables["fact_review_corpus_snapshot"].append(
            {
                "review_corpus_sk": sk("review_corpus", place, corpus),
                "source_sk": sources["tripadvisor"],
                "source_place_sk": place,
                "entity_sk": None,
                "geography_sk": geo,
                "domain_sk": None,
                "corpus_id": corpus,
                "recorded_date_sk": None,
                "eligible_review_count": review_counts[place],
                "dated_review_count": dated_counts[place],
                "review_identity_basis": identity_basis,
                "time_basis": "review_snapshot_not_posted_time_series",
                "geography_mapping_status": status,
                **meta,
            }
        )

    aspect_buckets = defaultdict(lambda: {"reviews": set(), "mentions": 0})
    unique(
        service_inputs["review_aspect_sentiment"],
        ("review_sk", "enrichment_generation_id", "aspect_code"),
        "review_aspects",
    )
    for row in service_inputs["review_aspect_sentiment"]:
        review = reviews.get(row["review_sk"])
        if (
            review is None
            or review["enrichment_generation_id"] != row["enrichment_generation_id"]
        ):
            raise ValueError("Aspect does not match the exact generation of its review")
        code = row["aspect_code"]
        if code not in policy["aspect_labels"] or row["taxonomy_version"] != "1.1.0":
            raise ValueError("Unrecognized aspect taxonomy; review before mapping")
        aspect = sk(
            "aspect", code, row["taxonomy_version"], row["taxonomy_mapping_fingerprint"]
        )
        register(
            "dim_aspect",
            {
                "aspect_sk": aspect,
                "aspect_code": code,
                "aspect_name": policy["aspect_labels"][code],
                "taxonomy_version": row["taxonomy_version"],
                "taxonomy_mapping_fingerprint": row["taxonomy_mapping_fingerprint"],
                **meta,
            },
        )
        place, geo, status, *_ = trip_places[review["place_id"]]
        count = row["mention_count"]
        if type(count) is not int or count <= 0:
            raise ValueError("Aspect mention count must be positive")
        bucket = aspect_buckets[
            (place, geo, status, aspect, row["enrichment_generation_id"])
        ]
        bucket["reviews"].add(row["review_sk"])
        bucket["mentions"] += count
    for (place, geo, status, aspect, generation), bucket in sorted(
        aspect_buckets.items(), key=lambda p: str(p[0])
    ):
        tables["fact_review_aspect_snapshot"].append(
            {
                "review_aspect_sk": sk(
                    "review_aspect", place, corpus, aspect, generation
                ),
                "source_sk": sources["tripadvisor"],
                "source_place_sk": place,
                "entity_sk": None,
                "geography_sk": geo,
                "domain_sk": None,
                "aspect_sk": aspect,
                "corpus_id": corpus,
                "enrichment_generation_id": generation,
                "recorded_date_sk": None,
                "aspect_review_count": len(bucket["reviews"]),
                "mention_count": bucket["mentions"],
                "review_identity_basis": identity_basis,
                "geography_mapping_status": status,
                **meta,
            }
        )

    operator_names = defaultdict(set)
    unique(service_inputs["vexere_offer"], ("offer_sk",), "offers")
    for row in service_inputs["vexere_offer"]:
        if not (
            row["route_screening_status"] == "accepted"
            and row["quality_codes"] == []
            and row["price_vnd"] is not None
            and row["price_vnd"] > 0
            and row["duration_min"] is not None
            and row["duration_min"] > 0
        ):
            continue
        mode = row["transport_type"]
        if mode not in policy["transport_modes"]:
            raise ValueError("Unknown transport mode")
        operator = source_name(row["operator_name"])
        operator_sk, service = None, None
        if mode == "train":
            match = re.search(r"\b(?:SE|SNT|SPT|SQN|TN)\s*\d+\b", operator or "", re.I)
            service = re.sub(r"\s+", "", match.group()).upper() if match else None
        elif operator:
            operator_key = operator.casefold()
            operator_sk = sk("operator", "vexere", operator_key)
            operator_names[(operator_sk, operator_key)].add(operator)
        origin, origin_status = resolve_travel(
            "vexere", row["requested_origin"], "origin_requested"
        )
        destination, destination_status = resolve_travel(
            "vexere", row["requested_destination"], "destination_requested"
        )
        observed = (
            utc(row["collected_at_utc"])
            if row["collected_at_utc"] is not None
            else None
        )
        tables["fact_transport_offer_snapshot"].append(
            {
                "transport_offer_sk": sk("transport_offer", row["offer_sk"]),
                "source_sk": sources["vexere"],
                "domain_sk": None,
                "source_offer_id": row["offer_sk"],
                "requested_origin_raw": row["requested_origin"],
                "requested_destination_raw": row["requested_destination"],
                "operator_sk": operator_sk,
                "mode_sk": sk("transport_mode", mode),
                "origin_geography_sk": origin,
                "destination_geography_sk": destination,
                "departure_date_sk": day_key(row["departure_date"]),
                "observed_date_sk": day_key(observed, True),
                "observed_at_utc": observed,
                "service_code_raw": service,
                "vehicle_type_raw": row["vehicle_type"],
                "operator_name_raw": row["operator_name"],
                "pickup_raw": row["pickup_raw"],
                "dropoff_raw": row["dropoff_raw"],
                "price_vnd": row["price_vnd"],
                "duration_min": row["duration_min"],
                "route_screening_status": row["route_screening_status"],
                "route_screening_method": row["route_screening_method"],
                "origin_mapping_status": origin_status,
                "destination_mapping_status": destination_status,
                "time_basis": "source_departure_date_and_collection_time",
                "source_record_sk": row["source_record_sk"],
                "source_url": row["source_url"],
                **meta,
            }
        )
    for (operator_sk, key), names in sorted(operator_names.items()):
        display = min(names)
        register(
            "dim_operator",
            {
                "operator_sk": operator_sk,
                "source_sk": sources["vexere"],
                "operator_key": key,
                "operator_name_raw": display,
                "operator_display_name": display,
                "identity_basis": (
                    "source_name_nfc_whitespace_casefold_not_official_company_registry"
                ),
                **meta,
            },
        )

    # Extend the shared calendar as needed; monthly data stays monthly.
    current_day = min(r["calendar_date"] for r in dates.values())
    end = max(r["calendar_date"] for r in dates.values())
    while current_day <= end:
        day_key(current_day)
        mk = month_key(current_day)
        months[mk] = {
            "month_sk": mk,
            "month_start": current_day.replace(day=1),
            "calendar_year": current_day.year,
            "calendar_quarter": (current_day.month - 1) // 3 + 1,
            "calendar_month": current_day.month,
            "expected_days": calendar.monthrange(current_day.year, current_day.month)[
                1
            ],
            "contract_version": core_meta["contract_version"],
            "built_at": core_meta["built_at"],
        }
        current_day += timedelta(days=1)
    tables["dim_date"] = [dates[k] for k in sorted(dates)]
    tables["dim_month"] = [months[k] for k in sorted(months)]
    for name, values in registries.items():
        if values:
            tables[name] = [values[k] for k in sorted(values)]
    validate_services(tables, release)
    return tables, {
        "release_id": release,
        "table_counts": {k: len(v) for k, v in tables.items()},
        "table_content_fingerprints": {
            k: rows_fingerprint(v) for k, v in tables.items()
        },
        "foody": dict(foody_counts),
        "review_occurrences": len(reviews),
        "review_generation_count": len(
            {r["enrichment_generation_id"] for r in reviews.values()}
        ),
        "review_aspect_occurrences": sum(
            r["aspect_review_count"] for r in tables["fact_review_aspect_snapshot"]
        ),
        "review_aspect_mentions": sum(
            r["mention_count"] for r in tables["fact_review_aspect_snapshot"]
        ),
        "canonical_entities_resolved": 0,
        "domain_assignments": 0,
        "candidate_only": True,
        "product_release_published": False,
    }


def validate_services(tables, release):
    if set(tables) != set(KEYS):
        raise ValueError("Incomplete M2 table set")
    for name, rows in tables.items():
        unique(rows, KEYS[name], name)
        if name not in CALENDARS and any(r["release_id"] != release for r in rows):
            raise ValueError("Mixed release membership")
    validate_candidate({k: tables[k] for k in M1_KEYS}, release)
    for child, local, parent, remote in REFERENCES:
        parent_keys = {
            (None if parent in CALENDARS else r["release_id"], r[remote])
            for r in tables[parent]
        }
        for row in tables[child]:
            if (
                row[local] is not None
                and (None if parent in CALENDARS else row["release_id"], row[local])
                not in parent_keys
            ):
                raise ValueError(f"Orphan FK: {child}.{local}")
    place_source = {
        r["source_place_sk"]: r["source_sk"] for r in tables["dim_source_place"]
    }
    corpus = {
        (r["source_place_sk"], r["corpus_id"]): r["eligible_review_count"]
        for r in tables["fact_review_corpus_snapshot"]
    }
    for name in (
        "fact_place_observation",
        "fact_review_corpus_snapshot",
        "fact_review_aspect_snapshot",
    ):
        for row in tables[name]:
            if (
                row["source_sk"] != place_source[row["source_place_sk"]]
                or row["entity_sk"] is not None
                or row["domain_sk"] is not None
            ):
                raise ValueError("Unverified entity/domain or mismatched source place")
            if name == "fact_review_aspect_snapshot":
                total = corpus[(row["source_place_sk"], row["corpus_id"])]
                if (
                    not 0 < row["aspect_review_count"] <= total
                    or row["mention_count"] < row["aspect_review_count"]
                ):
                    raise ValueError("Aspect numerator exceeds corpus denominator")
    modes = {r["mode_sk"]: r["mode_code"] for r in tables["dim_transport_mode"]}
    operators = {r["operator_sk"]: r["source_sk"] for r in tables["dim_operator"]}
    provider = {r["source_id"]: r["source_sk"] for r in tables["dim_source"]}
    for row in tables["fact_review_corpus_snapshot"]:
        if not 0 <= row["dated_review_count"] <= row["eligible_review_count"]:
            raise ValueError("Invalid corpus count/dated denominator")
    for row in tables["fact_place_observation"]:
        if row["price_valid"] and not (
            finite(row["price_min"])
            and finite(row["price_max"])
            and 0 <= row["price_min"] <= row["price_max"]
            and row["currency"] == "VND"
        ):
            raise ValueError("Invalid verified price measure")
        if row["rating_valid"] and not (
            finite(row["rating"])
            and finite(row["rating_scale"])
            and row["rating_scale"] > 0
            and 0 <= row["rating"] <= row["rating_scale"]
        ):
            raise ValueError("Invalid verified rating measure")
    for row in tables["fact_transport_offer_snapshot"]:
        if (
            row["source_sk"] != provider["vexere"]
            or row["operator_sk"] is not None
            and operators[row["operator_sk"]] != row["source_sk"]
            or row["price_vnd"] <= 0
            or row["duration_min"] <= 0
            or row["route_screening_status"] != "accepted"
        ):
            raise ValueError("Invalid transport source/operator/eligibility")
        if modes[row["mode_sk"]] == "train" and row["operator_sk"] is not None:
            raise ValueError("Train service code was incorrectly promoted to operator")
