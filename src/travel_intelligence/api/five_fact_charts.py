"""Pinned V5 measurements with explicit, retained source presentation context."""

import json
import logging
import os
import re
from pathlib import Path

from fastapi import FastAPI

from travel_intelligence.api.config import ApiSettings
from travel_intelligence.api.database import GoldReadinessError, ReadOnlyDatabase
from travel_intelligence.gold.analytical_model import PRIMARY_FACTS


class FiveFactCharts:
    def __init__(
        self,
        database: ReadOnlyDatabase,
        settings: ApiSettings,
        manifest_path: str | Path,
    ) -> None:
        self.database, self.settings = database, settings
        raw = json.loads(Path(manifest_path).read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            raise GoldReadinessError("Five-Fact manifest must be an object")
        required = set(PRIMARY_FACTS) | {"dim_source", "dim_date"}
        if (
            raw.get("schema_version") != "five-fact-charts-v1"
            or raw.get("namespace") != "travel.gold_candidate_conformed_v5"
            or not isinstance(raw.get("release_id"), str)
            or not re.fullmatch(r"sha256:[0-9a-f]{64}", raw["release_id"])
            or not isinstance(raw.get("snapshots"), dict)
            or not isinstance(raw.get("expected_rows"), dict)
            or set(raw.get("snapshots", {})) != required
            or set(raw.get("expected_rows", {})) != required
        ):
            raise GoldReadinessError("Invalid five-Fact chart manifest")
        for name, pin in raw["snapshots"].items():
            if (
                not isinstance(pin, str)
                or not pin.isdigit()
                or not 0 < int(pin) < 2**63
            ):
                raise GoldReadinessError("Invalid five-Fact snapshot")
            if type(raw["expected_rows"][name]) is not int:
                raise GoldReadinessError("Invalid five-Fact row count")
        ref = raw.get("transport_reference")
        if ref is not None and (
            not isinstance(ref, dict)
            or not re.fullmatch(r"sha256:[0-9a-f]{64}", str(ref.get("release_id")))
            or ref["release_id"] == raw["release_id"]
            or not re.fullmatch(r"[1-9][0-9]{0,18}", str(ref.get("snapshot_id")))
            or int(ref["snapshot_id"]) >= 2**63
            or ref.get("expected_rows") != 146
        ):
            raise GoldReadinessError("Invalid transport supplement")
        self.manifest = raw

    def ctes(self, *names: str) -> tuple[str, list]:
        queries, parameters = [], []
        for name in names:
            pin = self.manifest["snapshots"][name]
            query = (
                f"SELECT * FROM {self.manifest['namespace']}.{name} FOR VERSION AS OF ?"
            )
            parameters.append(int(pin))
            if name != "dim_date":
                query += " WHERE release_id = ?"
                parameters.append(self.manifest["release_id"])
            queries.append(f"{name} AS ({query})")
        return "WITH " + ",\n".join(queries), parameters

    def metadata(self, fact: str) -> dict:
        return {
            "gold_build_id": self.manifest["release_id"],
            "gold_snapshot_id": self.manifest["snapshots"][fact],
            "gold_release_id": self.manifest["release_id"],
            "primary_fact": fact,
            "serving_backend": "five_primary_facts_v5",
        }

    def transport(self) -> list[dict]:
        cte, params = self.ctes("fact_transport_offer_snapshot", "dim_date")
        return self.database.fetch_all(
            cte
            + """
            SELECT f.source_offer_id AS offer_sk,
                f.requested_origin_raw AS requested_origin,
                f.requested_destination_raw AS requested_destination,
                f.pickup_raw, f.dropoff_raw, f.transport_type,
                f.operator_name_raw AS operator_name,
                d.calendar_date AS departure_date,
                f.observed_at_utc AS collected_at_utc,
                f.price_vnd, f.duration_min, f.source_url, f.route_screening_method
            FROM fact_transport_offer_snapshot f
            LEFT JOIN dim_date d ON f.departure_date_sk = d.date_sk
            ORDER BY requested_destination, price_vnd, offer_sk
            """,
            params,
        )

    def reference_fares(self) -> list[dict]:
        ref = self.manifest.get("transport_reference")
        if not ref:
            return []
        return self.database.fetch_all(
            f"""
            SELECT source_offer_id AS offer_sk,
                   requested_origin_raw AS requested_origin,
                   requested_destination_raw AS requested_destination,
                   operator_name_raw AS operator_name, transport_type,
                   observed_at_utc AS collected_at_utc, price_vnd, source_url
            FROM {self.manifest["namespace"]}.fact_transport_offer_snapshot
            FOR VERSION AS OF ?
            WHERE release_id = ? AND route_screening_status = 'reference_fare'
              AND departure_date_sk IS NULL AND duration_min IS NULL
              AND observed_at_utc IS NOT NULL AND price_vnd > 0
            ORDER BY requested_destination, price_vnd, offer_sk
            """,
            [int(ref["snapshot_id"]), ref["release_id"]],
        )

    def foody_map(self, snapshot: str, build: str) -> list[dict]:
        cte, params = self.ctes("fact_place_observation", "dim_source")
        return self.database.fetch_all(
            cte
            + """
            SELECT f.source_observation_id AS observation_sk,
                m.province_id, m.province_name, m.region_id, m.region_name,
                m.name, m.address, f.source_url,
                f.source_review_count AS review_count,
                f.rating AS rating_source, f.rating_valid,
                f.price_min AS price_min_source, f.price_max AS price_max_source,
                f.price_valid, f.latitude, f.longitude,
                f.coordinate_status AS location_status, m.boundary_sha256
            FROM fact_place_observation f
            JOIN dim_source s ON f.source_sk = s.source_sk AND s.source_id = 'foody'
            JOIN travel.gold_v2.fact_foody_map_place FOR VERSION AS OF ? m
                ON f.source_observation_id = m.observation_sk
            WHERE m.gold_build_id = ?
            ORDER BY province_id, name, observation_sk
            """,
            [*params, int(snapshot), build],
        )

    def foody_price(self, snapshot: int, build: str) -> list[dict]:
        cte, params = self.ctes("fact_place_observation", "dim_source")
        return self.database.fetch_all(
            cte
            + """
            SELECT f.source_observation_id AS observation_sk,
                c.name, c.address, c.province_raw, c.city_raw, c.district_raw,
                f.rating AS rating_source, f.rating_scale,
                f.source_review_count AS review_count,
                f.price_min AS price_min_source, f.price_max AS price_max_source,
                (f.price_min + f.price_max) / 2.0 AS price_midpoint_vnd,
                f.currency, f.source_url
            FROM fact_place_observation f
            JOIN dim_source s ON f.source_sk = s.source_sk AND s.source_id = 'foody'
            JOIN travel.gold_v2.fact_foody_price_rating FOR VERSION AS OF ? c
                ON f.source_observation_id = c.observation_sk
            WHERE c.gold_build_id = ?
            ORDER BY province_raw, name, observation_sk
            """,
            [*params, snapshot, build],
        )

    def foody_geography(self, snapshot: int, build: str) -> list[dict]:
        from travel_intelligence.gold.foody_map import province_summary

        measures = {
            r["province_id"]: r
            for r in province_summary(
                self.foody_map(
                    os.environ["FOODY_MAP_SNAPSHOT_ID"],
                    os.environ["FOODY_MAP_BUILD_ID"],
                )
            )
        }
        rows = self.database.fetch_all(
            """
            SELECT c.province_id, c.province_name, c.region_id, c.region_name,
                c.silver_build_id, c.silver_snapshot_id, c.mapping_sha256,
                c.geography_version
            FROM travel.gold_v2.fact_foody_province FOR VERSION AS OF ? c
            WHERE c.gold_build_id = ? ORDER BY c.province_id
            """,
            [snapshot, build],
        )
        for row in rows:
            group = measures.get(row["province_id"], {})
            row.update(
                {
                    "place_count": group.get("place_count", 0),
                    "rated_place_count": group.get("rated_place_count", 0),
                    "rating_sum": group.get("rating_sum"),
                    "priced_place_count": group.get("priced_place_count", 0),
                }
            )
        if set(measures) - {row["province_id"] for row in rows}:
            raise GoldReadinessError("Unresolved province context")
        return rows

    def aspects(self, filters: str, values: list) -> list[dict]:
        cte, params = self.ctes("fact_review_aspect_snapshot", "dim_source")
        settings = self.settings
        return self.database.fetch_all(
            cte
            + f"""
            , f AS (
                SELECT source_place_key AS place_id, aspect_code,
                    sum(aspect_review_count) AS aspect_review_count,
                    sum(mention_count) AS total_mention_count
                FROM fact_review_aspect_snapshot a
                JOIN dim_source s ON a.source_sk=s.source_sk
                WHERE s.source_id='tripadvisor'
                GROUP BY source_place_key, aspect_code
            ), d AS (
                SELECT * FROM travel.gold_v2.dim_place FOR VERSION AS OF ?
            ), support AS (
                SELECT * FROM travel.gold_v2.fact_place_aspect FOR VERSION AS OF ?
                WHERE gold_build_id = ?
            )
            SELECT f.aspect_code, sum(f.aspect_review_count) AS aspect_review_count,
                sum(s.positive_review_count) AS positive_review_count,
                sum(s.neutral_review_count) AS neutral_review_count,
                sum(s.negative_review_count) AS negative_review_count,
                sum(f.total_mention_count) AS total_mention_count
            FROM f JOIN d ON f.place_id=d.place_id
            JOIN support s ON f.place_id=s.place_id AND f.aspect_code=s.aspect_code
            WHERE {filters}
            GROUP BY f.aspect_code ORDER BY aspect_review_count DESC, f.aspect_code
            """,
            [
                *params,
                settings.tripadvisor_dim_place_snapshot,
                settings.tripadvisor_aspect_snapshot,
                settings.tripadvisor_gold_build_id,
                *values,
            ],
        )

    def verify(self) -> None:
        from travel_intelligence.api.routes.foody import BUILD_ID, SNAPSHOT_ID

        for name, expected in self.manifest["expected_rows"].items():
            cte, params = self.ctes(name)
            actual = self.database.fetch_all(
                cte + f" SELECT count(*) AS n FROM {name}",
                params,
            )
            if actual != [{"n": expected}]:
                raise GoldReadinessError("Five-Fact snapshot count mismatch")
        offers = self.transport()
        if ref := self.manifest.get("transport_reference"):
            prices = self.reference_fares()
            if (
                len(prices) != ref["expected_rows"]
                or len({p["offer_sk"] for p in prices}) != len(prices)
                or len({p["collected_at_utc"] for p in prices}) != 1
            ):
                raise GoldReadinessError("Invalid reference fares")
        if len(offers) != 338 or len({r["offer_sk"] for r in offers}) != 338:
            raise GoldReadinessError("Ambiguous transport source grain")
        map_rows = self.foody_map(
            os.environ["FOODY_MAP_SNAPSHOT_ID"], os.environ["FOODY_MAP_BUILD_ID"]
        )
        price_rows = self.foody_price(SNAPSHOT_ID, BUILD_ID)
        for rows, expected in [(map_rows, 2855), (price_rows, 2479)]:
            if (
                len(rows) != expected
                or len({r["observation_sk"] for r in rows}) != expected
            ):
                raise GoldReadinessError("Incomplete/ambiguous Foody context mapping")
        cte, params = self.ctes("fact_review_aspect_snapshot", "dim_source")
        check = self.database.fetch_all(
            cte
            + """
            , f AS (
                SELECT source_place_key AS place_id, aspect_code,
                    sum(aspect_review_count) AS reviews,
                    sum(mention_count) AS mentions
                FROM fact_review_aspect_snapshot a
                JOIN dim_source s ON a.source_sk=s.source_sk
                WHERE s.source_id='tripadvisor'
                GROUP BY source_place_key, aspect_code
            ), support AS (
                SELECT * FROM travel.gold_v2.fact_place_aspect FOR VERSION AS OF ?
                WHERE gold_build_id = ?
            )
            SELECT count_if(f.place_id IS NULL OR s.place_id IS NULL OR
                f.reviews IS DISTINCT FROM s.aspect_review_count OR
                f.mentions IS DISTINCT FROM s.total_mention_count) AS errors
            FROM f FULL JOIN support s ON f.place_id=s.place_id
                AND f.aspect_code=s.aspect_code
            """,
            [
                *params,
                self.settings.tripadvisor_aspect_snapshot,
                self.settings.tripadvisor_gold_build_id,
            ],
        )
        if check != [{"errors": 0}]:
            raise GoldReadinessError("Aspect support context is incompatible")


def initialize_five_fact_charts(app: FastAPI) -> None:
    app.state.five_fact_charts = None
    settings = app.state.settings
    if not getattr(settings, "five_fact_charts_enabled", False):
        return
    try:
        charts = FiveFactCharts(
            app.state.database, settings, settings.five_fact_charts_manifest
        )
        analytics = app.state.business_analytics
        if (
            analytics is None
            or analytics.release.release_id != charts.manifest["release_id"]
        ):
            raise GoldReadinessError("Five Fact groups must use the same release")
        charts.verify()
    except (GoldReadinessError, ValueError, OSError, KeyError):
        logging.getLogger(__name__).exception(
            "Five-Fact chart candidate unavailable; retaining prior serving adapters"
        )
        return
    app.state.five_fact_charts = charts
