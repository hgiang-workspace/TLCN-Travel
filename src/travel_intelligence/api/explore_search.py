"""Bridge the published review corpus to current canonical places by source URL."""

import logging
import math
from collections import defaultdict
from dataclasses import dataclass

from travel_intelligence.api.database import GoldReadinessError
from travel_intelligence.api.semantic_entities import enrich_entities, tripadvisor_url
from travel_intelligence.qdrant.search import SemanticUnavailable

logger = logging.getLogger(__name__)
RETRIEVAL_LIMIT = 100


@dataclass
class PlaceMatches:
    scores: dict[str, float]
    metadata: dict
    unmapped: int = 0
    ambiguous: int = 0
    limited: bool = False


def retrieve_matches(
    service, database, settings, pins, eligible_sql, parameters, query
):
    metadata = service.query_metadata()
    source_pin = settings.tripadvisor_source_record_snapshot
    if source_pin is None:
        raise GoldReadinessError("TripAdvisor source snapshot is not configured")
    rows = database.fetch_all(
        f"""
        WITH eligible AS ({eligible_sql}), review_sources AS (
            SELECT DISTINCT r.place_id AS legacy_place_id,
                   sr.source_record_sk, sr.source_uri
            FROM travel.silver_v2.review FOR VERSION AS OF ? r
            JOIN travel.silver_v2.source_record FOR VERSION AS OF ? sr
              ON sr.source_record_sk=r.source_record_sk
            WHERE r.silver_build_id=? AND sr.silver_build_id=?
              AND sr.source_id='tripadvisor'
        )
        SELECT s.*, m.place_id AS mapped_place_id, e.place_id AS canonical_place_id
        FROM review_sources s
        LEFT JOIN travel.silver_v2.tripadvisor_place FOR VERSION AS OF ? t
          ON t.source_url=s.source_uri
        LEFT JOIN travel.silver_v2.place_source_mapping FOR VERSION AS OF ? m
          ON m.source='tripadvisor' AND m.source_key=t.place_id
        LEFT JOIN eligible e ON e.place_id=m.place_id
    """,
        [
            *parameters,
            metadata["silver_snapshots"]["review"],
            source_pin,
            metadata["silver_build_id"],
            metadata["silver_build_id"],
            pins["tripadvisor"],
            pins["mapping"],
        ],
    )
    if not rows:
        raise GoldReadinessError("Published review source snapshot cannot be resolved")
    records, unmapped, ambiguous = defaultdict(list), set(), set()
    for row in rows:
        key = row["source_record_sk"]
        if row["mapped_place_id"] is None or tripadvisor_url(row["source_uri"]) is None:
            unmapped.add(key)
        else:
            records[key].append(row)
    bridge = {}
    for key, group in records.items():
        if (
            len({(r["mapped_place_id"], r["source_uri"]) for r in group}) != 1
            or key in unmapped
        ):
            ambiguous.add(key)
            continue
        for row in group:
            if row["canonical_place_id"] is not None:
                bridge[(key, row["legacy_place_id"])] = (
                    row["canonical_place_id"],
                    row["source_uri"],
                )
    logger.info(
        "Semantic source bridge: eligible=%d unmapped=%d ambiguous=%d",
        len({key[0] for key in bridge}),
        len(unmapped),
        len(ambiguous),
    )
    matches = PlaceMatches({}, metadata, len(unmapped), len(ambiguous))
    if not bridge:
        return matches
    result = service.search(
        query,
        "both",
        RETRIEVAL_LIMIT,
        source_record_sks=sorted({key[0] for key in bridge}),
        expected_generation=metadata["active_generation"],
    )
    for field in (
        "active_generation",
        "silver_build_id",
        "silver_snapshots",
        "model_fingerprint",
        "config_fingerprint",
    ):
        if result[field] != metadata[field]:
            raise SemanticUnavailable("semantic corpus changed during mapping")
    matches.limited = any(
        len(result[role]) == RETRIEVAL_LIMIT for role in ("reviews", "aspects")
    )
    result = enrich_entities(database, settings, result)
    for hit in [*result["reviews"], *result["aspects"]]:
        identity = bridge.get((hit["source_record_sk"], hit["place_id"]))
        if (
            identity is None
            or hit["source_id"] != "tripadvisor"
            or identity[1] != hit["source_url"]
        ):
            raise SemanticUnavailable(
                "result does not match the eligible source record"
            )
        score = float(hit["score"])
        if not math.isfinite(score):
            raise SemanticUnavailable("invalid semantic score")
        place_id = identity[0]
        matches.scores[place_id] = max(score, matches.scores.get(place_id, score))
    return matches
