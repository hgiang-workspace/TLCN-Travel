"""Resolve exact semantic review occurrences to pinned TripAdvisor entities."""

from urllib.parse import urlsplit

from travel_intelligence.api.database import GoldReadinessError


def tripadvisor_url(value):
    """Return the original URL unchanged only for verified supported hosts."""
    if not isinstance(value, str):
        return None
    try:
        parsed = urlsplit(value)
        host = (parsed.hostname or "").lower()
        allowed = any(
            host == domain or host.endswith("." + domain)
            for domain in ("tripadvisor.com", "tripadvisor.com.vn")
        )
        return (
            value
            if (
                parsed.scheme in {"http", "https"}
                and allowed
                and not parsed.username
                and not parsed.password
            )
            else None
        )
    except ValueError:
        return None


def enrich_entities(database, settings, result, *, image_urls_for=None):
    hits = [*result["reviews"], *result["aspects"]]
    if not hits:
        return result
    source_pin = settings.tripadvisor_source_record_snapshot
    if source_pin is None:
        raise GoldReadinessError("TripAdvisor source snapshot is not configured")
    reviews = {}
    for hit in hits:
        identity = (hit["place_id"], hit["source_record_sk"])
        if hit["review_id"] in reviews and reviews[hit["review_id"]] != identity:
            raise GoldReadinessError("Conflicting review entity identity")
        reviews[hit["review_id"]] = identity
    placeholders = ", ".join("?" for _ in reviews)
    rows = database.fetch_all(
        f"""SELECT r.review_sk, r.place_id, r.source_record_sk, r.review_text,
                   d.place_name, sr.source_uri, sr.payload_hash
            FROM travel.silver_v2.review FOR VERSION AS OF ? r
            JOIN travel.silver_v2.source_record FOR VERSION AS OF ? sr
              ON sr.source_record_sk = r.source_record_sk
            JOIN travel.gold_v2.dim_place FOR VERSION AS OF ? d
              ON d.place_id = r.place_id
            WHERE r.silver_build_id = ? AND sr.silver_build_id = ?
              AND sr.source_id = 'tripadvisor' AND d.source_id = 'tripadvisor'
              AND r.review_sk IN ({placeholders})""",
        (
            result["silver_snapshots"]["review"],
            source_pin,
            settings.tripadvisor_dim_place_snapshot,
            result["silver_build_id"],
            result["silver_build_id"],
            *reviews,
        ),
    )
    resolved = {}
    for row in rows:
        key = row["review_sk"]
        if key in resolved or reviews.get(key) != (
            row["place_id"],
            row["source_record_sk"],
        ):
            raise GoldReadinessError("Ambiguous review entity mapping")
        resolved[key] = row
    if set(resolved) != set(reviews):
        raise GoldReadinessError("Missing pinned review entity mapping")
    for hit in hits:
        row = resolved[hit["review_id"]]
        source_url = tripadvisor_url(row["source_uri"])
        if source_url is None:
            # No guessed or placeholder links; unsupported identity fails closed.
            raise GoldReadinessError("TripAdvisor source URL is unavailable")
        image_urls = image_urls_for(source_url, row.get("payload_hash")) if image_urls_for else []
        hit.update(
            place_name=row["place_name"],
            source_url=source_url,
            review_text=row["review_text"],
            image_urls=image_urls,
            image_url=image_urls[0] if image_urls else None,
        )
    return result
