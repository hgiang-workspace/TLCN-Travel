"""Environment configuration for the minimal FastAPI application."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field


def _integer(name: str, default: int) -> int:
    raw = os.getenv(name, str(default))
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer") from exc
    if value <= 0:
        raise ValueError(f"{name} must be positive")
    return value


def dashboard_gold_pin(prefix: str, request=None) -> tuple[int, str]:
    if request is not None:
        release = current_release(request, prefix.lower())
        if release is not None:
            return release["snapshot_id"], release["input_version"]
    snapshot = os.getenv(f"{prefix}_GOLD_SNAPSHOT_ID", "").strip()
    build = os.getenv(f"{prefix}_GOLD_BUILD_ID", "").strip()
    if (
        re.fullmatch(r"[0-9]{1,19}", snapshot) is None
        or not 0 < int(snapshot) <= 2**63 - 1
        or re.fullmatch(r"sha256:[0-9a-f]{64}", build) is None
    ):
        from fastapi import HTTPException

        raise HTTPException(
            status_code=503, detail=f"{prefix.title()} Gold release is not pinned"
        )
    return int(snapshot), build


def current_release(request, kind):
    """Pin one committed current snapshot for the entire HTTP request."""
    from fastapi import HTTPException

    from travel_intelligence.api.database import GoldReadinessError
    from travel_intelligence.gold.dashboard_current import target

    settings = getattr(request.app.state, "settings", None)
    if kind not in getattr(settings, "dashboard_current_sources", ()):
        return None
    cache = getattr(request.state, "dashboard_current_releases", {})
    if kind in cache:
        return cache[kind]
    table = target(kind)
    name = table.rsplit(".", 1)[1]
    try:
        refs = request.app.state.database.fetch_all(
            f'SELECT snapshot_id FROM travel.gold_v2."{name}$refs" '
            "WHERE name='main'"
        )
        if len(refs) != 1 or type(refs[0]["snapshot_id"]) is not int:
            raise ValueError("No committed current snapshot")
        sid = refs[0]["snapshot_id"]
        rows = request.app.state.database.fetch_all(
            f'SELECT summary FROM travel.gold_v2."{name}$snapshots" '
            "WHERE snapshot_id=?",
            [sid],
        )
        import json

        metadata = rows[0]["summary"]
        version = metadata["gold.input-version"]
        if re.fullmatch(r"sha256:[0-9a-f]{64}", version) is None:
            raise ValueError("Invalid committed version")
        cache[kind] = {
            "snapshot_id": sid,
            "input_version": version,
            "inputs": json.loads(metadata["gold.input-pins"]),
        }
    except (GoldReadinessError, ValueError, KeyError, IndexError, TypeError) as exc:
        raise HTTPException(503, f"{kind.title()} current fact is unavailable") from exc
    request.state.dashboard_current_releases = cache
    return cache[kind]


def rewrite_dashboard_sql(request, kind, sql):
    from travel_intelligence.gold.dashboard_current import (
        LEGACY,
        api_projection,
        target,
    )

    release = current_release(request, kind)
    if release is None:
        return sql
    projection = api_projection(kind, release["inputs"])
    replacement = (
        f"(SELECT {projection}, '{release['input_version']}' AS gold_build_id "
        f"FROM {target(kind)} FOR VERSION AS OF ?)"
    )
    return re.sub(
        rf"travel\.gold_v2\.{LEGACY[kind]}\s+FOR VERSION AS OF \?",
        lambda _: replacement,
        sql,
    )


@dataclass(frozen=True)
class ApiSettings:
    """Small, dependency-free settings object loaded from environment variables."""

    trino_host: str
    trino_port: int
    trino_user: str
    trino_catalog: str
    trino_schema: str
    trino_http_scheme: str
    trino_request_timeout_seconds: int
    cors_origins: tuple[str, ...]
    tripadvisor_gold_build_id: str = (
        "sha256:8ca113dcb9063b37b8b08372b206111dc0b1f62256397f7396d0072d8e60ba01"
    )
    tripadvisor_dim_place_snapshot: int = 5814860274851739024
    tripadvisor_dim_geography_snapshot: int = 6609882308270622690
    tripadvisor_overview_snapshot: int = 8215182075181260240
    tripadvisor_aspect_snapshot: int = 1444948982509693857
    semantic_enabled: bool = False
    qdrant_request_timeout_seconds: int = 5
    tripadvisor_source_record_snapshot: int | None = None
    tripadvisor_media_root: str | None = None
    booking_media_root: str | None = None
    osm_media_root: str | None = None
    weather_database_url: str | None = field(default=None, repr=False)
    transport_data_source: str = "gold"
    dashboard_current_sources: tuple[str, ...] = ()

    @classmethod
    def from_env(cls) -> ApiSettings:
        origins = tuple(
            value.strip()
            for value in os.getenv("CORS_ORIGINS", "http://localhost:5173").split(",")
            if value.strip()
        )
        scheme = os.getenv("TRINO_HTTP_SCHEME", "http").strip().lower()
        if scheme not in {"http", "https"}:
            raise ValueError("TRINO_HTTP_SCHEME must be http or https")
        transport_source = os.getenv("TRANSPORT_DATA_SOURCE", "gold").strip().lower()
        if transport_source not in {"gold", "silver"}:
            raise ValueError("TRANSPORT_DATA_SOURCE must be gold or silver")
        current_sources = tuple(
            filter(
                None,
                (
                    s.strip().lower()
                    for s in os.getenv("DASHBOARD_CURRENT_SOURCES", "").split(",")
                ),
            )
        )
        if set(current_sources) - {"trends", "weather", "events", "foody", "transport"}:
            raise ValueError("DASHBOARD_CURRENT_SOURCES contains an unknown source")
        return cls(
            booking_media_root=os.getenv("BOOKING_MEDIA_ROOT", "").strip() or None,
            osm_media_root=os.getenv("OSM_MEDIA_ROOT", "").strip() or None,
            dashboard_current_sources=current_sources,
            transport_data_source=transport_source,
            tripadvisor_media_root=os.getenv("TRIPADVISOR_MEDIA_ROOT", "").strip()
            or None,
            weather_database_url=os.getenv("WEATHER_DATABASE_URL", "").strip() or None,
            tripadvisor_source_record_snapshot=(
                _integer("TRIPADVISOR_SOURCE_RECORD_SNAPSHOT", 1)
                if os.getenv("TRIPADVISOR_SOURCE_RECORD_SNAPSHOT")
                else None
            ),
            semantic_enabled=os.getenv("SEMANTIC_SEARCH_ENABLED", "false").lower()
            in {"true", "1"},
            qdrant_request_timeout_seconds=_integer(
                "QDRANT_REQUEST_TIMEOUT_SECONDS", 5
            ),
            trino_host=os.getenv("TRINO_HOST", "localhost").strip(),
            trino_port=_integer("TRINO_PORT", 8080),
            trino_user=os.getenv("TRINO_USER", "travel_api").strip(),
            trino_catalog=os.getenv("TRINO_CATALOG", "travel").strip(),
            trino_schema=os.getenv("TRINO_SCHEMA", "gold_v2").strip(),
            trino_http_scheme=scheme,
            trino_request_timeout_seconds=_integer("TRINO_REQUEST_TIMEOUT_SECONDS", 10),
            cors_origins=origins,
            tripadvisor_gold_build_id=os.getenv(
                "TRIPADVISOR_GOLD_BUILD_ID",
                "sha256:8ca113dcb9063b37b8b08372b206111dc0b1f62256397f7396d0072d8e60ba01",
            ),
            tripadvisor_dim_place_snapshot=_integer(
                "TRIPADVISOR_DIM_PLACE_SNAPSHOT", 5814860274851739024
            ),
            tripadvisor_dim_geography_snapshot=_integer(
                "TRIPADVISOR_DIM_GEOGRAPHY_SNAPSHOT", 6609882308270622690
            ),
            tripadvisor_overview_snapshot=_integer(
                "TRIPADVISOR_OVERVIEW_SNAPSHOT", 8215182075181260240
            ),
            tripadvisor_aspect_snapshot=_integer(
                "TRIPADVISOR_ASPECT_SNAPSHOT", 1444948982509693857
            ),
        )


__all__ = ["ApiSettings"]
