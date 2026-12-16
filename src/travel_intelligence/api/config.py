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


def dashboard_gold_pin(prefix: str) -> tuple[int, str]:
    snapshot = os.getenv(f"{prefix}_GOLD_SNAPSHOT_ID", "").strip()
    build = os.getenv(f"{prefix}_GOLD_BUILD_ID", "").strip()
    if (
        re.fullmatch(r"[0-9]{1,19}", snapshot) is None
        or not 0 < int(snapshot) <= 2**63 - 1
        or re.fullmatch(r"sha256:[0-9a-f]{64}", build) is None
    ):
        from fastapi import HTTPException

        raise HTTPException(
            status_code=503,
            detail=f"{prefix.title()} Gold release is not pinned",
        )
    return int(snapshot), build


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
    weather_trends_gold_backend: str = "legacy"
    business_analytics_enabled: bool = False
    analytics_release_file: str = "configs/serving/business_analytics.json"
    five_fact_charts_enabled: bool = False
    five_fact_charts_manifest: str = "configs/serving/five_fact_charts.json"
    tripadvisor_media_root: str | None = None
    comment_explorer_manifest: str = "configs/serving/comment_explorer.json"
    weather_database_url: str | None = field(default=None, repr=False)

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
        weather_trends_backend = os.getenv("WEATHER_TRENDS_GOLD_BACKEND", "legacy")
        if weather_trends_backend not in {"legacy", "conformed_v2"}:
            raise ValueError(
                "WEATHER_TRENDS_GOLD_BACKEND must be legacy or conformed_v2"
            )
        return cls(
            comment_explorer_manifest=os.getenv(
                "COMMENT_EXPLORER_MANIFEST", "configs/serving/comment_explorer.json"
            ),
            five_fact_charts_enabled=os.getenv(
                "FIVE_FACT_CHARTS_ENABLED", "false"
            ).lower()
            in {"true", "1"},
            five_fact_charts_manifest=os.getenv(
                "FIVE_FACT_CHARTS_MANIFEST", "configs/serving/five_fact_charts.json"
            ),
            business_analytics_enabled=os.getenv(
                "BUSINESS_ANALYTICS_ENABLED", "false"
            ).lower()
            in {"true", "1"},
            analytics_release_file=os.getenv(
                "ANALYTICS_RELEASE_FILE", "configs/serving/business_analytics.json"
            ),
            weather_trends_gold_backend=weather_trends_backend,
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
