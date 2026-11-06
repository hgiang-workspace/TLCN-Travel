"""Environment configuration for the minimal FastAPI application."""

from __future__ import annotations

import os
from dataclasses import dataclass


def _integer(name: str, default: int) -> int:
    raw = os.getenv(name, str(default))
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer") from exc
    if value <= 0:
        raise ValueError(f"{name} must be positive")
    return value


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
    gold_release_id: str | None
    cors_origins: tuple[str, ...]
    tripadvisor_gold_build_id: str = (
        "sha256:8ca113dcb9063b37b8b08372b206111dc0b1f62256397f7396d0072d8e60ba01"
    )
    tripadvisor_dim_place_snapshot: int = 1578092392312526617
    tripadvisor_overview_snapshot: int = 8215182075181260240
    tripadvisor_aspect_snapshot: int = 1444948982509693857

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
        return cls(
            trino_host=os.getenv("TRINO_HOST", "localhost").strip(),
            trino_port=_integer("TRINO_PORT", 8080),
            trino_user=os.getenv("TRINO_USER", "travel_api").strip(),
            trino_catalog=os.getenv("TRINO_CATALOG", "travel").strip(),
            trino_schema=os.getenv("TRINO_SCHEMA", "gold").strip(),
            trino_http_scheme=scheme,
            trino_request_timeout_seconds=_integer("TRINO_REQUEST_TIMEOUT_SECONDS", 10),
            gold_release_id=os.getenv("GOLD_RELEASE_ID") or None,
            cors_origins=origins,
            tripadvisor_gold_build_id=os.getenv(
                "TRIPADVISOR_GOLD_BUILD_ID",
                "sha256:8ca113dcb9063b37b8b08372b206111dc0b1f62256397f7396d0072d8e60ba01",
            ),
            tripadvisor_dim_place_snapshot=_integer(
                "TRIPADVISOR_DIM_PLACE_SNAPSHOT", 1578092392312526617
            ),
            tripadvisor_overview_snapshot=_integer(
                "TRIPADVISOR_OVERVIEW_SNAPSHOT", 8215182075181260240
            ),
            tripadvisor_aspect_snapshot=_integer(
                "TRIPADVISOR_ASPECT_SNAPSHOT", 1444948982509693857
            ),
        )


__all__ = ["ApiSettings"]
