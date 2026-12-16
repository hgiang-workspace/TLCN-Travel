"""FastAPI application factory for the read-only Travel Intelligence API."""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import Any

import asyncpg
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from travel_intelligence.api.config import ApiSettings
from travel_intelligence.api.database import ReadOnlyDatabase, TrinoDatabase
from travel_intelligence.api.place_media import PlaceMedia, router as place_media_router
from travel_intelligence.api.semantic_media import TripAdvisorMedia, router as media_router
from travel_intelligence.api.events import router as events_router
from travel_intelligence.api.routes.foody import router as foody_router
from travel_intelligence.api.routes.business_analytics import router as business_analytics_router
from travel_intelligence.api.routes.health import router as health_router
from travel_intelligence.api.routes.osm import router as osm_router
from travel_intelligence.api.routes.explore import router as explore_router
from travel_intelligence.api.routes.places import router as places_router
from travel_intelligence.api.routes.search import router as search_router
from travel_intelligence.api.routes.social import router as social_router
from travel_intelligence.api.routes.transport import router as transport_router
from travel_intelligence.api.routes.trends import router as trends_router
from travel_intelligence.api.routes.weather import router as weather_router
from travel_intelligence.api.routes.weather_streaming import router as weather_streaming_router


def create_app(
    settings: ApiSettings | None = None,
    database: ReadOnlyDatabase | None = None,
    semantic_service: Any = None,
) -> FastAPI:
    resolved_settings = settings or ApiSettings.from_env()

    @asynccontextmanager
    async def lifespan(app):
        app.state.tripadvisor_media.load()
        app.state.place_media.load()
        if semantic_service is None and resolved_settings.semantic_enabled:
            from travel_intelligence.qdrant.search import SemanticSearchService

            try:
                app.state.semantic_search = SemanticSearchService.from_environment(
                    timeout=resolved_settings.qdrant_request_timeout_seconds
                )
            except Exception:
                logging.getLogger(__name__).warning(
                    "Semantic initialization unavailable"
                )
        if resolved_settings.weather_database_url:
            app.state.weather_pool = await asyncpg.create_pool(
                dsn=resolved_settings.weather_database_url,
                min_size=0,
                max_size=4,
            )
        try:
            yield
        finally:
            if app.state.weather_pool is not None:
                await app.state.weather_pool.close()
                app.state.weather_pool = None

    app = FastAPI(
        title="Travel Intelligence API",
        version="0.1.0",
        description="Read-only Gold analytics and ACTIVE Silver v2 semantic search.",
        lifespan=lifespan,
    )
    app.state.settings = resolved_settings
    app.state.database = database or TrinoDatabase(resolved_settings)
    app.state.semantic_search = semantic_service
    app.state.weather_pool = None
    app.state.tripadvisor_media = TripAdvisorMedia(resolved_settings.tripadvisor_media_root)
    app.state.place_media = PlaceMedia(
        app.state.tripadvisor_media,
        resolved_settings.booking_media_root,
        resolved_settings.osm_media_root,
    )
    app.add_middleware(
        CORSMiddleware,
        allow_origins=list(resolved_settings.cors_origins),
        allow_credentials=False,
        allow_methods=["GET"],
        allow_headers=["Accept", "Content-Type"],
    )
    app.include_router(health_router)
    app.include_router(osm_router)
    app.include_router(explore_router)
    app.include_router(places_router)
    app.include_router(search_router)
    app.include_router(media_router)
    app.include_router(place_media_router)
    app.include_router(social_router)
    app.include_router(transport_router)
    app.include_router(foody_router)
    app.include_router(trends_router)
    app.include_router(events_router)
    app.include_router(business_analytics_router)
    app.include_router(weather_router)
    app.include_router(weather_streaming_router)

    return app


app = create_app()

__all__ = ["app", "create_app"]
