"""FastAPI application factory for the read-only Travel Intelligence API."""

from __future__ import annotations

import logging
from asyncio import to_thread
from contextlib import asynccontextmanager
from typing import Any

import asyncpg
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from travel_intelligence.api.business_analytics import initialize_analytics
from travel_intelligence.api.comment_explorer import initialize_comment_explorer
from travel_intelligence.api.config import ApiSettings
from travel_intelligence.api.database import ReadOnlyDatabase, TrinoDatabase
from travel_intelligence.api.events import router as events_router
from travel_intelligence.api.five_fact_charts import initialize_five_fact_charts
from travel_intelligence.api.routes.analytics import router as analytics_router
from travel_intelligence.api.routes.comment_explorer import (
    router as comment_explorer_router,
)
from travel_intelligence.api.routes.foody import router as foody_router
from travel_intelligence.api.routes.health import router as health_router
from travel_intelligence.api.routes.places import router as places_router
from travel_intelligence.api.routes.search import router as search_router
from travel_intelligence.api.routes.social import router as social_router
from travel_intelligence.api.routes.transport import router as transport_router
from travel_intelligence.api.routes.trends import router as trends_router
from travel_intelligence.api.routes.weather import router as weather_router
from travel_intelligence.api.routes.weather_streaming import (
    router as weather_streaming_router,
)
from travel_intelligence.api.semantic_media import TripAdvisorMedia
from travel_intelligence.api.semantic_media import router as media_router
from travel_intelligence.api.weather_trends import initialize_backend


def create_app(
    settings: ApiSettings | None = None,
    database: ReadOnlyDatabase | None = None,
    semantic_service: Any = None,
) -> FastAPI:
    resolved_settings = settings or ApiSettings.from_env()

    @asynccontextmanager
    async def lifespan(app):
        await to_thread(initialize_backend, app)
        await to_thread(initialize_analytics, app)
        await to_thread(initialize_five_fact_charts, app)
        app.state.tripadvisor_media.load()
        await to_thread(initialize_comment_explorer, app)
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
        if getattr(resolved_settings, "weather_database_url", None):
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
    app.state.weather_trends_backend = "legacy"
    app.state.weather_trends_fallback = False
    app.state.business_analytics = None
    app.state.semantic_search = semantic_service
    app.state.weather_pool = None
    app.state.tripadvisor_media = TripAdvisorMedia(
        resolved_settings.tripadvisor_media_root
    )
    app.add_middleware(
        CORSMiddleware,
        allow_origins=list(resolved_settings.cors_origins),
        allow_credentials=False,
        allow_methods=["GET"],
        allow_headers=["Accept", "Content-Type"],
    )
    app.include_router(health_router)
    app.include_router(places_router)
    app.include_router(search_router)
    app.include_router(media_router)
    app.include_router(social_router)
    app.include_router(comment_explorer_router)
    app.include_router(transport_router)
    app.include_router(foody_router)
    app.include_router(trends_router)
    app.include_router(events_router)
    app.include_router(weather_router)
    app.include_router(analytics_router)
    app.include_router(weather_streaming_router)

    return app


app = create_app()

__all__ = ["app", "create_app"]
