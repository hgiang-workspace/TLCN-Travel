"""Select one verified release for the complete Search/Events/Weather experience."""

import logging

from travel_intelligence.api.analytics_service import BusinessAnalytics
from travel_intelligence.api.database import GoldReadinessError
from travel_intelligence.common.analytics_release import known_v2_release, load_release


def initialize_analytics(app):
    app.state.business_analytics = None
    app.state.business_analytics_fallback = False
    settings = app.state.settings
    if not getattr(settings, "business_analytics_enabled", False):
        return
    if getattr(settings, "weather_trends_gold_backend", "conformed_v2") == "legacy":
        # Honor the existing explicit rollback switch for the whole experience.
        return
    candidates = []
    manifest_missing = False
    try:
        candidates.append(load_release(settings.analytics_release_file))
    except (OSError, ValueError, TypeError):
        manifest_missing = True
        logging.getLogger(__name__).warning("Analytics manifest unavailable")
    # Fallback is chosen once at startup, never per request or per data source.
    if app.state.weather_trends_backend == "conformed_v2":
        previous = known_v2_release()
        if previous not in candidates:
            candidates.append(previous)
    for index, release in enumerate(candidates):
        service = BusinessAnalytics(app.state.database, release)
        try:
            service.verify()
        except GoldReadinessError:
            logging.getLogger(__name__).warning("Analytics release failed readiness")
            continue
        app.state.business_analytics = service
        app.state.business_analytics_fallback = manifest_missing or index > 0
        app.state.weather_trends_backend = release.backend
        app.state.weather_trends_fallback = manifest_missing or index > 0
        return
