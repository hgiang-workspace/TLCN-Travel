"""Read-only semantic retrieval with pinned TripAdvisor entity evidence."""

from time import perf_counter
from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Request

from travel_intelligence.api.database import GoldReadinessError
from travel_intelligence.api.schemas import (
    SemanticSearchRequest,
    SemanticSearchResponse,
    SemanticStatusResponse,
)
from travel_intelligence.api.semantic_entities import enrich_entities

router = APIRouter(prefix="/api/v1/search", tags=["semantic search"])


@router.get("/status", response_model=SemanticStatusResponse)
def semantic_status(request: Request):
    service = request.app.state.semantic_search
    return (
        service.status()
        if service
        else {
            "ready": False,
            "model_compatible": False,
            "reason": "semantic_unavailable",
        }
    )


@router.get(
    "/semantic",
    response_model=SemanticSearchResponse,
    responses={503: {"description": "Semantic dependencies unavailable"}},
)
def semantic_search(
    request: Request, params: Annotated[SemanticSearchRequest, Query()]
):
    service = request.app.state.semantic_search
    if service is None:
        raise HTTPException(503, "Semantic search is unavailable")
    # The optional Linux-backed semantic runtime must not load while importing
    # unrelated analytics routes (for example during Windows API unit tests).
    from travel_intelligence.qdrant.search import (
        SemanticQueryError,
        SemanticUnavailable,
    )

    def image_urls_for(source_uri, payload_hash):
        image_ids = request.app.state.tripadvisor_media.image_ids(
            source_uri, payload_hash
        )
        return [
            str(request.url_for("tripadvisor_image", image_id=image_id))
            for image_id in image_ids
        ]

    try:
        result = service.search(params.q, params.mode, params.top_k)
        lookup_started = perf_counter()
        enriched = enrich_entities(
            request.app.state.database,
            request.app.state.settings,
            result,
            image_urls_for=image_urls_for,
        )
        lookup_ms = (perf_counter() - lookup_started) * 1000
        enriched["latency_ms"]["entity_lookup"] = lookup_ms
        enriched["latency_ms"]["total"] += lookup_ms
        return enriched
    except SemanticQueryError as exc:
        raise HTTPException(422, "Query exceeds the supported token budget") from exc
    except SemanticUnavailable as exc:
        raise HTTPException(503, "Semantic search is unavailable") from exc
    except GoldReadinessError as exc:
        raise HTTPException(503, "TripAdvisor entity data is unavailable") from exc
