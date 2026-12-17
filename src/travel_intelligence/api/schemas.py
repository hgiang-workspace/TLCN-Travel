"""Typed frontend-facing contracts for Gold market and coverage analytics."""

from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import Literal

from pydantic import BaseModel, Field, FiniteFloat, field_validator


class SemanticSearchRequest(BaseModel):
    q: str = Field(min_length=1)
    mode: Literal["reviews", "aspects", "both"] = "reviews"
    top_k: int = Field(default=10, ge=1, le=100)

    @field_validator("q")
    @classmethod
    def nonblank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("query must not be blank")
        return value.strip()


class SemanticHit(BaseModel):
    image_urls: list[str] = Field(default_factory=list)
    image_url: str | None = None
    place_name: str | None = None
    source_url: str | None = None
    review_text: str | None = None
    point_id: str
    score: FiniteFloat
    review_id: str
    place_id: str
    review_sentiment_id: str
    aspect_sentiment_id: str | None = None
    aspect_code: str | None = None
    source_id: str
    source_record_sk: str
    sentiment: str
    confidence: FiniteFloat
    chunk_text: str
    chunk_text_hash: str
    chunk_index: int = Field(ge=0)
    chunk_count: int = Field(ge=1)
    text_basis: Literal["review"]


class SemanticMetadata(BaseModel):
    active_generation: str
    silver_build_id: str
    silver_snapshots: dict[str, int]
    model_id: str
    model_revision: str
    model_fingerprint: str
    config_fingerprint: str
    declared_revision_verified: Literal[False]
    text_basis: Literal["review"]


class SemanticSearchResponse(SemanticMetadata):
    mode: Literal["reviews", "aspects", "both"]
    top_k: int
    reviews: list[SemanticHit]
    aspects: list[SemanticHit]
    latency_ms: dict[str, float]


class SemanticStatusResponse(BaseModel):
    ready: bool
    reason: str | None = None
    model_compatible: bool
    active_generation: str | None = None
    silver_build_id: str | None = None
    silver_snapshots: dict[str, int] | None = None
    model_id: str | None = None
    model_revision: str | None = None
    model_fingerprint: str | None = None
    config_fingerprint: str | None = None
    declared_revision_verified: Literal[False] | None = None
    text_basis: Literal["review"] | None = None
    vector_dimension: int | None = None
    processing_contract: str | None = None
    verified_point_counts: dict[str, int] | None = None
    verification_basis: Literal["persisted_index_verification"] | None = None


class SupportStatus(str, Enum):
    insufficient_data = "insufficient_data"
    no_data = "no_data"
    sufficient = "sufficient"
    stale_data = "stale_data"
    unsupported = "unsupported"


class MarketOverviewResponse(BaseModel):
    collected_entity_count: int | None = None
    mapped_entity_count: int | None = None
    excluded_entity_count: int | None = None
    unreviewed_entity_count: int | None = None
    entity_count_with_sentiment_evidence: int | None = None
    entity_count_with_aspect_evidence: int | None = None
    mapping_coverage_ratio: float | None = Field(default=None, ge=0, le=1)
    sentiment_entity_coverage_ratio: float | None = Field(default=None, ge=0, le=1)
    aspect_entity_coverage_ratio: float | None = Field(default=None, ge=0, le=1)
    review_evidence_count: int | None = None
    aspect_mention_count: int | None = None
    support_status: SupportStatus


class ProvinceComparisonItem(BaseModel):
    province_id: str
    domain_id: str | None
    metric_id: str
    unit: str
    count: int | None
    support_status: SupportStatus


class DomainAnalyticsItem(BaseModel):
    domain_id: str
    entity_count: int | None = None
    entity_count_with_sentiment_evidence: int | None = None
    entity_count_with_aspect_evidence: int | None = None
    review_evidence_count: int | None = None
    positive_review_count: int | None = None
    neutral_review_count: int | None = None
    negative_review_count: int | None = None
    aspect_mention_count: int | None = None
    support_status: SupportStatus


class CoverageItem(BaseModel):
    province_id: str
    collected_entity_count: int | None = None
    mapped_entity_count: int | None = None
    excluded_entity_count: int | None = None
    unreviewed_entity_count: int | None = None
    entity_count_with_sentiment_evidence: int | None = None
    entity_count_with_aspect_evidence: int | None = None
    mapping_coverage_ratio: float | None = Field(default=None, ge=0, le=1)
    sentiment_entity_coverage_ratio: float | None = Field(default=None, ge=0, le=1)
    aspect_entity_coverage_ratio: float | None = Field(default=None, ge=0, le=1)
    support_status: SupportStatus


class PlaceOverview(BaseModel):
    place_id: str
    place_name: str | None = None
    place_type_raw: str | None = None
    address_raw: str | None = None
    geo_id: str | None = None
    geo_name: str | None = None
    geo_kind: str | None = None
    source_rating: float | None = None
    source_rating_scale: float | None = None
    source_review_count: int | None = None
    eligible_review_count: int
    positive_review_count: int
    neutral_review_count: int
    negative_review_count: int
    positive_review_share: float | None = None
    neutral_review_share: float | None = None
    negative_review_share: float | None = None


class PlaceListResponse(BaseModel):
    items: list[PlaceOverview]
    total: int
    limit: int
    offset: int


class GeographyItem(BaseModel):
    geo_id: str
    geo_name: str
    geo_kind: str
    place_count: int


class GeographyListResponse(BaseModel):
    items: list[GeographyItem]


class PlaceAspect(BaseModel):
    aspect_code: str
    aspect_review_count: int
    positive_review_count: int
    neutral_review_count: int
    negative_review_count: int
    total_mention_count: int
    positive_review_share: float | None = None
    negative_review_share: float | None = None


class TripAdvisorOverviewResponse(BaseModel):
    total_places: int
    places_with_eligible_reviews: int
    total_eligible_review_occurrences: int
    positive_review_count: int
    neutral_review_count: int
    negative_review_count: int
    positive_review_share: float | None = None
    neutral_review_share: float | None = None
    negative_review_share: float | None = None
    places_with_source_rating: int
    average_source_rating: float | None = None


class AspectAnalyticsItem(PlaceAspect):
    pass


class CompareItem(BaseModel):
    place_id: str
    known: bool
    overview: PlaceOverview | None = None
    aspects: list[PlaceAspect] = Field(default_factory=list)


__all__ = [
    "SemanticSearchRequest",
    "SemanticSearchResponse",
    "SemanticStatusResponse",
    "SemanticHit",
    "CoverageItem",
    "DomainAnalyticsItem",
    "MarketOverviewResponse",
    "ProvinceComparisonItem",
    "SupportStatus",
    "PlaceOverview",
    "PlaceListResponse",
    "PlaceAspect",
    "TripAdvisorOverviewResponse",
    "AspectAnalyticsItem",
    "CompareItem",
]


OsmType = Literal["node", "way", "relation"]
OsmCategory = Literal["attraction", "accommodation", "food_and_drink"]


class OsmDestination(BaseModel):
    destination_id: int
    name: str
    destination_type: str
    province_id: str
    province_name: str
    region_id: str
    region_name: str
    boundary_status: str | None


class OsmDestinations(BaseModel):
    items: list[OsmDestination]


class OsmPlace(BaseModel):
    osm_type: OsmType
    osm_id: int
    name: str | None
    name_vi: str | None
    name_en: str | None
    category: OsmCategory
    subcategory: str | None
    latitude: FiniteFloat | None
    longitude: FiniteFloat | None
    address: str | None


class OsmPage(BaseModel):
    items: list[OsmPlace]
    total: int
    limit: int
    offset: int


class OsmGeometry(BaseModel):
    type: Literal["Point", "LineString", "Polygon", "MultiPolygon"]
    coordinates: list


class OsmDetail(OsmPlace):
    tags: dict[str, str] | None
    osm_updated_at: datetime | None
    collected_at: datetime
    geometry: OsmGeometry | None = None


class OsmSubcategory(BaseModel):
    category: OsmCategory
    subcategory: str | None
    count: int


class OsmSummary(BaseModel):
    destination_id: int
    total: int
    with_coordinates: int
    categories: dict[OsmCategory, int]
    subcategories: list[OsmSubcategory]


class OsmBoundary(BaseModel):
    type: Literal["Feature"]
    properties: dict[str, str | int | float | None]
    geometry: OsmGeometry


class ExplorePhoto(BaseModel):
    image_id: str
    url: str
    source: Literal["tripadvisor", "booking", "google_maps"]
    source_url: str | None
    author: str | None


class ExplorePlace(BaseModel):
    place_id: str
    name: str | None
    category: OsmCategory | None
    subcategory: str | None
    province_id: str | None
    province_name: str | None
    latitude: float | None
    longitude: float | None
    address: str | None
    sources: list[str]
    photos: list[ExplorePhoto]
    has_comments: bool


class ExplorePage(BaseModel):
    items: list[ExplorePlace]
    total: int
    limit: int
    offset: int
    data_version: dict[str, str]


class ExploreSemanticPlace(ExplorePlace):
    semantic_score: FiniteFloat


class ExploreSemanticResult(BaseModel):
    items: list[ExploreSemanticPlace]
    total: int
    active_generation: str
    corpus_build_id: str
    model_id: str
    model_fingerprint: str
    retrieval_limit: int
    retrieval_limited: bool
    unmapped_source_records: int
    ambiguous_source_records: int
    data_version: dict[str, str]


class ExploreProvince(BaseModel):
    province_id: str
    province_name: str
    region_id: str
    region_name: str
    place_count: int


class ExploreProvinces(BaseModel):
    items: list[ExploreProvince]
    data_version: dict[str, str]


class ExploreSubcategory(BaseModel):
    category: OsmCategory | None
    subcategory: str | None
    count: int


class ExploreSummary(BaseModel):
    total: int
    with_coordinates: int
    unclassified: int
    categories: dict[OsmCategory, int]
    subcategories: list[ExploreSubcategory]
    data_version: dict[str, str]


class ExploreSource(BaseModel):
    source: str
    source_key: str


class ExploreDetail(ExplorePlace):
    source_records: list[ExploreSource]
    redirected_from: str | None
    geometry: OsmGeometry | None = None
    data_version: dict[str, str]
