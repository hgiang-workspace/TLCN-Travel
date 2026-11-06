"""Typed frontend-facing contracts for Gold market and coverage analytics."""

from __future__ import annotations

from enum import Enum

from pydantic import BaseModel, Field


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
    province_raw: str | None = None
    district_raw: str | None = None
    resolved_geo_id: str | None = None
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
