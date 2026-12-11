"""Raw records emitted by the Booking.com collector."""

from datetime import date, datetime
from typing import Literal

from pydantic import BaseModel, Field, computed_field


class BookingStay(BaseModel):
    checkin: date
    checkout: date
    group_adults: int = Field(gt=0)
    no_rooms: int = Field(gt=0)
    group_children: int = Field(ge=0)
    children_ages: list[int] = Field(default_factory=list)


class BookingImage(BaseModel):
    index: int = Field(ge=1, le=3)
    original_url: str
    local_path: str | None = None


class BookingReview(BaseModel):
    index: int = Field(ge=1, le=10)
    key_review: str = ""
    detail_review: str = ""


class BookingCommentRecord(BaseModel):
    record_id: str
    source: Literal["booking"] = "booking"
    province_id: str
    province: str
    stay: BookingStay
    entity_name: str
    source_url: str
    canonical_url: str
    price_raw: str = ""
    price_vnd: int | None = Field(default=None, ge=0)
    rating: float | None = Field(default=None, ge=1, le=10)
    address: str = ""
    images: list[BookingImage] = Field(default_factory=list, max_length=3)
    reviews: list[BookingReview] = Field(default_factory=list, max_length=10)
    status: Literal["ok", "partial", "error"] = "ok"
    missing_fields: list[str] = Field(default_factory=list)
    error: str = ""
    crawler_version: str = "1.0.0"
    scraped_at: datetime

    @computed_field
    @property
    def images_downloaded(self) -> int:
        return sum(image.local_path is not None for image in self.images)

    @computed_field
    @property
    def review_count(self) -> int:
        return len(self.reviews)
