export interface GeographyItem { geo_id: string; geo_name: string; geo_kind: string; place_count: number }
export interface GeographyListResponse { items: GeographyItem[] }

export interface PlaceAspect {
  aspect_code: string
  aspect_review_count: number
  positive_review_count: number
  neutral_review_count: number
  negative_review_count: number
  total_mention_count: number
  positive_review_share: number | null
  negative_review_share: number | null
}

export interface TripAdvisorOverview {
  total_places: number
  places_with_eligible_reviews: number
  total_eligible_review_occurrences: number
  positive_review_count: number
  neutral_review_count: number
  negative_review_count: number
  positive_review_share: number | null
  neutral_review_share: number | null
  negative_review_share: number | null
  places_with_source_rating: number
  average_source_rating: number | null
}

export interface AnalyticsFilters {
  place_type?: string
  geo_id?: string[]
}
