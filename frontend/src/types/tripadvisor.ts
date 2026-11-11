export interface PlaceOverview {
  place_id: string
  place_name: string | null
  place_type_raw: string | null
  address_raw: string | null
  geo_id: string | null
  geo_name: string | null
  geo_kind: string | null
  source_rating: number | null
  source_rating_scale: number | null
  source_review_count: number | null
  eligible_review_count: number
  positive_review_count: number
  neutral_review_count: number
  negative_review_count: number
  positive_review_share: number | null
  neutral_review_share: number | null
  negative_review_share: number | null
}

export interface PlaceListResponse {
  items: PlaceOverview[]
  total: number
  limit: number
  offset: number
}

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

export interface ComparePlace {
  place_id: string
  known: boolean
  overview: PlaceOverview | null
  aspects: PlaceAspect[]
}

export type PlaceSort =
  | 'name'
  | 'source_rating'
  | 'eligible_review_count'
  | 'positive_review_share'
  | 'negative_review_share'

export interface PlaceQuery {
  q?: string
  place_type?: string
  geo_id?: string[]
  limit?: number
  offset?: number
  sort_by?: PlaceSort
  direction?: 'asc' | 'desc'
}
