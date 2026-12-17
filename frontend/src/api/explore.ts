import { getJson } from './client'
import type { Category, Geometry } from './osm'

export type ExplorePhoto = {
  image_id: string; url: string; source: 'tripadvisor' | 'booking' | 'google_maps'
  source_url: string | null; author: string | null
}
export type ExplorePlace = {
  place_id: string; name: string | null; category: Category | null
  subcategory: string | null; province_id: string | null; province_name: string | null
  latitude: number | null; longitude: number | null; address: string | null; sources: string[]
  photos: ExplorePhoto[]
  has_comments: boolean
}
export type ExplorePage = {
  items: ExplorePlace[]; total: number; limit: number; offset: number
  data_version: Record<string, string>
}
export type ExploreSemanticResult = {
  items: (ExplorePlace & { semantic_score: number })[]; total: number
  active_generation: string; corpus_build_id: string; model_id: string; model_fingerprint: string
  retrieval_limit: number; retrieval_limited: boolean
  unmapped_source_records: number; ambiguous_source_records: number
  data_version: Record<string, string>
}
export type ExploreSummary = {
  total: number; with_coordinates: number; unclassified: number
  categories: Record<Category, number>
  subcategories: { category: Category | null; subcategory: string | null; count: number }[]
  data_version: Record<string, string>
}
export type ExploreProvince = {
  province_id: string; province_name: string; region_id: string; region_name: string; place_count: number
}
export type ExploreDetail = ExplorePlace & {
  source_records: { source: string; source_key: string }[]
  redirected_from: string | null; geometry?: Geometry | null
  data_version: Record<string, string>
}
export const sourceLabels: Record<string, string> = {
  osm: 'OpenStreetMap', tripadvisor: 'TripAdvisor', foody: 'Foody', booking: 'Booking', google_maps: 'Google Maps',
}
function parameters(values: Record<string, string | number | undefined>) {
  const params = new URLSearchParams()
  for (const [key, value] of Object.entries(values)) {
    if (value !== undefined && value !== '') params.set(key, String(value))
  }
  return params
}
export const explore = {
  search: (filters: Record<string, string | undefined>, signal: AbortSignal) =>
    getJson<ExploreSemanticResult>('/api/explore/search', parameters(filters), signal),
  provinces: (signal: AbortSignal) =>
    getJson<{ items: ExploreProvince[]; data_version: Record<string, string> }>('/api/explore/provinces', undefined, signal),
  places: (filters: Record<string, string | number | undefined>, signal: AbortSignal) =>
    getJson<ExplorePage>('/api/explore/places', parameters(filters), signal),
  summary: (filters: Record<string, string | undefined>, signal: AbortSignal) =>
    getJson<ExploreSummary>('/api/explore/summary', parameters(filters), signal),
  detail: (id: string, signal: AbortSignal) =>
    getJson<ExploreDetail>(`/api/explore/places/${encodeURIComponent(id)}`, undefined, signal),
}
