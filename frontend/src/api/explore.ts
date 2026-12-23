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

export type BlogContext = {
  destination_id: number; destination_name: string
  province_id: string; province_name: string
}
export const entityLabels = { FOOD: 'Ăn uống', ACTIVITY: 'Trải nghiệm', SERVICE: 'Dịch vụ' } as const
export type BlogPlace = {
  entity_type?: keyof typeof entityLabels
  destination_name?: string
  latitude?: number | null; longitude?: number | null
  google_place_id: string; name: string | null; address: string | null
  rating: number | null; images: string[]; source_url: string
}
export type BlogHit = {
  chunk_id: string; title: string; section_title: string | null
  content: string; passage: string; part: number; source_url: string; score: number
  contexts: BlogContext[]; places: BlogPlace[]
  entities: { entity_id: string; entity_type: string; entity_text: string }[]
}
export type BlogOptions = { destinations: BlogContext[]; types: string[] }
export type BlogCard = { place: BlogPlace; primary?: string }
export type BlogResults = { items: BlogCard[]; total: number }
export type BlogChunk = Pick<BlogHit, 'chunk_id' | 'title' | 'section_title' | 'content' | 'source_url' | 'contexts' | 'entities'> & {
  aliases: string[]
}
export type BlogAspect = {
  text: string
  start: number
  end: number
  aspect: string
  sentiment: 'positive' | 'neutral' | 'negative'
}
export type BlogReview = {
  text: string; rating: number | null; time_text: string | null
  aspects?: BlogAspect[]
}
export type BlogDetail = { place: BlogPlace; chunks: BlogChunk[]; reviews: BlogReview[] }

export const blog = {
  similar: (id: string, province: string, destination: string, chunk: string, signal: AbortSignal) =>
    getJson<BlogResults>(`/api/explore/blog/places/${encodeURIComponent(id)}/similar`, parameters({ province, destination, chunk }), signal),
  detail: (id: string, province: string, destination: string, signal: AbortSignal) =>
    getJson<BlogDetail>(`/api/explore/blog/places/${encodeURIComponent(id)}`, parameters({ province, destination }), signal),
  options: (signal: AbortSignal) => getJson<BlogOptions>('/api/explore/blog/options', undefined, signal),
  search: (filters: Record<string, string | number>, signal: AbortSignal) =>
    getJson<BlogResults>('/api/explore/blog/search', parameters(filters), signal),
  photo: (path: string) => (import.meta.env.VITE_API_BASE_URL ?? 'http://localhost:8000').replace(/\/$/, '') + path,
}

const savedKey = 'travel-blog-saved-places'
export function savedPlaces(): BlogPlace[] {
  try {
    const saved = JSON.parse(localStorage.getItem(savedKey) ?? '[]')
    return Array.isArray(saved) ? saved.filter(c => c?.place?.google_place_id).map(c => c.place) : []
  } catch { return [] }
}

export function toggleSaved(place: BlogPlace) {
  const records = JSON.parse(localStorage.getItem(savedKey) ?? '[]')
  const rest = records.filter((c: { place: BlogPlace }) => c.place.google_place_id !== place.google_place_id)
  const adding = rest.length === records.length
  localStorage.setItem(savedKey, JSON.stringify(adding ? [{ place }, ...rest] : rest))
  return adding
}
