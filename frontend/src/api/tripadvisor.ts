import type {
  ComparePlace,
  PlaceAspect,
  GeographyListResponse,
  PlaceListResponse,
  PlaceOverview,
  PlaceQuery,
  TripAdvisorOverview,
} from '../types/tripadvisor'
import { getJson } from './client'

function queryParams(query: PlaceQuery): URLSearchParams {
  const params = new URLSearchParams()
  Object.entries(query).forEach(([key, value]) => {
    if (Array.isArray(value)) value.forEach((item) => params.append(key, item))
    else if (value !== undefined && value !== '') params.set(key, String(value))
  })
  return params
}

export function getGeographies(q?: string): Promise<GeographyListResponse> {
  return getJson('/api/v1/geographies', queryParams(q ? { q } : {}))
}

export function getPlaces(query: PlaceQuery = {}): Promise<PlaceListResponse> {
  return getJson('/api/v1/places', queryParams(query))
}

export function getPlace(placeId: string): Promise<PlaceOverview> {
  return getJson(`/api/v1/places/${encodeURIComponent(placeId)}`)
}

export function getPlaceAspects(placeId: string): Promise<PlaceAspect[]> {
  return getJson(`/api/v1/places/${encodeURIComponent(placeId)}/aspects`)
}

export function getTripAdvisorOverview(
  filters: Pick<PlaceQuery, 'place_type' | 'geo_id'> = {},
): Promise<TripAdvisorOverview> {
  return getJson('/api/v1/analytics/overview', queryParams(filters))
}

export function getTripAdvisorAspects(
  filters: Pick<PlaceQuery, 'place_type' | 'geo_id'> = {},
): Promise<PlaceAspect[]> {
  return getJson('/api/v1/analytics/aspects', queryParams(filters))
}

export function comparePlaces(placeIds: string[]): Promise<ComparePlace[]> {
  const params = new URLSearchParams()
  placeIds.forEach((id) => params.append('place_id', id))
  return getJson('/api/v1/analytics/compare', params)
}
