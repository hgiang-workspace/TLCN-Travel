import type {
  PlaceAspect,
  GeographyListResponse,
  AnalyticsFilters,
  TripAdvisorOverview,
} from '../types/tripadvisor'
import { getJson } from './client'

function queryParams(query: AnalyticsFilters & { q?: string }): URLSearchParams {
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

export function getTripAdvisorOverview(
  filters: AnalyticsFilters = {},
): Promise<TripAdvisorOverview> {
  return getJson('/api/v1/analytics/overview', queryParams(filters))
}

export function getTripAdvisorAspects(
  filters: AnalyticsFilters = {},
): Promise<PlaceAspect[]> {
  return getJson('/api/v1/analytics/aspects', queryParams(filters))
}
