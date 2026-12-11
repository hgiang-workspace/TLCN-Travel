import { getJson } from './client'

export type AnalyticsEvent = {
  event_sk: string
  event_occurrence_sk: string
  geo_id: string
  event_name: string
  start_date: string
  end_date: string
  source_url: string | null
  date_precision: string
  geography_mapping_status: string
}

export type AnalyticsMonth = {
  period_start: string
  month: string
  month_index: number
  interest_score: number | null
  temperature_mean_c: number | null
  rain_sum_mm: number | null
  has_search_observation: boolean
  has_weather_observation: boolean
  events: AnalyticsEvent[]
  event_count: number
}

export type MonthlyAnalytics = {
  items: AnalyticsMonth[]
  point_count: number
  events: AnalyticsEvent[]
  event_count: number
  gold_release_id: string
  serving_backend: string
}

export const getAnalyticsEvents = (signal?: AbortSignal) =>
  getJson<{ items: AnalyticsEvent[]; event_count: number; gold_release_id: string }>(
    '/api/v1/analytics/events', undefined, signal,
  )

export function getSearchAnalytics(group: string, signal?: AbortSignal, point?: string, eventPadding?: number) {
  const params = new URLSearchParams({ normalization_group: group })
  if (point) params.set('source_point_sk', point)
  if (eventPadding !== undefined) params.set('event_padding', String(eventPadding))
  return getJson<MonthlyAnalytics>('/api/v1/analytics/search-monthly', params, signal)
}

export function getWeatherEventAnalytics(point: string, geo: string, padding: number, signal?: AbortSignal) {
  return getJson<MonthlyAnalytics>('/api/v1/analytics/weather-events',
    new URLSearchParams({ source_point_sk: point, geo_id: geo, padding_months: String(padding) }), signal)
}
