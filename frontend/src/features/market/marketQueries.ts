import { queryOptions } from '@tanstack/react-query'
import type { QueryClient } from '@tanstack/react-query'
import { getJson } from '../../api/client'
import { getWeatherPoints } from '../../api/weather'
import type { TrendSeries } from './weatherComparisons'

const fiveMinutes = 300_000

export function configureMarketCache(client: QueryClient) {
  for (const key of [
    'google-trends-series', 'weather-source-points', 'google-trends-monthly',
    'search-analytics', 'analytics-events', 'tiktok-dashboard', 'tiktok-dashboard-terms',
    'foody-map-price-places', 'foody-map-hdx-2020', 'transport-dashboard',
    'tripadvisor-aspect-counts', 'b2b-geographies',
  ]) {
    client.setQueryDefaults([key], { staleTime: fiveMinutes })
  }
}

// Warm only the two small lookups that gate the initial charts.
export function prefetchMarket(client: QueryClient) {
  return Promise.all([
    client.prefetchQuery({
      queryKey: ['google-trends-series'],
      queryFn: () => getJson<{ items: TrendSeries[] }>('/api/v1/trends/series'),
    }),
    client.prefetchQuery({
      queryKey: ['weather-source-points'],
      queryFn: () => getWeatherPoints(),
    }),
  ])
}

type TrendPoint = { period_start: string; interest_score: number | null }

export function monthlyTrendOptions(group: string) {
  return queryOptions({
    queryKey: ['google-trends-monthly', group],
    enabled: Boolean(group),
    queryFn: ({ signal }) => getJson<{ items: TrendPoint[] }>('/api/v1/trends/monthly',
      new URLSearchParams({ normalization_group: group }), signal),
  })
}