import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { getJson } from '../../api/client'
import { getWeatherPoints } from '../../api/weather'
import { matchingStation } from './weatherComparisons'
import type { TrendSeries } from './weatherComparisons'

export function useWeatherSelection(allowedGeographies?: Set<string>) {
  const [selectedGroup, setGroup] = useState('')
  const series = useQuery({
    queryKey: ['google-trends-series'],
    queryFn: ({ signal }) => getJson<{ items: TrendSeries[] }>('/api/v1/trends/series', undefined, signal),
  })
  const points = useQuery({
    queryKey: ['weather-source-points'], queryFn: ({ signal }) => getWeatherPoints(signal), staleTime: 300_000,
  })
  const available = (series.data?.items ?? []).filter(row => !allowedGeographies || allowedGeographies.has(row.geo_id))
  const weatherPoints = points.data?.items ?? []
  const current = available.find(row => row.normalization_group === selectedGroup)
    ?? available[0]
  const weatherPoint = matchingStation(weatherPoints, current?.geo_name)
  return {
    series, points, available, current, weatherPoint, setGroup,
    pending: series.isPending || points.isPending,
    error: series.isError || points.isError,
    retry: () => { void series.refetch(); void points.refetch() },
  }
}
