import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { getJson } from '../../api/client'
import { getWeatherPoints } from '../../api/weather'
import { sourceLabel } from './weatherComparisons'
import type { TrendSeries } from './weatherComparisons'

export function useWeatherSelection(allowedGeographies?: Set<string>) {
  const [selectedGroup, setGroup] = useState('')
  const [pointChoices, setPointChoices] = useState<Record<string, string>>({})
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
    ?? available.find(row => weatherPoints.some(point => sourceLabel(point.location_label_raw) === sourceLabel(row.geo_name)))
    ?? available[0]
  // Exact source-label convenience only. Never roll a city up to a province or pick an unrelated fallback point.
  const exact = weatherPoints.find(row => sourceLabel(row.location_label_raw) === sourceLabel(current?.geo_name ?? ''))
  const chosen = current ? pointChoices[current.geo_id] ?? exact?.source_point_sk : undefined
  const weatherPoint = weatherPoints.find(row => row.source_point_sk === chosen)
  return {
    series, points, available, current, weatherPoints, weatherPoint, setGroup,
    choosePoint: (id: string) => current && setPointChoices(previous => ({ ...previous, [current.geo_id]: id })),
    pending: series.isPending || points.isPending,
    error: series.isError || points.isError,
    retry: () => { void series.refetch(); void points.refetch() },
  }
}
