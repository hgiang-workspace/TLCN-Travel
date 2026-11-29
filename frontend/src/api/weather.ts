import { getJson } from './client'

export type WeatherSourcePoint = {
  source_point_sk: string
  location_label_raw: string
  latitude: number
  longitude: number
  first_month: string
  last_month: string
  month_count: number
  years: number[]
}

export type WeatherMonth = {
  period_start: string
  temperature_mean_c: number
  rain_sum_mm: number
  expected_days: number
  available_days: number
}

export function getWeatherPoints(signal?: AbortSignal) {
  return getJson<{
    items: WeatherSourcePoint[]
    source_point_count: number
    gold_snapshot_id: string
  }>('/api/v1/weather/points', undefined, signal)
}

export function getWeatherMonthly(point: string, year: number, signal?: AbortSignal) {
  return getJson<{ items: WeatherMonth[]; point_count: number }>(
    '/api/v1/weather/monthly',
    new URLSearchParams({ source_point_sk: point, year: String(year) }), signal,
  )
}

export function getWeatherSeries(point: string, signal?: AbortSignal) {
  return getJson<{ items: WeatherMonth[]; point_count: number }>(
    '/api/v1/weather/monthly', new URLSearchParams({ source_point_sk: point }), signal,
  )
}

export function weatherCalendar(items: WeatherMonth[], year: number) {
  const byMonth = new Map(items.filter(item => item.period_start.startsWith(`${year}-`))
    .map(item => [Number(item.period_start.slice(5, 7)), item]))
  return Array.from({ length: 12 }, (_, index) => {
    const item = byMonth.get(index + 1)
    return {
      month: index + 1,
      temperature_mean_c: item?.temperature_mean_c ?? null,
      rain_sum_mm: item?.rain_sum_mm ?? null,
    }
  })
}
