import type { WeatherMonth } from '../../api/weather'

export type TrendSeries = {
  normalization_group: string
  geo_id: string
  geo_name: string
  keyword: string
}
export type TrendMonth = { period_start: string; interest_score: number }
export type WeatherEvent = {
  event_sk: string; geo_id: string; event_name: string
  start_date: string; end_date: string; source_url: string
}
export type WeatherMetric = 'rain_sum_mm' | 'temperature_mean_c'
export const metricLabels = {
  rain_sum_mm: { label: 'Lượng mưa', unit: 'mm', color: '#5d91b4' },
  temperature_mean_c: { label: 'Nhiệt độ', unit: '°C', color: '#c77943' },
}
export const eventColors = ['#557f79', '#7d72b1', '#bb8149', '#b86e87', '#5a87ad', '#7e944d', '#9d79ae', '#a05e50']
export function eventColor(index: number) {
  return index < eventColors.length ? eventColors[index] : `hsl(${(index * 137.508) % 360} 48% 44%)`
}

export function sourceLabel(value: string) {
  return value.normalize('NFC').trim().toLocaleLowerCase('vi').replace(/\s+/g, ' ')
}
export function monthIndex(value: string) {
  const [year, month] = value.slice(0, 7).split('-').map(Number)
  return year * 12 + month - 1
}
export function monthKey(index: number) {
  return `${Math.floor(index / 12)}-${String(index % 12 + 1).padStart(2, '0')}`
}
export function monthLabel(value: string) {
  return `${value.slice(5, 7)}/${value.slice(0, 4)}`
}

export function pairWeatherTrends(weather: WeatherMonth[], trends: TrendMonth[]) {
  const byMonth = new Map(weather.map(row => [row.period_start.slice(0, 7), row]))
  return trends.flatMap(row => {
    const month = row.period_start.slice(0, 7)
    const found = byMonth.get(month)
    return found ? [{
      month, interest_score: row.interest_score,
      temperature_mean_c: found.temperature_mean_c, rain_sum_mm: found.rain_sum_mm,
    }] : []
  }).sort((a, b) => a.month.localeCompare(b.month))
}

export function eventWeatherWindow(events: WeatherEvent[], weather: WeatherMonth[], padding = 3) {
  if (!events.length) return []
  const first = Math.min(...events.map(event => monthIndex(event.start_date))) - padding
  const last = Math.max(...events.map(event => monthIndex(event.end_date))) + padding
  const byMonth = new Map(weather.map(row => [row.period_start.slice(0, 7), row]))
  return Array.from({ length: last - first + 1 }, (_, offset) => {
    const index = first + offset
    const month = monthKey(index)
    const found = byMonth.get(month)
    return {
      month_index: index, month,
      temperature_mean_c: found?.temperature_mean_c ?? null,
      rain_sum_mm: found?.rain_sum_mm ?? null,
    }
  })
}

export function eventsInMonth(events: WeatherEvent[], index: number) {
  return events.filter(event => monthIndex(event.start_date) <= index && monthIndex(event.end_date) >= index)
}

export function matchingStation<T extends { location_label_raw: string }>(points: T[], location?: string) {
  const label = sourceLabel(location ?? '')
  if (!label) return undefined
  const matches = points.filter(point => sourceLabel(point.location_label_raw) === label)
  return matches.length === 1 ? matches[0] : undefined
}
