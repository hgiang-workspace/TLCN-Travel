import type { WeatherMonth } from '../../api/weather'
import { monthIndex, monthKey } from './weatherComparisons'

type Observation = { period_start: string; interest_score: number | null; source_is_partial?: boolean }
type Weather = WeatherMonth & { month_complete?: boolean; valid_temperature_days?: number; valid_rain_days?: number }
const mean = (xs: number[]) => xs.reduce((a, b) => a + b, 0) / xs.length

function uniqueMonths<T extends { period_start: string }>(rows: T[]) {
  const map = new Map<number, T | null>()
  for (const row of rows) {
    if (!/^\d{4}-(0[1-9]|1[0-2])(?:-|$)/.test(row.period_start)) continue
    const index = monthIndex(row.period_start)
    map.set(index, map.has(index) ? null : row)
  }
  return map
}

export function timeline(rows: Observation[]) {
  const map = uniqueMonths(rows)
  if (!map.size) return []
  function score(i: number) {
    const row = map.get(i)
    const x = row?.interest_score
    return !row?.source_is_partial && x != null && Number.isFinite(x) && x >= 0 && x <= 100 ? x : null
  }
  const start = Math.min(...map.keys())
  return Array.from({ length: Math.max(...map.keys()) - start + 1 }, (_, j) => {
    const i = start + j
    const interest = score(i)
    const prior = score(i - 12)
    return { month: monthKey(i), year: Math.floor(i / 12), interest, prior,
      yoy: interest !== null && prior ? 100 * (interest - prior) / prior : null }
  })
}

type Series = ReturnType<typeof timeline>
export function seasonal(data: Series) {
  const years = [...new Set(data.map(p => p.year))]
  const profiles = years.flatMap(year => {
    const xs = data.flatMap(p => p.year === year && p.interest !== null ? [p.interest] : [])
    if (xs.length !== 12 || !mean(xs)) return []
    const avg = mean(xs)
    return [{ year, indices: xs.map(x => 100 * x / avg),
      cv: 100 * Math.sqrt(mean(xs.map(x => (x - avg) ** 2))) / avg }]
  })
  const indices = profiles.length ? profiles[0].indices.map((_, i) => ({
    month: i + 1, index: mean(profiles.map(p => p.indices[i])),
  })) : []
  const values = indices.map(p => p.index)
  const extreme = (value: number) => values.every(x => x === values[0]) ? '—'
    : indices.filter(p => p.index === value).map(p => 'T' + p.month).join(', ')
  return { indices, years: profiles.map(p => p.year), high: extreme(Math.max(...values)),
    low: extreme(Math.min(...values)), cv: profiles.length ? mean(profiles.map(p => p.cv)) : null }
}

// Centered midranks give tied observations the same weight.
function ranks(xs: number[]) {
  return xs.map(x => xs.reduce((sum, y) => sum + Math.sign(x - y), 0) / 2)
}

type Metric = 'temperature_mean_c' | 'rain_sum_mm'

function weatherValue(w: Weather | null | undefined, key: Metric) {
  const valid = key === 'rain_sum_mm' ? w?.valid_rain_days : w?.valid_temperature_days
  if (!w || w.month_complete === false || !(w.expected_days > 0) || w.available_days !== w.expected_days ||
    (valid != null && valid !== w.expected_days) || !Number.isFinite(w[key]) ||
    (key === 'rain_sum_mm' && w[key] < 0)) return null
  return w[key]
}

export function weatherGrid(weather: Weather[], years: string[], key: Metric) {
  const map = uniqueMonths(weather)
  return years.map(year => ({
    year, values: Array.from({ length: 12 }, (_, m) => weatherValue(map.get(Number(year) * 12 + m), key)),
  }))
}

export function correlations(data: Series, weather: Weather[]) {
  const map = uniqueMonths(weather)
  return [...new Set(data.map(p => p.year))].reverse().map(year => {
    function correlate(key: 'temperature_mean_c' | 'rain_sum_mm') {
      const pairs = data.flatMap(p => {
        const value = weatherValue(map.get(monthIndex(p.month)), key)
        return p.year === year && p.interest !== null && value !== null ? [[p.interest, value]] : []
      })
      const x = ranks(pairs.map(p => p[0]))
      const y = ranks(pairs.map(p => p[1]))
      const dot = (a: number[], b: number[]) => a.reduce((s, v, i) => s + v * b[i], 0)
      const denominator = Math.sqrt(dot(x, x) * dot(y, y))
      return { n: pairs.length, rho: pairs.length >= 6 && denominator ? dot(x, y) / denominator : null }
    }
    return { year, cells: [correlate('temperature_mean_c'), correlate('rain_sum_mm')] }
  })
}
