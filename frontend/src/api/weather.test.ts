import { afterEach, expect, it, vi } from 'vitest'
import { getWeatherMonthly, getWeatherSeries, weatherCalendar } from './weather'

afterEach(() => vi.unstubAllGlobals())

it('leaves absent months null and preserves an observed zero rain value', () => {
  const months = weatherCalendar([
    { period_start: '2026-01-01', temperature_mean_c: 20, rain_sum_mm: 0, expected_days: 31, available_days: 31 },
    { period_start: '2025-02-01', temperature_mean_c: 99, rain_sum_mm: 99, expected_days: 28, available_days: 28 },
  ], 2026)
  expect(months).toHaveLength(12)
  expect(months[0]).toEqual({ month: 1, temperature_mean_c: 20, rain_sum_mm: 0 })
  expect(months[1]).toEqual({ month: 2, temperature_mean_c: null, rain_sum_mm: null })
  expect(months[11].rain_sum_mm).toBeNull()
})

it('encodes point and year filters and passes the request cancellation signal', async () => {
  const fetcher = vi.fn().mockResolvedValue({ ok: true, json: async () => ({ items: [], point_count: 0 }) })
  vi.stubGlobal('fetch', fetcher)
  const signal = new AbortController().signal
  const point = `sha256:${'a'.repeat(64)}`
  await getWeatherMonthly(point, 2025, signal)
  const [url, options] = fetcher.mock.calls[0]
  expect(String(url)).toContain('/api/v1/weather/monthly?')
  const query = new URL(String(url), 'http://localhost').searchParams
  expect(query.get('source_point_sk')).toBe(point)
  expect(query.get('year')).toBe('2025')
  expect(options.signal).toBe(signal)
})

it('loads the whole pinned weather series without a year restriction for cross-source charts', async () => {
  const fetcher = vi.fn().mockResolvedValue({ ok: true, json: async () => ({ items: [], point_count: 0 }) })
  vi.stubGlobal('fetch', fetcher)
  const point = `sha256:${'a'.repeat(64)}`
  await getWeatherSeries(point)
  const query = new URL(String(fetcher.mock.calls[0][0]), 'http://localhost').searchParams
  expect(query.get('source_point_sk')).toBe(point)
  expect(query.has('year')).toBe(false)
})
