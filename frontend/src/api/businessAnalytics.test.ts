import { afterEach, expect, it, vi } from 'vitest'
import { getSearchAnalytics, getWeatherEventAnalytics } from './businessAnalytics'

afterEach(() => vi.unstubAllGlobals())

it('sends one selected group and point without combining source rows in the client', async () => {
  const payload = { items: [{ interest_score: 0, rain_sum_mm: 0, events: [] }], point_count: 1 }
  const fetcher = vi.fn(async (input: RequestInfo | URL) => {
    expect(String(input)).toContain('/analytics/search-monthly')
    return { ok: true, json: async () => payload }
  })
  vi.stubGlobal('fetch', fetcher)
  expect(await getSearchAnalytics('group', undefined, 'sha256:point', 3)).toEqual(payload)
  const url = new URL(String(fetcher.mock.calls[0][0]))
  expect(url.pathname).toBe('/api/v1/analytics/search-monthly')
  expect(url.searchParams.get('source_point_sk')).toBe('sha256:point')
  expect(url.searchParams.get('event_padding')).toBe('3')
  expect(fetcher).toHaveBeenCalledTimes(1)
})

it('preserves missing observations and safely encodes a selected geography', async () => {
  const payload = { items: [{ rain_sum_mm: null, temperature_mean_c: null, event_count: 2 }] }
  const fetcher = vi.fn(async (input: RequestInfo | URL) => {
    expect(String(input)).toContain('/analytics/weather-events')
    return { ok: true, json: async () => payload }
  })
  vi.stubGlobal('fetch', fetcher)
  expect(await getWeatherEventAnalytics('point', 'geo:Thừa Thiên Huế', 2)).toEqual(payload)
  const url = new URL(String(fetcher.mock.calls[0][0]))
  expect(url.searchParams.get('geo_id')).toBe('geo:Thừa Thiên Huế')
  expect(url.searchParams.get('padding_months')).toBe('2')
})

it('does not fall back to legacy source merging when analytics is unavailable', async () => {
  const fetcher = vi.fn(async () => ({ ok: false, status: 503 }))
  vi.stubGlobal('fetch', fetcher)
  await expect(getSearchAnalytics('group')).rejects.toMatchObject({ status: 503 })
  expect(fetcher).toHaveBeenCalledTimes(1)
})
