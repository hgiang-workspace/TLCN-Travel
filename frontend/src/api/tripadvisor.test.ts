import { afterEach, describe, expect, it, vi } from 'vitest'
import { getGeographies, getTripAdvisorAspects, getTripAdvisorOverview } from './tripadvisor'

afterEach(() => vi.unstubAllGlobals())
const response = (body: unknown, status = 200) => new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } })

describe('TripAdvisor API client', () => {
  it('encodes geography and analytics filters used by the analysis page', async () => {
    const fetchMock = vi.fn().mockImplementation(() => Promise.resolve(response([])))
    vi.stubGlobal('fetch', fetchMock)
    await getGeographies("x' OR 1=1")
    await getTripAdvisorOverview({ geo_id: ['vn-travel-geo:da-nang'] })
    await getTripAdvisorAspects({ geo_id: ['a', 'b'] })
    const urls = fetchMock.mock.calls.map((call) => new URL(String(call[0])))
    expect(urls[0].pathname).toBe('/api/v1/geographies')
    expect(urls[0].searchParams.get('q')).toBe("x' OR 1=1")
    expect(urls[1].pathname).toBe('/api/v1/analytics/overview')
    expect(urls[1].searchParams.getAll('geo_id')).toEqual(['vn-travel-geo:da-nang'])
    expect(urls[2].pathname).toBe('/api/v1/analytics/aspects')
    expect(urls[2].searchParams.getAll('geo_id')).toEqual(['a', 'b'])
  })

  it('does not silently turn HTTP errors into empty data', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(response({}, 503)))
    await expect(getTripAdvisorOverview()).rejects.toMatchObject({ status: 503 })
  })
})
