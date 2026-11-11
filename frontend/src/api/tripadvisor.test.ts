import { afterEach, describe, expect, it, vi } from 'vitest'
import { comparePlaces, getPlace, getPlaceAspects, getPlaces, getTripAdvisorAspects, getTripAdvisorOverview } from './tripadvisor'

afterEach(() => vi.unstubAllGlobals())
const response = (body: unknown, status = 200) => new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } })

describe('TripAdvisor API client', () => {
  it('calls all six endpoints and encodes user-controlled values', async () => {
    const fetchMock = vi.fn().mockImplementation(() => Promise.resolve(response([])))
    vi.stubGlobal('fetch', fetchMock)
    await getPlaces({ q: "x' OR 1=1", limit: 20, offset: 40, sort_by: 'source_rating', direction: 'asc' })
    await getPlace('place/id')
    await getPlaceAspects('place/id')
    await getTripAdvisorOverview({ geo_id: ['vn-travel-geo:da-nang'] })
    await getTripAdvisorAspects()
    await comparePlaces(['place-b', 'place-a'])
    const urls = fetchMock.mock.calls.map((call) => new URL(String(call[0])))
    expect(urls[0].pathname).toBe('/api/v1/places')
    expect(urls[0].searchParams.get('q')).toBe("x' OR 1=1")
    expect(urls[0].searchParams.get('offset')).toBe('40')
    expect(urls[1].pathname).toBe('/api/v1/places/place%2Fid')
    expect(urls[2].pathname).toBe('/api/v1/places/place%2Fid/aspects')
    expect(urls[3].pathname).toBe('/api/v1/analytics/overview')
    expect(urls[3].searchParams.getAll('geo_id')).toEqual(['vn-travel-geo:da-nang'])
    expect(urls[4].pathname).toBe('/api/v1/analytics/aspects')
    expect(urls[5].searchParams.getAll('place_id')).toEqual(['place-b', 'place-a'])
  })

  it('does not silently turn HTTP errors into empty data', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(response({}, 503)))
    await expect(getTripAdvisorOverview()).rejects.toMatchObject({ status: 503 })
  })
})
