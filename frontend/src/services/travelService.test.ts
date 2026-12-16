import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { mockEvents, mockPlaces, mockProvinces, mockReviews, mockTrips, mockWeather } from '../mocks/travel'
import { currentDataMode, isMockMode, semanticPlace, travelService } from './travelService'

beforeEach(() => vi.stubEnv('VITE_USE_MOCK_DATA', 'true'))
afterEach(() => vi.unstubAllEnvs())

it('has stable unique IDs and complete province, review, event, weather and trip links', () => {
  expect(mockProvinces.map(p => p.name)).toEqual(['Đà Nẵng', 'Lâm Đồng', 'An Giang'])
  const ids = [...mockProvinces, ...mockPlaces, ...mockReviews, ...mockEvents, ...mockWeather, ...mockTrips].map(item => item.id)
  expect(new Set(ids).size).toBe(ids.length)
  for (const province of mockProvinces) {
    const places = mockPlaces.filter(p => p.provinceId === province.id)
    expect(places).toHaveLength(10)
    expect(new Set(places.map(p => p.category)).size).toBe(3)
    expect(mockEvents.filter(e => e.provinceId === province.id)).toHaveLength(2)
    expect(mockWeather.filter(w => w.provinceId === province.id)).toHaveLength(7)
    for (const place of places) {
      const reviews = mockReviews.filter(r => r.placeId === place.id)
      expect(reviews).toHaveLength(5)
      expect(reviews.reduce((sum, r) => sum + r.rating!, 0) / reviews.length).toBe(place.rating)
    }
  }
  for (const event of mockEvents) expect(mockPlaces.find(p => p.id === event.placeId)?.provinceId).toBe(event.provinceId)
  expect(mockTrips).toHaveLength(3)
  for (const trip of mockTrips) for (const day of trip.days) for (const stop of day.stops) {
    expect(mockPlaces.some(p => p.id === stop.place.id)).toBe(true)
    expect(stop.place.mode).toBe(trip.mode)
  }
})

it('filters without accents and never returns mock catalog data in production', async () => {
  expect(isMockMode()).toBe(true)
  expect((await travelService.getPlaces({ query: 'my khe' }))[0].name).toBe('Biển Mỹ Khê')
  expect(await travelService.getPlaces({ provinceId: mockProvinces[1].id, category: 'food' })).toHaveLength(3)
  vi.stubEnv('VITE_USE_MOCK_DATA', 'false')
  expect(currentDataMode()).toBe('production')
  expect(await travelService.getPlaces()).toEqual([])
  expect(await travelService.getProvinces()).toEqual([])
  expect(await travelService.getReviews(mockPlaces[0].id)).toEqual([])
  expect(await travelService.getSampleTrips()).toEqual([])
})

it('does not reinterpret semantic relevance as a rating or infer a province', () => {
  const place = semanticPlace({ place_id: 'real-place', place_name: 'Tên từ nguồn', score: .99,
    review_id: 'real-review', sentiment: 'negative', chunk_text: 'Nội dung đánh giá.',
  } as Parameters<typeof semanticPlace>[0])
  expect(place.id).toBe('real-place')
  expect(place.mode).toBe('production')
  expect(place.rating).toBeNull()
  expect(place.provinceId).toBeNull()
  expect(place.reviews?.[0].sentiment).toBe('negative')
})
