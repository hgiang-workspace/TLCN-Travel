import type { SemanticHit } from '../types/semantic'
import type { DataMode, PlaceCategory, TravelPlace } from '../types/travel'

export const isMockMode = () => import.meta.env.VITE_USE_MOCK_DATA === 'true'
export const currentDataMode = (): DataMode => isMockMode() ? 'mock' : 'production'
const dataset = async () => isMockMode() ? import('../mocks/travel') : null
export const normalizeTravelText = (value: string) => value.toLocaleLowerCase('vi').normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/đ/g, 'd')

export const travelService = {
  async getProvinces() { return (await dataset())?.mockProvinces ?? [] },
  async getPlaces(filters: { provinceId?: string; category?: PlaceCategory; query?: string } = {}) {
    const data = (await dataset())?.mockPlaces ?? []
    const query = normalizeTravelText(filters.query?.trim() ?? '')
    return data.filter(p => (!filters.provinceId || p.provinceId === filters.provinceId)
      && (!filters.category || p.category === filters.category)
      && normalizeTravelText(`${p.name} ${p.provinceName} ${p.tags.join(' ')}`).includes(query))
  },
  async getReviews(placeId: string) { return (await dataset())?.mockReviews.filter(r => r.placeId === placeId) ?? [] },
  async getEvents(provinceId: string) { return (await dataset())?.mockEvents.filter(e => e.provinceId === provinceId) ?? [] },
  async getWeather(provinceId: string) { return (await dataset())?.mockWeather.filter(w => w.provinceId === provinceId) ?? [] },
  async getSampleTrips() { return (await dataset())?.mockTrips ?? [] },
}

export function semanticPlace(hit: SemanticHit): TravelPlace {
  const sentiment = ['positive', 'neutral', 'negative'].includes(hit.sentiment)
    ? hit.sentiment as 'positive' | 'neutral' | 'negative' : 'unknown'
  return { id: hit.place_id, mode: 'production', name: hit.place_name ?? 'Địa điểm chưa có tên',
    provinceId: null, provinceName: null, category: null, address: null,
    description: hit.review_text ?? hit.chunk_text, images: [...new Set([...(hit.image_urls ?? []), hit.image_url].filter((url): url is string => Boolean(url)))],
    rating: null, reviewCount: null, tags: [], source: 'tripadvisor', sourceUrl: hit.source_url ?? undefined,
    reviews: [{ id: hit.review_id, placeId: hit.place_id, author: 'Đánh giá từ TripAdvisor',
      text: hit.review_text ?? hit.chunk_text, rating: null, sentiment, date: null }],
  }
}
