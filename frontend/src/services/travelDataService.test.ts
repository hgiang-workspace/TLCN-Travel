import { beforeEach, describe, expect, it, vi } from 'vitest'
import { comparePlaces, getPlace, getPlaceAspects, getPlaces } from '../api/tripadvisor'
import { travelDataService, UnsupportedDomainFilterError } from './travelDataService'

vi.mock('../api/tripadvisor', () => ({ comparePlaces: vi.fn(), getPlace: vi.fn(), getPlaceAspects: vi.fn(), getPlaces: vi.fn() }))

const overview = { place_id: 'p1', place_name: 'Alpha', place_type_raw: 'Spa', address_raw: null, geo_id: 'vn-travel-geo:ha-noi', geo_name: 'Hà Nội', geo_kind: 'city_destination', source_rating: 5, source_rating_scale: null, source_review_count: 12, eligible_review_count: 4, positive_review_count: 2, neutral_review_count: 1, negative_review_count: 1, positive_review_share: 0.5, neutral_review_share: 0.25, negative_review_share: 0.25 }
const aspect = { aspect_code: 'service', aspect_review_count: 2, positive_review_count: 1, neutral_review_count: 0, negative_review_count: 1, total_mention_count: 3, positive_review_share: 0.5, negative_review_share: 0.5 }

describe('travelDataService', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    vi.mocked(getPlaces).mockResolvedValue({ items: [overview], total: 1, limit: 50, offset: 0 })
    vi.mocked(getPlace).mockResolvedValue(overview)
    vi.mocked(getPlaceAspects).mockResolvedValue([aspect])
    vi.mocked(comparePlaces).mockResolvedValue([{ place_id: 'p1', known: true, overview, aspects: [aspect] }])
  })

  it('preserves source rating, eligible-review semantics and null rating scale', async () => {
    const [place] = await travelDataService.searchPlaces('', 'all')
    expect(place).toMatchObject({ rating: 5, ratingScale: null, reviewCount: 4, positiveCount: 2, domain: null })
    const detail = await travelDataService.getPlace('p1')
    expect(detail.aspects).toEqual([{ label: 'Dịch vụ', score: 50 }])
  })

  it('fails visibly instead of guessing a normalized domain', async () => {
    await expect(travelDataService.searchPlaces('', 'food')).rejects.toBeInstanceOf(UnsupportedDomainFilterError)
    expect(getPlaces).not.toHaveBeenCalled()
  })

  it('uses the compare endpoint and preserves its result order', async () => {
    await expect(travelDataService.compare(['p1'])).resolves.toMatchObject([{ id: 'p1' }])
    expect(comparePlaces).toHaveBeenCalledWith(['p1'])
  })
})
