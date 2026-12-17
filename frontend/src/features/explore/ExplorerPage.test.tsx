import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { MemoryRouter } from 'react-router'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { getSemanticStatus, semanticSearch } from '../../api/semantic'
import { getFoodyMap, type FoodyMapResponse } from '../../api/foody'
import { explore, type ExplorePage, type ExplorePlace, type ExploreSemanticResult } from '../../api/explore'
import { ApiError } from '../../api/client'
import type { SemanticHit, SemanticResponse } from '../../types/semantic'
import { ExploreSidebar } from './ExploreSidebar'
import { ExplorerPage } from './ExplorerPage'

vi.mock('./StreetMap', () => ({ default: ({ province }: { province: string }) => <div aria-label="Đường phố OpenStreetMap">{province || 'Toàn quốc'}</div> }))
vi.mock('../../api/semantic', () => ({ getSemanticStatus: vi.fn(), semanticSearch: vi.fn() }))
vi.mock('../../api/foody', () => ({ getFoodyMap: vi.fn() }))
vi.mock('../../api/explore', async () => {
  const actual = await vi.importActual<typeof import('../../api/explore')>('../../api/explore')
  return { ...actual, explore: { provinces: vi.fn(), places: vi.fn(), summary: vi.fn(), detail: vi.fn(), search: vi.fn() } }
})
const catalogPlaces: ExplorePlace[] = Array.from({ length: 31 }, (_, i) => ({
  place_id: `canonical-${i + 1}`, name: `Địa điểm ${String(i + 1).padStart(2, '0')}`,
  category: i === 30 ? null : i % 3 === 0 ? 'attraction' : i % 3 === 1 ? 'accommodation' : 'food_and_drink',
  subcategory: i === 30 ? null : ['park', 'hotel', 'cafe'][i % 3],
  province_id: i === 30 ? null : 'lam-dong', province_name: i === 30 ? null : 'Lâm Đồng',
  latitude: i === 30 ? null : 11.94, longitude: i === 30 ? null : 108.43,
  address: i === 1 ? null : 'Địa chỉ từ nguồn', sources: i === 0 ? ['osm', 'tripadvisor'] : ['osm'],
  photos: [],
  has_comments: false,
}))
function semanticResult(items = catalogPlaces): ExploreSemanticResult {
  return {
    items: items.map((p, i) => ({ ...p, semantic_score: 1 - i / 100 })), total: items.length,
    active_generation: 'generation', corpus_build_id: 'build', model_id: 'model', model_fingerprint: 'model-version',
    retrieval_limit: 100, retrieval_limited: false, unmapped_source_records: 0, ambiguous_source_records: 0, data_version: {},
  }
}
const foodyResponse: FoodyMapResponse = {
  source: 'foody', gold_build_id: 'foody-build', gold_snapshot_id: '123', boundary_sha256: 'boundary',
  items: [{ province_id: 'vn63:lam-dong', province_name: 'Lâm Đồng' }, { province_id: 'vn63:da-nang', province_name: 'Đà Nẵng' }],
  places: Array.from({ length: 25 }, (_, index) => ({
    observation_sk: `foody-${index}`, province_id: index < 24 ? 'vn63:lam-dong' : 'vn63:da-nang',
    province_name: index < 24 ? 'Lâm Đồng' : 'Đà Nẵng',
    name: index === 0 ? 'Phở Đà Lạt' : `Quán Foody ${index + 1}`, address: `${index + 1} Đường A`,
    source_url: `https://www.foody.vn/fixture/place-${index}`, review_count: 12,
    rating_valid: true, rating_source: index === 0 ? 9.2 : 8,
    price_valid: true, price_min_source: 25000, price_max_source: 180000,
  })),
}
const hit: SemanticHit = {
  point_id: 'point-1', place_id: 'place-1', place_name: 'Khách sạn từ dữ liệu thật',
  source_url: 'https://www.tripadvisor.com.vn/Hotel_Review-fixture.html', review_text: 'Không gian rất yên tĩnh.',
  image_url: 'http://localhost:8000/api/v1/media/tripadvisor/fixture-photo',
  image_urls: [1, 2, 3].map(index => `http://localhost:8000/api/v1/media/tripadvisor/photo-${index}`),
  review_id: 'review-1', review_sentiment_id: 'prediction-1', aspect_sentiment_id: null,
  aspect_code: null, source_id: 'tripadvisor', source_record_sk: 'record-1',
  sentiment: 'positive', confidence: .9, score: .8, chunk_text: 'Không gian',
  chunk_text_hash: 'hash', chunk_index: 0, chunk_count: 1, text_basis: 'review',
}
const response: SemanticResponse = {
  active_generation: 'generation', silver_build_id: 'build', silver_snapshots: {}, model_id: 'model',
  model_revision: 'revision', model_fingerprint: 'fingerprint', config_fingerprint: 'config',
  declared_revision_verified: false, text_basis: 'review', mode: 'both', top_k: 20,
  reviews: [{ ...hit, image_url: null, image_urls: [] }, { ...hit, point_id: 'point-2' }],
  aspects: [{ ...hit, point_id: 'point-3', aspect_code: 'service' }], latency_ms: {},
}
const mapAsset = { viewBox: '0 0 600 642', features: [
  { province_id: 'vn63:lam-dong', province_name: 'Lâm Đồng', path: 'M0 0H20V20Z', bounds: [0, 0, 20, 20] },
  { province_id: 'vn63:da-nang', province_name: 'Đà Nẵng', path: 'M20 20H40V40Z', bounds: [20, 20, 40, 40] },
] }
function renderPage(route = '/explore?source=reviews') {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: 0 } } })
  return render(<QueryClientProvider client={client}><MemoryRouter initialEntries={[route]}>
    <div className="explore-layout"><ExploreSidebar /><ExplorerPage /></div>
  </MemoryRouter></QueryClientProvider>)
}
beforeEach(() => {
  localStorage.clear()
  vi.clearAllMocks()
  vi.stubGlobal('fetch', vi.fn().mockResolvedValue({ ok: true, json: async () => mapAsset }))
  vi.mocked(getSemanticStatus).mockResolvedValue({ ready: true, reason: null, model_compatible: true, active_generation: 'generation', model_id: 'model', model_fingerprint: 'fingerprint', verified_point_counts: {} })
  vi.mocked(semanticSearch).mockResolvedValue(response)
  vi.mocked(getFoodyMap).mockResolvedValue(foodyResponse)
  vi.mocked(explore.search).mockImplementation(async filters => semanticResult(catalogPlaces.filter(p =>
    (!filters.category || p.category === filters.category) && (!filters.subcategory || p.subcategory === filters.subcategory)
    && (!filters.province_id || p.province_id === filters.province_id))))
  vi.mocked(explore.provinces).mockResolvedValue({ items: [
    { province_id: 'lam-dong', province_name: 'Lâm Đồng', region_id: 'central', region_name: 'Trung', place_count: 30 },
    { province_id: 'da-nang', province_name: 'Đà Nẵng', region_id: 'central', region_name: 'Trung', place_count: 0 },
  ], data_version: {} })
  vi.mocked(explore.places).mockImplementation(async filters => {
    const rows = catalogPlaces.filter(p => (!filters.category || p.category === filters.category)
      && (!filters.subcategory || p.subcategory === filters.subcategory)
      && (!filters.province_id || p.province_id === filters.province_id)
      && (!filters.search || p.name?.includes(String(filters.search))))
    const offset = Number(filters.offset ?? 0), limit = Number(filters.limit ?? 30)
    return { items: rows.slice(offset, offset + limit), total: rows.length, limit, offset, data_version: {} }
  })
  vi.mocked(explore.summary).mockResolvedValue({ total: 31, with_coordinates: 30, unclassified: 1,
    categories: { attraction: 10, accommodation: 10, food_and_drink: 10 },
    subcategories: [
      { category: 'attraction', subcategory: 'park', count: 10 },
      { category: 'accommodation', subcategory: 'hotel', count: 10 },
      { category: 'food_and_drink', subcategory: 'cafe', count: 10 },
      { category: null, subcategory: null, count: 1 },
    ], data_version: {},
  })
  vi.mocked(explore.detail).mockImplementation(async id => ({
    ...catalogPlaces.find(p => p.place_id === id)!, source_records: [{ source: 'osm', source_key: 'node:1' }],
    redirected_from: null, data_version: {},
  }))
})
afterEach(() => { cleanup(); vi.unstubAllGlobals() })

it('loads canonical places without source labels, instructions or detail controls', async () => {
  renderPage('/explore')
  expect(await screen.findByRole('heading', { name: 'Địa điểm 01' })).toBeTruthy()
  expect(screen.getAllByRole('article')).toHaveLength(30)
  expect(screen.queryByText('TOÀN QUỐC · MINH HỌA')).toBeNull()
  expect(screen.queryByRole('heading', { name: 'Hồ Xuân Hương' })).toBeNull()
  expect(getSemanticStatus).not.toHaveBeenCalled()
  expect(getFoodyMap).not.toHaveBeenCalled()
  expect(screen.queryByText(/địa điểm chưa phân loại/)).toBeNull()
  expect(screen.queryByText(/Ưu tiên có ảnh|Chọn phạm vi ở bản đồ Tỉnh thành/)).toBeNull()
  const first = within(screen.getAllByRole('article')[0])
  expect(first.queryByRole('img')).toBeNull()
  expect(first.queryByText(/OpenStreetMap · TripAdvisor/)).toBeNull()
  expect(first.queryByText('Địa chỉ từ nguồn')).toBeNull()
  expect(first.queryByRole('button')).toBeNull()
  fireEvent.click(first.getByRole('heading', { name: 'Địa điểm 01' }))
  expect(explore.detail).not.toHaveBeenCalled()
  expect(screen.queryByLabelText('Chi tiết Địa điểm 01')).toBeNull()
})

it('paginates canonical places and sends category, subtype, province ID and name filters to the API', async () => {
  renderPage('/explore')
  await screen.findByRole('heading', { name: 'Địa điểm 01' })
  fireEvent.click(screen.getByRole('button', { name: 'Trang sau' }))
  expect(await screen.findByRole('heading', { name: 'Địa điểm 31' })).toBeTruthy()
  expect(screen.queryByText(/Chưa phân loại · Chưa xác định tỉnh/)).toBeNull()
  fireEvent.click(screen.getByRole('tab', { name: /^Tham quan/ }))
  await screen.findByRole('heading', { name: 'Địa điểm 01' })
  expect(explore.places).toHaveBeenLastCalledWith(expect.objectContaining({ category: 'attraction', offset: 0 }), expect.anything())
  fireEvent.change(screen.getByLabelText('Loại chi tiết'), { target: { value: 'park' } })
  await waitFor(() => expect(explore.places).toHaveBeenLastCalledWith(expect.objectContaining({ subcategory: 'park', offset: 0 }), expect.anything()))
  fireEvent.click(await screen.findByRole('button', { name: 'Khám phá Lâm Đồng' }))
  await waitFor(() => expect(explore.places).toHaveBeenLastCalledWith(expect.objectContaining({ province_id: 'lam-dong' }), expect.anything()))
  fireEvent.change(screen.getByLabelText('Cách tìm kiếm'), { target: { value: 'name' } })
  fireEvent.change(screen.getByLabelText('Câu tìm kiếm'), { target: { value: 'Địa điểm 01' } })
  fireEvent.click(screen.getByRole('button', { name: 'Tìm kiếm' }))
  await waitFor(() => expect(explore.places).toHaveBeenLastCalledWith(expect.objectContaining({ search: 'Địa điểm 01', offset: 0 }), expect.anything()))
  expect(await screen.findByRole('heading', { name: 'Địa điểm 01' })).toBeTruthy()
  expect(screen.getAllByRole('article')).toHaveLength(1)
  expect(semanticSearch).not.toHaveBeenCalled()
})

it('shows loading and empty catalog states without illustrative fallback places', async () => {
  let finish!: (value: ExplorePage) => void
  vi.mocked(explore.places).mockReturnValue(new Promise(resolve => { finish = resolve }))
  renderPage('/explore')
  expect(await screen.findByText('Đang tải địa điểm…')).toBeTruthy()
  expect(screen.queryByRole('article')).toBeNull()
  finish({ items: [], total: 0, limit: 30, offset: 0, data_version: {} })
  expect(await screen.findByText('Chưa tìm thấy kết quả phù hợp')).toBeTruthy()
  expect(screen.queryByRole('article')).toBeNull()
})

it('retries a canonical place API failure without calling semantic search or Foody', async () => {
  vi.mocked(explore.places).mockRejectedValueOnce(new Error('offline'))
  renderPage('/explore')
  const results = within(screen.getByRole('region', { name: 'Kết quả phù hợp' }))
  expect(await results.findByRole('alert')).toBeTruthy()
  expect(screen.queryByRole('article')).toBeNull()
  fireEvent.click(results.getByRole('button', { name: 'Thử lại' }))
  expect(await screen.findByRole('heading', { name: 'Địa điểm 01' })).toBeTruthy()
  expect(getSemanticStatus).not.toHaveBeenCalled()
  expect(getFoodyMap).not.toHaveBeenCalled()
})

it('shows photos without source captions or detail controls and preserves saved photos', async () => {
  const photos = (['tripadvisor', 'booking', 'google_maps'] as const).map((source, i) => ({
    image_id: String(i), url: `http://localhost:8000/api/explore/media/${i}`, source,
    source_url: `https://example.test/${source}`, author: source === 'google_maps' ? 'Tác giả ảnh' : null,
  }))
  vi.mocked(explore.places).mockResolvedValueOnce({ items: [{ ...catalogPlaces[0], photos }], total: 1, limit: 30, offset: 0, data_version: {} })
  const view = renderPage('/explore')
  const card = within(await screen.findByRole('article'))
  expect(card.getByRole('img', { name: 'Địa điểm 01 · Ảnh 1' }).getAttribute('src')).toBe(photos[0].url)
  expect(card.queryByText(/Ảnh:|TripAdvisor|Booking|Google Maps|Tác giả ảnh/)).toBeNull()
  expect(card.queryByRole('link')).toBeNull()
  expect(card.queryByRole('button', { name: /Xem chi tiết/ })).toBeNull()
  expect(card.getByText('Tham quan · Lâm Đồng')).toBeTruthy()
  fireEvent.error(card.getByRole('img', { name: 'Địa điểm 01 · Ảnh 2' }))
  expect(card.getByRole('img', { name: 'Không tải được ảnh 2 của Địa điểm 01' })).toBeTruthy()
  fireEvent.click(card.getByRole('button', { name: 'Lưu Địa điểm 01' }))
  view.unmount()
  renderPage('/explore?saved=1')
  expect(screen.getByRole('img', { name: 'Địa điểm 01 · Ảnh 1' }).getAttribute('src')).toBe(photos[0].url)
})

it('collapses a card to its name when every photo fails to load', async () => {
  vi.mocked(explore.places).mockResolvedValueOnce({
    items: [{ ...catalogPlaces[0], photos: [{ image_id: 'broken', url: 'http://localhost:8000/api/explore/media/broken', source: 'booking', source_url: null, author: null }] }],
    total: 1, limit: 30, offset: 0, data_version: {},
  })
  renderPage('/explore')
  fireEvent.error(await screen.findByRole('img', { name: 'Địa điểm 01 · Ảnh 1' }))
  const card = screen.getByRole('article')
  expect(card.textContent).toBe('Địa điểm 01')
  expect(within(card).queryByRole('img')).toBeNull()
  expect(within(card).queryByRole('button')).toBeNull()
})

it('keeps an unclassified place visible with photos but omits its missing category and sources', async () => {
  vi.mocked(explore.places).mockResolvedValueOnce({
    items: [{ ...catalogPlaces[0], category: null, subcategory: null, photos: [{ image_id: 'one', url: 'http://localhost:8000/api/explore/media/one', source: 'tripadvisor', source_url: null, author: null }] }],
    total: 1, limit: 30, offset: 0, data_version: {},
  })
  renderPage('/explore')
  const card = within(await screen.findByRole('article'))
  expect(card.getByRole('heading', { name: 'Địa điểm 01' })).toBeTruthy()
  expect(card.getByRole('img', { name: 'Địa điểm 01 · Ảnh 1' })).toBeTruthy()
  expect(card.getByText('Lâm Đồng')).toBeTruthy()
  expect(screen.queryByText(/Chưa phân loại|chưa phân loại/)).toBeNull()
  expect(card.queryByText(/OpenStreetMap|TripAdvisor/)).toBeNull()
})

it('hides old source and unclassified labels stored with saved canonical places', () => {
  localStorage.setItem('travel-explorer-saved-places', JSON.stringify([{
    id: 'old-catalog', name: 'Địa điểm đã lưu', subtitle: 'Chưa phân loại · Lâm Đồng · TripAdvisor',
    category: 'Chưa phân loại', province: 'Lâm Đồng', source: 'catalog', aspects: [],
    description: 'Địa chỉ từ nguồn', demo: false, positive: false, score: 0,
  }]))
  renderPage('/explore?saved=1')
  const card = within(screen.getByRole('article'))
  expect(card.getByText('Lâm Đồng')).toBeTruthy()
  expect(card.queryByText(/Chưa phân loại|TripAdvisor/)).toBeNull()
  expect(card.getByRole('button', { name: 'Bỏ lưu Địa điểm đã lưu' })).toBeTruthy()
})

it('starts with the Figma national illustration and makes no semantic API request', async () => {
  renderPage()
  expect(screen.getByRole('heading', { name: 'Khám phá Du Lịch Việt Nam.' })).toBeTruthy()
  expect(screen.getByText('TOÀN QUỐC · MINH HỌA')).toBeTruthy()
  expect(screen.getAllByRole('article')).toHaveLength(3)
  expect((screen.getByLabelText('Câu tìm kiếm') as HTMLInputElement).value).toBe('chỗ đi dạo yên tĩnh, gần thiên nhiên')
  await waitFor(() => expect(fetch).toHaveBeenCalled())
  expect(getSemanticStatus).not.toHaveBeenCalled()
  expect(semanticSearch).not.toHaveBeenCalled()
  expect(getFoodyMap).not.toHaveBeenCalled()
})

it('keeps the legacy review route available and returns to the current search bar', async () => {
  renderPage('/explore?source=reviews')
  expect(screen.getByText('TOÀN QUỐC · MINH HỌA')).toBeTruthy()
  expect((screen.getByLabelText('Câu tìm kiếm') as HTMLInputElement).value).toBe('chỗ đi dạo yên tĩnh, gần thiên nhiên')
  fireEvent.click(screen.getByRole('link', { name: 'Xem danh sách địa điểm ↗' }))
  expect(await screen.findByRole('heading', { name: 'Địa điểm 01' })).toBeTruthy()
  expect((screen.getByLabelText('Câu tìm kiếm') as HTMLInputElement).value).toBe('')
  expect((screen.getByLabelText('Cách tìm kiếm') as HTMLSelectElement).value).toBe('semantic')
  expect(screen.getByRole('tab', { name: /Tất cả/ }).getAttribute('aria-selected')).toBe('true')
})

it('searches by need only on submit and paginates the returned canonical pool without another model call', async () => {
  renderPage('/explore')
  await screen.findByRole('heading', { name: 'Địa điểm 01' })
  fireEvent.change(screen.getByLabelText('Câu tìm kiếm'), { target: { value: 'yên tĩnh gần thiên nhiên' } })
  expect(explore.search).not.toHaveBeenCalled()
  fireEvent.click(screen.getByRole('button', { name: 'Tìm kiếm' }))
  expect(await screen.findByText('31 địa điểm trong kết quả theo nhu cầu.')).toBeTruthy()
  expect(screen.getAllByRole('article')).toHaveLength(30)
  expect(explore.search).toHaveBeenCalledWith(expect.objectContaining({ q: 'yên tĩnh gần thiên nhiên' }), expect.anything())
  expect(screen.getByRole('tab', { name: 'Tất cả' })).toBeTruthy()
  expect(screen.queryByRole('tab', { name: /Tất cả 31/ })).toBeNull()
  const calls = vi.mocked(explore.search).mock.calls.length
  fireEvent.click(screen.getByRole('button', { name: 'Trang sau' }))
  expect(await screen.findByRole('heading', { name: 'Địa điểm 31' })).toBeTruthy()
  expect(screen.getAllByRole('article')).toHaveLength(1)
  expect(vi.mocked(explore.search).mock.calls).toHaveLength(calls)
  fireEvent.click(screen.getByRole('tab', { name: 'Tham quan' }))
  await waitFor(() => expect(explore.search).toHaveBeenLastCalledWith(expect.objectContaining({ category: 'attraction' }), expect.anything()))
  expect(await screen.findByRole('heading', { name: 'Địa điểm 01' })).toBeTruthy()
  fireEvent.change(screen.getByLabelText('Loại chi tiết'), { target: { value: 'park' } })
  await waitFor(() => expect(explore.search).toHaveBeenLastCalledWith(expect.objectContaining({ subcategory: 'park' }), expect.anything()))
  fireEvent.change(screen.getByLabelText('Phạm vi tìm kiếm'), { target: { value: 'Lâm Đồng' } })
  await waitFor(() => expect(explore.search).toHaveBeenLastCalledWith(expect.objectContaining({ province_id: 'lam-dong' }), expect.anything()))
  expect(semanticSearch).not.toHaveBeenCalled()
  expect(vi.mocked(explore.places).mock.calls.every(([filters]) => filters.search !== 'yên tĩnh gần thiên nhiên')).toBe(true)
  fireEvent.change(screen.getByLabelText('Câu tìm kiếm'), { target: { value: '' } })
  await waitFor(() => expect(explore.places).toHaveBeenLastCalledWith(expect.objectContaining({ offset: 0 }), expect.anything()))
})

it('shows semantic loading, empty and dependency errors without replacing them with name results', async () => {
  let finish!: (value: ExploreSemanticResult) => void
  vi.mocked(explore.search).mockReturnValueOnce(new Promise(resolve => { finish = resolve }))
  renderPage('/explore')
  await screen.findByRole('heading', { name: 'Địa điểm 01' })
  fireEvent.change(screen.getByLabelText('Câu tìm kiếm'), { target: { value: 'yên tĩnh' } })
  fireEvent.click(screen.getByRole('button', { name: 'Tìm kiếm' }))
  expect(await screen.findByText('Đang tìm theo nhu cầu…')).toBeTruthy()
  expect(screen.queryByRole('article')).toBeNull()
  finish(semanticResult([]))
  expect(await screen.findByText('Chưa tìm thấy kết quả phù hợp')).toBeTruthy()
  vi.mocked(explore.search).mockRejectedValueOnce(new ApiError('offline', 503))
  fireEvent.change(screen.getByLabelText('Câu tìm kiếm'), { target: { value: 'gần công viên' } })
  fireEvent.click(screen.getByRole('button', { name: 'Tìm kiếm' }))
  expect(await screen.findByText('Không tìm kiếm được theo nhu cầu')).toBeTruthy()
  expect(screen.queryByRole('article')).toBeNull()
  fireEvent.click(screen.getByRole('button', { name: 'Thử lại' }))
  expect(await screen.findByText('31 địa điểm trong kết quả theo nhu cầu.')).toBeTruthy()
})

it('keeps the submitted need when reporting a token-budget error', async () => {
  vi.mocked(explore.search).mockRejectedValueOnce(new ApiError('too long', 422))
  renderPage('/explore')
  await screen.findByRole('heading', { name: 'Địa điểm 01' })
  fireEvent.change(screen.getByLabelText('Câu tìm kiếm'), { target: { value: 'nhu cầu quá dài' } })
  fireEvent.click(screen.getByRole('button', { name: 'Tìm kiếm' }))
  expect(await screen.findByText('Nội dung quá dài hoặc không hợp lệ. Hãy viết ngắn hơn.')).toBeTruthy()
  expect((screen.getByLabelText('Câu tìm kiếm') as HTMLInputElement).value).toBe('nhu cầu quá dài')
})

it('filters the illustration from the map and preferences, zooms and resets', async () => {
  renderPage()
  fireEvent.click(await screen.findByRole('button', { name: 'Khám phá Lâm Đồng' }))
  expect(screen.getAllByRole('article')).toHaveLength(2)
  expect((screen.getByLabelText('Phạm vi tìm kiếm') as HTMLSelectElement).value).toBe('Lâm Đồng')
  fireEvent.click(screen.getByRole('button', { name: 'Phóng to' }))
  expect(screen.getByRole('button', { name: 'Thu nhỏ' }).hasAttribute('disabled')).toBe(false)
  fireEvent.click(screen.getByRole('tab', { name: 'Lưu trú' }))
  expect(screen.getByText('Chưa tìm thấy kết quả phù hợp')).toBeTruthy()
  fireEvent.click(screen.getByRole('button', { name: 'Đặt lại' }))
  fireEvent.click(screen.getByRole('button', { name: 'Dễ di chuyển' }))
  expect(screen.getAllByRole('article')).toHaveLength(1)
  expect(screen.getByRole('heading', { name: 'Điểm dạo ven biển' })).toBeTruthy()
  fireEvent.click(screen.getByRole('button', { name: 'Đặt lại' }))
  expect(screen.getAllByRole('article')).toHaveLength(3)
  await waitFor(() => expect(fetch).toHaveBeenCalled())
})

it('persists saved places, navigates to them and removes them', async () => {
  const view = renderPage()
  fireEvent.click(screen.getByRole('button', { name: 'Lưu Hồ Xuân Hương' }))
  view.unmount()
  renderPage()
  const nav = screen.getByRole('navigation', { name: 'Điều hướng chính' })
  fireEvent.click(within(nav).getByRole('link', { name: 'Địa điểm đã lưu' }))
  expect(screen.getAllByRole('article')).toHaveLength(1)
  expect(screen.getByRole('heading', { name: 'Địa điểm đã lưu' })).toBeTruthy()
  fireEvent.click(screen.getByRole('button', { name: 'Bỏ lưu Hồ Xuân Hương' }))
  expect(screen.getByText('Chưa có địa điểm đã lưu')).toBeTruthy()
  await waitFor(() => expect(fetch).toHaveBeenCalled())
})

it('searches the existing API from saved places and groups hits by real place ID', async () => {
  renderPage('/explore?saved=1')
  fireEvent.change(screen.getByLabelText('Câu tìm kiếm'), { target: { value: ' khách sạn yên tĩnh ' } })
  fireEvent.click(screen.getByRole('button', { name: 'Tìm kiếm' }))
  expect(await screen.findByRole('heading', { name: hit.place_name! })).toBeTruthy()
  expect(screen.getAllByRole('article')).toHaveLength(1)
  expect(screen.getByText(hit.review_text!)).toBeTruthy()
  expect(screen.getByText(/Dịch vụ: Tích cực/)).toBeTruthy()
  expect(screen.getByRole('link', { name: /Xem đánh giá trên TripAdvisor/ }).getAttribute('href')).toBe(hit.source_url)
  expect(vi.mocked(semanticSearch).mock.calls[0][0]).toEqual({ q: 'khách sạn yên tĩnh', mode: 'both', top_k: 20 })
  expect(screen.getByLabelText('Phạm vi tìm kiếm').hasAttribute('disabled')).toBe(true)
  expect(screen.queryByRole('heading', { name: 'Hồ Xuân Hương' })).toBeNull()
  expect(screen.queryByText(/generation|fingerprint/)).toBeNull()
  const photos = within(screen.getByLabelText(`Ảnh ${hit.place_name}`)).getAllByRole('img')
  expect(photos).toHaveLength(3)
  expect(photos.map(photo => photo.getAttribute('src'))).toEqual(hit.image_urls)
  fireEvent.error(photos[0])
  expect(screen.getByRole('img', { name: `Không tải được ảnh 1 của ${hit.place_name}` })).toBeTruthy()
  expect(screen.getByRole('img', { name: `${hit.place_name} · Ảnh 2` })).toBeTruthy()
})

it('shows a missing-photo state for real places without using a demo image', async () => {
  vi.mocked(semanticSearch).mockResolvedValue({ ...response, reviews: [{ ...hit, image_url: null, image_urls: [] }], aspects: [] })
  renderPage()
  fireEvent.click(screen.getByRole('button', { name: 'Tìm kiếm' }))
  expect(await screen.findByRole('img', { name: `Chưa có ảnh ${hit.place_name}` })).toBeTruthy()
  expect(screen.queryByRole('img', { name: `${hit.place_name} · Ảnh 1` })).toBeNull()
})

it('shows loading and empty responses without illustrative results', async () => {
  let finish!: (value: SemanticResponse) => void
  vi.mocked(semanticSearch).mockReturnValue(new Promise(resolve => { finish = resolve }))
  renderPage()
  fireEvent.click(screen.getByRole('button', { name: 'Tìm kiếm' }))
  expect(await within(screen.getByRole('region', { name: 'Kết quả phù hợp' })).findByRole('status')).toBeTruthy()
  expect(screen.queryByRole('article')).toBeNull()
  await waitFor(() => expect(semanticSearch).toHaveBeenCalled())
  finish({ ...response, reviews: [], aspects: [] })
  expect(await screen.findByText('Chưa tìm thấy kết quả phù hợp')).toBeTruthy()
})

it('shows API errors and retries', async () => {
  vi.mocked(getSemanticStatus).mockRejectedValueOnce(new Error('offline'))
  renderPage()
  fireEvent.click(screen.getByRole('button', { name: 'Tìm kiếm' }))
  expect(await screen.findByRole('alert')).toBeTruthy()
  expect(semanticSearch).not.toHaveBeenCalled()
  fireEvent.click(screen.getByRole('button', { name: 'Thử lại' }))
  expect(await screen.findByRole('heading', { name: hit.place_name! })).toBeTruthy()
})

it('reports a map loading error and allows retry without losing results', async () => {
  vi.stubGlobal('fetch', vi.fn().mockRejectedValue(new Error('offline')))
  renderPage()
  expect(await screen.findByRole('alert')).toBeTruthy()
  expect(screen.getAllByRole('article')).toHaveLength(3)
  vi.mocked(fetch).mockResolvedValue({ ok: true, json: async () => mapAsset } as Response)
  fireEvent.click(screen.getByRole('button', { name: 'Thử lại' }))
  expect(await screen.findByRole('button', { name: 'Khám phá Đà Nẵng' })).toBeTruthy()
})

it('uses Foody for the food tab with prices, ratings, pagination and province/name filters', async () => {
  renderPage()
  fireEvent.click(screen.getByRole('tab', { name: 'Ẩm thực' }))
  await screen.findByRole('heading', { name: 'Phở Đà Lạt' })
  expect(getFoodyMap).toHaveBeenCalledTimes(1)
  expect(getSemanticStatus).not.toHaveBeenCalled()
  expect(semanticSearch).not.toHaveBeenCalled()
  expect(screen.getAllByRole('article')).toHaveLength(20)
  const first = within(screen.getAllByRole('article')[0])
  expect(first.getByText('9,2/10')).toBeTruthy()
  expect(first.getByText('25.000 đ – 180.000 đ')).toBeTruthy()
  expect(first.getByRole('link', { name: 'Xem trên Foody ↗' }).getAttribute('href')).toBe(foodyResponse.places[0].source_url)
  expect(screen.getByRole('button', { name: 'Yên tĩnh' }).hasAttribute('disabled')).toBe(true)
  expect(screen.getByRole('checkbox', { name: 'Ưu tiên cảm xúc tích cực' }).hasAttribute('disabled')).toBe(true)
  fireEvent.click(screen.getByRole('button', { name: 'Xem thêm' }))
  expect(screen.getAllByRole('article')).toHaveLength(25)
  fireEvent.click(await screen.findByRole('button', { name: 'Khám phá Lâm Đồng' }))
  expect(screen.getAllByRole('article')).toHaveLength(20)
  expect(screen.getByText('Đang hiển thị 20/24 kết quả')).toBeTruthy()
  fireEvent.change(screen.getByLabelText('Câu tìm kiếm'), { target: { value: 'pho da lat' } })
  fireEvent.click(screen.getByRole('button', { name: 'Tìm kiếm' }))
  expect(screen.getAllByRole('article')).toHaveLength(1)
  expect(screen.getByRole('heading', { name: 'Phở Đà Lạt' })).toBeTruthy()
  fireEvent.change(screen.getByLabelText('Câu tìm kiếm'), { target: { value: 'quán không tồn tại' } })
  fireEvent.click(screen.getByRole('button', { name: 'Tìm kiếm' }))
  expect(screen.getByText('Chưa tìm thấy quán phù hợp')).toBeTruthy()
})

it('allows switching from semantic results to Foody, handles errors and retries', async () => {
  vi.mocked(getFoodyMap).mockRejectedValueOnce(new Error('offline'))
  renderPage()
  fireEvent.click(screen.getByRole('button', { name: 'Tìm kiếm' }))
  await screen.findByRole('heading', { name: hit.place_name! })
  fireEvent.click(screen.getByRole('tab', { name: 'Ẩm thực' }))
  expect(await screen.findByRole('heading', { name: 'Không tải được dữ liệu Foody' })).toBeTruthy()
  fireEvent.click(screen.getByRole('button', { name: 'Thử lại' }))
  expect(await screen.findByRole('heading', { name: 'Phở Đà Lạt' })).toBeTruthy()
  expect(screen.queryByRole('heading', { name: hit.place_name! })).toBeNull()
  fireEvent.click(screen.getByRole('tab', { name: 'Tham quan' }))
  expect(screen.getByRole('heading', { name: 'Hồ Xuân Hương' })).toBeTruthy()
})


it('switches to the teammate street map while keeping canonical filters, photos and results', async () => {
  renderPage('/explore')
  await screen.findByRole('heading', { name: 'Địa điểm 01' })
  fireEvent.change(screen.getByLabelText('Phạm vi tìm kiếm'), { target: { value: 'Lâm Đồng' } })
  await waitFor(() => expect(explore.places).toHaveBeenLastCalledWith(expect.objectContaining({ province_id: 'lam-dong' }), expect.anything()))
  fireEvent.click(screen.getByRole('button', { name: 'Đường phố' }))
  expect((await screen.findByLabelText('Đường phố OpenStreetMap')).textContent).toBe('Lâm Đồng')
  expect(screen.getByRole('heading', { name: 'Địa điểm 01' })).toBeTruthy()
  fireEvent.click(screen.getByRole('button', { name: 'Tỉnh thành' }))
  expect(await screen.findByRole('button', { name: 'Khám phá Lâm Đồng' })).toBeTruthy()
  expect((screen.getByLabelText('Phạm vi tìm kiếm') as HTMLSelectElement).value).toBe('Lâm Đồng')
  expect(getFoodyMap).not.toHaveBeenCalled()
  expect(semanticSearch).not.toHaveBeenCalled()
})
