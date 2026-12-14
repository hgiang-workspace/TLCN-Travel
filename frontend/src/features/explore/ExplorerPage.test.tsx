import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { MemoryRouter } from 'react-router'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { getSemanticStatus, semanticSearch } from '../../api/semantic'
import { getFoodyMap, type FoodyMapResponse } from '../../api/foody'
import type { SemanticHit, SemanticResponse } from '../../types/semantic'
import { ExploreSidebar } from './ExploreSidebar'
import { ExplorerPage } from './ExplorerPage'

vi.mock('../../api/semantic', () => ({ getSemanticStatus: vi.fn(), semanticSearch: vi.fn() }))
vi.mock('../../api/foody', () => ({ getFoodyMap: vi.fn() }))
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
function renderPage(route = '/explore') {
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
})
afterEach(() => { cleanup(); vi.unstubAllGlobals() })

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
