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
afterEach(() => { cleanup(); vi.unstubAllGlobals(); vi.unstubAllEnvs() })

it('starts with the Figma national illustration and makes no semantic API request', async () => {
  vi.stubEnv('VITE_USE_MOCK_DATA', 'true')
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

it('searches the planner catalog locally from the original discovery form', async () => {
  vi.stubEnv('VITE_USE_MOCK_DATA', 'true')
  renderPage()
  fireEvent.change(screen.getByLabelText('Câu tìm kiếm'), { target: { value: 'my khe' } })
  fireEvent.click(screen.getByRole('button', { name: 'Tìm kiếm' }))
  expect(await screen.findByRole('heading', { name: 'Biển Mỹ Khê' })).toBeTruthy()
  fireEvent.click(screen.getByRole('tab', { name: 'Ẩm thực' }))
  expect(getSemanticStatus).not.toHaveBeenCalled()
  expect(getFoodyMap).not.toHaveBeenCalled()
})

it('filters the illustration from the map and preferences, zooms and resets', async () => {
  vi.stubEnv('VITE_USE_MOCK_DATA', 'true')
  renderPage()
  fireEvent.click(await screen.findByRole('button', { name: 'Khám phá Lâm Đồng' }))
  expect(screen.getAllByRole('article')).toHaveLength(2)
  expect((screen.getByLabelText('Phạm vi tìm kiếm') as HTMLSelectElement).value).toBe('Lâm Đồng')
  fireEvent.click(screen.getByRole('button', { name: 'Phóng to' }))
  expect(screen.getByRole('button', { name: 'Thu nhỏ' }).hasAttribute('disabled')).toBe(false)
  fireEvent.click(screen.getByRole('tab', { name: 'Lưu trú' }))
  expect(await screen.findByRole('heading', { name: 'Homestay Bên Hồ' })).toBeTruthy()
  fireEvent.click(screen.getByRole('button', { name: 'Dễ di chuyển' }))
  expect(screen.getByText('Chưa tìm thấy kết quả phù hợp')).toBeTruthy()
  fireEvent.click(screen.getByRole('button', { name: 'Đặt lại' }))
  fireEvent.click(screen.getByRole('button', { name: 'Dễ di chuyển' }))
  expect(screen.getAllByRole('article')).toHaveLength(1)
  expect(screen.getByRole('heading', { name: 'Điểm dạo ven biển' })).toBeTruthy()
  fireEvent.click(screen.getByRole('button', { name: 'Đặt lại' }))
  expect(screen.getAllByRole('article')).toHaveLength(3)
  await waitFor(() => expect(fetch).toHaveBeenCalled())
})

it('keeps separate fares per departure and paginates without grouping operators', async () => {
  vi.stubEnv('VITE_USE_MOCK_DATA', 'true')
  const route = 'https://vexere.com/vi-VN/ve-xe-khach-da-lat.html'
  const bus = { requested_origin: 'Hồ Chí Minh', requested_destination: 'Đà Lạt',
    transport_type: 'bus', operator_name: 'Nhà xe A', source_url: route + '?date=28-11-2026' }
  const offers = { items: [
    { ...bus, price_vnd: 100000, collected_at_utc: '2026-11-26T01:00:00Z' },
    { ...bus, price_vnd: '250000.0', collected_at_utc: '2026-11-27T01:00:00Z' },
    { ...bus, price_vnd: '220000', collected_at_utc: '2026-11-27T02:00:00Z' },
    { ...bus, operator_name: 'Nhà xe B', price_vnd: null },
    { ...bus, requested_destination: 'Đà Nẵng', source_url: 'https://vexere.com/other' }] }
  const media = { provinces: { 'Đà Lạt': 'Lâm Đồng' }, items: [
    { route, operator_name: 'Nhà xe A', image_url: 'https://static.vexere.com/a.jpg', rating: 4.8, review_count: 263 },
  ] }
  vi.stubGlobal('fetch', vi.fn(async (input: string) => ({ ok: true,
    json: async () => input.includes('transport/dashboard') ? offers : input.includes('vexere_media') ? media
      : input.includes('vexere_fares') ? { fares: [], fallback: [] }
      : input.includes('vexere_') ? { items: [] } : mapAsset,
  })))
  renderPage()
  fireEvent.click(screen.getByRole('tab', { name: 'Di chuyển' }))
  const results = screen.getByRole('region', { name: 'Tuyến di chuyển' })
  expect(await within(results).findAllByRole('article')).toHaveLength(4)
  fireEvent.click(within(results).getByRole('button', { name: 'Sau →' }))
  expect(within(results).getAllByRole('article')).toHaveLength(1)
  expect(within(results).getByText(/Đà Nẵng/)).toBeTruthy()
  fireEvent.click(await screen.findByRole('button', { name: 'Khám phá Lâm Đồng' }))
  const [first, second, third, fourth] = within(results).getAllByRole('article')
  expect(within(results).getAllByRole('article')).toHaveLength(4)
  expect(within(results).getAllByRole('img')).toHaveLength(3)
  expect(within(results).getAllByText(/4,8.*263/)).toHaveLength(3)
  expect(within(results).queryByRole('combobox')).toBeNull()
  expect(within(first).getByRole('link').getAttribute('href')).toBe(route)
  expect(within(first).getByText('Nhà xe A')).toBeTruthy()
  expect(within(first).getByText('100.000 ₫')).toBeTruthy()
  expect(within(second).getByText('220.000 ₫')).toBeTruthy()
  expect(within(second).getByText(/27\/11\/2026/)).toBeTruthy()
  expect(within(third).getByText('250.000 ₫')).toBeTruthy()
  expect(within(fourth).getByText('Nhà xe B')).toBeTruthy()
  expect(within(fourth).getByText('Chưa có giá tham khảo')).toBeTruthy()
  fireEvent.error(within(first).getByRole('img'))
  expect(within(first).queryByRole('img')).toBeNull()
  expect(within(fourth).queryByText(/263/)).toBeNull()
  fireEvent.change(screen.getByLabelText('Câu tìm kiếm'), { target: { value: 'Nha Trang' } })
  fireEvent.click(screen.getByRole('button', { name: 'Tìm kiếm' }))
  expect(within(results).getByText('Chưa tìm thấy tuyến phù hợp.')).toBeTruthy()
  expect(semanticSearch).not.toHaveBeenCalled()
})

it('filters stations and airports by province, keeps destination parameters and deduplicates train codes', async () => {
  const origin = 'Hồ Chí Minh'
  const flight = { requested_origin: origin, requested_destination: 'Côn Đảo', dropoff_raw: 'Sân bay Côn Đảo',
    operator_name: 'Vietnam Airlines', transport_type: 'flight',
    source_url: 'https://vexere.com/vn/ve-may-bay/dat-ve-may-bay.vi?to=80_area&to_airport=135544&date%5Bdepart%5D=2026-11-28' }
  const train = { origin, destination: 'Đà Nẵng', mode: 'train', stop: 'Ga Đà Nẵng', operator: 'Tàu SE2',
    province: 'Đà Nẵng', url: 'https://vexere.com/vn/ve-tau-hoa/tu-ho-chi-minh-di-da-nang.29.15.vi' }
  const listings = { items: [train, train, { origin, mode: 'flight', destination: 'Đà Lạt', operator: 'Vietnam Airlines',
    province: 'Lâm Đồng', stop: 'Sân bay Liên Khương', url: 'https://vexere.com/vn/ve-may-bay/tu-ho-chi-minh-di-da-lat-lam-dong.29.457.vi' }] }
  vi.stubGlobal('fetch', vi.fn(async (input: string) => ({ ok: true, json: async () =>
    input.includes('transport/dashboard') ? { items: [flight] }
      : input.includes('vexere_media') ? { provinces: { 'Côn Đảo': 'Bà Rịa - Vũng Tàu' }, items: [] }
      : input.includes('vexere_fares') ? { fallback: [], checked_at: '2026-12-15T01:00:00Z', fares: [
        { mode: 'train', destination: 'Đà Nẵng', operator: 'Tàu SE2', url: train.url, price_vnd: 780000 },
      ] } : input.includes('vexere_rail_air') ? listings : input.includes('vexere_bus') ? { items: [] } : mapAsset,
  })))
  renderPage('/explore?category=transport')
  const results = within(screen.getByRole('region', { name: 'Tuyến di chuyển' }))
  const rail = await results.findByRole('button', { name: 'Tàu hỏa 1' })
  fireEvent.click(rail)
  expect(results.getByText('Ga Đà Nẵng')).toBeTruthy()
  expect(results.getByText('Từ 780.000 ₫')).toBeTruthy()
  expect(results.getAllByRole('article')).toHaveLength(1)
  fireEvent.click(results.getByRole('button', { name: 'Máy bay 2' }))
  const link = results.getByText('Sân bay Côn Đảo').closest('article')!.querySelector('a')!
  expect(link.search).toBe('?to=80_area&to_airport=135544')
  fireEvent.click(screen.getByRole('button', { name: 'Khám phá Lâm Đồng' }))
  expect(results.getAllByRole('article')).toHaveLength(1)
  expect(results.getByText('Sân bay Liên Khương')).toBeTruthy()
  fireEvent.change(screen.getByLabelText('Câu tìm kiếm'), { target: { value: 'lam dong' } })
  fireEvent.click(screen.getByRole('button', { name: 'Tìm kiếm' }))
  expect(results.getByText('Sân bay Liên Khương')).toBeTruthy()
})

it('persists saved places, navigates to them and removes them', async () => {
  vi.stubEnv('VITE_USE_MOCK_DATA', 'true')
  const view = renderPage()
  fireEvent.click(screen.getByRole('button', { name: 'Lưu Hồ Xuân Hương' }))
  view.unmount()
  renderPage('/explore?saved=1')
  const nav = screen.getByRole('navigation', { name: 'Điều hướng chính' })
  expect(within(nav).getByRole('link', { name: 'Địa điểm đã lưu' }).getAttribute('href')).toBe('/saved')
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
  fireEvent.click(screen.getByRole('button', { name: 'Tìm kiếm' }))
  expect(await screen.findByRole('heading', { name: hit.place_name! })).toBeTruthy()
  expect(screen.getAllByRole('article')).toHaveLength(1)
  vi.mocked(fetch).mockResolvedValue({ ok: true, json: async () => mapAsset } as Response)
  fireEvent.click(screen.getByRole('button', { name: 'Thử lại' }))
  expect(await screen.findByRole('button', { name: 'Khám phá Đà Nẵng' })).toBeTruthy()
  expect(screen.getByRole('heading', { name: hit.place_name! })).toBeTruthy()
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
  expect(screen.getByRole('heading', { name: 'Chưa tìm thấy kết quả phù hợp' })).toBeTruthy()
  expect(screen.queryByRole('heading', { name: 'Hồ Xuân Hương' })).toBeNull()
})
