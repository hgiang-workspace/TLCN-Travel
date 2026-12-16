import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { MemoryRouter, Route, Routes } from 'react-router'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import App from '../../App'
import { getSemanticStatus, semanticSearch } from '../../api/semantic'
import { getFoodyMap } from '../../api/foody'
import { mockPlaces } from '../../mocks/travel'
import { createTrip, getTravelSnapshot, toggleSaved, travelStorageKey } from '../../state/travelStore'
import type { SemanticResponse } from '../../types/semantic'
import { SavedPlacesPage } from './SavedPlacesPage'
import { TripDetailPage } from './TripsPage'

vi.mock('../../features/market/MarketPage', () => ({ MarketPage: () => <h1>Phân tích du lịch</h1> }))
vi.mock('../../features/search/WeatherWidget', () => ({ WeatherWidget: () => <div /> }))
vi.mock('../../api/semantic', () => ({ getSemanticStatus: vi.fn(), semanticSearch: vi.fn() }))
vi.mock('../../api/foody', () => ({ getFoodyMap: vi.fn() }))
const mapAsset = { viewBox: '0 0 600 642', features: [
  { province_id: 'vn63:da-nang', province_name: 'Đà Nẵng', path: 'M0 0H20V20Z', bounds: [0, 0, 20, 20] },
  { province_id: 'vn63:lam-dong', province_name: 'Lâm Đồng', path: 'M30 30H50V50Z', bounds: [30, 30, 50, 50] },
  { province_id: 'vn63:an-giang', province_name: 'An Giang', path: 'M60 60H80V80Z', bounds: [60, 60, 80, 80] },
  { province_id: 'vn63:ha-noi', province_name: 'Hà Nội', path: 'M90 90H110V110Z', bounds: [90, 90, 110, 110] },
] }
beforeEach(() => {
  vi.stubEnv('VITE_USE_MOCK_DATA', 'true')
  localStorage.clear()
  vi.clearAllMocks()
  vi.stubGlobal('fetch', vi.fn().mockResolvedValue({ ok: true, json: async () => mapAsset }))
})
afterEach(() => { cleanup(); vi.unstubAllGlobals(); vi.unstubAllEnvs() })
function show(route = '/explore') {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: 0 } } })
  return render(<QueryClientProvider client={client}><MemoryRouter initialEntries={[route]}><App /></MemoryRouter></QueryClientProvider>)
}

it('syncs province selection, map zoom, category content, events and empty coverage', async () => {
  show()
  fireEvent.click(screen.getByRole('link', { name: /Xem tất cả địa điểm/ }))
  expect(await screen.findByText('Dữ liệu minh họa')).toBeTruthy()
  await screen.findByRole('heading', { name: 'Điểm đến nổi bật' })
  const svg = screen.getByLabelText('Ranh giới tỉnh thành năm 2020')
  const originalBox = svg.getAttribute('viewBox')
  fireEvent.click(screen.getByRole('button', { name: 'Khám phá Đà Nẵng' }))
  const sidebar = screen.getByRole('complementary', { name: 'Khám phá điểm đến' })
  expect(within(sidebar).getByRole('heading', { name: 'Đà Nẵng' })).toBeTruthy()
  expect(svg.getAttribute('viewBox')).not.toBe(originalBox)
  expect(screen.getByRole('button', { name: 'Khám phá Đà Nẵng' }).getAttribute('aria-pressed')).toBe('true')
  expect(within(sidebar).getAllByRole('article')).toHaveLength(5)
  fireEvent.click(screen.getByRole('tab', { name: 'Ăn uống' }))
  expect(within(sidebar).getAllByRole('article')).toHaveLength(3)
  fireEvent.click(screen.getByRole('tab', { name: 'Lưu trú' }))
  expect(within(sidebar).getAllByRole('article')).toHaveLength(2)
  fireEvent.click(screen.getByRole('tab', { name: 'Sự kiện' }))
  expect(await screen.findByText('Đêm nhạc Đà Nẵng')).toBeTruthy()
  expect(screen.getByText('Ngày hội khám phá Đà Nẵng')).toBeTruthy()
  expect(await screen.findByText('Thời tiết 7 ngày')).toBeTruthy()
  fireEvent.click(screen.getByRole('button', { name: 'Khám phá Hà Nội' }))
  expect(screen.getByRole('heading', { name: 'Chưa có dữ liệu cho Hà Nội' })).toBeTruthy()
  fireEvent.click(screen.getByRole('button', { name: 'Về bản đồ Việt Nam' }))
  expect(svg.getAttribute('viewBox')).toBe(originalBox)
  expect(getSemanticStatus).not.toHaveBeenCalled()
  expect(semanticSearch).not.toHaveBeenCalled()
  expect(getFoodyMap).not.toHaveBeenCalled()
})

it('opens reviews, saves once, synchronizes Saved immediately and handles broken images', async () => {
  show()
  fireEvent.click(screen.getByRole('link', { name: /Xem tất cả địa điểm/ }))
  fireEvent.click(await screen.findByRole('button', { name: 'Khám phá Lâm Đồng' }))
  await screen.findByRole('button', { name: 'Xem Hồ Xuân Hương' })
  fireEvent.click(screen.getByRole('button', { name: 'Xem Hồ Xuân Hương' }))
  const drawer = screen.getByRole('dialog', { name: 'Hồ Xuân Hương' })
  await waitFor(() => expect(within(drawer).getAllByRole('article')).toHaveLength(5))
  expect(within(drawer).getAllByText('Tích cực')).toHaveLength(3)
  fireEvent.click(within(drawer).getByRole('button', { name: 'Lưu địa điểm' }))
  expect(within(drawer).getByRole('button', { name: 'Đã lưu địa điểm' })).toBeTruthy()
  fireEvent.click(within(drawer).getByRole('button', { name: 'Đóng' }))
  const nav = screen.getByRole('navigation', { name: 'Điều hướng chính' })
  fireEvent.click(within(nav).getByRole('link', { name: 'Địa điểm đã lưu' }))
  expect(await screen.findByRole('heading', { name: 'Địa điểm đã lưu' })).toBeTruthy()
  expect(screen.getAllByRole('article')).toHaveLength(1)
  const image = screen.getByRole('img', { name: 'Hồ Xuân Hương' })
  fireEvent.error(image)
  expect(image.getAttribute('src')).toBe('/travel-fallback.svg')
  fireEvent.click(screen.getByRole('button', { name: 'Bỏ lưu Hồ Xuân Hương' }))
  expect(screen.getByRole('heading', { name: 'Chưa có địa điểm đã lưu' })).toBeTruthy()
  fireEvent.click(within(nav).getByRole('link', { name: 'Khám phá Du Lịch' }))
  fireEvent.click(screen.getByRole('link', { name: /Xem tất cả địa điểm/ }))
  fireEvent.click(await screen.findByRole('button', { name: 'Khám phá Lâm Đồng' }))
  expect(screen.getByRole('button', { name: 'Lưu Hồ Xuân Hương' })).toBeTruthy()
  expect(getTravelSnapshot('mock').saved).toHaveLength(0)
})

it('filters saved places and creates a local itinerary from a multi-selection', async () => {
  toggleSaved(mockPlaces[0]); toggleSaved(mockPlaces[1]); toggleSaved(mockPlaces[10])
  show('/saved')
  await screen.findByRole('heading', { name: 'Địa điểm đã lưu' })
  expect(screen.getAllByRole('article')).toHaveLength(3)
  fireEvent.change(screen.getByLabelText('Tỉnh thành đã lưu'), { target: { value: 'Đà Nẵng' } })
  expect(screen.getAllByRole('article')).toHaveLength(2)
  fireEvent.change(screen.getByLabelText('Tìm địa điểm đã lưu'), { target: { value: 'my khe' } })
  expect(screen.getAllByRole('article')).toHaveLength(1)
  fireEvent.change(screen.getByLabelText('Tìm địa điểm đã lưu'), { target: { value: '' } })
  fireEvent.click(screen.getByRole('button', { name: 'Chọn tất cả' }))
  fireEvent.click(within(screen.getByRole('region', { name: 'Địa điểm đã chọn' })).getByRole('button', { name: 'Tạo lịch trình' }))
  const modal = screen.getByRole('dialog', { name: 'Tạo lịch trình' })
  fireEvent.change(within(modal).getByLabelText('Tên chuyến đi'), { target: { value: 'Một vòng Đà Nẵng' } })
  fireEvent.click(within(modal).getByRole('button', { name: 'Tạo lịch trình' }))
  expect(await screen.findByRole('heading', { name: 'Một vòng Đà Nẵng' })).toBeTruthy()
  expect(screen.getByText('3 ngày · 2 điểm dừng')).toBeTruthy()
  expect(getTravelSnapshot('mock').trips.some(t => t.name === 'Một vòng Đà Nẵng')).toBe(true)
})

it('adds a place from its drawer to a chosen trip day without duplicating it', async () => {
  const targetId = createTrip('Một chuyến đi biển', [], 3)
  show()
  fireEvent.click(screen.getByRole('link', { name: /Xem tất cả địa điểm/ }))
  fireEvent.click(await screen.findByRole('button', { name: 'Khám phá Đà Nẵng' }))
  fireEvent.click(await screen.findByRole('button', { name: 'Xem Biển Mỹ Khê' }))
  fireEvent.click(within(screen.getByRole('dialog', { name: 'Biển Mỹ Khê' })).getByRole('button', { name: 'Thêm vào lịch trình' }))
  const modal = screen.getByRole('dialog', { name: 'Thêm vào lịch trình' })
  await waitFor(() => expect(within(modal).getByLabelText('Chuyến đi').querySelectorAll('option')).toHaveLength(2))
  fireEvent.change(within(modal).getByLabelText('Chuyến đi'), { target: { value: targetId } })
  const targetDay = getTravelSnapshot('mock').trips.find(t => t.id === targetId)!.days[1].id
  fireEvent.change(within(modal).getByLabelText('Ngày'), { target: { value: targetDay } })
  fireEvent.click(within(modal).getByRole('button', { name: 'Thêm địa điểm' }))
  const trip = getTravelSnapshot('mock').trips.find(t => t.id === targetId)!
  expect(trip.days[1].stops.at(-1)?.place.id).toBe(mockPlaces[0].id)
  expect(within(modal).getByRole('button', { name: 'Đã có trong lịch trình' }).hasAttribute('disabled')).toBe(true)
})

it('seeds exactly three mock trips once and keeps them after a page remount', async () => {
  const view = show('/trips')
  await screen.findByRole('heading', { name: 'Ba ngày ở Đà Nẵng' })
  expect(screen.getAllByRole('heading', { level: 2 })).toHaveLength(3)
  expect(getTravelSnapshot('mock').trips).toHaveLength(3)
  view.unmount()
  show('/trips')
  expect(await screen.findByRole('heading', { name: 'Ba ngày ở Lâm Đồng' })).toBeTruthy()
  expect(getTravelSnapshot('mock').trips).toHaveLength(3)
})

it('reorders stops, changes days, persists notes and updates removal without deleting Saved', async () => {
  toggleSaved(mockPlaces[0])
  const id = createTrip('Ngày bên biển', [mockPlaces[0], mockPlaces[1], mockPlaces[2]], 1)
  show(`/trips/${encodeURIComponent(id)}`)
  await screen.findByRole('heading', { name: 'Ngày bên biển' })
  fireEvent.click(screen.getByRole('button', { name: 'Đưa xuống Biển Mỹ Khê' }))
  expect(getTravelSnapshot('mock').trips[0].days[0].stops[0].place.id).toBe(mockPlaces[1].id)
  fireEvent.click(screen.getByRole('button', { name: 'Thêm ngày' }))
  const secondDay = getTravelSnapshot('mock').trips[0].days[1].id
  fireEvent.change(screen.getByLabelText('Chuyển ngày cho Biển Mỹ Khê'), { target: { value: secondDay } })
  expect(getTravelSnapshot('mock').trips[0].days[1].stops[0].place.id).toBe(mockPlaces[0].id)
  fireEvent.change(screen.getByLabelText('Ghi chú Biển Mỹ Khê'), { target: { value: 'Ngắm bình minh' } })
  expect(JSON.parse(localStorage.getItem(travelStorageKey('mock'))!).trips[0].days[1].stops[0].note).toBe('Ngắm bình minh')
  fireEvent.click(screen.getByRole('button', { name: 'Bỏ Biển Mỹ Khê khỏi lịch trình' }))
  expect(getTravelSnapshot('mock').trips[0].days[1].stops).toHaveLength(0)
  expect(getTravelSnapshot('mock').saved.some(place => place.id === mockPlaces[0].id)).toBe(true)
})

it('keeps live semantic search and synchronizes production saves across both screens', async () => {
  vi.stubEnv('VITE_USE_MOCK_DATA', 'false')
  vi.mocked(getSemanticStatus).mockResolvedValue({ ready: true, reason: null, model_compatible: true, active_generation: 'g', model_id: null, model_fingerprint: null, verified_point_counts: null })
  vi.mocked(semanticSearch).mockResolvedValue({ mode: 'reviews', reviews: [{ place_id: 'real-123', place_name: 'Khách sạn từ nguồn', review_id: 'review-1', review_sentiment_id: 's1', aspect_sentiment_id: null, aspect_code: null, sentiment: 'positive', confidence: .9, score: .8, chunk_text: 'Phòng sạch và yên tĩnh.', source_url: 'https://www.tripadvisor.com/fixture' }], aspects: [] } as unknown as SemanticResponse)
  show('/semantic-search')
  await waitFor(() => expect(getSemanticStatus).toHaveBeenCalled())
  fireEvent.change(screen.getByLabelText('Câu tìm kiếm'), { target: { value: 'khách sạn sạch' } })
  await waitFor(() => expect(screen.getByRole('button', { name: 'Tìm kiếm' }).hasAttribute('disabled')).toBe(false))
  fireEvent.click(screen.getByRole('button', { name: 'Tìm kiếm' }))
  fireEvent.click(await screen.findByRole('button', { name: 'Lưu Khách sạn từ nguồn' }))
  expect(getTravelSnapshot('production').saved).toHaveLength(1)
  expect(getTravelSnapshot('mock').saved).toHaveLength(0)
  expect(screen.queryByText('Dữ liệu minh họa')).toBeNull()
  const nav = screen.getByRole('navigation', { name: 'Điều hướng chính' })
  fireEvent.click(within(nav).getByRole('link', { name: 'Địa điểm đã lưu' }))
  expect(await screen.findByRole('button', { name: 'Bỏ lưu Khách sạn từ nguồn' })).toBeTruthy()
  fireEvent.click(screen.getByRole('button', { name: 'Bỏ lưu Khách sạn từ nguồn' }))
  fireEvent.click(within(nav).getByRole('link', { name: 'Khám phá Du Lịch' }))
  fireEvent.click(await screen.findByRole('link', { name: /Tìm kiếm đánh giá nâng cao/ }))
  fireEvent.change(screen.getByLabelText('Câu tìm kiếm'), { target: { value: 'khách sạn sạch' } })
  await waitFor(() => expect(screen.getByRole('button', { name: 'Tìm kiếm' }).hasAttribute('disabled')).toBe(false))
  fireEvent.click(screen.getByRole('button', { name: 'Tìm kiếm' }))
  expect(await screen.findByRole('button', { name: 'Lưu Khách sạn từ nguồn' })).toBeTruthy()
})

it('preserves the old saved route and provides a safe missing-trip state', async () => {
  show('/explore?saved=1')
  expect(await screen.findByRole('heading', { name: 'Địa điểm đã lưu' })).toBeTruthy()
  cleanup()
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  render(<QueryClientProvider client={client}><MemoryRouter initialEntries={['/trips/missing']}><Routes><Route path="/trips/:id" element={<TripDetailPage />} /><Route path="/saved" element={<SavedPlacesPage />} /></Routes></MemoryRouter></QueryClientProvider>)
  expect(await screen.findByRole('heading', { name: 'Không tìm thấy lịch trình' })).toBeTruthy()
})
