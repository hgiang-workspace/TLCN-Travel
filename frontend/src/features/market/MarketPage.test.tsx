import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { getGeographies, getTripAdvisorAspects } from '../../api/tripadvisor'
import { MarketPage } from './MarketPage'

vi.mock('../../api/tripadvisor', () => ({ getGeographies: vi.fn(), getTripAdvisorAspects: vi.fn() }))
vi.mock('./SocialDashboard', () => ({ SocialDashboard: () => <div>Social</div> }))
vi.mock('./TikTokVideoCharts', () => ({ TikTokVideoCharts: () => <div>Video charts</div> }))
vi.mock('./FoodyProvinceMap', () => ({ FoodyProvinceMap: () => <div>Foody map</div> }))
vi.mock('./TransportComparison', () => ({ TransportComparison: () => <div>Transport charts</div> }))

beforeEach(() => {
  vi.clearAllMocks()
  vi.stubGlobal('ResizeObserver', class { observe() {} unobserve() {} disconnect() {} })
  vi.mocked(getGeographies).mockResolvedValue({ items: [{ geo_id: 'hue', geo_name: 'Huế', geo_kind: 'travel', place_count: 2 }] })
  vi.mocked(getTripAdvisorAspects).mockResolvedValue([{ aspect_code: 'service', aspect_review_count: 6008, positive_review_count: 5140, neutral_review_count: 266, negative_review_count: 602, total_mention_count: 9192, positive_review_share: 5140 / 6008, negative_review_share: 602 / 6008 }])
})
afterEach(() => { cleanup(); vi.unstubAllGlobals() })
function show() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  render(<QueryClientProvider client={client}><MarketPage /></QueryClientProvider>)
}

it('keeps one aspect chart and removes the old TripAdvisor appendix', async () => {
  show()
  await screen.findByRole('img', { name: 'Số review theo khía cạnh' })
  expect(screen.getAllByRole('img', { name: 'Số review theo khía cạnh' })).toHaveLength(1)
  expect(screen.queryByText(/Dữ liệu TripAdvisor hiện có/)).toBeNull()
  expect(screen.queryByText('Bảng chi tiết khía cạnh')).toBeNull()
  expect(screen.queryByText('Địa điểm và độ phủ review')).toBeNull()
  expect(screen.getByText('Foody map')).toBeTruthy()
  expect(screen.getByText('Transport charts')).toBeTruthy()
  expect(screen.getByRole('article', { name: 'Khách hàng nhắc đến khía cạnh nào?' }).textContent).toContain('không chia thành tỷ lệ 100%')
})

it('filters the aspect chart by geography', async () => {
  show()
  await screen.findByRole('option', { name: 'Huế' })
  fireEvent.change(screen.getByLabelText('Địa lý cho biểu đồ khía cạnh'), { target: { value: 'hue' } })
  await waitFor(() => expect(getTripAdvisorAspects).toHaveBeenLastCalledWith({ geo_id: ['hue'] }))
})

it('supports aspect errors and retry', async () => {
  vi.mocked(getTripAdvisorAspects).mockRejectedValueOnce(new Error('offline'))
  show()
  await screen.findByRole('alert')
  fireEvent.click(screen.getByRole('button', { name: 'Thử lại' }))
  await screen.findByRole('img', { name: 'Số review theo khía cạnh' })
})

it('shows empty aspects without inventing zero bars', async () => {
  vi.mocked(getTripAdvisorAspects).mockResolvedValue([])
  show()
  await screen.findByText('Chưa có review đề cập khía cạnh trong vùng đã chọn.')
  expect(screen.queryByRole('img', { name: 'Số review theo khía cạnh' })).toBeNull()
})
