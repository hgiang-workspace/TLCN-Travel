import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { fireEvent, render, screen, within } from '@testing-library/react'
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest'
import { getJson } from '../../api/client'
import { SocialDashboard } from './SocialDashboard'
import { socialMetrics } from './socialMetrics'
vi.mock('../../api/client', () => ({ getJson: vi.fn() }))
const fixtures = [
  { social_province_sk: 'hue', target_province_raw: 'Huế', collected_video_count: 104, relevant_video_count: 28, uncertain_video_count: 76, irrelevant_video_count: 0, unreviewed_video_count: 0, complete_relevant_video_count: 20, relevant_engagement_sum: 100959 },
  { social_province_sk: 'dn', target_province_raw: 'Đà Nẵng', collected_video_count: 98, relevant_video_count: 11, uncertain_video_count: 87, irrelevant_video_count: 0, unreviewed_video_count: 0, complete_relevant_video_count: 11, relevant_engagement_sum: 28461 },
  { social_province_sk: 'sl', target_province_raw: 'Sơn La', collected_video_count: 50, relevant_video_count: 0, uncertain_video_count: 50, irrelevant_video_count: 0, unreviewed_video_count: 0, complete_relevant_video_count: 0, relevant_engagement_sum: null },
]
beforeAll(() => vi.stubGlobal('ResizeObserver', class { observe() {} unobserve() {} disconnect() {} }))
afterAll(() => vi.unstubAllGlobals())
beforeEach(() => {
  vi.clearAllMocks()
  vi.spyOn(Element.prototype, 'getBoundingClientRect').mockReturnValue({ width: 800, height: 400, x: 0, y: 0, top: 0, left: 0, right: 800, bottom: 400, toJSON: () => ({}) })
  vi.mocked(getJson).mockResolvedValue({ items: fixtures })
})
function show(chart = false) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  return render(<QueryClientProvider client={client}><SocialDashboard chart={chart} /></QueryClientProvider>)
}
describe('analytical social dashboard', () => {
  it('calculates per-province ratios and complete-video averages without summing provinces', () => {
    const hue = socialMetrics(fixtures[0])
    expect(hue.relevant_pct).toBeCloseTo(28 / 104 * 100)
    expect(hue.average).toBeCloseTo(100959 / 20)
    expect(socialMetrics(fixtures[2]).average).toBeNull()
    expect(socialMetrics({ ...fixtures[1], relevant_engagement_sum: 0 }).average).toBe(0)
    expect(socialMetrics({ ...fixtures[0], collected_video_count: 0 }).relevant_pct).toBeNull()
    expect(socialMetrics({ ...fixtures[0], complete_relevant_video_count: 0 }).average).toBeNull()
  })
  it('renders rate, scatter, funnel and evidence-based insights', async () => {
    show()
    await screen.findByText('Bức tranh nội dung theo tỉnh')
    expect(screen.getByRole('img', { name: 'Biểu đồ tỷ lệ liên quan theo tỉnh' })).toBeTruthy()
    expect(screen.getByRole('img', { name: 'Biểu đồ phân tán tương tác trên video' })).toBeTruthy()
    expect(screen.getByRole('article', { name: 'Funnel mẫu dữ liệu' }).textContent).toContain('104 video')
    const insights = screen.getByRole('article', { name: 'Phát hiện từ dữ liệu' })
    expect(insights.textContent).toContain('5.048')
    expect(insights.textContent).toContain('100.959')
    expect(insights.textContent).not.toContain('252')
    expect(getJson).toHaveBeenCalledWith('/api/v1/social/provinces', undefined, expect.any(AbortSignal))
  })
  it('selects another province and keeps the same selection after reordering', async () => {
    show()
    await screen.findByText('Bức tranh nội dung theo tỉnh')
    fireEvent.change(screen.getByLabelText('Tỉnh xem chi tiết'), { target: { value: 'dn' } })
    expect(screen.getByRole('article', { name: 'Phát hiện từ dữ liệu' }).textContent).toContain('28.461')
    fireEvent.change(screen.getByLabelText('Xếp nhóm tỉnh theo'), { target: { value: 'collected' } })
    expect(screen.getByRole('article', { name: 'Funnel mẫu dữ liệu' }).textContent).toContain('98 video')
  })
  it('filters only scatter samples and does not replace missing values with zero', async () => {
    show()
    await screen.findByText('Bức tranh nội dung theo tỉnh')
    fireEvent.change(screen.getByLabelText('Cỡ mẫu tối thiểu trên scatter'), { target: { value: '20' } })
    expect(screen.getByText(/Hiển thị 1\/3 tỉnh/)).toBeTruthy()
    fireEvent.change(screen.getByLabelText('Tỉnh xem chi tiết'), { target: { value: 'sl' } })
    expect(screen.getByRole('article', { name: 'Phát hiện từ dữ liệu' }).textContent).toContain('Chưa đủ dữ liệu')
    const table = screen.getByRole('table')
    expect(within(table).getAllByText('Chưa có dữ liệu')).toHaveLength(2)
  })
  it('handles failures and retry', async () => {
    vi.mocked(getJson).mockRejectedValueOnce(new Error('offline'))
    show()
    fireEvent.click(await screen.findByRole('button', { name: 'Thử lại' }))
    expect(await screen.findByText('Bức tranh nội dung theo tỉnh')).toBeTruthy()
  })
  it('handles empty data', async () => {
    vi.mocked(getJson).mockResolvedValue({ items: [] })
    show()
    expect(await screen.findByText('Không có dữ liệu')).toBeTruthy()
  })
})