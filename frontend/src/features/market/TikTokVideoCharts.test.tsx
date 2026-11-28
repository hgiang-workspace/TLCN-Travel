import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { fireEvent, render, screen, within, waitFor } from '@testing-library/react'
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest'
import { getJson } from '../../api/client'
import { TikTokVideoCharts } from './TikTokVideoCharts'
vi.mock('../../api/client', () => ({ getJson: vi.fn() }))
const video = (id: string, total: number | null) => ({ source_video_id: id, description: `Caption ${id}`, source_url: `https://www.tiktok.com/@test/video/${id}`, observed_at_raw: '2026-09-24T10:00:00', like_count: total === null ? 1 : total, comment_count_reported: 0, share_count: total === null ? null : 0, total_engagement: total })
beforeAll(() => vi.stubGlobal('ResizeObserver', class { observe() {} unobserve() {} disconnect() {} }))
afterAll(() => vi.unstubAllGlobals())
beforeEach(() => {
  vi.clearAllMocks()
  vi.spyOn(Element.prototype, 'getBoundingClientRect').mockReturnValue({ width: 700, height: 400, x: 0, y: 0, top: 0, left: 0, right: 700, bottom: 400, toJSON: () => ({}) })
  vi.mocked(getJson).mockImplementation(async (path) => path.endsWith('/keywords') ? { items: [{ keyword: 'Huế', video_count: 5 }, { keyword: 'Đà Nẵng', video_count: 1 }] } : { items: [video('1',10),video('2',null),video('3',30),video('4',20),video('5',0)], summary: { total_videos: 5, complete_engagement_videos: 4 }, gold_build_id: 'legacy-test-build', fact_snapshot_id: 1 })
})
function show(spotlight = false) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  return render(<QueryClientProvider client={client}><TikTokVideoCharts spotlight={spotlight} /></QueryClientProvider>)
}
describe('published video charts', () => {
  it('ranks top three complete videos and preserves source evidence and release warning', async () => {
    show(true)
    await screen.findByRole('img', { name: 'Biểu đồ Top 3 video theo tương tác' })
    const list = screen.getByRole('list', { name: 'Video và nguồn đối chiếu' })
    const items = within(list).getAllByRole('listitem')
    expect(items).toHaveLength(3)
    expect(items[0].textContent).toContain('Caption 3')
    expect(items[1].textContent).toContain('Caption 4')
    expect(items[2].textContent).toContain('Caption 1')
    expect(screen.getByText(/Lô mới: 3.089 video/)).toBeTruthy()
    expect(vi.mocked(getJson).mock.calls.some(([path, params]) => path.endsWith('/videos') && params?.get('relevance') === 'relevant')).toBe(true)
    expect(within(items[0]).getByRole('link').getAttribute('href')).toContain('/video/3')
  })
  it('retains real zero values, omits incomplete videos and filters by exact keyword', async () => {
    show()
    await screen.findByRole('img', { name: 'Biểu đồ thích bình luận chia sẻ từng video' })
    expect(within(screen.getByRole('list', { name: 'Video và nguồn đối chiếu' })).getAllByRole('listitem')).toHaveLength(4)
    expect(screen.getByText('0 lượt tương tác')).toBeTruthy()
    expect(screen.queryByText('Caption 2')).toBeNull()
    fireEvent.change(screen.getByLabelText('Từ khóa tìm kiếm'), { target: { value: 'Đà Nẵng' } })
    await waitFor(() => expect(vi.mocked(getJson).mock.calls.some(([path,params]) => path.endsWith('/videos') && params?.get('keyword') === 'Đà Nẵng')).toBe(true))
  })
  it('does not expose unsafe source URLs', async () => {
    vi.mocked(getJson).mockImplementation(async path => path.endsWith('/keywords') ? { items: [{ keyword: 'Huế', video_count: 1 }] } : { items: [{ ...video('1',10), source_url: 'javascript:alert(1)' }], summary: { total_videos: 1, complete_engagement_videos: 1 }, gold_build_id: 'test', fact_snapshot_id: 1 })
    show(true)
    await screen.findByText('Caption 1')
    expect(screen.queryByRole('link')).toBeNull()
  })
  it('shows missing counters without fabricating a chart', async () => {
    vi.mocked(getJson).mockImplementation(async path => path.endsWith('/keywords') ? { items: [{ keyword: 'Huế', video_count: 1 }] } : { items: [video('1',null)], summary: { total_videos: 1, complete_engagement_videos: 0 }, gold_build_id: 'test', fact_snapshot_id: 1 })
    show()
    expect(await screen.findByText('Chưa có video đủ cả ba bộ đếm trong từ khóa này.')).toBeTruthy()
    expect(screen.queryByRole('img')).toBeNull()
  })
  it('can recover from a label group with no keywords', async () => {
    vi.mocked(getJson).mockImplementation(async (path, params) => path.endsWith('/keywords')
      ? { items: params?.get('relevance') === 'unreviewed' ? [] : [{ keyword: 'Huế', video_count: 1 }] }
      : { items: [video('1',10)], summary: { total_videos: 1, complete_engagement_videos: 1 }, release_video_count: 3089, gold_build_id: 'reviewed' })
    show(true)
    await screen.findByText('Caption 1')
    fireEvent.change(screen.getByLabelText('Nhóm nội dung'), { target: { value: 'unreviewed' } })
    expect(await screen.findByText('Không có video trong nhóm nội dung này. Chọn nhóm khác để tiếp tục.')).toBeTruthy()
    fireEvent.change(screen.getByLabelText('Nhóm nội dung'), { target: { value: 'all' } })
    expect(await screen.findByText('Caption 1')).toBeTruthy()
    expect(vi.mocked(getJson).mock.calls.some(([path, params]) => path.endsWith('/videos') && params?.get('relevance') === 'all')).toBe(true)
  })
})
