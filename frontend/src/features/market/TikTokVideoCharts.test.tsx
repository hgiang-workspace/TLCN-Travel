import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { getJson } from '../../api/client'
import { TikTokVideoCharts } from './TikTokVideoCharts'

vi.mock('../../api/client', () => ({ getJson: vi.fn() }))
vi.mock('./VideoCommentExplorer', () => ({ VideoCommentExplorer: ({ selectedVideoId }: { selectedVideoId?: string }) => <div>Comments for {selectedVideoId}</div> }))
const video = (id: string, likes: number | null, shares: number | null) => ({
  source_video_id: id, description: `Caption ${id}`, source_url: `https://www.tiktok.com/@test/video/${id}`,
  observed_at_raw: null, observed_at_utc: null, like_count: likes, comment_count_reported: 0, share_count: shares,
})
beforeEach(() => {
  vi.clearAllMocks()
  vi.stubGlobal('ResizeObserver', class { observe() {} unobserve() {} disconnect() {} })
  vi.spyOn(Element.prototype, 'getBoundingClientRect').mockReturnValue({ width: 700, height: 400, x: 0, y: 0, top: 0, left: 0, right: 700, bottom: 400, toJSON: () => ({}) })
  vi.mocked(getJson).mockImplementation(async path => path.endsWith('/keywords')
    ? { items: [{ keyword: 'Huế', video_count: 4 }, { keyword: 'Đà Nẵng', video_count: 1 }] }
    : { items: [video('1', 90, 10), video('2', 50, 0), video('3', 1000, null), video('4', 0, 0)], summary: { total_videos: 4 } })
})
afterEach(() => { cleanup(); vi.restoreAllMocks(); vi.unstubAllGlobals() })
function show(spotlight = false) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  return render(<QueryClientProvider client={client}><TikTokVideoCharts spotlight={spotlight} /></QueryClientProvider>)
}

it('shows concentration and composition using all labels, with the same selected-video evidence', async () => {
  show()
  await screen.findByRole('img', { name: 'Tỷ trọng tương tác từng video trong nhóm đủ số liệu' })
  expect(screen.getByRole('img', { name: 'Cơ cấu thích bình luận chia sẻ trong mỗi video' })).toBeTruthy()
  expect(screen.getByText('3/4 video')).toBeTruthy()
  expect(screen.getByText('150')).toBeTruthy()
  expect(screen.queryByLabelText('Nhóm nội dung')).toBeNull()
  expect(vi.mocked(getJson).mock.calls.filter(([path]) => /\/(keywords|videos)$/.test(path)).every(([, params]) => params?.get('relevance') === 'all')).toBe(true)
  fireEvent.click(screen.getByRole('button', { name: 'Số lượt' }))
  expect(screen.getByRole('img', { name: 'Số lượt thích bình luận chia sẻ trong mỗi video' })).toBeTruthy()
  fireEvent.change(screen.getByLabelText('Chọn video để đối chiếu'), { target: { value: '3' } })
  expect(screen.getByText('Caption 3')).toBeTruthy()
  expect(screen.getByText('Không tham gia tính tổng và tỷ trọng vì thiếu/sai số liệu.')).toBeTruthy()
  fireEvent.click(screen.getByText('Đọc bình luận mẫu của video đang chọn'))
  await screen.findByText('Comments for 3')
  fireEvent.change(screen.getByLabelText('Từ khóa dùng để thu thập'), { target: { value: 'Đà Nẵng' } })
  await waitFor(() => expect(vi.mocked(getJson).mock.calls.some(([path, params]) => path.endsWith('/videos') && params?.get('keyword') === 'Đà Nẵng' && params?.get('relevance') === 'all')).toBe(true))
})

it('shows only concentration in the tourism summary, without another composition chart', async () => {
  show(true)
  await screen.findByRole('img', { name: 'Tỷ trọng tương tác từng video trong nhóm đủ số liệu' })
  expect(screen.queryByRole('img', { name: 'Cơ cấu thích bình luận chia sẻ trong mỗi video' })).toBeNull()
})

it('does not invent shares for a zero-total sample or unsafe source links', async () => {
  vi.mocked(getJson).mockImplementation(async path => path.endsWith('/keywords')
    ? { items: [{ keyword: 'Huế', video_count: 1 }] }
    : { items: [{ ...video('1', 0, 0), source_url: 'javascript:alert(1)' }], summary: { total_videos: 1 } })
  show()
  await screen.findByText('Tất cả video đủ số liệu đều ghi nhận 0 tương tác. Không tính tỷ trọng hoặc vẽ thanh 100%.')
  expect(screen.queryByRole('img')).toBeNull()
  expect(screen.queryByRole('link')).toBeNull()
})
