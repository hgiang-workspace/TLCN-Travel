import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { TikTokDashboard, KeywordInteractionChart } from './TikTokDashboard'
import { compactCount, getTikTokDashboard, getTikTokDashboardTerms, middle } from '../../api/tiktokDashboard'
import type { KeywordBubble, TikTokDashboardResult } from '../../api/tiktokDashboard'

vi.mock('../../api/tiktokDashboard', async original => ({
  ...await original<typeof import('../../api/tiktokDashboard')>(),
  getTikTokDashboard: vi.fn(), getTikTokDashboardTerms: vi.fn(),
}))
vi.mock('./RectangularWordCloud', () => ({
  RectangularWordCloud: ({ items, onSelect }: {
    items: { term_sk: string; term: string }[]; onSelect: (id: string) => void
  }) => <div>{items.map(t => <button key={t.term_sk} onClick={() => onSelect(t.term_sk)}>{t.term}</button>)}</div>,
}))

const groups: KeywordBubble[] = ['biển', 'ẩm thực', 'chùa', 'núi', 'văn hóa'].map((keyword, i) => ({
  keyword, valid_video_count: 3, total_video_count: 4,
  median_likes: i * 100, median_shares: i * 10, median_comments: i * 5,
}))
const result = (params: URLSearchParams): TikTokDashboardResult => ({
  summary: { video_count: 12, like_count: 15300, comment_count_reported: null, share_count: 0,
    like_count_known_videos: 10, comment_count_reported_known_videos: 0, share_count_known_videos: 12 },
  groups, provinces: ['Huế', 'Đà Nẵng'], keywords: groups.map(g => g.keyword),
  details: [{ source_video_id: '123', description: 'Cảnh quay tại biển', source_url: 'https://www.tiktok.com/@sample/video/123',
    like_count: 10, comment_count_reported: null, share_count: 0 }],
  detail_total: 1, offset: 0, limit: 20, province: params.get('province') ?? '', keyword: params.get('keyword') ?? '',
})
beforeEach(() => {
  vi.clearAllMocks()
  vi.stubGlobal('ResizeObserver', class { observe() {} unobserve() {} disconnect() {} })
  vi.spyOn(Element.prototype, 'getBoundingClientRect').mockReturnValue({ width: 700, height: 400, x: 0, y: 0, top: 0, left: 0, right: 700, bottom: 400, toJSON: () => ({}) })
  vi.mocked(getTikTokDashboard).mockImplementation(async params => result(params))
  vi.mocked(getTikTokDashboardTerms).mockImplementation(async params => ({
    total_comment_count: 100, province: params.get('province') ?? '', keyword: params.get('keyword') ?? '',
    items: [{ term: 'cảnh đẹp', comment_count: 20, video_count: 4, comment_share: 0.2, topic_codes: ['experience'],
      evidence_sample: [{ comment_sk: 'c1', comment_text: 'Cảnh đẹp quá, muốn quay lại!', content_url: 'https://www.tiktok.com/@sample/video/123' }] }],
  }))
})
afterEach(() => { cleanup(); vi.restoreAllMocks(); vi.unstubAllGlobals() })

function show() {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  render(<QueryClientProvider client={queryClient}><TikTokDashboard /></QueryClientProvider>)
}

it('defaults to national scope, has four KPIs, 25 words and collapsed details', async () => {
  show()
  await screen.findByText('15,3K')
  expect(screen.getByTitle('15.300')).toBeTruthy()
  expect((screen.getByLabelText('Tỉnh thành TikTok') as HTMLSelectElement).value).toBe('')
  expect((screen.getByLabelText('Từ khóa TikTok') as HTMLSelectElement).value).toBe('')
  expect(screen.getByText('Dữ liệu chi tiết').closest('details')?.open).toBe(false)
  const params = vi.mocked(getTikTokDashboardTerms).mock.calls[0][0]
  expect(params.get('limit')).toBe('25')
  expect(params.get('province')).toBe('')
  expect(params.get('keyword')).toBe('')
  expect(screen.getByTestId('keyword-bubbles')).toBeTruthy()
  expect(screen.queryByText('Video 1')).toBeNull()
})

it('cross-filters province, keyword and term without removing the other bubbles', async () => {
  show()
  await screen.findByText('15,3K')
  fireEvent.change(screen.getByLabelText('Tỉnh thành TikTok'), { target: { value: 'Huế' } })
  await waitFor(() => expect(vi.mocked(getTikTokDashboard).mock.calls.at(-1)![0].get('province')).toBe('Huế'))
  await screen.findByTestId('keyword-bubbles')
  const choices = screen.getByLabelText('Chọn nhóm từ khóa bằng bàn phím')
  fireEvent.click(within(choices).getByRole('button', { name: 'biển' }))
  await waitFor(() => expect(vi.mocked(getTikTokDashboardTerms).mock.calls.at(-1)![0].get('keyword')).toBe('biển'))
  await screen.findByTestId('keyword-bubbles')
  expect(within(screen.getByLabelText('Chọn nhóm từ khóa bằng bàn phím')).getAllByRole('button')).toHaveLength(5)
  fireEvent.click(await screen.findByRole('button', { name: 'cảnh đẹp' }))
  const comments = screen.getByLabelText('Bình luận liên quan')
  expect(within(comments).getByText('20%')).toBeTruthy()
  expect(within(comments).getByText('Cảnh đẹp quá, muốn quay lại!')).toBeTruthy()
  expect(within(comments).getByRole('link', { name: 'Mở video nguồn' }).getAttribute('href')).toBe('https://www.tiktok.com/@sample/video/123')
  fireEvent.click(within(screen.getByLabelText('Chọn nhóm từ khóa bằng bàn phím')).getByRole('button', { name: 'biển' }))
  await waitFor(() => expect(vi.mocked(getTikTokDashboardTerms).mock.calls.at(-1)![0].get('keyword')).toBe(''))
  expect(screen.queryByText('Cảnh đẹp quá, muốn quay lại!')).toBeNull()
  fireEvent.click(screen.getByRole('button', { name: 'Đặt lại bộ lọc TikTok' }))
  await waitFor(() => expect(vi.mocked(getTikTokDashboardTerms).mock.calls.at(-1)![0].get('province')).toBe(''))
})

it('puts advanced filters in Settings and retains ranking selection', async () => {
  show()
  await screen.findByRole('button', { name: 'cảnh đẹp' })
  expect(screen.getByLabelText('Cài đặt chủ đề').closest('details')?.open).toBe(false)
  fireEvent.click(screen.getByLabelText('Cài đặt chủ đề'))
  fireEvent.change(screen.getByLabelText('Video tối thiểu'), { target: { value: '3' } })
  await waitFor(() => expect(vi.mocked(getTikTokDashboardTerms).mock.calls.at(-1)![0].get('min_videos')).toBe('3'))
  await screen.findByRole('button', { name: 'cảnh đẹp' })
  fireEvent.click(screen.getByRole('button', { name: 'Xem Ranking' }))
  fireEvent.click((await screen.findByText('cảnh đẹp')).closest('button')!)
  expect(screen.getByText('Cảnh đẹp quá, muốn quay lại!')).toBeTruthy()
})

it('keeps every bubble visible while a selected keyword request is in flight', async () => {
  show()
  await screen.findByText('15,3K')
  let release!: (value: TikTokDashboardResult) => void
  vi.mocked(getTikTokDashboard).mockImplementation(() => new Promise(resolve => { release = resolve }))
  fireEvent.click(within(screen.getByLabelText('Chọn nhóm từ khóa bằng bàn phím')).getByRole('button', { name: 'biển' }))
  await waitFor(() => expect(release).toBeTypeOf('function'))
  expect(screen.getByTestId('keyword-bubbles')).toBeTruthy()
  expect(within(screen.getByLabelText('Chọn nhóm từ khóa bằng bàn phím')).getAllByRole('button')).toHaveLength(5)
  expect(screen.queryByText('15,3K')).toBeNull()
  release(result(new URLSearchParams({ keyword: 'biển' })))
  await screen.findByText('15,3K')
})

it('has loading, empty and retry states without fabricated zeros', async () => {
  vi.mocked(getTikTokDashboard).mockImplementation(() => new Promise(() => {}))
  vi.mocked(getTikTokDashboardTerms).mockImplementation(() => new Promise(() => {}))
  show()
  expect(screen.getByRole('status', { name: 'Đang tải tương tác TikTok' })).toBeTruthy()
  expect(screen.getByRole('status', { name: 'Đang tải chủ đề TikTok' })).toBeTruthy()
  cleanup()
  vi.mocked(getTikTokDashboard).mockRejectedValue(new Error('offline'))
  vi.mocked(getTikTokDashboardTerms).mockRejectedValue(new Error('offline'))
  show()
  expect(await screen.findAllByRole('alert')).toHaveLength(3)
  cleanup()
  vi.mocked(getTikTokDashboard).mockImplementation(async params => ({ ...result(params), groups: [], details: [], detail_total: 0 }))
  vi.mocked(getTikTokDashboardTerms).mockResolvedValue({ items: [], total_comment_count: 0, province: '', keyword: '' })
  show()
  expect(await screen.findByText('Chưa đủ video hợp lệ để so sánh nhóm.')).toBeTruthy()
  expect(await screen.findByText('Chưa có chủ đề phù hợp.')).toBeTruthy()
})

it('uses horizontal bars below five groups, including zero medians', () => {
  render(<KeywordInteractionChart groups={groups.slice(0, 4)} selected="" onSelect={vi.fn()} />)
  expect(screen.getByTestId('keyword-bars')).toBeTruthy()
  expect(screen.getByRole('button', { name: 'biển' })).toBeTruthy()
})

it('selects and deselects the actual zero-valued scatter symbol', async () => {
  const select = vi.fn()
  const { container, rerender } = render(<KeywordInteractionChart groups={groups} selected="" onSelect={select} />)
  await waitFor(() => expect(container.querySelectorAll('.recharts-scatter-symbol')).toHaveLength(5))
  const symbol = container.querySelector('.recharts-scatter-symbol')!
  fireEvent.click(symbol)
  expect(select).toHaveBeenLastCalledWith('biển')
  expect(symbol.querySelector('path')?.getAttribute('d')).toBeTruthy()
  rerender(<KeywordInteractionChart groups={groups} selected="biển" onSelect={select} />)
  expect(container.querySelectorAll('.recharts-scatter-symbol')).toHaveLength(5)
  fireEvent.click(container.querySelector('.recharts-scatter-symbol')!)
  expect(select).toHaveBeenCalledTimes(2)
})

it('shows no more than five labels and median reference lines only at ten groups', async () => {
  const ten = Array.from({ length: 10 }, (_, i) => ({ ...groups[i % 5], keyword: `nhóm ${i}` }))
  const { container, rerender } = render(<KeywordInteractionChart groups={ten} selected="" onSelect={vi.fn()} />)
  await waitFor(() => expect(container.querySelectorAll('.recharts-scatter-symbol')).toHaveLength(10))
  expect(container.querySelectorAll('.recharts-reference-line')).toHaveLength(2)
  const labels = Array.from(container.querySelectorAll('.recharts-label-list .recharts-label')).filter(el => /^nhóm/.test(el.textContent ?? ''))
  expect(labels).toHaveLength(5)
  rerender(<KeywordInteractionChart groups={ten.slice(0, 9)} selected="" onSelect={vi.fn()} />)
  expect(container.querySelectorAll('.recharts-reference-line')).toHaveLength(0)
})

it('formats compact values and computes even and odd group reference medians', () => {
  expect(compactCount(1200)).toBe('1,2K')
  expect(compactCount(15300)).toBe('15,3K')
  expect(compactCount(1200000)).toBe('1,2M')
  expect(compactCount(null)).toBe('—')
  expect(compactCount(0)).toBe('0')
  expect(middle([100, 0, 10, 20])).toBe(15)
  expect(middle([3, 0, 1])).toBe(1)
})
