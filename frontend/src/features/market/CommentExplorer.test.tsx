import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { CommentWordCloud } from './CommentWordCloud'
import { getCommentExplorer, getCommentGroups, getTermVideos } from '../../api/commentExplorer'
import type { CommentGroup, ExplorerMetric, ExplorerResult } from '../../api/commentExplorer'

vi.mock('../../api/commentExplorer', async importOriginal => ({
  ...await importOriginal<typeof import('../../api/commentExplorer')>(),
  getCommentGroups: vi.fn(), getCommentExplorer: vi.fn(), getTermVideos: vi.fn(),
}))
vi.mock('./RectangularWordCloud', () => ({
  RectangularWordCloud: ({ items, onSelect, maximum }: {
    items: { term_sk: string; term: string; weight: number }[]
    onSelect: (id: string) => void; maximum: number
  }) => <div aria-label="Cloud kiểm thử" data-maximum={maximum}>{items.map(item => <button key={item.term_sk} onClick={() => onSelect(item.term_sk)}>{item.term}</button>)}</div>,
}))
const A = 'sha256:' + 'a'.repeat(64), B = 'sha256:' + 'b'.repeat(64)
const fixtures: CommentGroup[] = [
  { group_id: A, scope_type: 'province', target_province_raw: 'Huế', keyword_id: null, keyword_raw: null, total_comment_count: 100, total_video_count: 10, eligible_term_count: 2 },
  { group_id: B, scope_type: 'province', target_province_raw: 'Đà Nẵng', keyword_id: null, keyword_raw: null, total_comment_count: 10, total_video_count: 3, eligible_term_count: 2 },
]

function result(params: URLSearchParams): ExplorerResult {
  const groups = [fixtures.find(g => g.group_id === params.get('group_a'))!, ...(params.has('group_b') ? [fixtures.find(g => g.group_id === params.get('group_b'))!] : [])]
  const metric = params.get('metric') as ExplorerMetric
  const items = ['giá vé', 'đường đi'].filter(t => (!params.get('q') || t.includes(params.get('q')!)) && (params.get('topic') !== 'cost' || t === 'giá vé')).map(term => {
    const sides = groups.map(group => {
      const count = Math.floor(group.total_comment_count * (term === 'giá vé' ? 0.2 : 0.05))
      return { term_sk: group.group_id + term, term, comment_count: count, video_count: Math.min(3, count), comment_share: count / group.total_comment_count,
        evidence_sample: count ? [{ comment_sk: group.group_id + term, comment_text: `Mẫu nguồn ${group.target_province_raw}`, content_url: 'https://example.com/video/fixture' }] : [] }
    })
    const values = sides.map(s => metric === 'share' ? s.comment_share : metric === 'videos' ? s.video_count : s.comment_count)
    return { term, sides, values, rank_value: Math.max(...values), topic_codes: [term === 'giá vé' ? 'cost' : 'transport'], delta_percentage_points: sides.length === 2 ? (sides[0].comment_share - sides[1].comment_share) * 100 : null }
  })
  return { items, groups, matching_term_count: items.length, scope_term_count: items.length, scale_max: Math.max(1e-5, ...items.map(i => i.rank_value)), gold_build_id: 'test-only', metric, topic: params.get('topic')!, limit: 30, min_comments: 1,
    topics: [{ code: 'cost', label: 'Giá cả', term_count: 1 }, { code: 'transport', label: 'Di chuyển', term_count: 1 }, { code: 'unclassified', label: 'Chưa phân loại', term_count: 0 }] }
}

beforeEach(() => {
  vi.clearAllMocks()
  vi.mocked(getCommentGroups).mockResolvedValue({ items: fixtures })
  vi.mocked(getCommentExplorer).mockImplementation(async params => result(params))
  vi.mocked(getTermVideos).mockImplementation(async (group, term) => ({
    items: [{ video_sk: 'test-video', content_url: 'https://example.com/video/fixture', comment_count: group === A ? 12 : 1, comment_share: group === A ? 0.6 : 0.5 }],
    term, group_id: group, total_comment_count: group === A ? 20 : 2, total_video_count: group === A ? 3 : 2,
    top_video_share: group === A ? 0.6 : 0.5, top_five_share: 1, remaining_comment_count: group === A ? 8 : 1, remaining_video_count: group === A ? 2 : 1,
  }))
})
afterEach(cleanup)
function show() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  render(<QueryClientProvider client={client}><CommentWordCloud /></QueryClientProvider>)
}

it('shows real group denominators, term evidence and video concentration', async () => {
  show()
  await screen.findByText('Mẫu nguồn Huế')
  await screen.findByText('từ video nhiều nhất')
  expect(screen.getAllByText('60%').length).toBeGreaterThan(0)
  expect(screen.getByRole('link', { name: /Mở video nguồn/ }).getAttribute('href')).toBe('https://example.com/video/fixture')
  fireEvent.click(within(screen.getByLabelText('Cloud kiểm thử')).getByRole('button', { name: 'đường đi' }))
  expect(screen.getByText('ĐANG GHIM')).toBeTruthy()
  await waitFor(() => expect(getTermVideos).toHaveBeenLastCalledWith(A, A + 'đường đi', expect.anything()))
})

it('compares two distinct groups on one metric and applies the same topic filter', async () => {
  show()
  await screen.findByText('Mẫu nguồn Huế')
  fireEvent.click(screen.getByRole('button', { name: 'So sánh hai nhóm' }))
  await screen.findByRole('region', { name: 'Từ khóa nhóm B' })
  const clouds = screen.getAllByLabelText('Cloud kiểm thử')
  expect(clouds).toHaveLength(2)
  expect(clouds[0].getAttribute('data-maximum')).toBe(clouds[1].getAttribute('data-maximum'))
  fireEvent.change(screen.getByRole('combobox', { name: 'Thước đo' }), { target: { value: 'videos' } })
  fireEvent.click(screen.getByRole('button', { name: 'Giá cả' }))
  await waitFor(() => {
    const params = vi.mocked(getCommentExplorer).mock.calls.at(-1)![0]
    expect(params.get('group_a')).toBe(A)
    expect(params.get('group_b')).toBe(B)
    expect(params.get('metric')).toBe('videos')
    expect(params.get('topic')).toBe('cost')
  })
})

it('clears evidence on scope changes and presents errors without mock fallback', async () => {
  show()
  await screen.findByText('Mẫu nguồn Huế')
  let release: (value: ExplorerResult) => void = () => {}
  vi.mocked(getCommentExplorer).mockImplementation(() => new Promise(resolve => { release = resolve }))
  fireEvent.change(screen.getByRole('combobox', { name: 'Địa phương mục tiêu' }), { target: { value: 'Đà Nẵng' } })
  await screen.findByText('Đang sắp xếp góc nhìn của bạn…')
  expect(screen.queryByText('Mẫu nguồn Huế')).toBeNull()
  await waitFor(() => expect(getCommentExplorer).toHaveBeenCalledTimes(2))
  release(result(new URLSearchParams({ group_a: B, metric: 'share', topic: 'all' })))
  await screen.findByText('Mẫu nguồn Đà Nẵng')
  vi.mocked(getCommentExplorer).mockRejectedValue(new Error('offline'))
  fireEvent.change(screen.getByRole('combobox', { name: 'Số từ' }), { target: { value: '50' } })
  await screen.findByText('Không tải được dữ liệu khám phá bình luận.')
  expect(screen.queryByText('Mẫu nguồn Đà Nẵng')).toBeNull()
})
