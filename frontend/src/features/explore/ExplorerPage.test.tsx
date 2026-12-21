import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { MemoryRouter, Routes, Route } from 'react-router'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { blog, type BlogHit } from '../../api/explore'
import { ExplorerPage } from './ExplorerPage'

import { PlaceDetailPage } from './PlaceDetailPage'

vi.mock('./StreetMap', () => ({
  default: ({ places, active, onSelect }: {
    places: { google_place_id: string }[]; active: string; onSelect: (id: string) => void
  }) => <div data-testid="pins" data-active={active}>{places.map(p =>
    <button key={p.google_place_id} onClick={() => onSelect(p.google_place_id)}>Mở marker</button>)}</div>,
}))

vi.mock('../../api/explore', async original => ({
  ...await original<typeof import('../../api/explore')>(),
  blog: { detail: vi.fn(), options: vi.fn(), search: vi.fn(), photo: (path: string) => path },
}))
const context = { province_id: 'p', province_name: 'Kiên Giang', destination_name: 'Phú Quốc', destination_id: 17 }
const place = { google_place_id: 'g', name: 'Hòn Móng Tay', images: ['/photo'], source_url: '', rating: 4.5, address: null }
const hit: BlogHit = {
  chunk_id: 'c', passage: 'Lặn ngắm san hô', content: 'Đoạn gốc', title: 'Cẩm nang',
  section_title: 'Lặn biển', part: 0, score: 0.8, entities: [], places: [place], contexts: [context], source_url: '',
}
function page() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: 0 } } })
  render(<QueryClientProvider client={client}><MemoryRouter initialEntries={['/explore']}>
    <Routes>
      <Route path="/explore" element={<ExplorerPage />} />
      <Route path="/explore/place/:placeId" element={<PlaceDetailPage />} />
    </Routes>
  </MemoryRouter></QueryClientProvider>)
}

beforeEach(() => {
  vi.mocked(blog.options).mockResolvedValue({ destinations: [context], types: ['ACTIVITY'] })
  vi.mocked(blog.search).mockResolvedValue({ items: [{ place, primary: 'c' }], total: 1 })
})
async function search() {
  fireEvent.change(await screen.findByLabelText('Tỉnh thành'), { target: { value: 'p' } })
  fireEvent.change(screen.getByLabelText('Điểm đến'), { target: { value: '17' } })
  fireEvent.change(screen.getByLabelText('Câu tìm kiếm'), { target: { value: 'Lặn biển Phú Quốc' } })
  fireEvent.click(screen.getByRole('button', { name: 'Tìm kiếm' }))
}
afterEach(() => { cleanup(); localStorage.clear(); vi.clearAllMocks() })

it('starts without a preset or a search and accepts a typed query', async () => {
  page()
  const input = await screen.findByLabelText('Câu tìm kiếm')
  expect((input as HTMLInputElement).value).toBe('')
  expect(document.querySelector('.explore-preferences .is-selected')).toBeNull()
  for (const label of ['Tỉnh thành', 'Điểm đến']) {
    expect((screen.getByLabelText(label) as HTMLSelectElement).value).toBe('')
  }
  fireEvent.change(input, { target: { value: 'Dạo hồ' } })
  expect(blog.search).not.toHaveBeenCalled()
  fireEvent.click(screen.getByRole('button', { name: 'Tìm kiếm' }))
  await waitFor(() => expect(blog.search).toHaveBeenCalledWith(
    expect.objectContaining({ q: 'Dạo hồ', province: '', destination: '', offset: 0 }), expect.anything(),
  ))
})

it('opens grouped results, highlights the full chunk and restores the search', async () => {
  vi.mocked(blog.detail).mockResolvedValue({ place, reviews: [
    { rating: 4, time_text: '2 tháng trước', text: 'Biển rất trong' },
  ], chunks: [{
    ...hit, aliases: ['Hòn nhỏ'], content: 'Lặn biển tại Hòn nhỏ ngắm san hô. Gỏi cá và thuê tàu.',
    entities: [
      { entity_id: 'a', entity_type: 'ACTIVITY', entity_text: 'Lặn biển' },
      { entity_id: 'a', entity_type: 'ACTIVITY', entity_text: ' lặn   BIỂN ' },
      { entity_id: 'b', entity_type: 'FOOD', entity_text: 'Gỏi cá' },
      { entity_id: 's', entity_type: 'SERVICE', entity_text: 'thuê tàu' },
      { entity_id: 'p', entity_type: 'ATTRACTION', entity_text: 'Hòn nhỏ' },
    ],
  }] })
  page()
  await search()
  const link = await screen.findByText(place.name)
  expect(document.querySelectorAll('.blog-card')).toHaveLength(1)
  expect(screen.queryByText('Thời điểm phù hợp')).toBeNull()
  expect(screen.queryByText('Cẩm nang')).toBeNull()
  expect(screen.getByText('★ 4.5')).toBeTruthy()
  const marker = await screen.findByText('Mở marker')
  fireEvent.mouseEnter(link)
  expect(screen.getByTestId('pins').dataset.active).toBe('g')
  fireEvent.click(marker)
  expect(link.closest('a')?.getAttribute('aria-current')).toBe('true')
  fireEvent.click(link)
  await screen.findByText('Cẩm nang')
  expect(document.querySelector('.blog-excerpt strong')).toBeNull()
  expect(screen.queryByText('Cảm nhận theo khía cạnh')).toBeNull()
  expect(screen.getByText('Biển rất trong')).toBeTruthy()
  expect(screen.getByLabelText('4 trên 5 sao')).toBeTruthy()
  expect(screen.getAllByRole('listitem').map(item => item.textContent)).toEqual(['Gỏi cá', 'Lặn biển', 'thuê tàu'])
  expect(document.querySelectorAll('.blog-excerpt p mark')).toHaveLength(3)
  expect(blog.detail).toHaveBeenCalledWith('g', 'p', '17', expect.anything())
  for (const [color, text] of [['activity', 'Lặn biển'], ['food', 'Gỏi cá'], ['service', 'thuê tàu']]) {
    expect(document.querySelector('.blog-excerpt p mark.' + color)?.textContent).toBe(text)
  }
  fireEvent.click(screen.getByRole('button', { name: 'Lưu Hòn Móng Tay' }))
  expect(screen.getByRole('button', { name: 'Bỏ lưu Hòn Móng Tay' })).toBeTruthy()
  fireEvent.click(screen.getByText('← Quay lại danh sách'))
  await screen.findByText(place.name)
  expect((screen.getByLabelText('Điểm đến') as HTMLSelectElement).value).toBe('17')
})

it('uses destination IDs from the API and clears filters', async () => {
  page()
  await search()
  await screen.findByText(place.name)
  expect(blog.search).toHaveBeenCalledWith(expect.objectContaining({ destination: '17', limit: 20 }), expect.anything())
  expect(screen.getAllByRole('combobox')).toHaveLength(2)
  fireEvent.click(screen.getByText('Xóa bộ lọc'))
  await waitFor(() => expect(blog.search).toHaveBeenLastCalledWith(expect.objectContaining({ limit: 20, province: '', destination: '', offset: 0 }), expect.anything()))
})

it('renders a text card when images and rating are missing', async () => {
  vi.mocked(blog.search).mockResolvedValue({ items: [{ place: { ...place, images: [], rating: null } }], total: 1 })
  page()
  await search()
  await screen.findByText(place.name)
  expect(document.querySelector('.blog-photos,.blog-rating')).toBeNull()
})

it('appends ranked pages, updates pins and hides the last page button', async () => {
  const items = Array.from({ length: 21 }, (_, i) => ({
    place: { ...place, name: 'Điểm ' + i, google_place_id: String(i) },
  }))
  vi.mocked(blog.search).mockResolvedValueOnce({ items: items.slice(0, 20), total: 21 })
    .mockResolvedValueOnce({ items: items.slice(20), total: 21 })
  page()
  await search()
  fireEvent.click(await screen.findByText('Xem thêm'))
  await screen.findByText('Điểm 20')
  expect(screen.getAllByText('Mở marker')).toHaveLength(21)
  expect(document.querySelectorAll('.blog-card')).toHaveLength(21)
  expect(screen.queryByText('Xem thêm')).toBeNull()
  expect(blog.search).toHaveBeenLastCalledWith(expect.objectContaining({ offset: 20, limit: 20 }), expect.anything())
})

it('sorts by distinct reviews while counting all sentiment mentions', async () => {
  vi.stubGlobal('ResizeObserver', class { observe() {} disconnect() {} })
  try {
    const review = { text: 'Biển đẹp', rating: 5, time_text: null }
    vi.mocked(blog.detail).mockResolvedValue({ place, chunks: [], reviews: [
      { ...review, aspects: [
        ...Array.from({ length: 4 }, () => ({ aspect: 'price', sentiment: 'negative' as const })),
        { aspect: 'ambiance', sentiment: 'positive' },
      ] },
      { ...review, aspects: [
        { aspect: 'ambiance', sentiment: 'neutral' },
        { aspect: 'ambiance', sentiment: 'negative' },
      ] },
    ] })
    page()
    await search()
    fireEvent.click(await screen.findByText(place.name))
    await screen.findByText('Cảm nhận theo khía cạnh')
    expect(screen.queryByText('Số bên phải là lượt đề cập trong các đánh giá.')).toBeNull()
    expect(Array.from(document.querySelectorAll('.aspect-chart .sr-only p'), p => p.textContent)).toEqual([
      'Cảnh quan · 2 đánh giá · 3 lượt đề cập · Tích cực 1, Trung lập 1, Tiêu cực 1',
      'Giá cả · 1 đánh giá · 4 lượt đề cập · Tích cực 0, Trung lập 0, Tiêu cực 4',
    ])
  } finally {
    vi.unstubAllGlobals()
  }
})
