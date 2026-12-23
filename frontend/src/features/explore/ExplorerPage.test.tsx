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
  blog: { detail: vi.fn(), similar: vi.fn(), options: vi.fn(), search: vi.fn(), photo: (path: string) => path },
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
  vi.mocked(blog.similar).mockResolvedValue({ items: [], total: 0 })
  vi.mocked(blog.options).mockResolvedValue({ destinations: [context], types: ['ACTIVITY'] })
  vi.mocked(blog.search).mockResolvedValue({ items: [{ place, primary: 'c' }], total: 1 })
})
async function search() {
  fireEvent.change(await screen.findByLabelText('Điểm đến'), { target: { value: 'phu quoc' } })
  fireEvent.click(screen.getByRole('option', { name: 'Phú Quốc' }))
  fireEvent.change(screen.getByLabelText('Câu tìm kiếm'), { target: { value: 'Lặn biển Phú Quốc' } })
  fireEvent.click(screen.getByRole('button', { name: 'Tìm kiếm' }))
}
afterEach(() => { cleanup(); localStorage.clear(); vi.clearAllMocks() })

it('starts without a preset or a search and accepts a typed query', async () => {
  page()
  const input = await screen.findByLabelText('Câu tìm kiếm')
  expect((input as HTMLInputElement).value).toBe('')
  expect(document.querySelector('.explore-preferences .is-selected')).toBeNull()
  expect(screen.queryByLabelText('Tỉnh thành')).toBeNull()
  for (const label of ['Điểm đến', 'Phân loại']) {
    expect((screen.getByLabelText(label) as HTMLSelectElement | HTMLInputElement).value).toBe('')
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
  const thumbnail = screen.getByText('★ 4.5').closest('.blog-thumbnail')
  expect(thumbnail?.querySelector('img')).toBeTruthy()
  const marker = await screen.findByText('Mở marker')
  fireEvent.mouseEnter(link)
  expect(screen.getByTestId('pins').dataset.active).toBe('g')
  fireEvent.click(marker)
  expect(link.closest('a')?.getAttribute('aria-current')).toBe('true')
  fireEvent.click(thumbnail!.querySelector('img')!)
  await screen.findByText('Cẩm nang')
  const photo = screen.getByAltText('Hòn Móng Tay · ảnh 1')
  expect(photo.closest('button')).toBeNull()
  fireEvent.click(photo)
  expect(document.querySelector('.blog-photos dialog')).toBeNull()
  expect(document.querySelector('.blog-excerpt strong')).toBeNull()
  expect(screen.queryByText('Cảm nhận theo khía cạnh')).toBeNull()
  expect(screen.getByText('Biển rất trong')).toBeTruthy()
  expect(screen.getByLabelText('4 trên 5 sao')).toBeTruthy()
  expect(screen.queryByLabelText('Thông tin được nhắc đến trong bài viết')).toBeNull()
  expect(document.querySelector('.blog-detail > section + aside')).toBe(screen.getByLabelText('Đánh giá Google Maps'))
  expect(document.querySelectorAll('.blog-excerpt p mark')).toHaveLength(3)
  expect(blog.detail).toHaveBeenCalledWith('g', 'p', '17', expect.anything())
  for (const [color, text] of [['activity', 'Lặn biển'], ['food', 'Gỏi cá'], ['service', 'thuê tàu']]) {
    expect(document.querySelector('.blog-excerpt p mark.' + color)?.textContent).toBe(text)
  }
  fireEvent.click(screen.getByRole('button', { name: 'Lưu Hòn Móng Tay' }))
  expect(screen.getByRole('button', { name: 'Bỏ lưu Hòn Móng Tay' })).toBeTruthy()
  fireEvent.click(screen.getByText('← Quay lại danh sách'))
  await screen.findByText(place.name)
  expect((screen.getByLabelText('Điểm đến') as HTMLInputElement).value).toBe('Phú Quốc')
})

it('opens a similar place and returns to the previous detail with the same filters', async () => {
  const next = { ...place, google_place_id: 'mia-next', name: 'Bãi Sao' }
  vi.mocked(blog.detail).mockImplementation(async id => ({
    place: id === 'g' ? place : next, chunks: [{ ...hit, aliases: [] }], reviews: [],
  }))
  vi.mocked(blog.similar).mockResolvedValueOnce({ items: [{ place: next, primary: 'next' }], total: 1 })
  page()
  await search()
  fireEvent.click(await screen.findByText(place.name))
  const card = await screen.findByText(next.name)
  expect(blog.similar).toHaveBeenCalledWith('g', 'p', '17', 'c', expect.anything())
  expect(card.closest('a')?.getAttribute('href')).toContain('chunk=next')
  fireEvent.click(card)
  await screen.findByRole('heading', { name: next.name })
  expect(blog.detail).toHaveBeenCalledWith('mia-next', 'p', '17', expect.anything())
  await waitFor(() => expect(screen.queryByText('Địa điểm tương tự')).toBeNull())
  fireEvent.click(screen.getByText('← Quay lại địa điểm trước'))
  await screen.findByRole('heading', { name: place.name })
})

it('uses destination IDs from the API and clears filters', async () => {
  page()
  await search()
  await screen.findByText(place.name)
  expect(blog.search).toHaveBeenCalledWith(expect.objectContaining({ destination: '17', limit: 20 }), expect.anything())
  expect(screen.getAllByRole('combobox')).toHaveLength(2)
  for (const kind of ['ATTRACTION', 'FOOD', 'ACTIVITY', 'SERVICE']) {
    fireEvent.change(screen.getByLabelText('Phân loại'), { target: { value: kind } })
    await waitFor(() => expect(blog.search).toHaveBeenLastCalledWith(
      expect.objectContaining({ destination: '17', province: 'p', kind, offset: 0 }), expect.anything(),
    ))
  }
  fireEvent.click(screen.getByText('Xóa bộ lọc'))
  await waitFor(() => expect(blog.search).toHaveBeenLastCalledWith(expect.objectContaining({ limit: 20, province: '', destination: '', kind: '', offset: 0 }), expect.anything()))
})

it('selects a destination by keyboard without requiring Vietnamese diacritics', async () => {
  vi.mocked(blog.options).mockResolvedValue({ destinations: [
    context, { ...context, destination_id: 78, destination_name: 'Đà Lạt', province_id: 'lam-dong' },
  ], types: [] })
  page()
  const input = await screen.findByLabelText('Điểm đến') as HTMLInputElement
  fireEvent.change(input, { target: { value: 'da lat' } })
  expect(screen.queryByRole('option', { name: 'Phú Quốc' })).toBeNull()
  fireEvent.keyDown(input, { key: 'Enter' })
  expect(input.value).toBe('Đà Lạt')
  fireEvent.change(input, { target: { value: 'zzz' } })
  expect(screen.getByText('Không tìm thấy điểm đến')).toBeTruthy()
  fireEvent.keyDown(input, { key: 'Escape' })
  expect(input.value).toBe('Đà Lạt')
})

it('keeps the rating below the name when all thumbnails fail', async () => {
  page()
  await search()
  await screen.findByText(place.name)
  fireEvent.error(document.querySelector('.blog-thumbnail img')!)
  expect(document.querySelector('.blog-thumbnail')).toBeNull()
  expect(document.querySelector('.blog-info h3 + .blog-rating')?.textContent).toBe('★ 4.5')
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

it('sorts by distinct reviews and excludes neutral reviews and mentions', async () => {
  vi.stubGlobal('ResizeObserver', class { observe() {} disconnect() {} })
  try {
    const review = { text: 'Biển đẹp', rating: 5, time_text: null }
    const neutral = { ...review, text: 'Bình thường', sentiment: 'neutral' }
    vi.mocked(blog.detail).mockResolvedValue({ place, chunks: [], reviews: [
      neutral,
      { ...review, aspects: [
        { text: 'Biển đẹp', start: 0, end: 8, aspect: 'service', sentiment: 'neutral' },
        ...Array.from({ length: 4 }, () => ({ text: 'Biển đẹp', start: 0, end: 8, aspect: 'price', sentiment: 'negative' as const })),
        { text: 'Biển đẹp', start: 0, end: 8, aspect: 'ambiance', sentiment: 'positive' },
      ] },
      { ...review, aspects: [
        { text: 'Biển đẹp', start: 0, end: 8, aspect: 'ambiance', sentiment: 'neutral' },
        { text: 'Biển đẹp', start: 0, end: 8, aspect: 'ambiance', sentiment: 'negative' },
      ] },
    ] })
    page()
    await search()
    fireEvent.click(await screen.findByText(place.name))
    await screen.findByText('Cảm nhận theo khía cạnh')
    expect(screen.queryByText('Bình thường')).toBeNull()
    expect(screen.queryByText('Trung lập')).toBeNull()
    expect(screen.queryByText('Số bên phải là lượt đề cập trong các đánh giá.')).toBeNull()
    expect(Array.from(document.querySelectorAll('.aspect-chart .sr-only p'), p => p.textContent)).toEqual([
      'Cảnh quan · 2 đánh giá · 2 lượt đề cập · Tích cực 1, Tiêu cực 1',
      'Giá cả · 1 đánh giá · 4 lượt đề cập · Tích cực 0, Tiêu cực 4',
    ])
  } finally {
    vi.unstubAllGlobals()
  }
})

it('navigates distinct reviews and highlights only the selected sentiment spans after emoji', async () => {
  vi.stubGlobal('ResizeObserver', class { observe() {} disconnect() {} })
  const scroll = vi.fn()
  const original = Element.prototype.scrollIntoView
  Element.prototype.scrollIntoView = scroll
  try {
    const price = { aspect: 'price', sentiment: 'negative' as const, text: 'đắt', start: 2, end: 5 }
    const review = { text: '🙂 đắt, đắt', rating: 2, time_text: null }
    vi.mocked(blog.detail).mockResolvedValue({ place, chunks: [], reviews: [
      { ...review, aspects: [price, { ...price, start: 7, end: 10 }] },
      { ...review, aspects: [{ ...price, sentiment: 'neutral' }] },
      { ...review, aspects: [price] },
    ] })
    page()
    await search()
    fireEvent.click(await screen.findByText(place.name))
    fireEvent.click(await screen.findByRole('button', { name: 'Giá cả · Tiêu cực' }))
    const articles = document.querySelectorAll('.blog-review')
    expect(articles).toHaveLength(2)
    expect(articles[0].querySelectorAll('mark.negative')).toHaveLength(2)
    expect(articles[0].querySelector('mark')?.textContent).toBe('đắt')
    expect(articles[1].querySelectorAll('mark.negative')).toHaveLength(1)
    expect(screen.getByText('1/2')).toBeTruthy()
    fireEvent.click(screen.getByLabelText('Đánh giá tiếp theo'))
    expect(scroll.mock.instances.at(-1)).toBe(articles[1].querySelector('mark'))
    fireEvent.click(screen.getByLabelText('Đánh giá trước'))
    expect(scroll.mock.instances.at(-1)).toBe(articles[0].querySelector('mark'))
    fireEvent.click(screen.getByLabelText('Bỏ tô sáng'))
    expect(document.querySelector('.blog-review mark')).toBeNull()
  } finally {
    Element.prototype.scrollIntoView = original
    vi.unstubAllGlobals()
  }
})

it('shows a food card and its chunks without a marker, Maps review or similar places', async () => {
  const food = { ...place, google_place_id: 'entity-17-food', name: 'Gỏi cá', entity_type: 'FOOD' as const,
    destination_name: 'Phú Quốc', address: null, rating: null }
  vi.mocked(blog.search).mockResolvedValue({ items: [{ place: food, primary: 'c' }], total: 1 })
  vi.mocked(blog.detail).mockResolvedValue({ place: food, reviews: [], chunks: [{ ...hit, aliases: [] }] })
  page()
  await search()
  const card = await screen.findByText('Ăn uống · Phú Quốc')
  expect(card.closest('a')?.querySelector('img')).toBeTruthy()
  expect(screen.queryByText('Mở marker')).toBeNull()
  fireEvent.click(card)
  await screen.findByText('Đoạn gốc')
  expect(screen.queryByLabelText('Đánh giá Google Maps')).toBeNull()
  expect(screen.queryByText('Google Maps ↗')).toBeNull()
  expect(blog.similar).not.toHaveBeenCalled()
})
