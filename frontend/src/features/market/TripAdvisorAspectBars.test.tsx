import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { getGeographies, getTripAdvisorAspects } from '../../api/tripadvisor'
import { TripAdvisorAspectBars } from './TripAdvisorAspectBars'

vi.mock('../../api/tripadvisor', () => ({ getGeographies: vi.fn(), getTripAdvisorAspects: vi.fn() }))

function counts(service = 40) {
  return ['ambiance', 'service', 'location', 'speed', 'food', 'price', 'cleanliness'].map(code => ({
    aspect_code: code, aspect_review_count: code === 'service' ? service : 20,
    positive_review_count: 0, neutral_review_count: 0, negative_review_count: 0,
    total_mention_count: 999, positive_review_share: null, negative_review_share: null,
  }))
}
beforeEach(() => {
  vi.clearAllMocks()
  vi.mocked(getGeographies).mockResolvedValue({ items: [
    { geo_id: 'hue', geo_name: 'Huế', geo_kind: 'travel', place_count: 2 },
    { geo_id: 'hanoi', geo_name: 'Hà Nội', geo_kind: 'travel', place_count: 1 },
  ] })
  vi.mocked(getTripAdvisorAspects).mockResolvedValue(counts())
})
afterEach(cleanup)

function show() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  render(<QueryClientProvider client={client}><TripAdvisorAspectBars /></QueryClientProvider>)
}

it('shows all seven review counts for All, not mention counts or percentages', async () => {
  show()
  await screen.findByRole('listitem', { name: 'Dịch vụ: 40 review' })
  expect((screen.getByRole('combobox', { name: 'Địa phương' }) as HTMLSelectElement).value).toBe('')
  expect(getTripAdvisorAspects).toHaveBeenCalledWith({})
  expect(screen.getAllByRole('listitem')).toHaveLength(7)
  expect(screen.getAllByRole('listitem')[0].getAttribute('aria-label')).toBe('Dịch vụ: 40 review')
  expect(screen.queryByText('999')).toBeNull()
  expect(screen.queryByRole('group', { name: 'Chọn khía cạnh để so sánh' })).toBeNull()
})

it('filters one geography, then restores the server-side All aggregate', async () => {
  vi.mocked(getTripAdvisorAspects).mockImplementation(async filters => counts(filters?.geo_id?.[0] === 'hue' ? 8 : 40))
  show()
  await screen.findByRole('option', { name: 'Huế' })
  await screen.findByRole('listitem', { name: 'Dịch vụ: 40 review' })
  fireEvent.change(screen.getByRole('combobox', { name: 'Địa phương' }), { target: { value: 'hue' } })
  await screen.findByRole('listitem', { name: 'Dịch vụ: 8 review' })
  expect(getTripAdvisorAspects).toHaveBeenCalledWith({ geo_id: ['hue'] })
  expect(screen.getByRole('figure', { name: 'Số review theo khía cạnh tại Huế' })).toBeTruthy()
  fireEvent.change(screen.getByRole('combobox', { name: 'Địa phương' }), { target: { value: '' } })
  await screen.findByRole('figure', { name: 'Số review theo khía cạnh tại Tất cả' })
  await screen.findByRole('listitem', { name: 'Dịch vụ: 40 review' })
})

it('distinguishes explicit zero from an absent aspect', async () => {
  vi.mocked(getTripAdvisorAspects).mockResolvedValue(counts(0).filter(row => row.aspect_code === 'service'))
  show()
  await screen.findByRole('listitem', { name: 'Dịch vụ: 0 review' })
  expect(screen.getByRole('listitem', { name: 'Giá: Chưa có dữ liệu' }).textContent).toContain('—')
})

it.each([-1, 2.5])('does not draw an invalid review count: %s', async value => {
  vi.mocked(getTripAdvisorAspects).mockResolvedValue(counts(value))
  show()
  await screen.findByRole('listitem', { name: 'Dịch vụ: Cần kiểm tra số liệu' })
  expect(screen.getByRole('alert').textContent).toContain('chưa vẽ thanh')
})

it('rejects duplicate aspect rows rather than adding them', async () => {
  const duplicate = counts().find(row => row.aspect_code === 'service')!
  vi.mocked(getTripAdvisorAspects).mockResolvedValue([...counts(), duplicate])
  show()
  await screen.findByRole('listitem', { name: 'Dịch vụ: Cần kiểm tra số liệu' })
})

it('shows an empty state instead of seven fabricated zeros', async () => {
  vi.mocked(getTripAdvisorAspects).mockResolvedValue([])
  show()
  await screen.findByText('Chưa có dữ liệu khía cạnh cho lựa chọn này.')
  expect(screen.queryByRole('figure')).toBeNull()
})

it('offers retry when aspect counts cannot be loaded', async () => {
  vi.mocked(getTripAdvisorAspects).mockRejectedValueOnce(new Error('offline'))
  show()
  await screen.findByRole('button', { name: 'Thử lại số review' })
  fireEvent.click(screen.getByRole('button', { name: 'Thử lại số review' }))
  await screen.findByRole('listitem', { name: 'Dịch vụ: 40 review' })
})

it('keeps the All counts usable when only the geography list fails', async () => {
  vi.mocked(getGeographies).mockRejectedValueOnce(new Error('offline'))
  show()
  await screen.findByRole('listitem', { name: 'Dịch vụ: 40 review' })
  await waitFor(() => expect(screen.getByRole('button', { name: 'Thử lại địa phương' })).toBeTruthy())
  expect(getTripAdvisorAspects).toHaveBeenCalledWith({})
})
