import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import type { ReactNode } from 'react'
import { WeatherTrendsChart } from './WeatherTrendsChart'
import { WeatherEventsChart } from './WeatherEventsChart'

const point = `sha256:${'a'.repeat(64)}`
let pointLabel = 'Fixture A'
const requests: string[] = []

beforeEach(() => {
  pointLabel = 'Fixture A'
  requests.length = 0
  vi.stubGlobal('ResizeObserver', class { observe() {} unobserve() {} disconnect() {} })
  vi.stubGlobal('fetch', vi.fn(async (input: string) => {
    const url = new URL(input, 'http://localhost')
    requests.push(url.pathname)
    let items: unknown[] = []
    if (url.pathname.endsWith('/weather/points')) items = [{
      source_point_sk: point, location_label_raw: pointLabel, years: [2025],
      first_month: '2025-05-01', last_month: '2025-06-01', month_count: 2, latitude: 10, longitude: 106,
    }]
    if (url.pathname.endsWith('/trends/series')) items = [
      { normalization_group: 'a'.repeat(64), geo_id: 'a', geo_name: 'Fixture A', keyword: 'Fixture A tourism' },
      { normalization_group: 'b'.repeat(64), geo_id: 'b', geo_name: 'Fixture B', keyword: 'Fixture B tourism' },
    ]
    if (url.pathname.endsWith('/trends/monthly')) items = [
      { period_start: '2025-05-01', interest_score: 0 }, { period_start: '2025-06-01', interest_score: 80 },
    ]
    if (url.pathname.endsWith('/weather/monthly')) items = [
      { period_start: '2025-05-01', temperature_mean_c: 25, rain_sum_mm: 0, expected_days: 31, available_days: 31 },
      { period_start: '2025-06-01', temperature_mean_c: 26, rain_sum_mm: 100, expected_days: 30, available_days: 30 },
    ]
    if (url.pathname.endsWith('/events')) items = [
      { event_sk: 'e1', geo_id: 'a', event_name: 'Event One', start_date: '2025-05-03', end_date: '2025-05-06', source_url: 'https://example.com/1' },
      { event_sk: 'e2', geo_id: 'a', event_name: 'Event Two', start_date: '2025-05-04', end_date: '2025-06-06', source_url: 'https://example.com/2' },
    ]
    return { ok: true, json: async () => ({ items }) }
  }))
})
afterEach(() => { cleanup(); vi.unstubAllGlobals() })

function show(view: ReactNode) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  render(<QueryClientProvider client={client}>{view}</QueryClientProvider>)
}

it('pairs the two sources and changes metric without requesting data again', async () => {
  show(<WeatherTrendsChart />)
  await screen.findByText('2 tháng có cả hai nguồn')
  const calls = requests.length
  fireEvent.click(screen.getByRole('button', { name: 'Nhiệt độ (°C)' }))
  expect(screen.getByRole('img', { name: 'Đối chiếu nhiệt độ và tìm kiếm theo tháng' })).toBeTruthy()
  expect(requests).toHaveLength(calls)
})

it('requires explicit weather-point selection rather than an unrelated fallback', async () => {
  pointLabel = 'Another source label'
  show(<WeatherTrendsChart />)
  await screen.findByText('Chọn điểm thời tiết để đối chiếu với địa danh tìm kiếm đã chọn.')
  expect(requests).not.toContain('/api/v1/weather/monthly')
  fireEvent.change(screen.getByRole('combobox', { name: 'Điểm thời tiết dùng đối chiếu tìm kiếm' }), { target: { value: point } })
  await screen.findByText('2 tháng có cả hai nguồn')
})

it('only lists event geographies and supports independent overlapping-event toggles', async () => {
  show(<WeatherEventsChart />)
  await screen.findByText('2/2 sự kiện đang bật')
  const select = screen.getByRole('combobox', { name: 'Địa danh sự kiện' })
  expect(within(select).getAllByRole('option')).toHaveLength(1)
  expect(within(select).queryByText(/Fixture B/)).toBeNull()
  const calls = requests.length
  fireEvent.click(screen.getByRole('button', { name: /Event One ·/ }))
  await waitFor(() => expect(screen.getByText('1/2 sự kiện đang bật')).toBeTruthy())
  expect(screen.getByRole('button', { name: /Event Two ·/ }).getAttribute('aria-pressed')).toBe('true')
  expect(requests).toHaveLength(calls)
})
