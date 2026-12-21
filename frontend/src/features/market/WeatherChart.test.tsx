import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { getWeatherMonthly, getWeatherPoints } from '../../api/weather'
import { WeatherChart } from './WeatherChart'

vi.mock('../../api/weather', async importOriginal => ({
  ...await importOriginal<typeof import('../../api/weather')>(),
  getWeatherMonthly: vi.fn(), getWeatherPoints: vi.fn(),
}))

const point = `sha256:${'a'.repeat(64)}`
beforeEach(() => {
  vi.clearAllMocks()
  vi.stubGlobal('ResizeObserver', class { observe() {} unobserve() {} disconnect() {} })
  vi.mocked(getWeatherPoints).mockResolvedValue({
    source_point_count: 1, gold_snapshot_id: '1696983231608823556',
    items: [{ source_point_sk: point, location_label_raw: 'Fixture point', latitude: 10,
      longitude: 106, first_month: '2025-01-01', last_month: '2026-10-01',
      month_count: 22, years: [2025, 2026] }],
  })
  vi.mocked(getWeatherMonthly).mockResolvedValue({ point_count: 1, items: [{
    period_start: '2026-01-01', temperature_mean_c: 20, rain_sum_mm: 0,
    expected_days: 31, available_days: 31,
  }] })
})
afterEach(() => { cleanup(); vi.unstubAllGlobals() })

function show() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  render(<QueryClientProvider client={client}><WeatherChart /></QueryClientProvider>)
}

it('filters by the selected year without repeating the chart in a monthly table', async () => {
  show()
  await screen.findByRole('img', { name: 'Nhiệt độ và lượng mưa tại Fixture point, năm 2026' })
  expect(screen.queryByText(/Chưa có dữ liệu: T2, T3/)).toBeNull()
  expect(screen.queryByText('Xem số liệu theo tháng')).toBeNull()
  expect(screen.queryByRole('table', { hidden: true })).toBeNull()
  fireEvent.change(screen.getByRole('combobox', { name: 'Năm thời tiết' }), { target: { value: '2025' } })
  await waitFor(() => expect(vi.mocked(getWeatherMonthly).mock.calls.some(
    ([id, year]) => id === point && year === 2025,
  )).toBe(true))
})

it('lets users switch off both metrics without fetching another series', async () => {
  show()
  await screen.findByRole('img', { name: 'Nhiệt độ và lượng mưa tại Fixture point, năm 2026' })
  const calls = vi.mocked(getWeatherMonthly).mock.calls.length
  fireEvent.click(screen.getByRole('button', { name: 'Lượng mưa (mm)' }))
  fireEvent.click(screen.getByRole('button', { name: 'Nhiệt độ (°C)' }))
  expect(screen.getByText('Bật lượng mưa hoặc nhiệt độ để xem biểu đồ.')).toBeTruthy()
  expect(vi.mocked(getWeatherMonthly).mock.calls.length).toBe(calls)
})

it('shows a retry action when the verified release cannot be queried', async () => {
  vi.mocked(getWeatherPoints).mockRejectedValueOnce(new Error('offline'))
  show()
  await screen.findByRole('alert')
  fireEvent.click(screen.getByRole('button', { name: 'Thử lại thời tiết' }))
  await screen.findByRole('combobox', { name: 'Địa điểm thời tiết' })
})
