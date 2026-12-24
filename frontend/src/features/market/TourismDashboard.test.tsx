import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, expect, it, vi } from 'vitest'
import { TourismDashboard } from './TourismDashboard'

afterEach(() => { cleanup(); vi.unstubAllGlobals() })

it('filters both charts and retains the prior year for YoY only', async () => {
  vi.stubGlobal('ResizeObserver', class { observe() {} unobserve() {} disconnect() {} })
  const client = new QueryClient({ defaultOptions: { queries: { staleTime: Infinity } } })
  const group = 'a'.repeat(64)
  const rows = Array.from({ length: 13 }, (_, i) => ({
    period_start: new Date(Date.UTC(2024, i, 1)).toISOString().slice(0, 10),
    interest_score: i + 12, expected_days: 30, available_days: 30, temperature_mean_c: i, rain_sum_mm: 20 - i,
  }))
  client.setQueryData(['google-trends-series'], { items: [{ normalization_group: group, geo_name: 'Fixture', keyword: 'A' }] })
  client.setQueryData(['weather-source-points'], { items: [{ location_label_raw: 'Fixture', source_point_sk: 'p' }] })
  client.setQueryData(['google-trends-monthly', group], { items: rows })
  client.setQueryData(['trend-weather-series', 'p'], { items: rows })
  render(<QueryClientProvider client={client}><TourismDashboard /></QueryClientProvider>)
  expect(screen.getAllByRole('article')).toHaveLength(2)
  expect(screen.getByText('Tổng lượng mưa (mm)')).toBeTruthy()
  expect(document.querySelector('details')).toBeNull()
  expect(screen.queryByText(/ngân sách quảng bá/)).toBeNull()
  expect(screen.getByRole('table', { name: /Tổng lượng mưa/ }).querySelectorAll('tbody td')).toHaveLength(24)
  fireEvent.click(screen.getByRole('button', { name: 'Nhiệt độ' }))
  expect(screen.getByText('Nhiệt độ trung bình (°C)')).toBeTruthy()
  fireEvent.change(screen.getByLabelText(/Thời gian/), { target: { value: '2025' } })
  expect(screen.getByText('Tăng 100%')).toBeTruthy()
  expect(screen.getByText(/Cần đủ 12 tháng/)).toBeTruthy()
  const cells = screen.getByRole('table', { name: /Nhiệt độ trung bình/ }).querySelectorAll('tbody td')
  expect(cells).toHaveLength(12)
  expect(cells[0].textContent).toBe('12')
  expect(cells[1].textContent).toBe('—')
})
