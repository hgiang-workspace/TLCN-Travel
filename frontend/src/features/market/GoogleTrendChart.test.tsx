import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, expect, it, vi } from 'vitest'
import { TrendsSeasonalityHeatmap } from './TrendsSeasonalityHeatmap'
import { GoogleTrendsChart } from './GoogleTrendChart'

afterEach(() => { cleanup(); vi.unstubAllGlobals() })

it('uses the backend calendar and event lists, with local legend toggles only', async () => {
  const group = 'a'.repeat(64)
  const event = {
    event_sk: 'fixture1', event_occurrence_sk: 'occ1', geo_id: 'fixture',
    event_name: 'Fixture festival', start_date: '2025-05-01', end_date: '2025-05-03',
    source_url: 'https://example.com', date_precision: 'unverified',
  }
  const months = ['2025-02', '2025-03', '2025-04', '2025-05', '2025-06', '2025-07', '2025-08']
  const calls: string[] = []
  vi.stubGlobal('ResizeObserver', class { observe() {} unobserve() {} disconnect() {} })
  vi.stubGlobal('fetch', vi.fn(async (input: string) => {
    const url = new URL(input)
    calls.push(url.pathname)
    if (url.pathname.endsWith('/trends/series')) return { ok: true, json: async () => ({ items: [{
      normalization_group: group, geo_id: 'fixture', geo_name: 'Fixture',
      keyword: 'Fixture tourism', request_start: '2020-01-01', request_end: '2026-11-01',
    }, { geo_id: 'second', geo_name: 'Bình Định', keyword: 'du lịch Bình Định', normalization_group: 'b'.repeat(64) }] }) }
    if (url.pathname.endsWith('/weather/points')) return { ok: true, json: async () => ({ items: [{ location_label_raw: 'Bình Định', source_point_sk: 'station2' }, { location_label_raw: 'Fixture', source_point_sk: 'station1' }] }) }
    const second = url.searchParams.get('normalization_group') === 'b'.repeat(64)
    if (url.pathname.endsWith('/search-monthly')) expect(url.searchParams.get('source_point_sk')).toBe(second ? 'station2' : 'station1')
    if (url.pathname.endsWith('/analytics/events')) return { ok: true, json: async () => ({ items: [event, { ...event, geo_id: 'second' }] }) }
    return { ok: true, json: async () => ({
      items: months.map(month => ({ month, period_start: `${month}-01`,
        rain_sum_mm: month === '2025-05' ? (second ? 23 : 0) : null,
        interest_score: month === '2025-05' ? 0 : null,
        events: month === '2025-05' ? [event] : [],
      })), events: [event], event_count: 1,
    }) }
  }))
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  render(<QueryClientProvider client={client}><GoogleTrendsChart withEvents /></QueryClientProvider>)
  await screen.findByText('2025-05 · 0 mm')
  expect(screen.queryByText(/Đã loại tháng đang mở/)).toBeNull()
  expect(screen.queryByText(/7 tháng · 2025-02/)).toBeNull()
  expect(screen.getByText('2025-05 · 0 mm')).toBeTruthy()
  expect(screen.getByText('2025-05 · 0/100')).toBeTruthy()
  expect(calls).toContain('/api/v1/analytics/search-monthly')
  expect(calls).not.toContain('/api/v1/events')
  expect(calls).not.toContain('/api/v1/trends/monthly')
  const count = calls.length
  fireEvent.click(screen.getByRole('button', { name: 'Ẩn tất cả' }))
  expect(screen.queryByText(/sự kiện giao với khoảng biểu đồ/)).toBeNull()
  expect(screen.queryByText('Xem tên và thời gian sự kiện')).toBeNull()
  expect(calls).toHaveLength(count)
  expect(screen.queryByRole('combobox', { name: /Điểm đo mưa/ })).toBeNull()
  fireEvent.change(screen.getByRole('combobox', { name: 'Địa danh' }), { target: { value: 'b'.repeat(64) } })
  await screen.findByText('2025-05 · 23 mm')
  expect(screen.queryByText('2025-05 · 0 mm')).toBeNull()
})

it('shares one monthly request on first load with the heatmap', async () => {
  const calls: string[] = []
  vi.stubGlobal('ResizeObserver', class { observe() {} unobserve() {} disconnect() {} })
  vi.stubGlobal('fetch', vi.fn(async (input: string) => {
    const url = new URL(input)
    calls.push(url.pathname)
    const items = url.pathname.endsWith('/series')
      ? [{ normalization_group: 'a', geo_name: 'An Giang', keyword: 'du lịch An Giang',
          request_start: '2020-01-01', request_end: '2020-12-31' }]
      : [{ period_start: '2020-01-01', interest_score: 89 }]
    return { ok: true, json: async () => ({ items }) }
  }))
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  render(<QueryClientProvider client={client}>
    <GoogleTrendsChart />
    <TrendsSeasonalityHeatmap normalizationGroup="" onSeriesChange={vi.fn()} />
  </QueryClientProvider>)
  await screen.findByRole('img', { name: /du lịch An Giang/ })
  await screen.findByText('89')
  expect(calls).toEqual(['/api/v1/trends/series', '/api/v1/trends/monthly'])
})