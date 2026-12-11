import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, expect, it, vi } from 'vitest'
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
    }] }) }
    if (url.pathname.endsWith('/analytics/events')) return { ok: true, json: async () => ({ items: [event] }) }
    return { ok: true, json: async () => ({
      items: months.map(month => ({ month, period_start: `${month}-01`,
        interest_score: month === '2025-05' ? 0 : null,
        events: month === '2025-05' ? [event] : [],
      })), events: [event], event_count: 1,
    }) }
  }))
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  render(<QueryClientProvider client={client}><GoogleTrendsChart withEvents /></QueryClientProvider>)
  await screen.findByText('1 sự kiện tại Fixture')
  await screen.findByText(/7 tháng · 2025-02/)
  expect(calls).toContain('/api/v1/analytics/search-monthly')
  expect(calls).not.toContain('/api/v1/events')
  expect(calls).not.toContain('/api/v1/trends/monthly')
  const count = calls.length
  fireEvent.click(screen.getByRole('button', { name: 'Ẩn tất cả' }))
  expect(await screen.findByText('0 sự kiện giao với khoảng biểu đồ tại Fixture.')).toBeTruthy()
  expect(calls).toHaveLength(count)
})
