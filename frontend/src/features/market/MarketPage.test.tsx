import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, expect, it, vi } from 'vitest'
import { MarketPage } from './MarketPage'

vi.mock('./TikTokVideoCharts', () => ({ TikTokVideoCharts: () => <div>Video charts</div> }))
vi.mock('./TikTokDashboard', () => ({ TikTokDashboard: () => <div>TikTok dashboard</div> }))
vi.mock('./FoodyProvinceMap', () => ({ FoodyProvinceMap: () => <div>Foody map</div> }))
vi.mock('./TransportComparison', () => ({ TransportComparison: () => <div>Transport charts</div> }))
vi.mock('./TourismDashboard', () => ({ TourismDashboard: () => <div>Trend indicators</div> }))
vi.mock('./GoogleTrendChart', () => ({ GoogleTrendsChart: () => <div>Google Trends</div> }))
vi.mock('./WeatherEventsChart', () => ({ WeatherEventsChart: () => <div>Weather event comparison</div> }))
vi.mock('./CommentWordCloud', () => ({ CommentWordCloud: () => <div>Grouped word cloud</div> }))
vi.mock('./TripAdvisorAspectBars', () => ({ TripAdvisorAspectBars: () => <article aria-label="Số review theo khía cạnh">Aspect count chart</article> }))

afterEach(cleanup)
function show() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  render(<QueryClientProvider client={client}><MarketPage /></QueryClientProvider>)
}

it('opens tourism trends by default with the simplified title', () => {
  show()
  expect(screen.getByRole('heading', { name: 'Phân tích du lịch' })).toBeTruthy()
  expect(screen.getByRole('tab', { name: 'Xu hướng du lịch' }).getAttribute('aria-selected')).toBe('true')
  expect(screen.queryByText('Google Trends')).toBeNull()
  expect(screen.getByText('Trend indicators')).toBeTruthy()
  expect(screen.queryByText('Aspect count chart')).toBeNull()
})

it('keeps one aspect count chart with Foody and transport in the service tab', () => {
  show()
  fireEvent.click(screen.getByRole('tab', { name: 'Dịch vụ & di chuyển' }))
  expect(screen.getAllByRole('article', { name: 'Số review theo khía cạnh' })).toHaveLength(1)
  expect(screen.getByText('Foody map')).toBeTruthy()
  expect(screen.getByText('Transport charts')).toBeTruthy()
  expect(screen.queryByRole('article', { name: 'So sánh khía cạnh review theo địa phương' })).toBeNull()
})

it('keeps weather events and the collected social charts in their tab', () => {
  show()
  fireEvent.click(screen.getByRole('tab', { name: 'Sự kiện & mạng xã hội' }))
  expect(screen.queryByText('Weather event comparison')).toBeNull()
  expect(screen.getByText('TikTok dashboard')).toBeTruthy()
  expect(screen.queryByText('Video charts')).toBeNull()
  expect(screen.queryByText('Grouped word cloud')).toBeNull()
  expect(screen.getByText('Google Trends')).toBeTruthy()
  expect(screen.queryByText('Trend indicators')).toBeNull()
  expect(screen.queryByText('Aspect count chart')).toBeNull()
})
