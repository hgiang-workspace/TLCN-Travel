import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { render, screen } from '@testing-library/react'
import { MemoryRouter } from 'react-router'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import { getTripAdvisorAspects, getTripAdvisorOverview } from '../../api/tripadvisor'
import { OverviewPage } from './OverviewPage'

vi.mock('../../api/tripadvisor', () => ({ getTripAdvisorAspects: vi.fn(), getTripAdvisorOverview: vi.fn() }))

const overview = { total_places: 4001, places_with_eligible_reviews: 2532, total_eligible_review_occurrences: 17495, positive_review_count: 134, neutral_review_count: 16060, negative_review_count: 1301, positive_review_share: 134 / 17495, neutral_review_share: 16060 / 17495, negative_review_share: 1301 / 17495, places_with_source_rating: 3871, average_source_rating: 4.615138 }
const aspects = [{ aspect_code: 'service', aspect_review_count: 6008, positive_review_count: 5140, neutral_review_count: 266, negative_review_count: 602, total_mention_count: 9192, positive_review_share: 5140 / 6008, negative_review_share: 602 / 6008 }]

function renderPage() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  return render(<QueryClientProvider client={client}><MemoryRouter><OverviewPage /></MemoryRouter></QueryClientProvider>)
}

describe('OverviewPage', () => {
  beforeEach(() => { vi.mocked(getTripAdvisorOverview).mockResolvedValue(overview); vi.mocked(getTripAdvisorAspects).mockResolvedValue(aspects) })
  it('renders verified TripAdvisor KPIs and aspect semantics', async () => {
    renderPage()
    expect(await screen.findByText('4.001')).toBeTruthy()
    expect(screen.getByText('17.495')).toBeTruthy()
    expect(screen.getByText(/service: 6.008 review · 9.192 mention/)).toBeTruthy()
    expect(screen.getByText(/Không đại diện cho toàn bộ thị trường/)).toBeTruthy()
  })
  it('shows the existing loading state while requests are pending', () => {
    vi.mocked(getTripAdvisorOverview).mockReturnValue(new Promise(() => undefined))
    vi.mocked(getTripAdvisorAspects).mockReturnValue(new Promise(() => undefined))
    renderPage()
    expect(screen.getByText('Đang tải dữ liệu…')).toBeTruthy()
  })
})
