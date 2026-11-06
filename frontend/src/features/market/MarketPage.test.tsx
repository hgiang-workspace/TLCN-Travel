import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { render, screen } from '@testing-library/react'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import { getTripAdvisorAspects, getTripAdvisorOverview } from '../../api/tripadvisor'
import { MarketPage } from './MarketPage'

vi.mock('recharts', () => ({ ResponsiveContainer: ({ children }: { children: unknown }) => children, BarChart: ({ children }: { children: unknown }) => children, CartesianGrid: () => null, XAxis: () => null, YAxis: () => null, Tooltip: () => null, Bar: () => null }))
vi.mock('../../api/tripadvisor', () => ({ getTripAdvisorAspects: vi.fn(), getTripAdvisorOverview: vi.fn() }))

const overview = { total_places: 4001, places_with_eligible_reviews: 2532, total_eligible_review_occurrences: 17495, positive_review_count: 134, neutral_review_count: 16060, negative_review_count: 1301, positive_review_share: 134 / 17495, neutral_review_share: 16060 / 17495, negative_review_share: 1301 / 17495, places_with_source_rating: 3871, average_source_rating: 4.615138 }
const aspects = [{ aspect_code: 'service', aspect_review_count: 6008, positive_review_count: 5140, neutral_review_count: 266, negative_review_count: 602, total_mention_count: 9192, positive_review_share: 5140 / 6008, negative_review_share: 602 / 6008 }]

function renderPage() { const client = new QueryClient({ defaultOptions: { queries: { retry: false } } }); return render(<QueryClientProvider client={client}><MarketPage /></QueryClientProvider>) }

describe('MarketPage', () => {
  beforeEach(() => { vi.mocked(getTripAdvisorOverview).mockResolvedValue(overview); vi.mocked(getTripAdvisorAspects).mockResolvedValue(aspects) })
  it('renders real sentiment and aspect metrics without fake trends', async () => {
    renderPage()
    expect(await screen.findByText('17.495')).toBeTruthy()
    expect(screen.getAllByText('134').length).toBeGreaterThan(0)
    expect(screen.getByText('6.008')).toBeTruthy()
    expect(screen.queryByText('Xu hướng cảm xúc')).toBeNull()
  })
  it('keeps unsupported domain and geography behavior explicit', async () => {
    renderPage()
    expect(await screen.findByText(/đang chờ taxonomy domain/)).toBeTruthy()
    expect((screen.getByLabelText('Lĩnh vực') as HTMLSelectElement).disabled).toBe(true)
  })
})
