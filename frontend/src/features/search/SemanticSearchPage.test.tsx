import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { MemoryRouter } from 'react-router'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import { getSemanticStatus, semanticSearch } from '../../api/semantic'
import type { SemanticResponse } from '../../types/semantic'
import { SemanticSearchPage } from './SemanticSearchPage'

vi.mock('../../api/semantic', () => ({ getSemanticStatus: vi.fn(), semanticSearch: vi.fn() }))

const hit = { point_id: 'fixture-point', place_name: 'Fixture TripAdvisor Entity', source_url: 'https://www.tripadvisor.com.vn/Attraction_Review-fixture.html', review_text: 'Full unit test review text', score: 0.7, review_id: 'fixture-review', place_id: 'fixture-place', review_sentiment_id: 'fixture-prediction', aspect_sentiment_id: null, aspect_code: null, source_id: 'tripadvisor', source_record_sk: 'fixture-record', sentiment: 'positive', confidence: 0.9, chunk_text: 'Unit test review excerpt', chunk_text_hash: 'fixture-hash', chunk_index: 0, chunk_count: 1, text_basis: 'review' as const }
const response: SemanticResponse = { active_generation: 'fixture-generation', silver_build_id: 'fixture-build', silver_snapshots: {}, model_id: 'fixture-model', model_revision: 'fixture-revision', model_fingerprint: 'fixture-fingerprint', config_fingerprint: 'fixture-config', declared_revision_verified: false, text_basis: 'review', mode: 'both', top_k: 10, reviews: [hit], aspects: [{ ...hit, point_id: 'fixture-aspect-point', aspect_code: 'service', aspect_sentiment_id: 'fixture-aspect-prediction' }], latency_ms: { total: 15 } }

function renderPage() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  render(<QueryClientProvider client={client}><MemoryRouter><SemanticSearchPage /></MemoryRouter></QueryClientProvider>)
}
async function submit() {
  fireEvent.change(screen.getByLabelText('Câu tìm kiếm'), { target: { value: 'clean hotel' } })
  const button = screen.getByRole('button', { name: 'Tìm kiếm' })
  await waitFor(() => expect((button as HTMLButtonElement).disabled).toBe(false))
  fireEvent.click(button)
}

describe('SemanticSearchPage entity results', () => {
  beforeEach(() => {
    vi.mocked(getSemanticStatus).mockResolvedValue({ ready: true, reason: null, model_compatible: true, active_generation: 'fixture-generation', model_id: 'fixture-model', model_fingerprint: 'fixture-fingerprint', verified_point_counts: {} })
    vi.mocked(semanticSearch).mockResolvedValue(response)
  })
  it('renders real entity fields, original source link, full review and inference', async () => {
    renderPage()
    fireEvent.change(screen.getByLabelText('Chế độ'), { target: { value: 'both' } })
    fireEvent.change(screen.getByLabelText('Số kết quả'), { target: { value: '5' } })
    await submit()
    const reviews = await screen.findByRole('region', { name: 'Đánh giá results' })
    expect(within(reviews).getByRole('heading', { name: 'Fixture TripAdvisor Entity' })).toBeTruthy()
    expect(within(reviews).getByText('Full unit test review text')).toBeTruthy()
    expect(within(reviews).getByRole('link', { name: /Xem trên TripAdvisor/ }).getAttribute('href')).toBe(hit.source_url)
    expect(screen.getByRole('heading', { name: 'Tìm kiếm ngữ nghĩa' })).toBeTruthy()
    expect(screen.queryByRole('link', { name: /Chi tiết địa điểm/ })).toBeNull()
    expect(within(reviews).getByText(/Cảm xúc: Tích cực/)).toBeTruthy()
    expect(await screen.findByText(/Dịch vụ: Tích cực/)).toBeTruthy()
    expect(vi.mocked(semanticSearch).mock.calls[0][0]).toEqual({ q: 'clean hotel', mode: 'both', top_k: 5 })
    expect(screen.queryByLabelText('Search status')).toBeNull()
    expect(screen.queryByText(/fixture-generation|fixture-model|Chunk hash|Prediction ID|text_basis=/)).toBeNull()
  })
  it('groups repeated chunks by entity and review without repeating inference', async () => {
    vi.mocked(semanticSearch).mockResolvedValue({ ...response, mode: 'reviews', aspects: [], reviews: [{ ...hit, chunk_count: 2 }, { ...hit, point_id: 'second-chunk', chunk_index: 1, chunk_count: 2 }] })
    renderPage(); await submit()
    expect(await screen.findByText('Đánh giá · 1 địa điểm')).toBeTruthy()
    expect(screen.getAllByText('Full unit test review text')).toHaveLength(1)
    expect(screen.getAllByText(/Cảm xúc: Tích cực/)).toHaveLength(1)
  })
  it('keeps aspect mode separately grouped', async () => {
    vi.mocked(semanticSearch).mockResolvedValue({ ...response, mode: 'aspects', reviews: [] })
    renderPage()
    fireEvent.change(screen.getByLabelText('Chế độ'), { target: { value: 'aspects' } })
    await submit()
    expect(await screen.findByRole('region', { name: 'Khía cạnh results' })).toBeTruthy()
    expect(screen.queryByRole('region', { name: 'Đánh giá results' })).toBeNull()
  })
  it('renders loading without fabricated results', async () => {
    vi.mocked(semanticSearch).mockReturnValue(new Promise(() => {}))
    renderPage(); await submit()
    expect(await screen.findByText('Đang tải dữ liệu…')).toBeTruthy()
    expect(screen.queryByText('Full unit test review text')).toBeNull()
  })
  it('renders empty and API errors', async () => {
    vi.mocked(semanticSearch).mockResolvedValue({ ...response, mode: 'reviews', reviews: [], aspects: [] })
    renderPage(); await submit()
    expect(await screen.findByText('Không có dữ liệu')).toBeTruthy()
    vi.mocked(semanticSearch).mockRejectedValue(new Error('network unavailable'))
    fireEvent.change(screen.getByLabelText('Câu tìm kiếm'), { target: { value: 'another query' } })
    fireEvent.click(screen.getByRole('button', { name: 'Tìm kiếm' }))
    expect(await screen.findByText('Không thể tải dữ liệu')).toBeTruthy()
  })
  it('does not submit when unavailable or expose internal model status', async () => {
    vi.mocked(semanticSearch).mockClear()
    vi.mocked(getSemanticStatus).mockResolvedValue({ ready: false, reason: 'semantic_unavailable', model_compatible: false, active_generation: null, model_id: null, model_fingerprint: null, verified_point_counts: null })
    renderPage()
    expect(await screen.findByText('Không thể tải dữ liệu')).toBeTruthy()
    expect((screen.getByRole('button', { name: 'Tìm kiếm' }) as HTMLButtonElement).disabled).toBe(true)
    expect(screen.queryByLabelText('Search status')).toBeNull()
    expect(semanticSearch).not.toHaveBeenCalled()
  })
})
