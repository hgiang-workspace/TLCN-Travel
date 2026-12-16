import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { getSemanticStatus, semanticSearch } from '../../api/semantic'
import { PageIntro, PanelTitle, StateView } from '../../shared/components/UI'
import type { SearchMode, SemanticHit, SemanticQuery } from '../../types/semantic'
import { WeatherWidget } from './WeatherWidget'
import { Bookmark } from 'lucide-react'
import { isMockMode, semanticPlace } from '../../services/travelService'
import { toggleSaved, useTravelState } from '../../state/travelStore'
import { MockSemanticSearchPage } from '../travel/MockSemanticSearchPage'

export function SemanticSearchPage() {
  return isMockMode() ? <MockSemanticSearchPage /> : <LiveSemanticSearchPage />
}

function LiveSemanticSearchPage() {
  const [query, setQuery] = useState('')
  const [mode, setMode] = useState<SearchMode>('reviews')
  const [topK, setTopK] = useState(10)
  const [submitted, setSubmitted] = useState<SemanticQuery | null>(null)
  const status = useQuery({ queryKey: ['semantic-status'], queryFn: ({ signal }) => getSemanticStatus(signal), retry: false, refetchInterval: 30_000 })
  const search = useQuery({
    queryKey: ['semantic-entity-results', submitted, status.data?.active_generation],
    queryFn: ({ signal }) => semanticSearch(submitted!, signal),
    enabled: submitted !== null && status.data?.ready === true,
    retry: false,
  })
  const available = status.data?.ready === true && status.data.model_compatible
  return <div>
    <PageIntro title="Tìm kiếm ngữ nghĩa" subtitle="Tìm địa điểm qua nội dung đánh giá." />
    <form className="panel mt-4 flex flex-wrap items-end gap-4 p-5" onSubmit={(event) => { event.preventDefault(); if (query.trim()) setSubmitted({ q: query.trim(), mode, top_k: topK }) }}>
      <label className="min-w-48 flex-1 text-xs">Câu tìm kiếm (Việt / Anh)
        <input aria-label="Câu tìm kiếm" required value={query} onChange={(event) => setQuery(event.target.value)} placeholder="Khách sạn sạch sẽ gần biển…" className="mt-2 w-full rounded-lg border border-line p-3 text-sm" />
      </label>
      <label className="text-xs">Chế độ
        <select aria-label="Chế độ" className="mt-2 block rounded-lg border border-line p-3" value={mode} onChange={(event) => setMode(event.target.value as SearchMode)}>
          <option value="reviews">Đánh giá</option><option value="aspects">Khía cạnh</option><option value="both">Cả hai</option>
        </select>
      </label>
      <label className="text-xs">Số kết quả
        <select aria-label="Số kết quả" className="mt-2 block rounded-lg border border-line p-3" value={topK} onChange={(event) => setTopK(Number(event.target.value))}>
          {[5, 10, 20].map((value) => <option key={value} value={value}>{value}</option>)}
        </select>
      </label>
      <button disabled={!available || !query.trim() || search.isFetching} className="rounded-lg bg-brand px-5 py-3 text-sm text-white disabled:opacity-50">Tìm kiếm</button>
    </form>
    <div className="mt-5" aria-live="polite">
      {status.isPending && <StateView state="loading" />}
      {submitted && available && search.isFetching && <StateView state="loading" />}
      {submitted && search.isError && <StateView state="error" onRetry={() => void search.refetch()} />}
      {!status.isPending && !available && <StateView state="error" onRetry={() => void status.refetch()} />}
      {submitted && available && search.data && !search.isFetching && !search.isError && <>
        <div className="grid gap-5 lg:grid-cols-2">
          {search.data.mode !== 'aspects' && <ResultGroup title="Đánh giá" items={search.data.reviews} />}
          {search.data.mode !== 'reviews' && <ResultGroup title="Khía cạnh" items={search.data.aspects} />}
        </div>
      </>}
    </div>
    <WeatherWidget />
  </div>
}

function ResultGroup({ title, items }: { title: string; items: SemanticHit[] }) {
  const { saved } = useTravelState('production')
  const entities = new Map<string, { place: SemanticHit; reviews: Map<string, SemanticHit[]> }>()
  for (const hit of items) {
    if (!entities.has(hit.place_id)) entities.set(hit.place_id, { place: hit, reviews: new Map() })
    const reviews = entities.get(hit.place_id)!.reviews
    const predictions = reviews.get(hit.review_id) ?? []
    const predictionId = hit.aspect_sentiment_id ?? hit.review_sentiment_id
    if (!predictions.some((item) => (item.aspect_sentiment_id ?? item.review_sentiment_id) === predictionId)) predictions.push(hit)
    reviews.set(hit.review_id, predictions)
  }
  const sentimentLabels: Record<string, string> = { positive: 'Tích cực', neutral: 'Trung lập', negative: 'Tiêu cực' }
  const aspectLabels: Record<string, string> = { ambiance: 'Không gian', cleanliness: 'Vệ sinh', food: 'Ẩm thực', location: 'Vị trí', price: 'Giá', service: 'Dịch vụ', speed: 'Tốc độ' }
  return <section aria-label={`${title} results`}>
    <PanelTitle title={`${title} · ${entities.size} địa điểm`} />
    <div className="mt-3 space-y-3">
      {!items.length && <StateView state="empty" />}
      {[...entities.values()].map(({ place, reviews }) => <article className="panel space-y-4 p-5 text-sm" key={place.place_id}>
        <div>
          <h3 className="text-lg font-semibold">{place.place_name ?? 'Địa điểm chưa có tên'}</h3>
          <button className="mt-2 inline-flex items-center gap-2 rounded-lg border border-line px-3 py-2 text-xs text-brand" aria-label={`${saved.some(p => p.id === place.place_id) ? 'Bỏ lưu' : 'Lưu'} ${place.place_name ?? 'địa điểm'}`} aria-pressed={saved.some(p => p.id === place.place_id)} onClick={() => toggleSaved(semanticPlace(place))}><Bookmark size={15} fill={saved.some(p => p.id === place.place_id) ? 'currentColor' : 'none'} />{saved.some(p => p.id === place.place_id) ? 'Đã lưu' : 'Lưu địa điểm'}</button>
          {place.source_url && <a className="mt-2 inline-block text-xs text-brand underline" href={place.source_url} target="_blank" rel="noopener noreferrer">Xem trên TripAdvisor ↗</a>}
        </div>
        {[...reviews.entries()].map(([reviewId, predictions]) => <div className="space-y-3 border-t border-line pt-4" key={reviewId}>
          <p className="whitespace-pre-wrap break-words leading-relaxed">{predictions[0].review_text ?? predictions[0].chunk_text}</p>
          <div className="flex flex-wrap gap-2">{predictions.map((hit) => <span className="rounded-lg bg-brand-soft px-3 py-2 text-xs text-brand" key={hit.aspect_sentiment_id ?? hit.review_sentiment_id}>
            {hit.aspect_code ? `${aspectLabels[hit.aspect_code] ?? hit.aspect_code}: ` : 'Cảm xúc: '}{sentimentLabels[hit.sentiment] ?? hit.sentiment} · Độ tin cậy {(hit.confidence * 100).toLocaleString('vi-VN', { maximumFractionDigits: 1 })}%
          </span>)}</div>
        </div>)}
      </article>)}
    </div>
  </section>
}
