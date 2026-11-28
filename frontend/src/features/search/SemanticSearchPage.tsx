import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { Link } from 'react-router'
import { getSemanticStatus, semanticSearch } from '../../api/semantic'
import { PageIntro, PanelTitle, StateView } from '../../shared/components/UI'
import type { SearchMode, SemanticHit, SemanticQuery } from '../../types/semantic'
import { WeatherWidget } from './WeatherWidget'

export function SemanticSearchPage() {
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
    <PageIntro title="Semantic Search Playground" subtitle="Khám phá địa điểm qua đánh giá từ TripAdvisor" page="05" />
    <form className="panel mt-4 flex flex-wrap items-end gap-4 p-5" onSubmit={(event) => { event.preventDefault(); if (query.trim()) setSubmitted({ q: query.trim(), mode, top_k: topK }) }}>
      <label className="min-w-48 flex-1 text-xs">Câu tìm kiếm (Việt / Anh)
        <input aria-label="Câu tìm kiếm" required value={query} onChange={(event) => setQuery(event.target.value)} placeholder="Khách sạn sạch sẽ gần biển…" className="mt-2 w-full rounded-lg border border-line p-3 text-sm" />
      </label>
      <label className="text-xs">Chế độ
        <select aria-label="Chế độ" className="mt-2 block rounded-lg border border-line p-3" value={mode} onChange={(event) => setMode(event.target.value as SearchMode)}>
          <option value="reviews">Đánh giá</option><option value="aspects">Khía cạnh</option><option value="both">Cả hai</option>
        </select>
      </label>
      <label className="text-xs">Số kết quả tìm kiếm mỗi nhóm
        <select aria-label="Top K" className="mt-2 block rounded-lg border border-line p-3" value={topK} onChange={(event) => setTopK(Number(event.target.value))}>
          {[5, 10, 20].map((value) => <option key={value} value={value}>{value}</option>)}
        </select>
      </label>
      <button disabled={!available || !query.trim() || search.isFetching} className="rounded-lg bg-brand px-5 py-3 text-sm text-white disabled:opacity-50">Tìm kiếm</button>
    </form>
    <p className="mt-3 text-xs text-muted">Các đánh giá phù hợp được nhóm theo địa điểm. Cảm xúc và khía cạnh là kết quả phân tích của từng đánh giá.</p>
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
          {place.source_url && <a className="mt-2 inline-block text-xs text-brand underline" href={place.source_url} target="_blank" rel="noopener noreferrer">Xem trên TripAdvisor ↗</a>}
        </div>
        {[...reviews.entries()].map(([reviewId, predictions]) => <div className="space-y-3 border-t border-line pt-4" key={reviewId}>
          <p className="whitespace-pre-wrap break-words leading-relaxed">{predictions[0].review_text ?? predictions[0].chunk_text}</p>
          <div className="flex flex-wrap gap-2">{predictions.map((hit) => <span className="rounded-lg bg-brand-soft px-3 py-2 text-xs text-brand" key={hit.aspect_sentiment_id ?? hit.review_sentiment_id}>
            {hit.aspect_code ? `${aspectLabels[hit.aspect_code] ?? hit.aspect_code}: ` : 'Cảm xúc: '}{sentimentLabels[hit.sentiment] ?? hit.sentiment} · Độ tin cậy {(hit.confidence * 100).toLocaleString('vi-VN', { maximumFractionDigits: 1 })}%
          </span>)}</div>
        </div>)}
        <Link className="inline-block text-xs text-brand" to={`/places?id=${encodeURIComponent(place.place_id)}`}>Chi tiết địa điểm →</Link>
      </article>)}
    </div>
  </section>
}
