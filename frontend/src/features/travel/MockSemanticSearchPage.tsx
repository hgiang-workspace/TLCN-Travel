import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { Search } from 'lucide-react'
import { travelService } from '../../services/travelService'
import type { TravelPlace } from '../../types/travel'
import { MockBadge, PlaceDetailDrawer, TravelEmpty, TravelLoading, TravelPlaceCard } from './TravelUI'

export function MockSemanticSearchPage() {
  const [query, setQuery] = useState('')
  const [submitted, setSubmitted] = useState<string | null>(null)
  const [active, setActive] = useState<TravelPlace | null>(null)
  const results = useQuery({ queryKey: ['travel', 'mock', 'search', submitted], queryFn: () => travelService.getPlaces({ query: submitted ?? '' }), enabled: submitted !== null })
  return <div className="travel-page"><header className="travel-page-header"><div><p className="travel-eyebrow">TÌM MỘT TRẢI NGHIỆM MỚI</p><h1>Tìm kiếm ngữ nghĩa</h1><p>Khám phá bộ địa điểm minh họa theo tên và chủ đề.</p></div><MockBadge /></header>
    <form className="travel-semantic-search" onSubmit={event => { event.preventDefault(); if (query.trim()) setSubmitted(query.trim()) }}><label className="travel-search"><Search size={18} /><input required aria-label="Câu tìm kiếm minh họa" placeholder="Biển, cà phê, yên tĩnh…" value={query} onChange={e => setQuery(e.target.value)} /></label><button className="travel-primary" disabled={!query.trim()}>Tìm kiếm</button></form>
    {submitted === null ? <TravelEmpty title="Bạn muốn khám phá điều gì?" /> : results.isPending ? <TravelLoading /> : results.isError ? <TravelEmpty title="Chưa tải được địa điểm"><button onClick={() => void results.refetch()}>Thử lại</button></TravelEmpty> : !results.data.length ? <TravelEmpty title="Chưa tìm thấy địa điểm phù hợp" /> : <div className="travel-saved-grid">{results.data.map(place => <TravelPlaceCard key={place.id} place={place} onOpen={() => setActive(place)} />)}</div>}
    {active && <PlaceDetailDrawer place={active} onClose={() => setActive(null)} />}
  </div>
}
