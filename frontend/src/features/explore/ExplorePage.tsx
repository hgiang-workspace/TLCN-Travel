import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { MapPin, Search } from 'lucide-react'
import { Link, useSearchParams } from 'react-router'
import { getGeographies } from '../../api/tripadvisor'
import { travelDataService, UnsupportedDomainFilterError } from '../../services/travelDataService'
import { useAppContext } from '../../shared/context/AppContext'
import { PageIntro, PanelTitle, StateView } from '../../shared/components/UI'
import type { DomainId } from '../../types/domain'

const filters: [DomainId, string][] = [['all', 'Tất cả'], ['destination', 'Điểm đến'], ['stay', 'Lưu trú'], ['food', 'Ẩm thực'], ['transport', 'Di chuyển']]

export function ExplorePage() {
  const [params] = useSearchParams()
  const [query, setQuery] = useState('')
  const [submittedQuery, setSubmittedQuery] = useState('')
  const [geoQuery, setGeoQuery] = useState('')
  const [selectedGeoIds, setSelectedGeoIds] = useState<string[]>([])
  const [domain, setDomain] = useState<DomainId>((params.get('domain') as DomainId) || 'all')
  const { comparison, toggleComparison } = useAppContext()
  const geographies = useQuery({ queryKey: ['tripadvisor-geographies'], queryFn: () => getGeographies(), retry: false })
  const search = useQuery({ queryKey: ['tripadvisor-places', submittedQuery, domain, selectedGeoIds], queryFn: () => travelDataService.searchPlaces(submittedQuery, domain, selectedGeoIds), retry: false })
  const results = search.data ?? []
  const state = search.isPending ? 'loading' : search.isError ? (search.error instanceof UnsupportedDomainFilterError ? 'insufficient' : 'error') : results.length ? 'ready' : 'empty'

  return <div>
    <PageIntro title="Khám phá" subtitle="Tìm kiếm địa điểm TripAdvisor theo tên" page="03" />
    <form onSubmit={(event) => { event.preventDefault(); setSubmittedQuery(query.trim()) }} className="panel mt-10 flex min-h-[66px] flex-wrap items-center gap-4 px-5 py-3">
      <Search className="size-5 text-brand" />
      <input className="min-w-0 flex-1 bg-transparent text-sm outline-none" value={query} onChange={(event) => setQuery(event.target.value)} placeholder="Tìm theo tên địa điểm…" />
      <button className="h-11 rounded-lg bg-brand px-6 text-xs font-semibold text-white">Tìm kiếm</button>
    </form>
    <details className="panel mt-3 p-4">
      <summary className="cursor-pointer text-xs font-semibold text-brand">Khu vực{selectedGeoIds.length ? ` (${selectedGeoIds.length})` : ''}</summary>
      <input className="mt-3 w-full rounded-lg border border-line px-3 py-2 text-xs" value={geoQuery} onChange={(event) => setGeoQuery(event.target.value)} placeholder="Tìm khu vực…" />
      <div className="mt-3 max-h-56 space-y-2 overflow-y-auto text-xs">
        {(geographies.data?.items ?? []).filter((geo) => geo.geo_name.toLocaleLowerCase('vi').includes(geoQuery.toLocaleLowerCase('vi'))).map((geo) => <label key={geo.geo_id} className="flex cursor-pointer items-center justify-between gap-3"><span><input className="mr-2" type="checkbox" checked={selectedGeoIds.includes(geo.geo_id)} onChange={() => setSelectedGeoIds((current) => current.includes(geo.geo_id) ? current.filter((id) => id !== geo.geo_id) : [...current, geo.geo_id])} />{geo.geo_name} · {geo.geo_kind}</span><span className="text-muted">{geo.place_count} điểm</span></label>)}
      </div>
      {selectedGeoIds.length ? <button type="button" onClick={() => setSelectedGeoIds([])} className="mt-3 text-xs text-muted">Xóa bộ lọc</button> : null}
    </details>
    <div className="scrollbar-none mt-5 flex gap-2 overflow-x-auto">
      {filters.map(([id, label]) => <button key={id} onClick={() => setDomain(id)} className={`chip shrink-0 ${domain === id ? 'chip-active' : ''}`}>{label}</button>)}
    </div>
    {domain !== 'all' && <p className="mt-2 text-[10px] text-muted">Bộ lọc domain đang chờ dữ liệu phân loại chuẩn hóa; không suy diễn từ loại nguồn.</p>}
    <section className="mt-6 grid gap-4 lg:grid-cols-[1.75fr_1fr]">
      <div>
        <PanelTitle title="Kết quả phù hợp" subtitle="Tối đa 50 kết quả · review là lượt review đủ điều kiện" />
        <div className="mt-4 space-y-2">
          {state !== 'ready' ? <StateView state={state} onRetry={() => void search.refetch()} /> : results.map((place) => <article className="panel flex min-h-[82px] items-center gap-4 p-3" key={place.id}>
            <div className="h-[58px] w-[94px] shrink-0 rounded-lg bg-brand-soft" />
            <div className="min-w-0 flex-1">
              <h3 className="truncate text-sm font-semibold">{place.name}</h3>
              <p className="mt-1 truncate text-xs text-muted">{place.placeType ?? 'Chưa có loại'} · {place.location}</p>
              <p className="mt-1 text-[11px] text-muted">Rating nguồn: {place.rating === null ? '—' : `${place.rating.toLocaleString('vi-VN')}${place.ratingScale === null ? '' : `/${place.ratingScale}`}`} · {place.reviewCount} lượt review đủ điều kiện</p>
            </div>
            <div className="hidden text-right sm:block">
              <p className="text-[11px] text-brand">{place.match}</p>
              <div className="mt-3 flex gap-3">
                <button className="text-[11px] text-muted" onClick={() => toggleComparison(place)}>{comparison.some((item) => item.id === place.id) ? 'Bỏ so sánh' : 'Thêm so sánh +'}</button>
                <Link to={`/places?id=${encodeURIComponent(place.id)}`} className="text-[11px] text-brand">Xem chi tiết ↗</Link>
              </div>
            </div>
          </article>)}
        </div>
      </div>
      <aside className="space-y-4">
        <div className="panel p-5">
          <PanelTitle title="Khu vực theo dữ liệu nguồn" subtitle="Không hiển thị bản đồ khi chưa có tọa độ" />
          <div className="mt-5 space-y-3">{results.slice(0, 5).map((place) => <div key={place.id} className="flex gap-2 text-[11px] text-muted"><MapPin className="size-4 shrink-0 text-brand" /><span>{place.location}</span></div>)}</div>
        </div>
        <div className="panel p-5">
          <PanelTitle title={`Đang so sánh · ${comparison.length}/3`} subtitle={comparison.length ? comparison.map((item) => item.name).join(' · ') : 'Chưa chọn địa điểm'} />
          <Link to="/places?tab=compare" className="chip chip-active mt-3 float-right">Xem so sánh →</Link><div className="clear-both" />
        </div>
      </aside>
    </section>
  </div>
}
