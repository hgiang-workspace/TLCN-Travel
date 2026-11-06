import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { FileText, GitCompareArrows } from 'lucide-react'
import { useSearchParams } from 'react-router'
import { travelDataService } from '../../services/travelDataService'
import { useAppContext } from '../../shared/context/AppContext'
import { AspectBars, KpiCard, PageIntro, PanelTitle, StateView } from '../../shared/components/UI'
import { formatCount, formatPercent } from '../../shared/format'
import type { Place } from '../../types/domain'

export function PlacePage() {
  const [params] = useSearchParams()
  const [tab, setTab] = useState<'detail' | 'compare'>(params.get('tab') === 'compare' ? 'compare' : 'detail')
  const { comparison, toggleComparison } = useAppContext()
  const requestedId = params.get('id')
  const detail = useQuery({
    queryKey: ['tripadvisor-place', requestedId],
    queryFn: () => requestedId ? travelDataService.getPlace(requestedId) : travelDataService.getInitialPlace(),
  })
  const comparisonData = useQuery({
    queryKey: ['tripadvisor-compare', comparison.map((place) => place.id)],
    queryFn: () => travelDataService.compare(comparison.map((place) => place.id)),
    enabled: tab === 'compare' && comparison.length > 0,
  })
  const place = detail.data
  const loading = detail.isPending || (tab === 'compare' && comparison.length > 0 && comparisonData.isPending)
  const error = detail.isError || comparisonData.isError
  if (loading || error) return <><PageIntro title="Địa điểm & So sánh" subtitle="Từ hồ sơ thực thể đến so sánh có bằng chứng" page="04" /><div className="mt-10"><StateView state={loading ? 'loading' : 'error'} onRetry={() => { void detail.refetch(); void comparisonData.refetch() }} /></div></>
  if (!place) return <StateView state="empty" />
  const compared = comparisonData.data ?? []
  const rating = place.rating === null ? '—' : `${place.rating.toLocaleString('vi-VN')}${place.ratingScale === null ? '' : ` / ${place.ratingScale}`}`
  return <div>
    <PageIntro title="Địa điểm & So sánh" subtitle="Từ hồ sơ thực thể đến so sánh có bằng chứng" page="04" />
    <div className="mt-8 flex gap-3"><button onClick={() => setTab('detail')} className={`chip ${tab === 'detail' ? 'chip-active' : ''}`}>Chi tiết địa điểm</button><button onClick={() => setTab('compare')} className={`chip ${tab === 'compare' ? 'chip-active' : ''}`}>So sánh lựa chọn</button></div>
    {tab === 'detail' ? <>
      <section className="mt-5 rounded-[15px] bg-brand-soft p-6 md:p-8">
        <p className="text-[11px] font-semibold text-brand">{place.placeType ?? 'CHƯA CÓ LOẠI'} · {place.location}</p>
        <h2 className="mt-5 text-[27px] font-semibold">{place.name}</h2>
        <p className="mt-2 text-[13px] text-muted">Rating nguồn: {rating} &nbsp;·&nbsp; {formatCount(place.reviewCount)} lượt review đủ điều kiện</p>
        <button onClick={() => toggleComparison(place)} className="chip chip-active mt-5 md:float-right">{comparison.some((item) => item.id === place.id) ? 'Bỏ khỏi so sánh' : 'Thêm so sánh +'}</button><div className="clear-both" />
      </section>
      <section className="mt-[18px] grid gap-3 md:grid-cols-3">
        <KpiCard item={{ label: 'Tỷ lệ tích cực', value: formatPercent(place.positiveShare), note: `${formatCount(place.positiveCount)} lượt review` }} />
        <KpiCard item={{ label: 'Trung lập', value: formatCount(place.neutralCount), note: 'Lượt review đủ điều kiện' }} />
        <KpiCard item={{ label: 'Tiêu cực', value: formatCount(place.negativeCount), note: 'Lượt review đủ điều kiện' }} />
      </section>
      <section className="mt-[18px] grid gap-4 lg:grid-cols-[1fr_1.04fr]">
        <div className="panel min-h-[265px] p-5"><PanelTitle title="Khía cạnh trải nghiệm" subtitle="Tỷ lệ review tích cực trên review có khía cạnh" />{place.aspects.length ? <AspectBars aspects={place.aspects} /> : <div className="mt-5"><StateView state="empty" /></div>}</div>
        <div className="panel min-h-[265px] p-5"><PanelTitle title="Reviews, nguồn & so sánh" subtitle="Chỉ hiển thị chức năng có contract backend" /><ActionRow icon={<FileText />} title="Review minh chứng" note="Backend MVP chưa cung cấp raw review/evidence" /><ActionRow icon={<GitCompareArrows />} title="So sánh địa điểm" note="Chọn tối đa 3 địa điểm từ trang Khám phá" /></div>
      </section>
    </> : <ComparisonTable items={compared} />}
    <p className="mt-4 text-[10px] text-muted">Nguồn TripAdvisor Gold · review là lượt review đủ điều kiện, không phải người dùng duy nhất</p>
  </div>
}

function ActionRow({ icon, title, note }: { icon: React.ReactNode; title: string; note: string }) {
  return <div className="mt-3 flex w-full items-center gap-3 rounded-xl bg-canvas p-3 text-left"><span className="grid size-9 place-items-center rounded-lg bg-brand-soft text-brand">{icon}</span><span className="flex-1"><strong className="block text-xs">{title}</strong><small className="text-[10px] text-muted">{note}</small></span></div>
}

function ComparisonTable({ items }: { items: Place[] }) {
  if (items.length < 2) return <div className="mt-5"><StateView state="insufficient" /></div>
  return <section className="panel mt-5 overflow-x-auto p-5"><PanelTitle title="So sánh địa điểm" subtitle="Rating nguồn, sentiment và khía cạnh từ cùng Gold build" /><table className="mt-6 w-full min-w-[560px] text-left text-xs"><thead><tr className="border-b border-line text-muted"><th className="p-3">Chỉ số</th>{items.map((place) => <th className="p-3" key={place.id}>{place.name}</th>)}</tr></thead><tbody><tr className="border-b border-line"><td className="p-3 text-muted">Rating nguồn</td>{items.map((place) => <td className="p-3 font-semibold" key={place.id}>{place.rating?.toLocaleString('vi-VN') ?? '—'}{place.ratingScale === null ? '' : ` / ${place.ratingScale}`}</td>)}</tr><tr className="border-b border-line"><td className="p-3 text-muted">Review đủ điều kiện</td>{items.map((place) => <td className="p-3" key={place.id}>{formatCount(place.reviewCount)}</td>)}</tr><tr><td className="p-3 text-muted">Tỷ lệ tích cực</td>{items.map((place) => <td className="p-3 text-brand" key={place.id}>{formatPercent(place.positiveShare)}</td>)}</tr></tbody></table></section>
}
