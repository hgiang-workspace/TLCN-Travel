import { useQuery } from '@tanstack/react-query'
import { Bar, BarChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import { getTripAdvisorAspects, getTripAdvisorOverview } from '../../api/tripadvisor'
import { KpiCard, PageIntro, PanelTitle, StateView } from '../../shared/components/UI'
import { formatCount, formatPercent } from '../../shared/format'
import { provinceOptions } from '../../data/provinces'

const aspectLabels: Record<string, string> = { ambiance: 'Không gian', cleanliness: 'Vệ sinh', food: 'Ẩm thực', location: 'Vị trí', price: 'Giá', service: 'Dịch vụ', speed: 'Tốc độ' }

export function MarketPage() {
  const overview = useQuery({ queryKey: ['tripadvisor-overview'], queryFn: () => getTripAdvisorOverview() })
  const aspects = useQuery({ queryKey: ['tripadvisor-aspects'], queryFn: () => getTripAdvisorAspects() })
  const loading = overview.isPending || aspects.isPending
  const error = overview.isError || aspects.isError
  const retry = () => { void overview.refetch(); void aspects.refetch() }
  if (loading || error) return <div><PageIntro title="Phân tích thị trường" subtitle="Phân tích dữ liệu quan sát TripAdvisor" page="02" /><div className="mt-8"><StateView state={loading ? 'loading' : 'error'} onRetry={retry} /></div></div>
  if (!overview.data || !aspects.data) return <StateView state="empty" />
  const data = overview.data
  const kpis = [
    { label: 'Địa điểm quan sát', value: formatCount(data.total_places) },
    { label: 'Review đủ điều kiện', value: formatCount(data.total_eligible_review_occurrences) },
    { label: 'Review tích cực', value: formatCount(data.positive_review_count), note: formatPercent(data.positive_review_share) },
    { label: 'Review tiêu cực', value: formatCount(data.negative_review_count), note: formatPercent(data.negative_review_share) },
  ]
  const chartData = aspects.data.map((aspect) => ({ aspect: aspectLabels[aspect.aspect_code] ?? aspect.aspect_code, reviews: aspect.aspect_review_count, mentions: aspect.total_mention_count }))
  return <div>
    <PageIntro title="Phân tích thị trường" subtitle="Phân tích dữ liệu quan sát TripAdvisor" page="02" />
    <div className="mt-8 flex flex-wrap gap-3"><select aria-label="Lĩnh vực" className="chip chip-active" disabled><option>Toàn bộ TripAdvisor</option></select><select aria-label="Chỉ số so sánh" className="chip" disabled><option>Review theo khía cạnh</option></select><select aria-label="Nguồn dữ liệu" className="chip" disabled><option>TripAdvisor</option></select></div>
    <p className="mt-2 text-[10px] text-muted">So sánh domain/tỉnh đang chờ taxonomy domain và geography mapping được Gold hỗ trợ.</p>
    <div className="mt-[18px]">
      <section className="grid gap-3 sm:grid-cols-2 xl:grid-cols-4">{kpis.map((item) => <KpiCard key={item.label} item={item} />)}</section>
      <section className="mt-5 grid gap-4 lg:grid-cols-[1.8fr_1fr]">
        <div className="panel h-[304px] p-5"><PanelTitle title="Review theo khía cạnh" subtitle="Review occurrences và mentions có mẫu số khác nhau" /><div className="mt-4 h-[205px]"><ResponsiveContainer width="100%" height="100%"><BarChart data={chartData}><CartesianGrid stroke="#dfe8e8" vertical={false} /><XAxis dataKey="aspect" axisLine={false} tickLine={false} fontSize={10} /><YAxis axisLine={false} tickLine={false} fontSize={10} /><Tooltip /><Bar dataKey="reviews" fill="#087e72" radius={[5, 5, 0, 0]} /></BarChart></ResponsiveContainer></div></div>
        <div className="panel h-[304px] p-5"><PanelTitle title="Sentiment tổng quan" subtitle="Không phải điểm hài lòng hoặc rating nguồn" /><div className="mt-7 space-y-5 text-xs">{[['Tích cực', data.positive_review_count, data.positive_review_share], ['Trung lập', data.neutral_review_count, data.neutral_review_share], ['Tiêu cực', data.negative_review_count, data.negative_review_share]].map(([label, count, share]) => <div className="flex justify-between border-b border-line pb-3" key={String(label)}><span className="text-muted">{label}</span><strong>{formatCount(count as number)} · {formatPercent(share as number | null)}</strong></div>)}</div></div>
      </section>
      <section className="panel mt-5 p-5"><PanelTitle title="Chi tiết khía cạnh" subtitle="Tỷ lệ sentiment dùng distinct review occurrences có khía cạnh làm mẫu số" /><div className="mt-5 grid gap-3 sm:grid-cols-2 xl:grid-cols-3">{aspects.data.map((aspect) => <article className="rounded-xl bg-canvas p-4" key={aspect.aspect_code}><p className="text-xs text-muted">{aspectLabels[aspect.aspect_code] ?? aspect.aspect_code}</p><strong className="mt-2 block text-xl">{formatCount(aspect.aspect_review_count)}</strong><p className="mt-1 text-[10px] text-muted">Tích cực {formatPercent(aspect.positive_review_share)} · Tiêu cực {formatPercent(aspect.negative_review_share)} · {formatCount(aspect.total_mention_count)} mentions</p></article>)}</div></section>
      <section className="panel mt-5 p-5"><PanelTitle title="So sánh tỉnh" subtitle="Được giữ lại nhưng chưa kích hoạt: Gold MVP chưa có resolved geography" /><div className="mt-3 flex flex-wrap gap-2">{provinceOptions.map((province) => <button disabled key={province.id} className="chip">{province.name}</button>)}</div><p className="mt-4 text-xs text-muted">Không suy diễn tỉnh từ chuỗi địa chỉ nguồn. Tính năng này cần geography mapping được phê duyệt.</p></section>
    </div>
    <p className="mt-4 text-[10px] text-muted">Dữ liệu quan sát từ TripAdvisor · Không phải xu hướng lịch sử hoặc thị phần</p>
  </div>
}
