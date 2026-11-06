import { useQuery } from '@tanstack/react-query'
import { Link } from 'react-router'
import { getTripAdvisorAspects, getTripAdvisorOverview } from '../../api/tripadvisor'
import { KpiCard, PageIntro, PanelTitle, StateView } from '../../shared/components/UI'
import { formatCount, formatPercent } from '../../shared/format'

const domains = [
  ['Điểm đến', 'Chờ domain chuẩn hóa', 'destination'],
  ['Lưu trú', 'Chờ domain chuẩn hóa', 'stay'],
  ['Ẩm thực', 'Chờ domain chuẩn hóa', 'food'],
  ['Di chuyển', 'Chờ domain chuẩn hóa', 'transport'],
]

export function OverviewPage() {
  const overview = useQuery({ queryKey: ['tripadvisor-overview'], queryFn: () => getTripAdvisorOverview() })
  const aspects = useQuery({ queryKey: ['tripadvisor-aspects'], queryFn: () => getTripAdvisorAspects() })
  const loading = overview.isPending || aspects.isPending
  const error = overview.isError || aspects.isError
  const retry = () => { void overview.refetch(); void aspects.refetch() }
  if (loading || error) return <div><PageIntro title="Tổng quan" subtitle="Dữ liệu TripAdvisor Gold có giới hạn và có thể kiểm chứng" page="01" /><div className="mt-10"><StateView state={loading ? 'loading' : 'error'} onRetry={retry} /></div></div>
  if (!overview.data) return <StateView state="empty" />
  const data = overview.data
  const kpis = [
    { label: 'Địa điểm', value: formatCount(data.total_places), note: 'TripAdvisor · dữ liệu quan sát' },
    { label: 'Có review đủ điều kiện', value: formatCount(data.places_with_eligible_reviews), note: `${formatPercent(data.total_places ? data.places_with_eligible_reviews / data.total_places : null)} địa điểm` },
    { label: 'Lượt review đủ điều kiện', value: formatCount(data.total_eligible_review_occurrences), note: 'Không phải người dùng duy nhất' },
    { label: 'Rating nguồn trung bình', value: data.average_source_rating?.toLocaleString('vi-VN', { maximumFractionDigits: 2 }) ?? '—', note: `${formatCount(data.places_with_source_rating)} địa điểm có rating` },
  ]
  const sentimentRows = [['Tích cực', data.positive_review_count, data.positive_review_share], ['Trung lập', data.neutral_review_count, data.neutral_review_share], ['Tiêu cực', data.negative_review_count, data.negative_review_share]] as const
  return <div>
    <PageIntro title="Tổng quan" subtitle="Dữ liệu TripAdvisor Gold có giới hạn và có thể kiểm chứng" page="01" />
    <div className="mt-10">
      <section className="grid gap-3 sm:grid-cols-2 xl:grid-cols-4">{kpis.map((item) => <KpiCard item={item} key={item.label} />)}</section>
      <section className="mt-4 grid gap-4 lg:grid-cols-[1.8fr_1fr]">
        <div className="panel p-[18px]"><PanelTitle title="Các lĩnh vực du lịch" subtitle="Bộ lọc domain chưa có contract chuẩn hóa trong Gold MVP" /><div className="mt-8 grid gap-3 sm:grid-cols-2">{domains.map(([title, description, id]) => <article className="rounded-xl bg-canvas p-4" key={id}><h3 className="text-[17px] font-semibold">{title}</h3><p className="mt-2 text-xs text-muted">{description}</p><Link className="mt-2 block text-right text-[11px] font-medium text-brand" to={`/explore?domain=${id}`}>Xem trạng thái ↗</Link></article>)}</div></div>
        <div className="panel p-[18px]"><PanelTitle title="Sentiment tổng quan" subtitle="Mẫu số: lượt review đủ điều kiện" /><div className="mt-6 space-y-3 text-xs">{sentimentRows.map(([label, count, share]) => <div className="flex justify-between" key={label}><span className="text-muted">{label}</span><strong>{formatCount(count)} · {formatPercent(share)}</strong></div>)}</div></div>
      </section>
      <section className="panel mt-4 p-5"><PanelTitle title="Khía cạnh được quan sát" subtitle="Lượt mention khác với số review có khía cạnh" /><div className="mt-4 grid gap-2 text-xs text-muted sm:grid-cols-2">{aspects.data?.map((aspect) => <span key={aspect.aspect_code}>{aspect.aspect_code}: {formatCount(aspect.aspect_review_count)} review · {formatCount(aspect.total_mention_count)} mention</span>)}</div></section>
    </div>
    <p className="mt-7 text-[10px] text-muted">Nguồn Gold · Không đại diện cho toàn bộ thị trường du lịch Việt Nam</p>
  </div>
}
