import { FoodyProvinceMap as FoodyPriceRating } from './FoodyProvinceMap'
import { TransportComparison as TransportCharts } from './TransportComparison'
import { useState } from 'react'
import { TrendingUp, Clapperboard, MessagesSquare, Route, ScatterChart as ScatterIcon, CalendarDays } from 'lucide-react'
import { Bar, BarChart, CartesianGrid, LabelList, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import { GoogleTrendsChart } from './GoogleTrendChart'
import { useQuery } from '@tanstack/react-query'
import {
  getGeographies,
  getTripAdvisorAspects,
} from '../../api/tripadvisor'
import {
  PageIntro,
} from '../../shared/components/UI'
import { formatCount } from '../../shared/format'
import type { PlaceAspect } from '../../types/tripadvisor'
import { SocialDashboard } from './SocialDashboard'
import { TikTokVideoCharts } from './TikTokVideoCharts'
import { CommentWordCloud } from './CommentWordCloud'

const tabs = [
  'Xu hướng du lịch',
  'Marketing & Sự kiện',
  'Chất lượng dịch vụ & Giao thông',
] as const

const aspectLabels: Record<string, string> = {
  ambiance: 'Không gian',
  cleanliness: 'Vệ sinh',
  food: 'Ẩm thực',
  location: 'Vị trí',
  price: 'Giá',
  service: 'Dịch vụ',
  speed: 'Tốc độ',
}

function DesignPanel({ id, title, question, source, chartType, reason, kind = 'trend' }: {
  id: string; title: string; question: string; source: string; chartType: string; reason: string;
  kind?: 'trend' | 'video' | 'comment' | 'route' | 'scatter' | 'event'
}) {
  const Icon = { trend: TrendingUp, video: Clapperboard, comment: MessagesSquare, route: Route, scatter: ScatterIcon, event: CalendarDays }[kind]
  return <article aria-label={title} className="rounded-2xl border border-line bg-white p-5 sm:p-6">
    <div className="flex items-start gap-3"><span className="rounded-xl bg-brand-soft p-2.5 text-brand"><Icon size={21} /></span><div><p className="text-[10px] font-semibold uppercase tracking-widest text-muted">{id} · {chartType}</p><h3 className="mt-1 text-lg font-semibold">{title}</h3></div></div>
    <p className="mt-4 text-sm leading-relaxed">{question}</p>
    <div className="mt-5 rounded-xl border border-dashed border-line bg-canvas p-4"><p className="text-xs font-semibold text-muted">Chưa kết nối dữ liệu cho biểu đồ này</p><p className="mt-2 text-xs leading-relaxed text-muted">{reason}</p></div>
    <p className="mt-4 text-[11px] text-muted">Nguồn: {source}</p>
  </article>
}

function SocialDiagnostics() {
  const [open, setOpen] = useState(false)
  return <details className="rounded-2xl border border-line bg-white p-5" onToggle={event => setOpen(event.currentTarget.open)}>
    <summary className="cursor-pointer text-xs font-medium text-muted">Phụ lục: kiểm tra mẫu TikTok theo tỉnh</summary>
    <p className="my-4 text-xs text-muted">Tỷ lệ sàng lọc và cỡ mẫu phục vụ kiểm tra dữ liệu, không phải chỉ số xu hướng du lịch.</p>
    {open && <SocialDashboard />}
  </details>
}

function TourismDashboard() {
  return <div className="mt-5 space-y-5">
    <p className="text-sm text-muted">Theo dõi mức quan tâm tìm kiếm và xem các video minh họa cho từng địa danh.</p>
    <GoogleTrendsChart />
    <div className="grid gap-5 xl:grid-cols-2">
      <DesignPanel id="1.2" title="Tìm kiếm và review theo tháng" question="Biến động tìm kiếm có đi cùng biến động số review được đăng không?" source="Google Trends + TripAdvisor" chartType="Cột và đường" reason="Review hiện thiếu ngày đăng hợp lệ. Không dùng ngày crawl thay ngày review và không diễn giải số review thành lượng khách thực tế." />
      <TikTokVideoCharts spotlight />
    </div>
    <SocialDiagnostics />
  </div>
}

function MarketingDashboard() {
  return <div className="mt-5 space-y-5">
    <p className="text-sm text-muted">Đối chiếu thời điểm sự kiện với tìm kiếm; khám phá nội dung và bình luận trong mẫu TikTok.</p>
    <GoogleTrendsChart withEvents />
    <div className="grid gap-5 xl:grid-cols-2">
      <TikTokVideoCharts />
      <CommentWordCloud />
    </div>
  </div>
}
function AspectCoverage({ aspects }: { aspects: PlaceAspect[] }) {
  const sorted = [...aspects].sort((a, b) => b.aspect_review_count - a.aspect_review_count || a.aspect_code.localeCompare(b.aspect_code))
    .map(row => ({ ...row, label: aspectLabels[row.aspect_code] ?? row.aspect_code }))
  const height = Math.max(220, sorted.length * 43 + 35)
  return <div className="mt-4" role="img" aria-label="Số review theo khía cạnh" style={{ height }}>
    <ResponsiveContainer width="100%" height="100%" minWidth={0} initialDimension={{ width: 800, height }}>
      <BarChart data={sorted} layout="vertical" margin={{ top: 5, right: 65, left: 0, bottom: 15 }} accessibilityLayer>
        <CartesianGrid horizontal={false} stroke="#e5ecea" strokeDasharray="3 3" />
        <XAxis type="number" allowDecimals={false} tick={{ fontSize: 11 }} tickFormatter={value => formatCount(Number(value))} axisLine={false} tickLine={false} />
        <YAxis type="category" dataKey="label" width={90} tick={{ fontSize: 12 }} axisLine={false} tickLine={false} />
        <Tooltip formatter={value => [`${formatCount(Number(value))} review`, 'Đề cập khía cạnh']} />
        <Bar dataKey="aspect_review_count" fill="#087e72" maxBarSize={23} radius={[0,5,5,0]} isAnimationActive={false}>
          <LabelList dataKey="aspect_review_count" position="right" formatter={value => formatCount(Number(value))} fontSize={11} />
        </Bar>
      </BarChart>
    </ResponsiveContainer>
  </div>
}
function QualityDashboard() {
  const [geoId, setGeoId] = useState('')
  const filters = geoId ? { geo_id: [geoId] } : {}
  const geographies = useQuery({
    queryKey: ['b2b-geographies'], queryFn: () => getGeographies(),
  })
  const aspects = useQuery({
    queryKey: ['b2b-aspects', geoId], queryFn: () => getTripAdvisorAspects(filters),
  })
  return (
    <div>
      <div
        role="status"
        className="panel mt-5 border border-amber-300 bg-amber-50 p-4 text-sm"
      >
        Nhãn review của generation hiện tại có lỗi đảo tích cực/trung tính
        đã được audit. Chưa dùng tỷ lệ sentiment để kết luận chất lượng;
        cần Silver/Gold sửa đã xác minh trước khi mở lại chỉ số này.
      </div>

      <section className="mt-5 grid gap-5 xl:grid-cols-2" aria-label="Phát triển du lịch và giao thông">
        <FoodyPriceRating />
        <article aria-label="Khách hàng nhắc đến khía cạnh nào?" className="col-span-full min-w-0 rounded-3xl border border-line bg-white p-5 sm:p-7">
          <p className="text-xs font-semibold uppercase tracking-widest text-muted">3.4 · TripAdvisor · Biểu đồ thanh ngang</p>
          <h3 className="mt-2 text-2xl font-semibold">Khách hàng nhắc đến khía cạnh nào?</h3>
          <p className="mt-2 text-sm text-muted">Thanh dài hơn = nhiều lượt review đề cập hơn. Đây là mức độ được nhắc đến, không phải mức độ hài lòng.</p>
          <label className="mt-4 flex flex-wrap items-center gap-3 text-sm">Địa lý cho biểu đồ khía cạnh
            <select className="chip" value={geoId} onChange={event => { setGeoId(event.target.value) }}>
              <option value="">Tất cả địa lý quan sát được</option>
              {geographies.data?.items.map(geo => <option key={geo.geo_id} value={geo.geo_id}>{geo.geo_name}</option>)}
            </select>
          </label>
          {aspects.isPending ? <p role="status" className="py-12 text-sm text-muted">Đang tải dữ liệu khía cạnh…</p>
            : aspects.isError ? <div role="alert" className="py-8 text-sm">Không tải được dữ liệu khía cạnh. <button className="chip ml-2" onClick={() => { void aspects.refetch() }}>Thử lại</button></div>
              : !aspects.data.some(row => row.aspect_review_count > 0) ? <p role="status" className="py-12 text-sm text-muted">Chưa có review đề cập khía cạnh trong vùng đã chọn.</p>
                : <AspectCoverage aspects={aspects.data} />}
          <p className="mt-4 text-xs text-muted">Một review có thể nhắc nhiều khía cạnh. Không cộng các thanh thành tổng review và không chia thành tỷ lệ 100%. Nguồn TripAdvisor · Số lượt review theo Gold đang phục vụ; không phải số khách duy nhất.</p>
        </article>
      </section>
      <div className="mt-5"><TransportCharts /></div>

    </div>
  )
}

export function MarketPage() {
  const [tab, setTab] = useState(2)

  return (
    <div>
      <PageIntro
        title="Dashboard du lịch B2B"
        subtitle="Xu hướng du lịch · Marketing & Sự kiện · Chất lượng dịch vụ & Giao thông"
        page="02"
      />

      <div
        role="tablist"
        aria-label="Dashboard B2B"
        className="mt-6 flex flex-wrap gap-3"
      >
        {tabs.map((title, index) => (
          <button
            key={title}
            id={`b2b-tab-${index}`}
            role="tab"
            aria-selected={tab === index}
            aria-controls={`b2b-panel-${index}`}
            className={`chip ${tab === index ? 'chip-active' : ''}`}
            onClick={() => setTab(index)}
          >
            {title}
          </button>
        ))}
      </div>

      <section
        role="tabpanel"
        id={`b2b-panel-${tab}`}
        aria-labelledby={`b2b-tab-${tab}`}
      >
        {tab === 0 ? <TourismDashboard /> : tab === 1 ? <MarketingDashboard /> : <QualityDashboard />}
      </section>

      <p className="mt-6 text-xs text-muted">
        Dữ liệu quan sát · Chưa đại diện toàn quốc · Không phải thị phần,
        lượng khách hoặc dự báo
      </p>
    </div>
  )
}
