import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { Bar, BarChart, CartesianGrid, Cell, LabelList, ResponsiveContainer, Scatter, ScatterChart, Tooltip, XAxis, YAxis, ZAxis } from 'recharts'
import { ArrowDown, ArrowUpRight, ChartNoAxesCombined, Lightbulb, Video, MousePointer2 } from 'lucide-react'
import { getJson } from '../../api/client'
import { StateView } from '../../shared/components/UI'
import { formatPercent } from '../../shared/format'

import { socialMetrics, type Province } from './socialMetrics'

type Row = ReturnType<typeof socialMetrics>
const number = (value: number | null) => value === null ? 'Chưa có dữ liệu' : value.toLocaleString('vi-VN', { maximumFractionDigits: 1 })
const axis = (value: number) => value >= 1000 ? `${number(value / 1000)}k` : String(value)
const groups = [
  { key: 'relevant_pct', label: 'Liên quan', color: '#087e72' },
  { key: 'uncertain_pct', label: 'Chưa rõ', color: '#e2bd71' },
  { key: 'irrelevant_pct', label: 'Ngoài phạm vi', color: '#ba8793' },
  { key: 'unreviewed_pct', label: 'Chưa sàng lọc', color: '#d6dfe2' },
] as const

export function SocialDashboard({ chart = false }: { chart?: boolean }) {
  const [sort, setSort] = useState(chart ? 'average' : 'relevance')
  const [limit, setLimit] = useState(8)
  const [minSample, setMinSample] = useState(1)
  const [focusKey, setFocusKey] = useState('')
  const query = useQuery({ queryKey: ['social-provinces'], queryFn: ({ signal }) => getJson<{ items: Province[] }>('/api/v1/social/provinces', undefined, signal) })
  if (query.isPending) return <StateView state="loading" />
  if (query.isError) return <StateView state="error" onRetry={() => { void query.refetch() }} />
  if (!query.data?.items.length) return <StateView state="empty" />
  const rows = query.data.items.map(socialMetrics).sort((a, b) => {
    const value = (row: Row) => sort === 'average' ? row.average ?? -1 : sort === 'collected' ? row.collected_video_count : row.relevant_pct ?? -1
    return value(b) - value(a) || a.target_province_raw.localeCompare(b.target_province_raw, 'vi')
  })
  const displayed = rows.slice(0, limit)
  const focus = rows.find(row => row.social_province_sk === focusKey) ?? rows[0]
  const scatter = displayed.filter(row => row.average !== null && row.complete_relevant_video_count >= minSample)
  const height = Math.max(270, displayed.length * 38 + 35)
  const stages = [
    { label: 'Video thu thập', value: focus.collected_video_count, color: '#c8ded8' },
    { label: 'Liên quan qua mô tả', value: focus.relevant_video_count, color: '#65a99c' },
    { label: 'Đủ bộ đếm tương tác', value: focus.complete_relevant_video_count, color: '#087e72' },
  ]
  const comparison = displayed.find(row => row.social_province_sk !== focus.social_province_sk && row.relevant_pct !== null)
  return <section aria-label="Social theo tỉnh" className="min-w-0 space-y-5">
    <header className="rounded-2xl border border-line bg-white p-5 sm:p-6">
      <div className="flex flex-wrap items-start justify-between gap-3"><div><p className="text-[10px] font-semibold uppercase tracking-[.18em] text-brand">TikTok / Analytical dashboard</p><h2 className="mt-2 text-2xl font-semibold">{chart ? 'Tương tác nội dung trong mẫu' : 'Bức tranh nội dung theo tỉnh'}</h2><p className="mt-2 text-sm text-muted">So sánh mức liên quan, tương tác trên mỗi video và quy mô mẫu.</p></div><span className="rounded-full bg-brand-soft px-3 py-2 text-xs text-brand">{rows.length} tỉnh mục tiêu · Dữ liệu quan sát</span></div>
      <div className="mt-5 flex flex-wrap items-end gap-4 border-t border-line pt-4">
        <label className="flex flex-col gap-1.5 text-xs text-muted">Tỉnh xem chi tiết<select className="max-w-full rounded-lg border border-line bg-canvas p-2 text-ink" value={focus.social_province_sk} onChange={e => setFocusKey(e.target.value)}>{[...rows].sort((a,b) => a.target_province_raw.localeCompare(b.target_province_raw,'vi')).map(row => <option key={row.social_province_sk} value={row.social_province_sk}>{row.target_province_raw}</option>)}</select></label>
        <label className="flex flex-col gap-1.5 text-xs text-muted">Xếp nhóm tỉnh theo<select className="rounded-lg border border-line bg-canvas p-2 text-ink" value={sort} onChange={e => setSort(e.target.value)}><option value="relevance">Tỷ lệ liên quan</option><option value="average">Tương tác / video</option><option value="collected">Số video thu thập</option></select></label>
        <label className="flex flex-col gap-1.5 text-xs text-muted">Số tỉnh so sánh<select className="rounded-lg border border-line bg-canvas p-2 text-ink" value={limit} onChange={e => setLimit(Number(e.target.value))}><option value={8}>8 tỉnh</option><option value={15}>15 tỉnh</option><option value={rows.length}>Tất cả</option></select></label>
      </div>
    </header>
    <div><p className="mb-3 text-sm font-medium">Đang đọc: <span className="text-brand">{focus.target_province_raw}</span><span className="ml-2 text-xs font-normal text-muted">KPI chỉ tính tỉnh này</span></p><div className="grid grid-cols-2 gap-3 xl:grid-cols-4">
      {[
        { label: 'Video thu thập', value: number(focus.collected_video_count), note: 'Video riêng biệt trong tỉnh mục tiêu', icon: Video },
        { label: 'Tỷ lệ liên quan', value: formatPercent(focus.relevant_pct === null ? null : focus.relevant_pct / 100), note: `${number(focus.relevant_video_count)} / ${number(focus.collected_video_count)} video · Sàng lọc mô tả`, icon: ChartNoAxesCombined },
        { label: 'Video đủ bộ đếm', value: number(focus.complete_relevant_video_count), note: `Trong ${number(focus.relevant_video_count)} video liên quan`, icon: MousePointer2 },
        { label: 'Tương tác / video', value: number(focus.average), note: `Trung bình · n = ${number(focus.complete_relevant_video_count)} video`, icon: ArrowUpRight },
      ].map(item => <div className="rounded-2xl border border-line bg-white p-4" key={item.label}><div className="flex items-center justify-between gap-2"><p className="text-xs text-muted">{item.label}</p><item.icon size={16} className="text-brand" /></div><p className="mt-3 text-2xl font-semibold tracking-tight sm:text-3xl">{item.value}</p><p className="mt-2 text-[11px] leading-relaxed text-muted">{item.note}</p></div>)}
    </div></div>
    <div className="grid min-w-0 gap-5 xl:grid-cols-2">
      <article className="min-w-0 rounded-2xl border border-line bg-white p-5">
        <h3 className="font-semibold">Tỉnh nào có tỷ lệ nội dung liên quan cao?</h3><p className="mt-2 text-xs leading-relaxed text-muted">Mỗi thanh = 100% video thu thập của một tỉnh. Phần xanh là liên quan qua mô tả.</p>
        <div className="mt-4 flex flex-wrap gap-3 text-[11px]">{groups.map(group => <span key={group.key} className="flex items-center gap-1.5"><span className="size-2.5 rounded-sm" style={{ background: group.color }} />{group.label}</span>)}</div>
        <div style={{ height }} role="img" aria-label="Biểu đồ tỷ lệ liên quan theo tỉnh"><ResponsiveContainer width="100%" height="100%" minWidth={0} initialDimension={{ width: 600, height }}><BarChart data={displayed} layout="vertical" margin={{ top: 16, right: 10, left: 0, bottom: 0 }} accessibilityLayer>
          <CartesianGrid horizontal={false} stroke="#e5ecea" strokeDasharray="3 3" /><XAxis type="number" domain={[0,100]} ticks={[0,25,50,75,100]} tickFormatter={v => `${v}%`} tick={{ fontSize: 10 }} axisLine={false} tickLine={false} /><YAxis type="category" dataKey="target_province_raw" width={92} tick={{ fontSize: 11 }} axisLine={false} tickLine={false} />
          <Tooltip content={({ active, payload }) => { const row = payload?.[0]?.payload as Row | undefined; return active && row ? <div className="rounded-xl border border-line bg-white p-3 text-xs shadow-lg"><strong>{row.target_province_raw} · n = {number(row.collected_video_count)}</strong>{groups.map(group => <p className="mt-2" key={group.key}>{group.label}: {row[group.key] === null ? 'Chưa có dữ liệu' : `${number(row[group.key])}%`}</p>)}</div> : null }} />
          {groups.map(group => <Bar key={group.key} dataKey={group.key} stackId="relevance" fill={group.color} maxBarSize={22} isAnimationActive={false} onClick={(_, index) => setFocusKey(displayed[index].social_province_sk)} cursor="pointer" />)}
        </BarChart></ResponsiveContainer></div>
        <p className="mt-3 text-[11px] text-muted">Cùng {displayed.length} tỉnh đang so sánh · Nhấn thanh để đọc chi tiết. Tỷ lệ cao không đồng nghĩa tỉnh nổi tiếng hơn.</p>
      </article>
      <article className="min-w-0 rounded-2xl border border-line bg-white p-5">
        <h3 className="font-semibold">Tương tác mỗi video so với quy mô mẫu</h3><p className="mt-2 text-xs leading-relaxed text-muted">Đi lên = tương tác/video cao hơn · Sang phải = nhiều video đủ dữ liệu hơn · Bong bóng lớn = tổng tương tác lớn.</p>
        <label className="mt-3 flex flex-wrap items-center gap-2 text-xs text-muted">Cỡ mẫu tối thiểu trên scatter<select className="rounded-lg border border-line bg-canvas p-1.5" value={minSample} onChange={e => setMinSample(Number(e.target.value))}><option value={1}>1 video</option><option value={5}>5 video</option><option value={10}>10 video</option><option value={20}>20 video</option></select></label>
        <div className="mt-3 h-[315px]" role="img" aria-label="Biểu đồ phân tán tương tác trên video">
          {scatter.length === 0 ? <p className="p-10 text-center text-sm text-muted">Không có tỉnh đủ cỡ mẫu đã chọn.</p> : <ResponsiveContainer width="100%" height="100%" minWidth={0} initialDimension={{ width: 600, height: 315 }}><ScatterChart margin={{ top: 15, right: 25, bottom: 30, left: 5 }} accessibilityLayer>
            <CartesianGrid stroke="#e5ecea" strokeDasharray="3 3" /><XAxis type="number" dataKey="complete_relevant_video_count" name="Video đủ dữ liệu" allowDecimals={false} tick={{ fontSize: 10 }} label={{ value: 'Số video đủ bộ đếm', position: 'bottom', offset: 10, fontSize: 11 }} /><YAxis type="number" dataKey="average" name="Tương tác / video" tickFormatter={axis} tick={{ fontSize: 10 }} width={50} /><ZAxis type="number" dataKey="relevant_engagement_sum" range={[65,650]} />
            <Tooltip content={({ active, payload }) => { const row = payload?.[0]?.payload as Row | undefined; return active && row ? <div className="rounded-xl border border-line bg-white p-3 text-xs shadow-lg"><strong>{row.target_province_raw}</strong><p className="mt-2">Trung bình: {number(row.average)} lượt / video</p><p className="mt-1">n = {number(row.complete_relevant_video_count)} video</p><p className="mt-1">Tổng: {number(row.relevant_engagement_sum)} lượt</p></div> : null }} />
            <Scatter data={scatter} fill="#087e72" fillOpacity={0.7} isAnimationActive={false} onClick={(_, index) => setFocusKey(scatter[index].social_province_sk)} cursor="pointer">{scatter.map(row => <Cell key={row.social_province_sk} fill={row.social_province_sk === focus.social_province_sk ? '#087e72' : '#78b3c5'} stroke={row.social_province_sk === focus.social_province_sk ? '#054f47' : '#fff'} strokeWidth={2} />)}<LabelList dataKey="target_province_raw" position="top" fontSize={10} fill="#415b62" /></Scatter>
          </ScatterChart></ResponsiveContainer>}
        </div><p className="text-[11px] text-muted">Trục dọc: lượt tương tác/video · Hiển thị {scatter.length}/{displayed.length} tỉnh. Trung bình có thể bị kéo lên bởi video viral; chưa có median.</p>
      </article>
      <article className="min-w-0 rounded-2xl border border-line bg-white p-5" aria-label="Funnel mẫu dữ liệu">
        <h3 className="font-semibold">Mẫu còn lại sau từng bước</h3><p className="mt-2 text-xs text-muted">{focus.target_province_raw} · Độ rộng theo số video, không phải điểm tin cậy.</p>
        <div className="mt-5 space-y-2">{stages.map((stage,index) => <div key={stage.label}>{index > 0 && <ArrowDown size={15} className="mx-auto mb-2 text-muted" />}<div className="mb-2 flex justify-between gap-3 text-xs"><span>{stage.label}</span><strong>{number(stage.value)} video</strong></div><div className="flex h-10 justify-center" aria-hidden="true"><div className="h-full rounded-lg transition-all" style={{ width: `${focus.collected_video_count ? stage.value / focus.collected_video_count * 100 : 0}%`, background: stage.color }} /></div></div>)}</div>
        <p className="mt-4 rounded-lg bg-canvas p-3 text-xs leading-relaxed text-muted">{number(focus.collected_video_count - focus.relevant_video_count)} video chưa vào nhóm liên quan; {number(focus.relevant_video_count - focus.complete_relevant_video_count)} video liên quan thiếu ít nhất một bộ đếm. “Chưa rõ” không có nghĩa là tiêu cực.</p>
      </article>
      <article className="rounded-2xl border border-brand/20 bg-brand-soft/50 p-5" aria-label="Phát hiện từ dữ liệu">
        <h3 className="flex items-center gap-2 font-semibold"><Lightbulb size={18} className="text-brand" /> Phát hiện từ dữ liệu</h3>
        <p className="mt-2 text-xs text-muted">Tự tính từ API · Tỉnh đang chọn: {focus.target_province_raw}</p>
        <ul className="mt-5 space-y-4 text-sm leading-relaxed">
          <li><strong>{number(focus.relevant_video_count)}/{number(focus.collected_video_count)} video</strong> liên quan qua mô tả ({formatPercent(focus.relevant_pct === null ? null : focus.relevant_pct / 100)}).{comparison && focus.relevant_pct !== null && <> Đối chiếu {comparison.target_province_raw}: {formatPercent((comparison.relevant_pct ?? 0) / 100)} trên {number(comparison.collected_video_count)} video thu thập.</>}</li>
          <li>{focus.average === null ? 'Chưa đủ dữ liệu để tính tương tác trung bình/video.' : <><strong>{number(focus.average)} lượt/video</strong> = {number(focus.relevant_engagement_sum)} lượt ÷ {number(focus.complete_relevant_video_count)} video đủ bộ đếm.</>}</li>
          <li>{focus.relevant_video_count > 0 ? <>Có <strong>{number(focus.complete_relevant_video_count)}/{number(focus.relevant_video_count)}</strong> video liên quan đủ dữ liệu tính tương tác ({formatPercent(focus.complete_relevant_video_count / focus.relevant_video_count)}).</> : 'Chưa có video thuộc nhóm liên quan; không suy ra chất lượng điểm đến.'}</li>
        </ul><p className="mt-5 border-t border-brand/15 pt-4 text-xs leading-relaxed text-muted">Các nhận xét mô tả mẫu đã cào. Chưa kết luận hiệu quả marketing, độ nổi tiếng hoặc nhu cầu du lịch thực tế.</p>
      </article>
    </div>
    <details className="rounded-2xl border border-line bg-white p-5"><summary className="cursor-pointer text-sm font-semibold">Bảng đối chiếu · {rows.length} tỉnh</summary><div className="mt-4 overflow-x-auto"><table className="w-full whitespace-nowrap text-left text-xs"><thead><tr>{['Tỉnh mục tiêu','Thu thập','Liên quan','Tỷ lệ liên quan','Đủ bộ đếm','Tổng tương tác','Tương tác/video'].map(label => <th key={label} className="p-3">{label}</th>)}</tr></thead><tbody>{rows.map(row => <tr key={row.social_province_sk} className="border-t border-line"><td className="p-3"><button type="button" className="text-brand underline" onClick={() => setFocusKey(row.social_province_sk)}>{row.target_province_raw}</button></td>{[number(row.collected_video_count),number(row.relevant_video_count),formatPercent(row.relevant_pct === null ? null : row.relevant_pct / 100),number(row.complete_relevant_video_count),number(row.relevant_engagement_sum),number(row.average)].map((v,i) => <td className="p-3" key={i}>{v}</td>)}</tr>)}</tbody></table></div></details>
    <p className="text-xs leading-relaxed text-muted">Nguồn TikTok · Tỉnh là mục tiêu tìm kiếm, chưa xác minh địa lý video. Một video có thể thuộc nhiều tỉnh; không cộng các tỉnh thành tổng riêng biệt. Không có chuỗi thời gian được xác minh. Thiếu dữ liệu giữ nguyên, không thay bằng 0.</p>
  </section>
}