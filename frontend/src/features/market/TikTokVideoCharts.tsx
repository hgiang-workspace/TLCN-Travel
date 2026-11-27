import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { Bar, BarChart, CartesianGrid, Legend, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import { ExternalLink } from 'lucide-react'
import { getJson } from '../../api/client'
import { StateView } from '../../shared/components/UI'
import { formatCount } from '../../shared/format'

interface Video {
  source_video_id: string
  description: string | null
  source_url: string | null
  observed_at_raw: string | null
  like_count: number | null
  comment_count_reported: number | null
  share_count: number | null
  total_engagement: number | null
  relevance_status: string
  observed_at_utc: string | null
}
interface VideoResponse {
  items: Video[]
  summary: { total_videos: number; complete_engagement_videos: number }
  gold_build_id: string
  fact_snapshot_id: number
  release_video_count: number
  relevance_filter: string
}
function sourceLink(value: string | null) {
  if (!value) return null
  try {
    const url = new URL(value)
    return url.protocol === 'https:' && (url.hostname === 'tiktok.com' || url.hostname.endsWith('.tiktok.com')) ? url.href : null
  } catch { return null }
}

export function TikTokVideoCharts({ spotlight = false }: { spotlight?: boolean }) {
  const [keyword, setKeyword] = useState('')
  const [relevance, setRelevance] = useState('relevant')
  const keywords = useQuery({ queryKey: ['reviewed-social-keywords', relevance], queryFn: ({ signal }) => getJson<{ items: { keyword: string; video_count: number }[] }>('/api/v1/social/keywords', new URLSearchParams({ relevance }), signal) })
  const selected = keyword || keywords.data?.items[0]?.keyword || ''
  const videos = useQuery({ queryKey: ['reviewed-social-evidence', selected, relevance], enabled: !!selected, queryFn: ({ signal }) => getJson<VideoResponse>('/api/v1/social/videos', new URLSearchParams({ keyword: selected, limit: '20', relevance }), signal) })
  const title = spotlight ? 'Social Spotlight · Top 3 video' : 'Tương tác từng video trong cùng từ khóa'
  const retry = () => { void keywords.refetch(); void videos.refetch() }
  if (keywords.isPending) return <StateView state="loading" />
  if (keywords.isError) return <StateView state="error" onRetry={retry} />
  const data = videos.data
  const complete = data?.items.filter(row => row.total_engagement !== null && row.like_count !== null && row.comment_count_reported !== null && row.share_count !== null)
    .sort((a,b) => (b.total_engagement ?? 0) - (a.total_engagement ?? 0) || a.source_video_id.localeCompare(b.source_video_id)) ?? []
  const displayed = (spotlight ? complete.slice(0,3) : complete).map((row,index) => ({ ...row, label: `Video ${index + 1}` }))
  return <article aria-label={title} className="min-w-0 rounded-2xl border border-line bg-white p-5 sm:p-6">
    <p className="text-[10px] font-semibold uppercase tracking-widest text-brand">{spotlight ? '1.3 · Video nổi bật' : '2.2 · So sánh video'}</p>
    <h3 className="mt-2 text-lg font-semibold">{title}</h3>
    <p className="mt-2 text-xs leading-relaxed text-muted">{spotlight ? 'Các video có tổng thích + bình luận + chia sẻ cao nhất trong mẫu của từ khóa đang chọn.' : 'Mỗi nhóm cột là một video; các màu lần lượt là thích, bình luận và chia sẻ.'}</p>
    <p className="mt-4 rounded-lg border border-brand/20 bg-brand-soft p-3 text-xs leading-relaxed">Lô mới: {formatCount(data?.release_video_count ?? 3089)} video. Nhãn liên quan là sàng lọc mô tả tự động, chưa xác minh video hoặc địa lý thực tế.</p>
    <label className="mt-4 flex flex-wrap items-center gap-2 text-xs">Nhóm nội dung<select className="rounded-lg border border-line bg-canvas p-2" value={relevance} onChange={event => { setRelevance(event.target.value); setKeyword('') }}><option value="relevant">Liên quan qua mô tả</option><option value="uncertain">Chưa rõ</option><option value="irrelevant">Ngoài phạm vi</option><option value="unreviewed">Chưa sàng lọc</option><option value="all">Tất cả nhóm</option></select></label>
    <label className="mt-4 flex flex-wrap items-center gap-2 text-xs">Từ khóa tìm kiếm<select className="max-w-full rounded-lg border border-line bg-canvas p-2" value={selected} onChange={event => setKeyword(event.target.value)}>{(keywords.data?.items ?? []).map(item => <option key={item.keyword} value={item.keyword}>{item.keyword}</option>)}</select></label>
    {!spotlight && <p className="mt-3 text-xs text-muted">Chưa có category được xác minh, nên chưa so sánh food với travel. Biểu đồ dưới so sánh từng video trong từ khóa này.</p>}
    {!selected ? <p className="my-6 text-sm text-muted">Không có video trong nhóm nội dung này. Chọn nhóm khác để tiếp tục.</p> : videos.isPending ? <StateView state="loading" /> : videos.isError ? <StateView state="error" onRetry={retry} /> : displayed.length === 0 ? <p className="my-6 text-sm text-muted">Chưa có video đủ cả ba bộ đếm trong từ khóa này.</p> : <>
      <p className="mt-4 text-xs text-muted">Hiển thị {displayed.length}/{data?.summary.total_videos ?? 0} video · {data?.summary.complete_engagement_videos ?? 0} video đủ dữ liệu · Video thiếu bộ đếm không được coi là 0.</p>
      <div className="mt-4" style={{ height: Math.max(210, displayed.length * (spotlight ? 55 : 75) + 65) }} role="img" aria-label={spotlight ? 'Biểu đồ Top 3 video theo tương tác' : 'Biểu đồ thích bình luận chia sẻ từng video'}>
        <ResponsiveContainer width="100%" height="100%" minWidth={0} initialDimension={{ width: 700, height: 300 }}>
          <BarChart data={displayed} layout="vertical" margin={{ left: 0, right: 15, top: 8, bottom: 5 }} accessibilityLayer>
            <CartesianGrid horizontal={false} stroke="#e5ecea" strokeDasharray="3 3" /><XAxis type="number" tickFormatter={v => Number(v)>=1000 ? `${Number(v)/1000}k` : String(v)} allowDecimals={false} tick={{ fontSize: 10 }} /><YAxis type="category" dataKey="label" width={65} tick={{ fontSize: 11 }} axisLine={false} tickLine={false} />
            <Tooltip content={({ active, payload }) => { const row = payload?.[0]?.payload as typeof displayed[number] | undefined; return active && row ? <div className="max-w-64 rounded-lg border border-line bg-white p-3 text-xs shadow-lg"><strong>{row.label}</strong><p className="mt-1">{row.description?.slice(0,140) || 'Không có mô tả'}</p><p className="mt-2">Thích: {formatCount(row.like_count)}</p><p>Bình luận: {formatCount(row.comment_count_reported)}</p><p>Chia sẻ: {formatCount(row.share_count)}</p><p className="mt-1 font-semibold">Tổng: {formatCount(row.total_engagement)}</p></div> : null }} />
            <Legend wrapperStyle={{ fontSize: 11 }} />
            <Bar name="Thích" dataKey="like_count" stackId={spotlight ? 'total' : undefined} fill="#087e72" maxBarSize={20} isAnimationActive={false} />
            <Bar name="Bình luận" dataKey="comment_count_reported" stackId={spotlight ? 'total' : undefined} fill="#6b9fd1" maxBarSize={20} isAnimationActive={false} />
            <Bar name="Chia sẻ" dataKey="share_count" stackId={spotlight ? 'total' : undefined} fill="#deb768" maxBarSize={20} isAnimationActive={false} />
          </BarChart>
        </ResponsiveContainer>
      </div>
      <p className="mb-4 text-[11px] text-muted">Trục ngang: lượt tương tác · Video được xếp theo tổng tương tác, không phải xếp hạng địa danh.</p>
      <ol className="space-y-3" aria-label="Video và nguồn đối chiếu">{displayed.map(row => { const url = sourceLink(row.source_url); return <li key={row.source_video_id} className="rounded-xl border border-line p-4"><div className="flex flex-wrap items-start justify-between gap-2"><strong className="text-sm">{row.label}</strong><span className="text-sm font-semibold text-brand">{formatCount(row.total_engagement)} lượt tương tác</span></div><p className="mt-2 text-sm leading-relaxed">{row.description || 'Không có mô tả'}</p><p className="mt-2 text-xs text-muted">Thích {formatCount(row.like_count)} · Bình luận {formatCount(row.comment_count_reported)} · Chia sẻ {formatCount(row.share_count)}</p><p className="mt-2 text-[11px] text-muted">Nhãn mô tả: {row.relevance_status} · Quan sát UTC: {row.observed_at_utc || 'Không có thời điểm'}</p>{url && <a href={url} target="_blank" rel="noopener noreferrer" className="mt-3 inline-flex items-center gap-1 text-xs font-medium text-brand underline">Mở video nguồn <ExternalLink size={12} /></a>}</li> })}</ol>
    </>}
    {data && <details className="mt-4 text-[11px] text-muted"><summary className="cursor-pointer">Phiên bản nguồn</summary><p className="mt-2 break-all">Gold build: {data.gold_build_id}</p></details>}
  </article>
}
