import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { BarChart3, Cloud, ExternalLink, Info, RotateCcw, Settings2, X } from 'lucide-react'
import {
  compactCount, getTikTokDashboard, getTikTokDashboardTerms,
} from '../../api/tiktokDashboard'
import type { DashboardTerm, KeywordBubble } from '../../api/tiktokDashboard'
import { RectangularWordCloud } from './RectangularWordCloud'
import { videoUrl } from './collectedTikTok'
import './tiktok-dashboard.css'

const TEAL = '#33857c'
const topics = [
  ['all', 'Tất cả chủ đề'], ['cost', 'Giá cả'], ['transport', 'Di chuyển'],
  ['food', 'Ăn uống'], ['stay', 'Lưu trú'], ['experience', 'Trải nghiệm'], ['unclassified', 'Khác'],
]
const topicColors: Record<string, string> = {
  cost: '#a16d25', transport: '#5666a4', food: '#467946', stay: '#9b5477',
  experience: TEAL, unclassified: '#67766f',
}
const exact = (value: number | null) => value === null ? 'Chưa có dữ liệu' : value.toLocaleString('vi-VN')

function InfoNote({ text }: { text: string }) {
  return <details className="tt-info"><summary className="tt-icon" aria-label="Thông tin chỉ số" title="Thông tin"><Info size={15} /></summary><p>{text}</p></details>
}
function Failure({ retry }: { retry: () => void }) {
  return <div className="tt-message" role="alert">Không tải được dữ liệu.<button onClick={retry}>Thử lại</button></div>
}
function Skeleton({ label }: { label: string }) {
  return <div className="tt-skeleton" role="status" aria-label={label}><span /><span /><span /></div>
}
const metrics = [
  ['like_count', 'Lượt thích', '#247d73'],
  ['comment_count_reported', 'Bình luận', '#6678b6'],
  ['share_count', 'Chia sẻ', '#df994b'],
] as const

export function KeywordInteractionChart({ groups, selected, onSelect }: {
  groups: KeywordBubble[]; selected: string; onSelect: (keyword: string) => void
}) {
  const ranked = [...groups].sort((a, b) =>
    b.total_interactions - a.total_interactions || a.keyword.localeCompare(b.keyword, 'vi')).slice(0, 5)
  const max = Math.max(1, ...ranked.flatMap(group => metrics.map(([key]) => group[key])))
  return <section className="tt-panel" aria-label="Tương tác theo từ khóa">
    <div className="tt-panel-heading flex-wrap">
      <h3>Top 5 từ khóa theo tổng tương tác</h3>
      <div className="flex flex-wrap gap-4 text-xs">
        {metrics.map(([key, label, color]) => <span key={key} className="inline-flex items-center gap-1.5">
          <i className="size-2.5 rounded-sm" style={{ background: color }} />{label}
        </span>)}
      </div>
    </div>
    {!ranked.length ? <p className="tt-message" role="status">Chưa đủ video hợp lệ để so sánh nhóm.</p> :
      <div className="overflow-x-auto pt-4">
        <ol aria-label="Xếp hạng từ khóa" className="grid min-w-[560px] gap-2"
          style={{ gridTemplateColumns: 'repeat(' + ranked.length + ', minmax(0, 1fr))' }}>
          {ranked.map((group, index) => <li key={group.keyword}>
            <button type="button" aria-pressed={selected === group.keyword}
              aria-label={group.keyword + ' · ' + exact(group.total_interactions) + ' lượt tương tác'}
              aria-describedby={'social-breakdown-' + index}
              className="group relative block w-full rounded-xl pb-3 text-sm hover:bg-slate-50 focus-visible:bg-slate-50 aria-pressed:bg-teal-50"
              onClick={() => onSelect(group.keyword)}>
              <span className="flex h-60 flex-col items-center justify-end border-b border-slate-200">
                <strong className="mb-2 tabular-nums">Tổng {exact(group.total_interactions)}</strong>
                <span className="flex h-[200px] w-4/5 max-w-32 items-end gap-1.5" aria-hidden="true">
                  {metrics.map(([key, , color]) => <span key={key} data-metric={key}
                    className="flex-1 rounded-t-sm"
                    style={{ height: 100 * group[key] / max + '%', minHeight: group[key] > 0 ? 1 : 0, background: color }} />)}
                </span>
              </span>
              <span className="mt-3 block break-words px-1 font-medium">{group.keyword}</span>
              <span id={'social-breakdown-' + index} role="tooltip"
                className={'pointer-events-none absolute top-10 z-10 hidden w-52 rounded-xl bg-slate-900 p-3 text-left text-xs text-white shadow-lg group-hover:block group-focus-visible:block ' +
                  (index === 0 ? 'left-0' : index === ranked.length - 1 ? 'right-0' : 'left-1/2 -translate-x-1/2')}>
                <strong className="mb-2 block">{exact(group.total_video_count)} video</strong>
                {metrics.map(([key, label]) => <span key={key} className="flex justify-between gap-2 py-1">
                  {label}<b>{exact(group[key])}</b>
                </span>)}
              </span>
            </button>
          </li>)}
        </ol>
      </div>}
  </section>
}

function CommentContext({ term }: { term?: DashboardTerm }) {
  return <aside className="tt-panel tt-comments" aria-label="Bình luận liên quan">
    <div className="tt-panel-heading"><h3>Bình luận liên quan</h3><InfoNote text="Các bình luận mẫu được lưu từ nguồn thu thập, không phải toàn bộ bình luận. Tỷ lệ dùng số bình luận thu thập trong phạm vi đã chọn, khác với bộ đếm bình luận trên video. Chủ đề là gợi ý từ cụm từ, không phải cảm xúc." /></div>
    <div className="tt-comments-scroll">
      {!term ? <p className="tt-message">Chọn một cụm từ để đọc bình luận.</p> : <>
        <h4>“{term.term}”</h4>
        <div className="tt-context-stats"><span><strong>{exact(term.comment_count)}</strong>Bình luận</span><span><strong>{exact(term.video_count)}</strong>Video đề cập</span>
          <span><strong>{term.comment_share === null ? '—' : `${(term.comment_share * 100).toLocaleString('vi-VN', { maximumFractionDigits: 1 })}%`}</strong>Tỷ lệ đề cập</span></div>
        {!term.evidence_sample.length ? <p className="tt-message">Chưa có bình luận mẫu.</p> : term.evidence_sample.map(sample => {
          const url = videoUrl(sample.content_url)
          return <blockquote key={sample.comment_sk}><p>{sample.comment_text}</p>{url && <a href={url} target="_blank" rel="noopener noreferrer" aria-label="Mở video nguồn" title="Mở video nguồn"><ExternalLink size={15} /></a>}</blockquote>
        })}
      </>}
    </div>
  </aside>
}

export function TikTokDashboard() {
  const [filters, setFilters] = useState({ province: '', keyword: '' })
  const [termName, setTermName] = useState('')
  const [view, setView] = useState<'cloud' | 'ranking'>('cloud')
  const [options, setOptions] = useState({ limit: 25, minimum: 1, min_videos: 2, topic: 'all' })
  const params = new URLSearchParams({ ...filters, limit: '1' })
  const termParams = new URLSearchParams({ ...filters, ...Object.fromEntries(Object.entries(options).map(([k, v]) => [k, String(v)])) })
  const data = useQuery({ queryKey: ['tiktok-dashboard', params.toString()], queryFn: ({ signal }) => getTikTokDashboard(params, signal),
    placeholderData: previous => previous?.province === filters.province ? previous : undefined })
  const terms = useQuery({ queryKey: ['tiktok-dashboard-terms', termParams.toString()], queryFn: ({ signal }) => getTikTokDashboardTerms(termParams, signal) })
  const update = (next: typeof filters) => { setFilters(next); setTermName('') }
  const choose = (keyword: string) => update({ ...filters, keyword: filters.keyword === keyword ? '' : keyword })
  const items = terms.data?.items ?? []
  const active = items.find(term => term.term === termName)
  const summary = data.isPlaceholderData ? undefined : data.data?.summary
  const kpis = [
    { label: 'Video', value: summary?.video_count, note: 'Video riêng biệt theo mã nguồn.' },
    { label: 'Lượt thích', value: summary?.like_count, note: `${summary?.like_count_known_videos ?? 0}/${summary?.video_count ?? 0} video có bộ đếm lượt thích.` },
    { label: 'Bình luận', value: summary?.comment_count_reported, note: `${summary?.comment_count_reported_known_videos ?? 0}/${summary?.video_count ?? 0} video có bộ đếm bình luận.` },
    { label: 'Chia sẻ', value: summary?.share_count, note: `${summary?.share_count_known_videos ?? 0}/${summary?.video_count ?? 0} video có bộ đếm chia sẻ.` },
  ]
  return <section className="tt-dashboard" aria-label="Phân tích mạng xã hội">
    <header className="tt-header"><div className="tt-heading"><h2>Mạng xã hội</h2><span className="text-xs text-muted">Nguồn TikTok</span><InfoNote text="Dữ liệu video đã thu thập, không đại diện toàn bộ TikTok. Tỉnh là mục tiêu thu thập, chưa xác minh vị trí video. Chỉ số thiếu giữ trống; tổng chỉ cộng các bộ đếm đã biết. Các nhóm có thể chứa cùng video." /></div>
      <div className="tt-filters"><label><span className="sr-only">Tỉnh thành TikTok</span><select aria-label="Tỉnh thành TikTok" value={filters.province} onChange={e => update({ province: e.target.value, keyword: '' })}>
        <option value="">Toàn quốc</option>{(data.data?.provinces ?? (filters.province ? [filters.province] : [])).map(p => <option key={p}>{p}</option>)}</select></label>
        <label><span className="sr-only">Từ khóa TikTok</span><select aria-label="Từ khóa TikTok" value={filters.keyword} onChange={e => update({ ...filters, keyword: e.target.value })}><option value="">Tất cả từ khóa</option>
          {(data.data?.keywords ?? (filters.keyword ? [filters.keyword] : [])).map(k => <option key={k}>{k}</option>)}</select></label>
        <button className="tt-icon" aria-label="Đặt lại bộ lọc TikTok" title="Đặt lại bộ lọc" onClick={() => { update({ province: '', keyword: '' }); setOptions({ limit: 25, minimum: 1, min_videos: 2, topic: 'all' }) }}><RotateCcw size={17} /></button>
      </div>
    </header>
    {(filters.province || filters.keyword) && <div className="tt-chips">{filters.province && <button onClick={() => update({ province: '', keyword: '' })}>{filters.province}<X size={12} aria-label="Bỏ lọc tỉnh" /></button>}{filters.keyword && <button onClick={() => update({ ...filters, keyword: '' })}>{filters.keyword}<X size={12} aria-label="Bỏ lọc từ khóa" /></button>}</div>}
    <div className="tt-kpis">{kpis.map(kpi => <div key={kpi.label}><div className="tt-kpi-label">{kpi.label}<InfoNote text={kpi.note} /></div>
      {data.isPending || data.isPlaceholderData ? <span className="tt-kpi-skeleton" /> : <strong title={exact(kpi.value ?? null)}>{compactCount(kpi.value ?? null)}</strong>}</div>)}</div>
    {data.isPending ? <Skeleton label="Đang tải tương tác TikTok" /> : data.isError ? <Failure retry={() => void data.refetch()} /> : <KeywordInteractionChart groups={data.data.groups} selected={filters.keyword} onSelect={choose} />}
    <div className="tt-word-row">
      <section className="tt-panel tt-words" aria-label="Chủ đề được nhắc đến"><div className="tt-panel-heading"><h3>{filters.province ? 'Cụm từ đặc trưng · ' + filters.province : 'Cụm từ phổ biến'}</h3>
        <div className="tt-tools"><InfoNote text="Chọn tỉnh để ưu tiên cụm từ đặc trưng theo TF-IDF. Cỡ chữ và thanh xếp hạng thể hiện số bình luận. Màu gợi ý chủ đề." />
          <button className="tt-icon" aria-label="Xem Word Cloud" aria-pressed={view === 'cloud'} onClick={() => setView('cloud')}><Cloud size={17} /></button>
          <button className="tt-icon" aria-label="Xem Ranking" aria-pressed={view === 'ranking'} onClick={() => setView('ranking')}><BarChart3 size={17} /></button>
          <details className="tt-settings"><summary className="tt-icon" aria-label="Cài đặt chủ đề" title="Cài đặt"><Settings2 size={17} /></summary><div>
            <label>Số cụm từ<select value={options.limit} onChange={e => { setOptions({ ...options, limit: Number(e.target.value) }); setTermName('') }}>{[15, 25, 50].map(n => <option key={n} value={n}>{n}</option>)}</select></label>
            <label>Bình luận tối thiểu<select value={options.minimum} onChange={e => { setOptions({ ...options, minimum: Number(e.target.value) }); setTermName('') }}>{[1, 3, 5, 10].map(n => <option key={n}>{n}</option>)}</select></label>
            <label>Video tối thiểu<select value={options.min_videos} onChange={e => { setOptions({ ...options, min_videos: Number(e.target.value) }); setTermName('') }}>{[1, 2, 3, 5].map(n => <option key={n}>{n}</option>)}</select></label>
            <label>Chủ đề<select value={options.topic} onChange={e => { setOptions({ ...options, topic: e.target.value }); setTermName('') }}>{topics.map(([code, label]) => <option key={code} value={code}>{label}</option>)}</select></label>
          </div></details>
        </div></div>
        {terms.isPending ? <Skeleton label="Đang tải chủ đề TikTok" /> : terms.isError ? <Failure retry={() => void terms.refetch()} /> : !items.length ? <p className="tt-message" role="status">Chưa có chủ đề phù hợp.</p> : view === 'cloud' ?
          <RectangularWordCloud height={360} colorForTerm={item => topicColors[items.find(t => t.term === item.term)?.topic_codes[0] ?? 'unclassified'] ?? TEAL}
            items={items.map(term => ({ ...term, term_sk: term.term }))} selectedId={termName} onSelect={setTermName} /> :
          <div className="tt-ranking">{[...items].sort((a, b) => b.comment_count - a.comment_count).map((term, index) => <button key={term.term} aria-pressed={termName === term.term} onClick={() => setTermName(term.term)}><span>{index + 1}</span><span>{term.term}<i style={{ width: `${term.comment_count / Math.max(...items.map(t => t.comment_count)) * 100}%`, background: topicColors[term.topic_codes[0]] ?? TEAL }} /></span><strong>{compactCount(term.comment_count)}</strong></button>)}</div>}
      </section>
      <CommentContext term={active} />
    </div>
  </section>
}
