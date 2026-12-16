import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { BarChart3, Cloud, ExternalLink, Info, RotateCcw, Settings2, X } from 'lucide-react'
import {
  Bar, BarChart, CartesianGrid, Cell, LabelList, ReferenceLine, ResponsiveContainer,
  Scatter, ScatterChart, Tooltip, XAxis, YAxis, ZAxis,
} from 'recharts'
import {
  compactCount, getTikTokDashboard, getTikTokDashboardTerms, middle,
} from '../../api/tiktokDashboard'
import type { DashboardTerm, KeywordBubble } from '../../api/tiktokDashboard'
import { RectangularWordCloud } from './RectangularWordCloud'
import { videoUrl } from './collectedTikTok'
import './tiktok-dashboard.css'

const TEAL = '#33857c'
const ORANGE = '#c5793c'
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
function BubbleTip({ active, payload }: { active?: boolean; payload?: { payload?: KeywordBubble }[] }) {
  const group = payload?.[0]?.payload
  if (!active || !group) return null
  return <div className="tt-tooltip"><strong>{group.keyword}</strong>
    <span>{exact(group.valid_video_count)} video hợp lệ / {exact(group.total_video_count)} video</span>
    <span>Trung vị thích: {exact(group.median_likes)}</span>
    <span>Trung vị chia sẻ: {exact(group.median_shares)}</span>
    <span>Trung vị bình luận: {exact(group.median_comments)}</span></div>
}

export function KeywordInteractionChart({ groups, selected, onSelect }: {
  groups: KeywordBubble[]; selected: string; onSelect: (keyword: string) => void
}) {
  const highlights = new Set([...groups].sort((a, b) =>
    b.median_likes + b.median_shares - a.median_likes - a.median_shares || a.keyword.localeCompare(b.keyword))
    .slice(0, 5).map(g => g.keyword))
  const data = groups.map(group => ({ ...group, label: highlights.has(group.keyword) ? group.keyword : '' }))
  const pick = (entry: unknown) => {
    const item = entry as { keyword?: string; payload?: { keyword?: string } }
    const name = item.keyword ?? item.payload?.keyword
    if (name) onSelect(name)
  }
  const dots = data.map(group => <Cell key={group.keyword}
    fill={selected === group.keyword ? ORANGE : TEAL}
    fillOpacity={selected && selected !== group.keyword ? 0.24 : 0.8} />)
  return <section className="tt-panel" aria-label="Tương tác theo nhóm từ khóa">
    <div className="tt-panel-heading"><h3>Tương tác theo nhóm từ khóa</h3><InfoNote text="Mỗi nhóm cần ít nhất 3 video đủ lượt thích, chia sẻ và bình luận. Trung vị dùng toàn bộ video hợp lệ, không phụ thuộc trang dữ liệu. Trục ngang: thích/video; trục dọc: chia sẻ/video; diện tích: bình luận/video. Dưới 5 nhóm dùng thanh ngang theo lượt thích. Đường nét đứt là trung vị các nhóm khi có ít nhất 10 nhóm." /></div>
    {!data.length ? <p className="tt-message" role="status">Chưa đủ video hợp lệ để so sánh nhóm.</p> : <>
      <div className="tt-chart" data-testid={data.length < 5 ? 'keyword-bars' : 'keyword-bubbles'}>
        <ResponsiveContainer width="100%" height="100%">
          {data.length < 5 ? <BarChart data={data} layout="vertical" margin={{ left: 8, right: 24, bottom: 20, top: 16 }}>
            <CartesianGrid horizontal={false} strokeDasharray="3 3" stroke="#e7ece7" />
            <XAxis type="number" tickFormatter={compactCount} tick={{ fontSize: 11 }} label={{ value: 'Trung vị lượt thích / video', position: 'bottom', fontSize: 11 }} />
            <YAxis type="category" dataKey="keyword" width={125} tick={{ fontSize: 11 }} tickFormatter={value => String(value).length > 22 ? String(value).slice(0, 21) + '…' : String(value)} />
            <Tooltip content={<BubbleTip />} />
            <Bar dataKey="median_likes" minPointSize={8} maxBarSize={38} onClick={pick} cursor="pointer">{dots}</Bar>
          </BarChart> : <ScatterChart margin={{ top: 30, right: 38, bottom: 25, left: 10 }}>
            <CartesianGrid strokeDasharray="3 3" stroke="#e7ece7" />
            <XAxis type="number" dataKey="median_likes" name="Trung vị lượt thích" domain={[0, 'auto']} tickFormatter={compactCount} tick={{ fontSize: 11 }} label={{ value: 'Trung vị lượt thích / video', position: 'bottom', fontSize: 11 }} />
            <YAxis type="number" dataKey="median_shares" name="Trung vị chia sẻ" domain={[0, 'auto']} tickFormatter={compactCount} tick={{ fontSize: 11 }} label={{ value: 'Trung vị chia sẻ / video', angle: -90, position: 'insideLeft', fontSize: 11 }} />
            <ZAxis type="number" dataKey="median_comments" name="Trung vị bình luận" range={[100, 1300]} domain={[0, 'auto']} />
            <Tooltip content={<BubbleTip />} />
            {groups.length >= 10 && <ReferenceLine x={middle(groups.map(g => g.median_likes))} stroke={TEAL} strokeDasharray="5 5" />}
            {groups.length >= 10 && <ReferenceLine y={middle(groups.map(g => g.median_shares))} stroke={TEAL} strokeDasharray="5 5" />}
            <Scatter data={data} onClick={pick} cursor="pointer" isAnimationActive={false}>
              {dots}<LabelList dataKey="label" position="top" style={{ fontSize: 10, fill: '#55665d' }} />
            </Scatter>
          </ScatterChart>}
        </ResponsiveContainer>
      </div>
      <div className="tt-keyboard-groups" aria-label="Chọn nhóm từ khóa bằng bàn phím">{groups.map(group =>
        <button key={group.keyword} aria-pressed={selected === group.keyword} onClick={() => onSelect(group.keyword)}>{group.keyword}</button>)}</div>
    </>}
  </section>
}

function CommentContext({ term }: { term?: DashboardTerm }) {
  return <aside className="tt-panel tt-comments" aria-label="Bình luận liên quan">
    <div className="tt-panel-heading"><h3>Bình luận liên quan</h3><InfoNote text="Các bình luận mẫu được lưu từ nguồn thu thập, không phải toàn bộ bình luận. Tỷ lệ dùng số bình luận thu thập trong phạm vi đã chọn, khác với bộ đếm bình luận trên video. Chủ đề là gợi ý từ cụm từ, không phải cảm xúc." /></div>
    <div className="tt-comments-scroll">
      {!term ? <p className="tt-message">Chọn một từ để đọc bình luận.</p> : <>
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
  const [options, setOptions] = useState({ limit: 25, minimum: 1, min_videos: 1, topic: 'all' })
  const [offset, setOffset] = useState(0)
  const params = new URLSearchParams({ ...filters, offset: String(offset), limit: '20' })
  const termParams = new URLSearchParams({ ...filters, ...Object.fromEntries(Object.entries(options).map(([k, v]) => [k, String(v)])) })
  const data = useQuery({ queryKey: ['tiktok-dashboard', params.toString()], queryFn: ({ signal }) => getTikTokDashboard(params, signal),
    placeholderData: previous => previous?.province === filters.province ? previous : undefined })
  const terms = useQuery({ queryKey: ['tiktok-dashboard-terms', termParams.toString()], queryFn: ({ signal }) => getTikTokDashboardTerms(termParams, signal) })
  const update = (next: typeof filters) => { setFilters(next); setTermName(''); setOffset(0) }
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
  return <section className="tt-dashboard" aria-label="Phân tích TikTok">
    <header className="tt-header"><div className="tt-heading"><h2>TikTok</h2><InfoNote text="Dữ liệu video đã thu thập, không đại diện toàn bộ TikTok. Tỉnh là mục tiêu thu thập, chưa xác minh vị trí video. Chỉ số thiếu giữ trống; tổng chỉ cộng các bộ đếm đã biết. Các nhóm có thể chứa cùng video." /></div>
      <div className="tt-filters"><label><span className="sr-only">Tỉnh thành TikTok</span><select aria-label="Tỉnh thành TikTok" value={filters.province} onChange={e => update({ province: e.target.value, keyword: '' })}>
        <option value="">Toàn quốc</option>{(data.data?.provinces ?? (filters.province ? [filters.province] : [])).map(p => <option key={p}>{p}</option>)}</select></label>
        <label><span className="sr-only">Từ khóa TikTok</span><select aria-label="Từ khóa TikTok" value={filters.keyword} onChange={e => update({ ...filters, keyword: e.target.value })}><option value="">Tất cả từ khóa</option>
          {(data.data?.keywords ?? (filters.keyword ? [filters.keyword] : [])).map(k => <option key={k}>{k}</option>)}</select></label>
        <button className="tt-icon" aria-label="Đặt lại bộ lọc TikTok" title="Đặt lại bộ lọc" onClick={() => { update({ province: '', keyword: '' }); setOptions({ limit: 25, minimum: 1, min_videos: 1, topic: 'all' }) }}><RotateCcw size={17} /></button>
      </div>
    </header>
    {(filters.province || filters.keyword) && <div className="tt-chips">{filters.province && <button onClick={() => update({ province: '', keyword: '' })}>{filters.province}<X size={12} aria-label="Bỏ lọc tỉnh" /></button>}{filters.keyword && <button onClick={() => update({ ...filters, keyword: '' })}>{filters.keyword}<X size={12} aria-label="Bỏ lọc từ khóa" /></button>}</div>}
    <div className="tt-kpis">{kpis.map(kpi => <div key={kpi.label}><div className="tt-kpi-label">{kpi.label}<InfoNote text={kpi.note} /></div>
      {data.isPending || data.isPlaceholderData ? <span className="tt-kpi-skeleton" /> : <strong title={exact(kpi.value ?? null)}>{compactCount(kpi.value ?? null)}</strong>}</div>)}</div>
    {data.isPending ? <Skeleton label="Đang tải tương tác TikTok" /> : data.isError ? <Failure retry={() => void data.refetch()} /> : <KeywordInteractionChart groups={data.data.groups} selected={filters.keyword} onSelect={choose} />}
    <div className="tt-word-row">
      <section className="tt-panel tt-words" aria-label="Chủ đề được nhắc đến"><div className="tt-panel-heading"><h3>Chủ đề được nhắc đến</h3>
        <div className="tt-tools"><InfoNote text="Cỡ chữ theo số bình luận đề cập. Ưu tiên cụm từ và từ xuất hiện trên nhiều video; bỏ từ dừng và từ đệm. Màu thể hiện chủ đề gợi ý. Từ có thể cùng xuất hiện trong một bình luận." />
          <button className="tt-icon" aria-label="Xem Word Cloud" aria-pressed={view === 'cloud'} onClick={() => setView('cloud')}><Cloud size={17} /></button>
          <button className="tt-icon" aria-label="Xem Ranking" aria-pressed={view === 'ranking'} onClick={() => setView('ranking')}><BarChart3 size={17} /></button>
          <details className="tt-settings"><summary className="tt-icon" aria-label="Cài đặt chủ đề" title="Cài đặt"><Settings2 size={17} /></summary><div>
            <label>Số từ<select value={options.limit} onChange={e => { setOptions({ ...options, limit: Number(e.target.value) }); setTermName('') }}>{[15, 25, 50].map(n => <option key={n} value={n}>{n}</option>)}</select></label>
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
    <details className="tt-panel tt-details"><summary>Dữ liệu chi tiết <span>{data.data && !data.isPlaceholderData ? exact(data.data.detail_total) + ' video' : ''}</span></summary>
      {data.isPending || data.isPlaceholderData ? <Skeleton label="Đang tải bảng TikTok" /> : data.isError ? <Failure retry={() => void data.refetch()} /> : !data.data.details.length ? <p className="tt-message">Chưa có video phù hợp.</p> : <>
        <div className="tt-table-scroll"><table><caption className="sr-only">Video trong phạm vi TikTok đang chọn</caption><thead><tr><th>Nội dung</th><th>Lượt thích</th><th>Bình luận</th><th>Chia sẻ</th><th><span className="sr-only">Nguồn</span></th></tr></thead><tbody>{data.data.details.map(video => {
          const url = videoUrl(video.source_url)
          return <tr key={video.source_video_id}><th>{video.description || 'Chưa có mô tả'}</th><td>{exact(video.like_count)}</td><td>{exact(video.comment_count_reported)}</td><td>{exact(video.share_count)}</td><td>{url && <a href={url} target="_blank" rel="noopener noreferrer" aria-label="Mở video nguồn"><ExternalLink size={15} /></a>}</td></tr>
        })}</tbody></table></div>
        <div className="tt-pagination"><button disabled={!offset} onClick={() => setOffset(Math.max(0, offset - 20))}>Trước</button><span>{offset + 1}–{Math.min(offset + 20, data.data.detail_total)} / {exact(data.data.detail_total)}</span><button disabled={offset + 20 >= data.data.detail_total} onClick={() => setOffset(offset + 20)}>Sau</button></div>
      </>}
    </details>
  </section>
}
