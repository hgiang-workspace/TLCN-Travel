import { useEffect, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { ArrowUpRight, BarChart3, Cloud, MessageSquare, Pin, Search, X } from 'lucide-react'
import { DataNotes } from '../../shared/components/UI'
import { formatCount } from '../../shared/format'
import { explorerParams, getCommentExplorer, getCommentGroups, getTermVideos, metricLabels, metricValue } from '../../api/commentExplorer'
import type { CommentGroup, ExplorerMetric, ExplorerTerm, TermSide } from '../../api/commentExplorer'
import { RectangularWordCloud } from './RectangularWordCloud'
import type { CloudTerm } from './wordCloudLayout'
import './comment-explorer.css'

function GroupPicker({ label, groups, current, blocked, onChange }: {
  label: string; groups: CommentGroup[]; current: CommentGroup; blocked?: string; onChange: (id: string) => void
}) {
  const provinces = [...new Set(groups.map(g => g.target_province_raw))].sort((a, b) => a.localeCompare(b, 'vi'))
  const local = groups.filter(g => g.target_province_raw === current.target_province_raw)
  return <fieldset className="wc-group-picker"><legend>{label}</legend>
    <label>Địa phương mục tiêu<select value={current.target_province_raw} onChange={event => {
      const choices = groups.filter(g => g.target_province_raw === event.target.value && g.group_id !== blocked)
      const next = choices.find(g => g.scope_type === 'province') ?? choices[0]
      if (next) onChange(next.group_id)
    }}>{provinces.map(province => <option key={province} value={province} disabled={!groups.some(g => g.target_province_raw === province && g.group_id !== blocked)}>{province}</option>)}</select></label>
    <label>Phạm vi thu thập<select value={current.group_id} onChange={event => onChange(event.target.value)}>
      {local.map(g => <option key={g.group_id} value={g.group_id} disabled={g.group_id === blocked}>{g.scope_type === 'province' ? 'Tất cả từ khóa trong tỉnh' : g.keyword_raw}</option>)}
    </select></label>
  </fieldset>
}

function Retry({ text, onRetry }: { text: string; onRetry: () => void }) {
  return <div className="wc-message" role="alert"><p>{text}</p><button className="chip" onClick={onRetry}>Thử lại</button></div>
}

function Evidence({ side }: { side: TermSide }) {
  return <div className="wc-evidence"><h5>Đọc bình luận gốc</h5><p className="wc-caption">Tối đa 2 bình luận mẫu; không đại diện toàn bộ ngữ cảnh.</p>
    {!side.evidence_sample.length ? <p className="wc-caption">Chưa có mẫu bằng chứng cho từ trong nhóm này.</p> : side.evidence_sample.map(sample => <blockquote key={sample.comment_sk}>
      <MessageSquare size={16} aria-hidden="true" /><p>{sample.comment_text}</p>
      {sample.content_url && /^https?:\/\//i.test(sample.content_url) && <a href={sample.content_url} target="_blank" rel="noopener noreferrer">Mở video nguồn <ArrowUpRight size={13} /></a>}
    </blockquote>)}
  </div>
}

export function CommentWordCloud() {
  const [aId, setAId] = useState(''), [bId, setBId] = useState('')
  const [compare, setCompare] = useState(false)
  const [metric, setMetric] = useState<ExplorerMetric>('share')
  const [topic, setTopic] = useState('all'), [limit, setLimit] = useState(30), [minimum, setMinimum] = useState(1)
  const [search, setSearch] = useState(''), [q, setQ] = useState('')
  const [view, setView] = useState<'cloud' | 'ranking'>('cloud')
  const [pinned, setPinned] = useState(''), [selectedSide, setSelectedSide] = useState(0)
  useEffect(() => { const timer = window.setTimeout(() => setQ(search.trim()), 250); return () => window.clearTimeout(timer) }, [search])
  const groups = useQuery({ queryKey: ['tiktok-comment-term-groups'], queryFn: ({ signal }) => getCommentGroups(signal) })
  const available = groups.data?.items ?? []
  const a = available.find(g => g.group_id === aId) ?? available.find(g => g.scope_type === 'province') ?? available[0]
  const b = available.find(g => g.group_id === bId && g.group_id !== a?.group_id)
    ?? available.find(g => g.scope_type === 'province' && g.target_province_raw !== a?.target_province_raw)
    ?? available.find(g => g.group_id !== a?.group_id)
  const params = explorerParams(a?.group_id ?? '', compare ? b?.group_id : undefined, metric, topic, limit, minimum, q)
  const query = useQuery({ queryKey: ['comment-explorer', params.toString()], enabled: Boolean(a && (!compare || b)), queryFn: ({ signal }) => getCommentExplorer(params, signal) })
  const result = query.data
  const active = result?.items.find(item => item.term === pinned) ?? result?.items[0]
  const sideIndex = compare && selectedSide === 1 ? 1 : 0
  const activeSide = active?.sides[sideIndex], activeGroup = result?.groups[sideIndex]
  const videos = useQuery({
    queryKey: ['comment-explorer-videos', result?.gold_build_id, activeGroup?.group_id, activeSide?.term_sk],
    enabled: Boolean(activeGroup && activeSide && activeSide.comment_count > 0),
    queryFn: ({ signal }) => getTermVideos(activeGroup!.group_id, activeSide!.term_sk, signal),
  })
  const busy = query.isPending || search.trim() !== q
  const choose = (term: string, side: number) => { setPinned(term); setSelectedSide(side) }
  const pickGroup = (id: string, side: number) => { (side === 0 ? setAId : setBId)(id); setPinned('') }
  const cloudItems = (side: number): CloudTerm[] => (result?.items ?? []).filter(item => item.sides[side]?.comment_count > 0).map(item => ({ ...item.sides[side], term: item.term, weight: item.values[side] }))
  return <article className="wc-workbench" aria-label="Khám phá và so sánh từ khóa bình luận">
    <header className="wc-header"><div><p className="wc-eyebrow"><span />TIKTOK · COMMENT EXPLORER</p><h3>Đằng sau những lời bình.</h3><p>Khám phá chủ đề, đối chiếu nhóm và đọc ngữ cảnh thực.</p></div>
      <div className="wc-mode" role="group" aria-label="Chế độ khám phá"><button aria-pressed={!compare} onClick={() => setCompare(false)}>Một nhóm</button><button aria-pressed={compare} onClick={() => setCompare(true)} disabled={available.length < 2}>So sánh hai nhóm</button></div>
    </header>
    {groups.isPending ? <p className="wc-message" role="status">Đang tải nhóm bình luận…</p> : groups.isError ? <Retry text="Không tải được nhóm thu thập." onRetry={() => void groups.refetch()} /> : !a ? <p className="wc-message" role="status">Chưa có nhóm bình luận để khám phá.</p> : <>
      <div className={`wc-selectors ${compare ? 'wc-compare' : ''}`}><GroupPicker label={compare ? 'Nhóm A' : 'Nhóm thu thập'} groups={available} current={a} onChange={id => pickGroup(id, 0)} />
        {compare && b && <GroupPicker label="Nhóm B" groups={available} current={b} blocked={a.group_id} onChange={id => pickGroup(id, 1)} />}</div>
      <div className="wc-toolbar"><label>Thước đo<select value={metric} onChange={e => setMetric(e.target.value as ExplorerMetric)}>{Object.entries(metricLabels).map(([value, label]) => <option key={value} value={value}>{label}</option>)}</select></label>
        <label>Số từ<select value={limit} onChange={e => setLimit(Number(e.target.value))}>{[10, 20, 30, 50].map(n => <option key={n} value={n}>{n} từ</option>)}</select></label>
        <label>Tối thiểu<select value={minimum} onChange={e => setMinimum(Number(e.target.value))}>{[1, 3, 5, 10].map(n => <option key={n} value={n}>{n} bình luận</option>)}</select></label>
        <label className="wc-search"><Search size={16} /><span className="sr-only">Tìm từ trong nhóm</span><input value={search} onChange={e => setSearch(e.target.value)} placeholder="Tìm từ hoặc cụm từ…" maxLength={100} />{search && <button aria-label="Xóa tìm kiếm" onClick={() => setSearch('')}><X size={14} /></button>}</label>
      </div>
      <div className="wc-topics" role="group" aria-label="Chủ đề gợi ý"><button aria-pressed={topic === 'all'} onClick={() => setTopic('all')}>Tất cả</button>
        {(result?.topics ?? [{ code: 'cost', label: 'Giá cả' }, { code: 'transport', label: 'Di chuyển' }, { code: 'food', label: 'Ăn uống' }, { code: 'stay', label: 'Lưu trú' }, { code: 'experience', label: 'Trải nghiệm' }, { code: 'unclassified', label: 'Chưa phân loại' }]).map(t => <button key={t.code} aria-pressed={topic === t.code} onClick={() => setTopic(t.code)}>{t.label}</button>)}
      </div><p className="wc-caption wc-topic-note">Chủ đề gợi ý theo cụm từ, có thể có nhiều nhãn; không xác định cảm xúc hay ý định. Từ chưa đủ căn cứ nằm ở “Chưa phân loại”.</p>
      {busy ? <div className="wc-message wc-loading" role="status"><Cloud size={32} /><p>Đang sắp xếp góc nhìn của bạn…</p></div> : query.isError ? <Retry text="Không tải được dữ liệu khám phá bình luận." onRetry={() => void query.refetch()} /> : !result?.items.length ? <div className="wc-message" role="status"><Search size={28} /><p>Không có từ phù hợp với bộ lọc này.</p><button className="chip" onClick={() => { setTopic('all'); setMinimum(1); setSearch('') }}>Đặt lại bộ lọc</button></div> : <>
        <div className="wc-results-heading"><p><strong>{result.items.length}</strong> / {formatCount(result.matching_term_count)} từ phù hợp <span>· cùng thước đo{compare ? ', cùng tỷ lệ cỡ chữ hai nhóm' : ''}</span></p><div className="wc-view" role="group" aria-label="Cách xem từ khóa"><button aria-pressed={view === 'cloud'} onClick={() => setView('cloud')}><Cloud size={15} />Cloud</button><button aria-pressed={view === 'ranking'} onClick={() => setView('ranking')}><BarChart3 size={15} />Xếp hạng</button></div></div>
        <div className="wc-body"><div className="wc-visuals"><div className={compare ? 'wc-panes wc-compare' : 'wc-panes'}>
          {result.groups.map((group, side) => <section className={`wc-pane wc-side-${side}`} key={group.group_id} aria-label={`Từ khóa nhóm ${side === 0 ? 'A' : 'B'}`}>
            <div className="wc-pane-title"><span className="wc-side-label">{compare ? side === 0 ? 'A' : 'B' : '01'}</span><div><h4>{group.target_province_raw}</h4><p>{group.scope_type === 'province' ? 'Tất cả từ khóa trong tỉnh' : group.keyword_raw}</p></div></div>
            <div className="wc-group-stats"><span><strong>{formatCount(group.total_comment_count)}</strong>bình luận trong nhóm</span><span><strong>{formatCount(group.total_video_count)}</strong>video có bình luận</span></div>
            {view === 'cloud' ? <RectangularWordCloud items={cloudItems(side)} maximum={result.scale_max} fixedScale={compare ? 0.85 : 1} valueLabel={metricLabels[metric]} formatWeight={value => metricValue(value, metric)} selectedId={active?.term === pinned ? active.sides[side].term_sk : undefined} onSelect={id => { const term = result.items.find(item => item.sides[side].term_sk === id); if (term) choose(term.term, side) }} /> : <div className="wc-ranks" aria-label={`Xếp hạng nhóm ${side === 0 ? 'A' : 'B'}`}>
              {[...result.items].sort((x, y) => y.values[side] - x.values[side] || x.term.localeCompare(y.term, 'vi')).map((term, i) => <button key={term.term} aria-pressed={term.term === pinned} onClick={() => choose(term.term, side)}><span className="wc-rank-number">{String(i + 1).padStart(2, '0')}</span><span className="wc-rank-term">{term.term}<i><b style={{ width: `${term.values[side] / result.scale_max * 100}%` }} /></i></span><strong>{metricValue(term.values[side], metric)}</strong></button>)}
            </div>}<p className="wc-caption">Chữ lớn hơn = {metricLabels[metric].toLocaleLowerCase('vi')} cao hơn. Màu chỉ phân biệt từ.</p>
          </section>)}
        </div>{compare && <p className="wc-comparison-note">Tỷ lệ dùng toàn bộ bình luận của từng nhóm làm mẫu số. Ngưỡng tối thiểu áp dụng ở ít nhất một nhóm; bên còn lại vẫn hiện đúng số đếm. Hai nhóm có thể giao nhau; không cộng hoặc xem là hai mẫu độc lập.</p>}
          <ComparisonTable items={result.items} groups={result.groups} onSelect={term => choose(term, 0)} />
        </div>
          {active && activeSide && activeGroup && <aside className="wc-detail" aria-label="Ngữ cảnh và phân bố từ đang chọn">
            <div className="wc-detail-heading"><span><Pin size={14} />{active.term === pinned ? 'ĐANG GHIM' : 'KHÁM PHÁ MỘT TỪ'}</span>{pinned && <button aria-label="Bỏ ghim từ" onClick={() => setPinned('')}><X size={15} /></button>}</div><h4>“{active.term}”</h4>
            {compare && <div className="wc-side-tabs" role="group" aria-label="Ngữ cảnh theo nhóm">{result.groups.map((g, i) => <button key={g.group_id} aria-pressed={sideIndex === i} onClick={() => setSelectedSide(i)}>Nhóm {i === 0 ? 'A' : 'B'}</button>)}</div>}
            <p className="wc-detail-scope">{activeGroup.target_province_raw} · {activeGroup.keyword_raw ?? 'Tất cả từ khóa'}</p>
            <div className="wc-term-stats"><strong>{metricValue(activeSide.comment_share, 'share')}<small>bình luận trong nhóm nhắc đến</small></strong><p>{formatCount(activeSide.comment_count)} bình luận · {formatCount(activeSide.video_count)} video</p></div>
            {activeSide.comment_count === 0 ? <p className="wc-caption">Không ghi nhận từ này trong nhóm đang chọn.</p> : <>
              <div className="wc-distribution"><h5>Từ này tập trung ở đâu?</h5>
                {videos.isPending ? <p role="status" className="wc-caption">Đang tải phân bố theo video…</p> : videos.isError ? <Retry text="Chưa tải được phân bố video." onRetry={() => void videos.refetch()} /> : videos.data && <>
                  <div className="wc-concentration"><span><b>{metricValue(videos.data.top_video_share, 'share')}</b>từ video nhiều nhất</span><span><b>{metricValue(videos.data.top_five_share, 'share')}</b>từ 5 video nhiều nhất</span></div><p className="wc-caption">Tỷ lệ trên {formatCount(videos.data.total_comment_count)} bình luận chứa từ này.</p>
                  <ol className="wc-video-list">{videos.data.items.map((video, i) => <li key={video.video_sk}><div><span>Video {i + 1}</span><strong>{formatCount(video.comment_count)} · {metricValue(video.comment_share, 'share')}</strong></div><i><b style={{ width: `${video.comment_share * 100}%` }} /></i>{video.content_url && /^https?:\/\//i.test(video.content_url) && <a href={video.content_url} target="_blank" rel="noopener noreferrer">Xem nguồn <ArrowUpRight size={12} /></a>}</li>)}</ol>
                  {videos.data.remaining_video_count > 0 && <p className="wc-caption">Còn {formatCount(videos.data.remaining_comment_count)} bình luận trên {videos.data.remaining_video_count} video khác.</p>}
                </>}
              </div><Evidence side={activeSide} />
            </>}
          </aside>}
        </div>
      </>}
    </>}
    <DataNotes><p>Tỉnh và từ khóa là mục tiêu thu thập, không xác minh nơi ở của người bình luận hoặc vị trí từng video. Một bình luận có thể nhắc nhiều từ; các tỷ lệ không cộng thành 100%. Tần suất không phải mức hài lòng hay mức phổ biến của toàn bộ du khách.</p></DataNotes>
  </article>
}

function ComparisonTable({ items, groups, onSelect }: { items: ExplorerTerm[]; groups: CommentGroup[]; onSelect: (term: string) => void }) {
  return <details className="wc-table"><summary>Xem bảng số liệu {groups.length === 2 ? 'và chênh lệch A − B' : ''}</summary><div className="wc-table-scroll"><table><caption className="sr-only">Số bình luận và tỷ lệ theo từng nhóm thu thập</caption><thead><tr><th scope="col">Từ / cụm từ</th>{groups.map((group, i) => <th scope="col" key={group.group_id}>{groups.length === 2 ? `Nhóm ${i === 0 ? 'A' : 'B'}` : 'Bình luận'}</th>)}{groups.length === 2 && <th scope="col">A − B (điểm %)</th>}</tr></thead>
    <tbody>{items.map(item => <tr key={item.term}><th scope="row"><button onClick={() => onSelect(item.term)}>{item.term}</button></th>{item.sides.map((side, i) => <td key={i}>{formatCount(side.comment_count)} <small>{metricValue(side.comment_share, 'share')}</small></td>)}{groups.length === 2 && <td>{item.delta_percentage_points !== null ? `${item.delta_percentage_points > 0 ? '+' : ''}${item.delta_percentage_points.toLocaleString('vi-VN', { maximumFractionDigits: 1 })}` : '—'}</td>}</tr>)}</tbody></table></div></details>
}
