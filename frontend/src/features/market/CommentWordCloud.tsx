import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { Bar, BarChart, CartesianGrid, Cell, LabelList, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import { getJson } from '../../api/client'
import { formatCount } from '../../shared/format'

type Group = {
  group_id: string; scope_type: 'province' | 'keyword'; target_province_raw: string
  keyword_id: string | null; keyword_raw: string | null
  total_comment_count: number; total_video_count: number; eligible_term_count: number
}
type Term = {
  term_sk: string; term: string; comment_count: number; video_count: number; comment_share: number
  evidence_sample: { comment_sk: string; comment_text: string; content_url: string | null }[]
}
type Response = { items: Term[]; group: Group }
const colors = ['#287b73', '#5666a4', '#a16d25', '#9b5477', '#467946']

export function CommentWordCloud() {
  const [province, setProvince] = useState('')
  const [groupId, setGroupId] = useState('')
  const [limit, setLimit] = useState(10)
  const [minimum, setMinimum] = useState(1)
  const [selectedId, setSelectedId] = useState('')
  const [view, setView] = useState<'bars' | 'cloud'>('bars')
  const groups = useQuery({
    queryKey: ['tiktok-comment-term-groups'],
    queryFn: ({ signal }) => getJson<{ items: Group[] }>('/api/v1/social/comment-term-groups', undefined, signal),
  })
  const provinces = [...new Set((groups.data?.items ?? []).map(item => item.target_province_raw))].sort((a, b) => a.localeCompare(b, 'vi'))
  const currentProvince = provinces.includes(province) ? province : provinces[0] ?? ''
  const localGroups = (groups.data?.items ?? []).filter(item => item.target_province_raw === currentProvince)
  const currentGroup = localGroups.find(item => item.group_id === groupId) ?? localGroups.find(item => item.scope_type === 'province') ?? localGroups[0]
  const query = useQuery({
    queryKey: ['tiktok-group-comment-terms', currentGroup?.group_id, limit, minimum],
    enabled: Boolean(currentGroup),
    queryFn: ({ signal }) => getJson<Response>('/api/v1/social/group-comment-terms',
      new URLSearchParams({ group_id: currentGroup!.group_id, limit: String(limit), min_comments: String(minimum) }), signal),
  })
  const items = query.data?.items ?? []
  const selected = items.find(item => item.term_sk === selectedId) ?? items[0]
  const maxCount = Math.max(1, ...items.map(item => item.comment_count))
  const height = Math.max(240, items.length * 36 + 35)

  return <article className="min-w-0 rounded-3xl border border-line bg-white p-5 sm:p-7" aria-label="Từ khóa bình luận theo tỉnh và từ khóa thu thập">
    <p className="text-xs font-semibold uppercase tracking-widest text-muted">2.3 · TikTok · Bình luận theo nhóm video</p>
    <h3 className="mt-2 text-xl font-semibold">Ở nhóm video này, người xem nhắc đến điều gì?</h3>
    <p className="mt-3 text-sm text-muted">Chọn tỉnh và từ khóa thu thập. Thanh dài hơn = nhiều bình luận nhắc đến hơn. Bấm một từ để đọc ngữ cảnh nguồn.</p>
    {groups.isPending ? <p role="status" className="py-12 text-sm">Đang tải nhóm bình luận…</p>
      : groups.isError ? <div role="alert" className="py-10 text-sm">Không tải được nhóm. <button className="chip" onClick={() => void groups.refetch()}>Thử lại</button></div>
        : !currentGroup ? <p role="status" className="py-12 text-sm">Chưa có nhóm để hiển thị.</p>
          : <>
            <div className="mt-5 grid gap-3 text-sm">
              <label className="grid gap-1">Tỉnh mục tiêu thu thập
                <select className="min-w-0 w-full rounded-xl border border-line bg-slate-50 px-3 py-2" value={currentProvince}
                  onChange={event => { setProvince(event.target.value); setGroupId(''); setSelectedId('') }}>
                  {provinces.map(value => <option key={value} value={value}>{value}</option>)}
                </select>
              </label>
              <label className="grid gap-1">Từ khóa thu thập
                <select className="min-w-0 w-full rounded-xl border border-line bg-slate-50 px-3 py-2" value={currentGroup.group_id}
                  onChange={event => { setGroupId(event.target.value); setSelectedId('') }}>
                  {localGroups.map(item => <option key={item.group_id} value={item.group_id}>{item.scope_type === 'province' ? 'Tất cả từ khóa trong tỉnh' : item.keyword_raw}</option>)}
                </select>
              </label>
            </div>
            <div className="mt-4 grid grid-cols-2 gap-3 rounded-xl bg-brand-soft p-4">
              <div><p className="text-xs text-muted">Bình luận trong nhóm</p><p className="mt-1 text-2xl font-semibold">{formatCount(currentGroup.total_comment_count)}</p></div>
              <div><p className="text-xs text-muted">Video có bình luận thu thập</p><p className="mt-1 text-2xl font-semibold">{formatCount(currentGroup.total_video_count)}</p></div>
            </div>
            <div className="mt-4 flex flex-wrap items-center gap-3 text-xs">
              <label>Top <select className="chip" value={limit} onChange={event => { setLimit(Number(event.target.value)); setSelectedId('') }}>{[10, 15, 20].map(value => <option key={value} value={value}>{value} từ</option>)}</select></label>
              <label>Tối thiểu <select className="chip" value={minimum} onChange={event => { setMinimum(Number(event.target.value)); setSelectedId('') }}>{[1, 3, 5, 10].map(value => <option key={value} value={value}>{value} bình luận</option>)}</select></label>
              <div className="flex gap-1" role="group" aria-label="Kiểu biểu đồ từ khóa">
                <button type="button" className={`chip ${view === 'bars' ? 'chip-active' : ''}`} aria-pressed={view === 'bars'} onClick={() => setView('bars')}>Thanh ngang</button>
                <button type="button" className={`chip ${view === 'cloud' ? 'chip-active' : ''}`} aria-pressed={view === 'cloud'} onClick={() => setView('cloud')}>Word cloud</button>
              </div>
            </div>
            {query.isPending ? <p role="status" className="py-12 text-sm">Đang tải từ khóa…</p>
              : query.isError ? <div role="alert" className="py-10 text-sm">Không tải được từ khóa. <button className="chip" onClick={() => void query.refetch()}>Thử lại</button></div>
                : !items.length ? <p role="status" className="py-12 text-sm">Không có từ đạt ngưỡng. Hãy giảm số bình luận tối thiểu.</p>
                  : <>
                    <p className="mt-4 text-xs text-muted">Top {items.length} / {formatCount(query.data.group.eligible_term_count)} từ đạt ngưỡng · Một bình luận có thể nhắc nhiều từ.</p>
                    {view === 'bars' ? <div className="mt-4 w-full min-w-0" style={{ height }} role="img" aria-label="Top từ theo số bình luận chứa từ">
                      <ResponsiveContainer width="100%" height="100%" minWidth={0}>
                        <BarChart data={items} layout="vertical" margin={{ top: 5, right: 36, left: 0, bottom: 15 }} accessibilityLayer>
                          <CartesianGrid horizontal={false} stroke="#e5ecea" strokeDasharray="3 3" />
                          <XAxis type="number" allowDecimals={false} tick={{ fontSize: 11 }} tickFormatter={value => formatCount(Number(value))} axisLine={false} tickLine={false} />
                          <YAxis type="category" dataKey="term" width={105} tick={{ fontSize: 11 }} axisLine={false} tickLine={false} tickFormatter={value => String(value).length > 15 ? `${String(value).slice(0, 14)}…` : String(value)} />
                          <Tooltip content={({ active, payload }) => {
                            const item = payload?.[0]?.payload as Term | undefined
                            return active && item ? <div className="max-w-xs rounded-xl border border-line bg-white p-3 text-xs shadow-lg"><p className="font-semibold">{item.term}</p><p className="mt-1">{formatCount(item.comment_count)} bình luận · {formatCount(item.video_count)} video</p><p className="mt-1 text-muted">Bấm thanh để đọc bình luận mẫu.</p></div> : null
                          }} />
                          <Bar dataKey="comment_count" maxBarSize={22} radius={[0, 5, 5, 0]} isAnimationActive={false} cursor="pointer" onClick={entry => {
                            const item = entry as unknown as { payload?: Term }
                            if (item.payload) setSelectedId(item.payload.term_sk)
                          }}>
                            {items.map(item => <Cell key={item.term_sk} fill={item.term_sk === selected?.term_sk ? '#216d65' : '#8bb9b1'} />)}
                            <LabelList dataKey="comment_count" position="right" fontSize={11} formatter={value => formatCount(Number(value))} />
                          </Bar>
                        </BarChart>
                      </ResponsiveContainer>
                    </div> : <div className="mt-4 flex min-h-[240px] flex-wrap content-center items-center justify-center gap-2 rounded-2xl bg-slate-50 px-3 py-6" role="group" aria-label="Word cloud của nhóm đang chọn">
                      {items.map((item, index) => <button key={item.term_sk} type="button" aria-pressed={item.term_sk === selected?.term_sk} className={`max-w-full break-words rounded-lg px-2 py-1 leading-tight ${item.term_sk === selected?.term_sk ? 'bg-white ring-2 ring-brand' : 'hover:bg-white'}`}
                        style={{ fontSize: 14 + 26 * Math.sqrt(item.comment_count / maxCount), fontWeight: 600, color: colors[index % colors.length], overflowWrap: 'anywhere' }} title={`${item.term}: ${item.comment_count} bình luận, ${item.video_count} video`} onClick={() => setSelectedId(item.term_sk)}>{item.term}</button>)}
                    </div>}
                    {selected && <section className="mt-4 rounded-xl border border-line p-4" aria-label="Ngữ cảnh bình luận của từ đang chọn">
                      <label className="grid gap-2 text-sm font-medium">Đọc ngữ cảnh của từ
                        <select className="min-w-0 w-full rounded-lg border border-line bg-slate-50 p-2" value={selected.term_sk} onChange={event => setSelectedId(event.target.value)}>{items.map(item => <option key={item.term_sk} value={item.term_sk}>{item.term}</option>)}</select>
                      </label>
                      <div aria-live="polite" aria-atomic="true" className="mt-3 text-sm">
                        <p><strong>“{selected.term}”</strong>: {formatCount(selected.comment_count)} bình luận trên {formatCount(selected.video_count)} video.</p>
                        <p className="mt-1 text-xs text-muted">{(selected.comment_share * 100).toLocaleString('vi-VN', { maximumFractionDigits: 1 })}% bình luận trong nhóm nhắc đến từ này.</p>
                        <p className="mt-3 text-xs text-muted">Tối đa 2 bình luận mẫu, không phải toàn bộ bình luận chứa từ:</p>
                        <ul className="mt-2 space-y-3">{selected.evidence_sample.map(example => <li key={example.comment_sk} className="rounded-lg bg-slate-50 p-3">
                          <blockquote className="whitespace-pre-wrap break-words text-sm">{example.comment_text}</blockquote>
                          {example.content_url && /^https?:\/\//i.test(example.content_url) && <a href={example.content_url} className="mt-2 inline-block text-xs text-brand underline" target="_blank" rel="noopener noreferrer">Mở video nguồn</a>}
                        </li>)}</ul>
                      </div>
                    </section>}
                    <details className="mt-4 text-sm"><summary className="cursor-pointer font-medium">Xem bảng số liệu</summary>
                      <table className="mt-3 w-full table-fixed text-left text-xs"><caption className="sr-only">Từ khóa và số bình luận/video trong nhóm</caption>
                        <thead><tr className="border-b border-line"><th scope="col" className="w-1/2 py-2">Từ / cụm từ</th><th scope="col" className="text-right">Bình luận</th><th scope="col" className="text-right">Video</th></tr></thead>
                        <tbody>{items.map(item => <tr key={item.term_sk} className="border-b border-line"><td className="break-words py-2 pr-2"><button type="button" className="text-left text-brand underline" onClick={() => setSelectedId(item.term_sk)}>{item.term}</button></td><td className="text-right">{formatCount(item.comment_count)}</td><td className="text-right">{formatCount(item.video_count)}</td></tr>)}</tbody>
                      </table>
                    </details>
                  </>}
          </>}
    <p className="mt-5 text-xs leading-relaxed text-muted">Nguồn TikTok · Tỉnh và từ khóa là mục tiêu tìm kiếm, chưa xác minh địa lý hoặc nội dung từng video. Giữ mọi nhãn liên quan của video. Từ “giá” có thể nói về dịch vụ chụp ảnh, không nhất thiết giá vé. Tần suất nhắc đến không phải cảm xúc hay đánh giá địa điểm; các tỷ lệ không cộng thành 100%.</p>
  </article>
}
