import { DataNotes } from '../../shared/components/UI'
import { useState } from 'react'
import { Bar, BarChart, CartesianGrid, Cell, LabelList, Legend, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import { formatCount } from '../../shared/format'
import { useCollectedTikTok, videoUrl } from './collectedTikTok'
import { summarizeEngagement } from './tiktokEngagement'
import { VideoCommentExplorer } from './VideoCommentExplorer'

const percent = (value: number | null) => value === null ? 'Chưa tính được' : `${value.toLocaleString('vi-VN', { maximumFractionDigits: 1 })}%`
const metrics = [
  { raw: 'likes', share: 'likesPercent', label: 'Thích', color: '#33857c' },
  { raw: 'comments', share: 'commentsPercent', label: 'Bình luận', color: '#647ab6' },
  { raw: 'shares', share: 'sharesPercent', label: 'Chia sẻ', color: '#c58c35' },
] as const

export function TikTokVideoCharts({ spotlight = false, keyword, onKeywordChange }: {
  spotlight?: boolean; keyword?: string; onKeywordChange?: (keyword: string) => void
}) {
  const [localKeyword, setLocalKeyword] = useState('')
  const [selectedId, setSelectedId] = useState('')
  const [view, setView] = useState<'percent' | 'count'>('percent')
  const [showAll, setShowAll] = useState(false)
  const [showComments, setShowComments] = useState(false)
  const { keywords, videos, selected } = useCollectedTikTok(keyword ?? localKeyword)
  const all = videos.data?.items ?? []
  const stats = summarizeEngagement(all)
  const complete = stats.rows
  const visible = showAll ? complete : complete.slice(0, 10)
  const current = all.find(row => row.source_video_id === selectedId) ?? complete[0] ?? all[0]
  const currentStats = complete.find(row => row.source_video_id === current?.source_video_id)
  const source = videoUrl(current?.source_url ?? null)
  const firstTen = complete.slice(0, 10)
  const remainder = complete.slice(10)
  const concentration = firstTen.map(row => ({ ...row, isOther: false }))
  if (!showAll && remainder.length) {
    const other = remainder.reduce((sum, row) => sum + row.total, 0)
    concentration.push({ ...remainder[0], source_video_id: '', label: `${remainder.length} video còn lại`,
      total: other, contribution: stats.total > 0 ? other / stats.total * 100 : null, isOther: true })
  }
  const ranked = showAll ? complete.map(row => ({ ...row, isOther: false })) : concentration
  const composition = visible.filter(row => row.total > 0)
  const selectBar = (entry: unknown) => {
    const row = entry as { payload?: { source_video_id?: string; isOther?: boolean } }
    if (row.payload?.source_video_id && !row.payload.isOther) setSelectedId(row.payload.source_video_id)
  }
  const retry = () => { void keywords.refetch(); if (selected) void videos.refetch() }
  const title = spotlight ? 'Tương tác có tập trung vào một vài video?' : 'Video nào tạo tương tác và cơ cấu tương tác ra sao?'
  const cohort = `${complete.length} video đủ ba bộ đếm đã tải`

  return <article aria-label={title} className="min-w-0 rounded-3xl border border-line bg-white p-5 sm:p-7">
    <p className="text-xs font-semibold uppercase tracking-widest text-brand">{spotlight ? 'TikTok · Mức tập trung tương tác' : 'TikTok · Tương tác nội dung'}</p>
    <h3 className="mt-2 text-xl font-semibold">{title}</h3>
    <p className="mt-3 text-sm text-muted">So sánh tương tác trong nhóm video thu thập theo cùng từ khóa.</p>
    {keywords.isPending ? <p role="status" className="py-12 text-sm">Đang tải từ khóa…</p>
      : keywords.isError ? <div role="alert" className="py-10">Không tải được từ khóa. <button className="chip" onClick={retry}>Thử lại</button></div>
        : !selected ? <p role="status" className="py-12 text-sm">Chưa có nhóm video thu thập.</p> : <>
          <label className="mt-4 grid gap-2 text-sm">Từ khóa dùng để thu thập
            <select className="min-w-0 w-full rounded-xl border border-line bg-slate-50 p-2" value={selected} onChange={event => {
              setLocalKeyword(event.target.value); onKeywordChange?.(event.target.value)
              setSelectedId(''); setShowAll(false); setShowComments(false)
            }}>{keywords.data.items.map(item => <option key={item.keyword} value={item.keyword}>{item.keyword}</option>)}</select>
          </label>
          {videos.isPending ? <p role="status" className="py-12 text-sm">Đang tải video…</p>
            : videos.isError ? <div role="alert" className="py-10">Không tải được video. <button className="chip" onClick={retry}>Thử lại</button></div>
              : !all.length ? <p role="status" className="py-12 text-sm">Nhóm này chưa có video.</p> : <>
                <p className="mt-3 text-xs text-muted">Đã tải {all.length}/{videos.data.summary.total_videos} video · {stats.excluded} video thiếu/sai ít nhất một bộ đếm, không tham gia tính tổng và tỷ trọng.</p>
                {all.length < videos.data.summary.total_videos && <p role="status" className="mt-2 text-xs text-amber-800">Chưa tải hết nhóm. Các kết quả dưới đây chỉ áp dụng cho video đã tải, không phải toàn nhóm.</p>}
                {stats.error ? <p role="alert" className="py-10 text-sm">{stats.error}</p> : <>
                  <div className="mt-4 grid grid-cols-2 gap-3 lg:grid-cols-4">
                    {[
                      ['Đủ số liệu', `${complete.length}/${all.length} video`],
                      ['Tổng tương tác ghi nhận', formatCount(stats.total)],
                      ['Video đứng đầu đóng góp', percent(stats.topOneShare)],
                      [`Top ${Math.min(3, complete.length)} đóng góp`, percent(stats.topThreeShare)],
                    ].map(([label, value]) => <div key={label} className="rounded-xl bg-slate-50 p-3"><p className="text-xs text-muted">{label}</p><p className="mt-2 text-xl font-semibold">{value}</p></div>)}
                  </div>
                  <p className="mt-2 text-xs text-muted">Tổng = thích + bình luận hiển thị + chia sẻ, chỉ trên {cohort}. Không phải số người tương tác duy nhất.</p>
                  {stats.total > 0 && <div className="mt-4 rounded-xl border border-brand/20 bg-brand-soft p-4 text-sm">
                    <p className="font-semibold">Phát hiện trong nhóm đã tải</p>
                    <p className="mt-2">{complete.length === 1
                      ? 'Chỉ có một video đủ số liệu nên chưa thể phân tích mức phân bố giữa nhiều video.'
                      : `Video đứng đầu chiếm ${percent(stats.topOneShare)}; ${Math.min(3, complete.length)} video đầu chiếm ${percent(stats.topThreeShare)} tổng tương tác của ${cohort}. Tổng cao không đồng nghĩa mọi video đều có tương tác cao.`}</p>
                  </div>}

                  {!complete.length ? <p role="status" className="py-10 text-sm">Chưa có video đủ số liệu để so sánh. Có thể xem video nguồn ở phần chi tiết.</p>
                    : stats.total === 0 ? <p role="status" className="py-10 text-sm">Tất cả video đủ số liệu đều ghi nhận 0 tương tác. Không tính tỷ trọng hoặc vẽ thanh 100%.</p> : <>
                      <div className={`mt-5 grid gap-5 ${spotlight ? '' : 'xl:grid-cols-2'}`}>
                        <section className="min-w-0 rounded-xl border border-line p-3 sm:p-4">
                          <h4 className="font-semibold">1. Video nào đóng góp nhiều tương tác?</h4>
                          <p className="mt-2 text-xs text-muted">Thanh dài = tỷ trọng cao trong tổng tương tác của {cohort}. Bấm thanh để đối chiếu video.</p>
                          <div className="mt-3 w-full min-w-0" style={{ height: Math.max(230, ranked.length * 34 + 35) }} role="img" aria-label="Tỷ trọng tương tác từng video trong nhóm đủ số liệu">
                            <ResponsiveContainer width="100%" height="100%" minWidth={0}>
                              <BarChart data={ranked} layout="vertical" margin={{ left: 0, right: 50, top: 5, bottom: 10 }} accessibilityLayer>
                                <CartesianGrid horizontal={false} stroke="#e5ecea" strokeDasharray="3 3" />
                                <XAxis type="number" domain={[0, 100]} tickFormatter={value => `${value}%`} tick={{ fontSize: 10 }} />
                                <YAxis type="category" dataKey="label" width={112} tick={{ fontSize: 10 }} axisLine={false} tickLine={false} />
                                <Tooltip content={({ active, payload }) => {
                                  const row = payload?.[0]?.payload as (typeof ranked)[number] | undefined
                                  return active && row ? <div className="max-w-xs rounded-xl border border-line bg-white p-3 text-xs shadow-lg"><strong>{row.label}</strong><p>{formatCount(row.total)} lượt = {percent(row.contribution)} tổng của nhóm đủ số liệu</p>{!row.isOther && <p className="mt-2">{row.description || 'Không có mô tả'}</p>}</div> : null
                                }} />
                                <Bar dataKey="contribution" maxBarSize={22} onClick={selectBar} cursor="pointer" isAnimationActive={false} radius={[0, 5, 5, 0]}>
                                  {ranked.map(row => <Cell key={row.isOther ? 'other' : row.source_video_id} fill={row.isOther ? '#b6c5c1' : row.source_video_id === current?.source_video_id ? '#216d65' : '#82b2a7'} />)}
                                  <LabelList dataKey="contribution" position="right" fontSize={10} formatter={value => percent(Number(value))} />
                                </Bar>
                              </BarChart>
                            </ResponsiveContainer>
                          </div>
                        </section>
                        {!spotlight && <section className="min-w-0 rounded-xl border border-line p-3 sm:p-4">
                          <h4 className="font-semibold">2. Tương tác của mỗi video gồm những gì?</h4>
                          <p className="mt-2 text-xs text-muted">Ở chế độ %, mỗi thanh là 100% tổng tương tác của riêng video, không phải tỷ lệ người xem tương tác.</p>
                          <div className="mt-3 flex flex-wrap gap-2" role="group" aria-label="Đơn vị cơ cấu tương tác">
                            <button type="button" className={`chip text-xs ${view === 'percent' ? 'chip-active' : ''}`} aria-pressed={view === 'percent'} onClick={() => setView('percent')}>Cơ cấu %</button>
                            <button type="button" className={`chip text-xs ${view === 'count' ? 'chip-active' : ''}`} aria-pressed={view === 'count'} onClick={() => setView('count')}>Số lượt</button>
                          </div>
                          <div className="mt-3 w-full min-w-0" style={{ height: Math.max(230, composition.length * 34 + 35) }} role="img" aria-label={view === 'percent' ? 'Cơ cấu thích bình luận chia sẻ trong mỗi video' : 'Số lượt thích bình luận chia sẻ trong mỗi video'}>
                            <ResponsiveContainer width="100%" height="100%" minWidth={0}>
                              <BarChart data={composition} layout="vertical" margin={{ left: 0, right: 12, top: 5, bottom: 10 }} accessibilityLayer>
                                <CartesianGrid horizontal={false} stroke="#e5ecea" strokeDasharray="3 3" />
                                <XAxis type="number" domain={view === 'percent' ? [0, 100] : [0, 'auto']} allowDecimals={view === 'percent'} tick={{ fontSize: 10 }} tickFormatter={value => view === 'percent' ? `${value}%` : formatCount(Number(value))} />
                                <YAxis type="category" dataKey="label" width={112} tick={{ fontSize: 10 }} axisLine={false} tickLine={false} />
                                <Legend wrapperStyle={{ fontSize: 11 }} />
                                <Tooltip content={({ active, payload }) => {
                                  const row = payload?.[0]?.payload as (typeof complete)[number] | undefined
                                  return active && row ? <div className="max-w-xs rounded-xl border border-line bg-white p-3 text-xs shadow-lg"><strong>{row.label}</strong>{metrics.map(metric => <p key={metric.raw}>{metric.label}: {formatCount(row[metric.raw])} · {percent(row[metric.share])}</p>)}<p className="mt-2">Tổng: {formatCount(row.total)}</p></div> : null
                                }} />
                                {metrics.map(metric => <Bar key={metric.raw} name={metric.label} dataKey={view === 'percent' ? metric.share : metric.raw} stackId="composition" fill={metric.color} maxBarSize={22} isAnimationActive={false} onClick={selectBar} cursor="pointer" />)}
                              </BarChart>
                            </ResponsiveContainer>
                          </div>
                          <p className="mt-2 text-xs text-muted">{complete.filter(row => row.total === 0).length} video đủ số liệu có tổng 0: không có cơ cấu để vẽ. Biểu đồ không quy đổi thành 100%.</p>
                        </section>}
                      </div>
                      {complete.length > 10 && <button className="chip mt-3" type="button" onClick={() => setShowAll(!showAll)}>{showAll ? 'Thu gọn về 10 video' : `Xem đủ ${complete.length} video đủ số liệu`}</button>}
                      {!showAll && remainder.length > 0 && <p className="mt-2 text-xs text-muted">Biểu đồ 1 gộp {remainder.length} video còn lại thành một thanh; biểu đồ 2 chỉ hiện 10 video đầu. Mẫu số KPI vẫn gồm toàn bộ {cohort}.</p>}
                    </>}
                </>}

                {current && <section className="mt-5 rounded-xl border border-line p-4" aria-label="Video được chọn để đối chiếu phân tích">
                  <label className="grid gap-2 text-sm font-medium">Chọn video để đối chiếu
                    <select className="min-w-0 w-full rounded-xl border border-line bg-slate-50 p-2" value={current.source_video_id} onChange={event => { setSelectedId(event.target.value); setShowComments(false) }}>
                      {all.map(row => <option key={row.source_video_id} value={row.source_video_id}>{complete.find(item => item.source_video_id === row.source_video_id)?.label ?? `Chưa đủ số liệu · ${row.source_video_id.slice(-5)}`} — {row.description?.slice(0, 70) || 'Không có mô tả'}</option>)}
                    </select>
                  </label>
                  <p className="mt-3 break-words text-sm">{current.description || 'Không có mô tả'}</p>
                  <p className="mt-2 text-xs text-muted">Thích {current.like_count === null ? 'Chưa có' : formatCount(current.like_count)} · Bình luận {current.comment_count_reported === null ? 'Chưa có' : formatCount(current.comment_count_reported)} · Chia sẻ {current.share_count === null ? 'Chưa có' : formatCount(current.share_count)}</p>
                  <p className="mt-2 text-xs text-muted">{currentStats ? `Đóng góp ${percent(currentStats.contribution)} trong tổng tương tác của nhóm đủ số liệu.` : 'Không tham gia tính tổng và tỷ trọng vì thiếu/sai số liệu.'}</p>
                  <p className="mt-2 break-words text-xs text-muted">{current.observed_at_utc ? `Quan sát UTC: ${current.observed_at_utc}` : current.observed_at_raw ? `Thời gian nguồn: ${current.observed_at_raw} (chưa xác minh múi giờ)` : 'Chưa có thời điểm quan sát'}</p>
                  {source && <a href={source} target="_blank" rel="noopener noreferrer" className="mt-3 inline-block text-sm text-brand underline">Mở video nguồn</a>}
                  {!spotlight && <details className="mt-4" onToggle={event => setShowComments(event.currentTarget.open)}>
                    <summary className="cursor-pointer text-sm font-medium">Đọc bình luận mẫu của video đang chọn</summary>
                    {showComments && <VideoCommentExplorer key={`${selected}-${current.source_video_id}`} keyword={selected} onKeywordChange={value => { setLocalKeyword(value); onKeywordChange?.(value) }} selectedVideoId={current.source_video_id} embedded />}
                  </details>}
                </section>}
              </>}
        </>}
    <DataNotes><p>Các bộ đếm ghi nhận tại thời điểm thu thập, có thể khác thời gian đăng và tuổi video. Không có lượt xem nên không tính engagement rate. Tỷ trọng chia sẻ/bình luận không khẳng định ý định du lịch hay cảm xúc. Không dùng nhãn suy từ mô tả; từ khóa không xác minh chủ đề/địa lý video. Các nhóm từ khóa có thể trùng video.</p></DataNotes>
  </article>
}
