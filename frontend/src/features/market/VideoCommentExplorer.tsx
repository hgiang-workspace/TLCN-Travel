import { DataNotes } from '../../shared/components/UI'
import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { getJson } from '../../api/client'
import { useCollectedTikTok, videoUrl } from './collectedTikTok'

type Samples = {
  items: { comment_sk: string; comment_text: string; content_url: string | null }[]
  matching_sample_count: number
}

export function VideoCommentExplorer({ keyword, onKeywordChange, selectedVideoId, embedded = false }: {
  keyword: string; onKeywordChange: (keyword: string) => void
  selectedVideoId?: string; embedded?: boolean
}) {
  const { keywords, videos, selected } = useCollectedTikTok(keyword)
  const [videoId, setVideoId] = useState('')
  const [draft, setDraft] = useState('')
  const [search, setSearch] = useState('')
  const current = selectedVideoId
    ? videos.data?.items.find(item => item.source_video_id === selectedVideoId)
    : videos.data?.items.find(item => item.source_video_id === videoId) ?? videos.data?.items[0]
  const samples = useQuery({
    queryKey: ['video-comment-samples', current?.source_video_id, search], enabled: Boolean(current),
    queryFn: ({ signal }) => getJson<Samples>('/api/v1/social/video-comment-samples',
      new URLSearchParams({ source_video_id: current!.source_video_id, q: search, limit: '20' }), signal),
  })
  const retryVideos = () => { void keywords.refetch(); if (selected) void videos.refetch() }
  return <article className={embedded ? 'mt-3 min-w-0' : 'min-w-0 rounded-3xl border border-line bg-white p-5 sm:p-6'} aria-label="Bình luận mẫu theo video TikTok">
    {!embedded && <><p className="text-xs font-semibold uppercase tracking-widest text-brand">Đọc bình luận và ngữ cảnh</p>
    <h3 className="mt-2 text-xl font-semibold">Người xem đang nói gì trong video này?</h3></>}
    <p className="mt-3 text-sm text-muted">Chọn video để đọc nguyên văn bình luận mẫu đã lưu và đối chiếu nguồn. Không tự gán chủ đề hoặc cảm xúc từ các từ đứng riêng.</p>
    {keywords.isPending ? <p role="status" className="py-10 text-sm">Đang tải từ khóa…</p>
      : keywords.isError ? <div role="alert" className="py-10">Không tải được từ khóa. <button className="chip" onClick={retryVideos}>Thử lại</button></div>
        : !selected ? <p role="status" className="py-10">Chưa có nhóm video.</p> : <>
          {!embedded && <label className="mt-4 grid gap-2 text-sm">Từ khóa thu thập (đồng bộ với biểu đồ video)
            <select className="min-w-0 w-full rounded-xl border border-line bg-slate-50 p-2" value={selected} onChange={event => {
              onKeywordChange(event.target.value); setVideoId(''); setSearch(''); setDraft('')
            }}>{keywords.data.items.map(item => <option key={item.keyword} value={item.keyword}>{item.keyword}</option>)}</select>
          </label>}
          {videos.isPending ? <p role="status" className="py-10">Đang tải video…</p>
            : videos.isError ? <div role="alert" className="py-10">Không tải được video. <button className="chip" onClick={retryVideos}>Thử lại</button></div>
              : !current ? <p role="status" className="py-10">Nhóm này chưa có video.</p> : <>
                {!embedded && <label className="mt-4 grid gap-2 text-sm">Video
                  <select className="min-w-0 w-full rounded-xl border border-line bg-slate-50 p-2" value={current.source_video_id} onChange={event => { setVideoId(event.target.value); setSearch(''); setDraft('') }}>
                    {videos.data.items.map((item, index) => <option key={item.source_video_id} value={item.source_video_id}>Video {index + 1} · {item.description?.slice(0, 80) || item.source_video_id}</option>)}
                  </select>
                </label>}
                {!embedded && <div className="mt-3 rounded-xl bg-slate-50 p-3 text-sm"><p className="break-words">{current.description || 'Không có mô tả'}</p>
                  {videoUrl(current.source_url) && <a className="mt-2 inline-block text-brand underline" href={videoUrl(current.source_url)!} target="_blank" rel="noopener noreferrer">Mở video để đối chiếu</a>}
                </div>}
                <form className="mt-4 flex flex-wrap gap-2" onSubmit={event => { event.preventDefault(); setSearch(draft.trim()) }}>
                  <label className="min-w-0 flex-1 text-xs">Tìm trong các bình luận mẫu
                    <input className="mt-1 w-full rounded-xl border border-line p-2 text-sm" value={draft} maxLength={100} onChange={event => setDraft(event.target.value)} placeholder="Ví dụ: giá chụp" />
                  </label>
                  <button type="submit" className="chip self-end">Tìm</button>
                  {search && <button type="button" className="chip self-end" onClick={() => { setSearch(''); setDraft('') }}>Bỏ tìm kiếm</button>}
                </form>
                {samples.isPending ? <p role="status" className="py-10">Đang tải bình luận mẫu…</p>
                  : samples.isError ? <div role="alert" className="py-10">Không tải được bình luận mẫu. <button className="chip" onClick={() => void samples.refetch()}>Thử lại</button></div>
                    : !samples.data.items.length ? <p role="status" className="py-10 text-sm">Không có bình luận mẫu đã lưu phù hợp. Điều này không có nghĩa video không có bình luận.</p> : <>
                      <p className="mt-4 text-xs text-muted">Hiện {samples.data.items.length}/{samples.data.matching_sample_count} bình luận mẫu phù hợp đã lưu, không phải toàn bộ bình luận của video.</p>
                      <ul className="mt-3 space-y-3">{samples.data.items.map(item => <li key={item.comment_sk} className="rounded-xl border border-line p-3">
                        <blockquote className="whitespace-pre-wrap break-words text-sm">{item.comment_text}</blockquote>
                        {videoUrl(item.content_url) && <a href={videoUrl(item.content_url)!} target="_blank" rel="noopener noreferrer" className="mt-2 inline-block text-xs text-brand underline">Video nguồn</a>}
                      </li>)}</ul>
                    </>}
              </>}
        </>}
    <DataNotes><p>Phạm vi: các bình luận mẫu đã được lưu trong Gold từ khóa, có thể thiếu nhiều bình luận gốc. Nội dung bình luận không mặc nhiên là đánh giá địa điểm; hãy đọc trong ngữ cảnh video.</p></DataNotes>
  </article>
}
