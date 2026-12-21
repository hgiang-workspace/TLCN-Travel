import { useLayoutEffect, useRef, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { Bar, BarChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import { Link, useLocation, useNavigate, useParams, useSearchParams } from 'react-router'
import { blog, savedPlaces, toggleSaved, type BlogChunk, type BlogPlace, type BlogReview } from '../../api/explore'
import { ExploreIcon } from './ExploreSidebar'

function Gallery({ place }: { place: BlogPlace }) {
  const [broken, setBroken] = useState<string[]>([])
  const photos = place.images.filter(p => !broken.includes(p)).slice(0, 3)
  const dialog = useRef<HTMLDialogElement>(null)
  const [full, setFull] = useState('')
  if (!photos.length) return null
  return <div className="blog-photos">
    {photos.map((path, i) => <button key={path} onClick={() => {
      setFull(blog.photo(path)); dialog.current?.showModal()
    }}><img src={blog.photo(path)} loading="lazy" alt={`${place.name || 'Địa điểm'} · ảnh ${i + 1}`}
      onError={() => setBroken(prev => [...prev, path])} /></button>)}
    <dialog ref={dialog} onClick={() => dialog.current?.close()} aria-label="Ảnh địa điểm">
      {full && <img src={full} alt={place.name ?? ''} />}
      <button aria-label="Đóng ảnh">×</button>
    </dialog>
  </div>
}

function words(text: string) {
  return Array.from(text.matchAll(/[\p{L}\p{M}\p{N}]+/gu), m => ({
    key: m[0].normalize('NFC').toLocaleLowerCase('vi'),
    start: m.index, end: m.index + m[0].length,
  }))
}

function Excerpt({ chunk }: { chunk: BlogChunk }) {
  const terms = chunk.entities
    .filter(e => categories.some(([type]) => type === e.entity_type))
    .map(e => ({ color: e.entity_type.toLowerCase(), tokens: words(e.entity_text) }))
    .filter(t => t.tokens.length).sort((a, b) => b.tokens.length - a.tokens.length)

  function highlight(text: string) {
    const tokens = words(text)
    const parts = []
    let cursor = 0
    for (let i = 0; i < tokens.length; i++) {
      const term = terms.find(t => t.tokens.every((w, j) => tokens[i + j]?.key === w.key))
      if (!term) continue
      const start = tokens[i].start
      i += term.tokens.length - 1
      const end = tokens[i].end
      parts.push(text.slice(cursor, start), <mark className={term.color} key={start}>{text.slice(start, end)}</mark>)
      cursor = end
    }
    return [...parts, text.slice(cursor)]
  }

  const geo = [...new Set(chunk.contexts.flatMap(c => [c.destination_name, c.province_name]).filter(Boolean))]
  return <article className="blog-excerpt">
    {chunk.title && <h3>{highlight(chunk.title)}</h3>}
    {!!geo.length && <div className="explore-results-note">{geo.join(' · ')}</div>}
    <p>{highlight(chunk.content)}</p>
    {/^https?:\/\//i.test(chunk.source_url) &&
      <a className="explore-source-link" target="_blank" rel="noreferrer" href={chunk.source_url}>Đọc bài gốc ↗</a>}
  </article>
}

function Heading({ place }: { place: BlogPlace }) {
  const [saved, setSaved] = useState(() => savedPlaces().some(p => p.google_place_id === place.google_place_id))
  const [error, setError] = useState(false)
  return <header>
    <div className="blog-detail-row">
      {place.name && <h1>{place.name}</h1>}
      {place.rating != null && <span className="blog-rating">★ {place.rating}</span>}
      <button className="explore-save" aria-label={(saved ? 'Bỏ lưu ' : 'Lưu ') + (place.name || 'địa điểm')}
        aria-pressed={saved} onClick={() => {
          try { setSaved(toggleSaved(place)); setError(false) } catch { setError(true) }
        }}><ExploreIcon name="favorite" /></button>
    </div>
    {error && <p role="alert">Không cập nhật được danh sách đã lưu trên trình duyệt.</p>}
    {place.address && <p>{place.address}</p>}
    {/^https:\/\//i.test(place.source_url) &&
      <a className="explore-source-link" href={place.source_url} target="_blank" rel="noreferrer">Google Maps ↗</a>}
  </header>
}

const aspectNames: Record<string, string> = {
  ambiance: 'Cảnh quan', location: 'Vị trí', price: 'Giá cả', food: 'Ăn uống',
  cleanliness: 'Vệ sinh', service: 'Dịch vụ', speed: 'Tốc độ',
}
const sentiments = [
  ['positive', 'Tích cực', '#288259'],
  ['neutral', 'Trung lập', '#a5adb5'],
  ['negative', 'Tiêu cực', '#ce5048'],
] as const

function AspectChart({ reviews }: { reviews: BlogReview[] }) {
  const counts = new Map<string, { positive: number; neutral: number; negative: number; mentions: number; reviewCount: number }>()
  for (const review of reviews) {
    const seen = new Set<string>()
    for (const { aspect, sentiment } of review.aspects ?? []) {
      if (!aspect || !sentiments.some(([key]) => key === sentiment)) continue
      const row = counts.get(aspect) ?? { positive: 0, neutral: 0, negative: 0, mentions: 0, reviewCount: 0 }
      row[sentiment]++
      row.mentions++
      if (!seen.has(aspect)) row.reviewCount++
      seen.add(aspect)
      counts.set(aspect, row)
    }
  }
  if (!counts.size) return null
  // Each bar spans the review count, with colors proportional to individual mentions.
  const rows = Array.from(counts, ([aspect, values]) => ({
    name: aspectNames[aspect] ?? aspect,
    ...values,
    widths: Object.fromEntries(sentiments.map(([key]) => [
      key, values.reviewCount * values[key] / values.mentions,
    ])),
  })).sort((a, b) => b.reviewCount - a.reviewCount || b.mentions - a.mentions)
  const height = rows.length * 39
  return <figure className="aspect-chart">
    <figcaption>Cảm nhận theo khía cạnh</figcaption>
    <div className="aspect-legend">
      {sentiments.map(([key, label, color]) => <span key={key}><i style={{ backgroundColor: color }} />{label}</span>)}
    </div>
    <ResponsiveContainer width="100%" height={height} minWidth={0}>
      <BarChart data={rows} layout="vertical" margin={{ top: 0, right: 0, bottom: 0, left: 0 }}>
        <XAxis type="number" domain={[0, rows[0].reviewCount]} hide />
        <YAxis type="category" dataKey="name" width={102} interval={0} axisLine={false} tickLine={false}
          tick={{ fontSize: 17, fill: '#294838' }} tickMargin={9} />
        <YAxis type="category" dataKey="reviewCount" yAxisId="reviewCount" orientation="right" width={38} interval={0}
          tick={{ fontSize: 17, fill: '#294838', fontWeight: 600 }} axisLine={false} tickLine={false} />
        <Tooltip cursor={{ fill: '#244e3510' }} isAnimationActive={false} content={({ active, label }) => {
          const row = rows.find(r => r.name === label)
          if (!active || !row) return null
          return <div className="aspect-tooltip">
            <strong>{row.name} · {row.reviewCount} đánh giá</strong>
            <div>{row.mentions} lượt đề cập</div>
            {sentiments.map(([key, title, color]) => <div key={key}>
              <span><i style={{ backgroundColor: color }} />{title}</span>
              <b>{row[key]} ({(100 * row[key] / row.mentions).toLocaleString('vi-VN', { maximumFractionDigits: 1 })}%)</b>
            </div>)}
          </div>
        }} />
        {sentiments.map(([key, label, color]) => <Bar key={key} dataKey={`widths.${key}`} name={label}
          stackId="sentiment" fill={color} barSize={18} isAnimationActive={false} />)}
      </BarChart>
    </ResponsiveContainer>
    <div className="sr-only">{rows.map(row => <p key={row.name}>{row.name} · {row.reviewCount} đánh giá · {row.mentions} lượt đề cập · {sentiments.map(
      ([key, label]) => label + ' ' + row[key],
    ).join(', ')}</p>)}</div>
  </figure>
}

function Reviews({ reviews, rating }: { reviews: BlogReview[]; rating: number | null }) {
  if (!reviews.length) return null
  return <aside className="explore-results blog-reviews" aria-label="Đánh giá Google Maps">
    <div className="blog-detail-row">
      <h2>Đánh giá Google Maps</h2>
      {rating != null && <span className="blog-rating">★ {rating}</span>}
    </div>
    <AspectChart reviews={reviews} />
    {reviews.map((review, index) => <article key={index} className="blog-review">
      <div className="blog-detail-row">
        {review.rating != null && <span className="blog-stars" aria-label={review.rating + ' trên 5 sao'}>
          {'★★★★★'.slice(0, review.rating)}{'☆☆☆☆☆'.slice(review.rating)}
        </span>}
        {review.time_text && <span className="explore-results-note">{review.time_text}</span>}
      </div>
      {review.text && <p>{review.text}</p>}
    </article>)}
  </aside>
}

const categories = [['FOOD', 'Ẩm thực'], ['ACTIVITY', 'Hoạt động'], ['SERVICE', 'Dịch vụ']]

function Mentions({ chunks }: { chunks: BlogChunk[] }) {
  const groups = categories.map(([type, title]) => {
    const items = new Map<string, { name: string; count: number }>()
    for (const chunk of chunks) {
      for (const entity of chunk.entities) {
        if (entity.entity_type !== type) continue
        const name = entity.entity_text.trim().replace(/\s+/g, ' ')
        if (!name) continue
        const key = name.normalize('NFC').toLocaleLowerCase('vi')
        const item = items.get(key)
        if (item) item.count++
        else items.set(key, { name, count: 1 })
      }
    }
    return { title, items: [...items.values()].sort((a, b) => b.count - a.count) }
  }).filter(group => group.items.length)
  if (!groups.length) return null
  return <section aria-label="Thông tin được nhắc đến trong bài viết">
    <p className="explore-results-note">Được nhắc đến trong các đoạn liên quan</p>
    <div className="blog-mentions">
      {groups.map(group => <section className="explore-results" key={group.title}>
        <h2>{group.title}</h2>
        <ul>{group.items.map(item => <li key={item.name}>{item.name}</li>)}</ul>
      </section>)}
    </div>
  </section>
}

export function PlaceDetailPage() {
  const { placeId = '' } = useParams()
  const navigate = useNavigate()
  const [params] = useSearchParams()
  const primary = params.get('chunk')
  const unfiltered = params.has('unfiltered')
  const province = unfiltered ? '' : params.get('province') || ''
  const destination = unfiltered ? '' : params.get('destination') || ''
  const back = new URLSearchParams(params)
  back.delete('chunk')
  back.delete('unfiltered')
  const { data, isError, refetch } = useQuery({
    queryKey: ['blog-detail', placeId, province, destination],
    queryFn: ({ signal }) => blog.detail(placeId, province, destination, signal),
    staleTime: 60000, retry: false,
  })
  useLayoutEffect(() => { document.documentElement.scrollTop = 0 }, [placeId])
  const chunks = data?.chunks.slice().sort((a, b) => Number(b.chunk_id === primary) - Number(a.chunk_id === primary)) ?? []
  return <div className="national-explorer blog-detail">
    {useLocation().state?.fromList
      ? <button className="explore-source-link" onClick={() => navigate(-1)}>← Quay lại danh sách</button>
      : <Link className="explore-source-link" to={{ pathname: '/explore', search: back.toString() }}>← Quay lại danh sách</Link>}
    {isError ? <div role="alert">Chưa tải được địa điểm. <button onClick={() => refetch()}>Thử lại</button></div>
      : !data ? <div role="status">Đang tải địa điểm…</div> : <>
        <Heading key={placeId} place={data.place} />
        <Gallery place={data.place} />
        <div className="blog-detail-columns">
          <section className="explore-results">
            <h2>{chunks.length} đoạn liên quan</h2>
            <div className="blog-detail-row">
              {categories.map(([type, title]) => <mark key={type} className={type.toLowerCase()}>{title}</mark>)}
            </div>
            {chunks.map(chunk => <Excerpt key={chunk.chunk_id} chunk={chunk} />)}
          </section>
          <Reviews reviews={data.reviews ?? []} rating={data.place.rating} />
        </div>
        <Mentions chunks={chunks} />
      </>}
  </div>
}
