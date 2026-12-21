import { lazy, Suspense, useLayoutEffect, useMemo, useRef, useState } from 'react'
import { useInfiniteQuery, useQuery } from '@tanstack/react-query'
import { Link, useLocation, useNavigate, useSearchParams } from 'react-router'
import { blog, savedPlaces, type BlogCard, type BlogOptions } from '../../api/explore'
import { ExploreIcon } from './ExploreSidebar'
import { OsmPreview } from './OsmPreview'
import './osm-preview.css'
import './explorer.css'
import './explorer-refinement.css'
import './explore-search.css'
import './street-map.css'

const StreetMap = lazy(() => import('./StreetMap'))

const pageSize = 20
type Highlight = { onHighlight?: (id: string) => void; selected?: string }

function detailUrl({ place, primary }: BlogCard, search: string) {
  const params = new URLSearchParams(search)
  if (primary) params.set('chunk', primary)
  return { pathname: '/explore/place/' + encodeURIComponent(place.google_place_id), search: params.toString() }
}

function rememberScroll(key: string) {
  const list = document.querySelector('.blog-scroll')
  try {
    sessionStorage.setItem('blog-scroll:' + key, JSON.stringify([window.scrollY, list?.scrollTop ?? 0]))
  } catch { /* Storage disabled */ }
}

function PlaceCard({ card, selected, onHighlight }: Highlight & { card: BlogCard }) {
  const location = useLocation()
  const { place } = card
  const [index, setIndex] = useState(0)
  const photo = place.images[index]
  return <Link className="blog-card" data-place={place.google_place_id}
    aria-current={selected === place.google_place_id ? "true" : undefined} to={detailUrl(card, location.search)}
    onMouseEnter={() => onHighlight?.(place.google_place_id)} onMouseLeave={() => onHighlight?.('')}
    onFocus={() => onHighlight?.(place.google_place_id)} onBlur={() => onHighlight?.('')}
    state={{ fromList: true }} onClick={() => rememberScroll(location.key)}>
    {photo && <img loading="lazy" alt="" src={blog.photo(photo)} onError={() => setIndex(i => i + 1)} />}
    <div className="blog-info">
      {place.name && <h3>{place.name}</h3>}
      {place.rating != null && <span className="blog-rating">★ {place.rating}</span>}
      {place.address && <p>{place.address}</p>}
    </div>
  </Link>
}

function Grid({ cards, selected, onHighlight }: Highlight & { cards: BlogCard[] }) {
  const { key } = useLocation()
  useLayoutEffect(() => {
    const storageKey = 'blog-scroll:' + key
    try {
      const top = sessionStorage.getItem(storageKey)
      if (top) {
        const [page, scroll] = JSON.parse(top)
        const list = document.querySelector('.blog-scroll')
        if (list) list.scrollTop = scroll
        document.documentElement.scrollTop = page
      }
      sessionStorage.removeItem(storageKey)
    } catch { /* Storage disabled */ }
  }, [key])
  return <div className="blog-grid">{cards.map(card =>
    <PlaceCard key={card.place.google_place_id} card={card} selected={selected} onHighlight={onHighlight} />)}</div>
}

function SearchPage({ options }: { options: BlogOptions }) {
  const destinations = [...options.destinations].sort((a, b) => a.destination_name.localeCompare(b.destination_name, 'vi'))
  const provinces = [...new Map(destinations.map(d => [d.province_id, d.province_name]))].sort((a, b) => a[1].localeCompare(b[1], 'vi'))
  const [params, setParams] = useSearchParams()
  const filters = {
    q: params.get('q') ?? '', province: params.get('province') ?? '',
    destination: params.get('destination') ?? '',
  }
  const [query, setQuery] = useState(filters.q)
  const [active, setActive] = useState('')
  const [selected, setSelected] = useState('')
  const list = useRef<HTMLDivElement>(null)
  const location = useLocation()
  const navigate = useNavigate()

  function setFilters(changes: Partial<typeof filters>) {
    const next = new URLSearchParams()
    for (const [key, value] of Object.entries({ ...filters, ...changes })) {
      if (value) next.set(key, value)
    }
    setActive('')
    setSelected('')
    if (list.current) list.current.scrollTop = 0
    setParams(next, { replace: true })
  }

  const result = useInfiniteQuery({
    queryKey: ['blog-places', filters],
    initialPageParam: 0,
    queryFn: ({ pageParam, signal }) => blog.search({ ...filters, limit: pageSize, offset: pageParam }, signal),
    getNextPageParam: (page, _, offset) => {
      const next = offset + page.items.length
      return page.items.length && next < page.total ? next : undefined
    },
    enabled: Boolean(filters.q),
    retry: false,
    staleTime: 60000,
  })
  const { cards, places } = useMemo(() => {
    const unique = new Map<string, BlogCard>()
    for (const page of result.data?.pages ?? []) {
      for (const card of page.items) unique.set(card.place.google_place_id, card)
    }
    const cards = [...unique.values()]
    return { cards, places: cards.map(card => card.place) }
  }, [result.data])
  function selectPlace(id: string) {
    setSelected(id)
    if (!id) return
    const card = list.current?.querySelector<HTMLElement>('[data-place="' + id + '"]')
    card?.scrollIntoView?.({ block: 'nearest', behavior: 'smooth' })
  }
  function openPlace(id: string) {
    const card = cards.find(c => c.place.google_place_id === id)
    if (!card) return
    rememberScroll(location.key)
    navigate(detailUrl(card, location.search), { state: { fromList: true } })
  }
  return <div className="blog-search-layout">
    <aside className="blog-map" aria-label="Bản đồ kết quả">
      <Suspense fallback={<div role="status">Đang tải bản đồ…</div>}>
        <StreetMap places={places} active={active || selected} onSelect={selectPlace} onOpen={openPlace} />
      </Suspense>
    </aside>
    <div className="blog-search-content">
      <section className="explore-filters" aria-label="Tìm trong blog">
        <div className="explore-filter-heading"><ExploreIcon name="spark" /><h2>Tìm theo sở thích</h2>
          <button className="explore-reset" onClick={() => setFilters({ province: '', destination: '' })}>Xóa bộ lọc</button>
        </div>
        <form className="explore-search-row" onSubmit={e => {
          e.preventDefault()
          const q = query.trim()
          if (!q) return
          if (q === filters.q) void result.refetch()
          else setFilters({ ...filters, q })
        }}>
          <label className="explore-query"><ExploreIcon name="search" />
            <input aria-label="Câu tìm kiếm" type="search" maxLength={350} placeholder="Tìm trải nghiệm, món ăn, thời điểm…" value={query} onChange={e => setQuery(e.target.value)} />
          </label>
          <button className="explore-search-button" disabled={!query.trim()}>Tìm kiếm</button>
        </form>
        <div className="explore-sort-row blog-filters">
          <select className="explore-scope" aria-label="Tỉnh thành" value={filters.province} onChange={e => setFilters({ ...filters, province: e.target.value, destination: '' })}>
            <option value="">Tất cả tỉnh thành</option>
            {provinces.map(([id, name]) => <option key={id} value={id}>{name}</option>)}
          </select>
          <select className="explore-scope" aria-label="Điểm đến" value={filters.destination} onChange={e => setFilters({ ...filters, destination: e.target.value })}>
            <option value="">Mọi điểm đến</option>
            {destinations.filter(d => !filters.province || d.province_id === filters.province).map(d => <option key={d.destination_id} value={d.destination_id}>{d.destination_name}</option>)}
          </select>
        </div>
      </section>
      <div className="blog-scroll" ref={list}>
        {result.isLoading && <div role="status" className="explore-state">Đang tìm địa điểm…</div>}
        {result.isError && !result.isFetchNextPageError && <div role="alert" className="explore-state">
          Chưa tải được kết quả. <button onClick={() => result.refetch()}>Thử lại</button>
        </div>}
        {result.data && <section className="explore-results">
          <div className="explore-results-heading"><h2>Kết quả tìm kiếm</h2>
            <span>{cards.length} / {result.data.pages[0].total} địa điểm</span>
          </div>
          {cards.length ? <Grid cards={cards} selected={selected} onHighlight={setActive} /> : <p>Chưa tìm thấy địa điểm phù hợp.</p>}
          {result.isFetchNextPageError && <p role="alert">Chưa tải được trang tiếp theo.</p>}
          {result.hasNextPage && <button className="blog-more" disabled={result.isFetching}
            onClick={() => result.fetchNextPage()}>{result.isFetchingNextPage ? 'Đang tải…' : 'Xem thêm'}</button>}
        </section>}
      </div>
    </div>
  </div>
}

export function ExplorerPage() {
  const [params] = useSearchParams()
  const savedOnly = params.get('saved') === '1'
  const osm = params.get('source') === 'osm'
  const saved = savedOnly ? savedPlaces() : []
  const options = useQuery({ queryKey: ['blog-options'], queryFn: ({ signal }) => blog.options(signal), enabled: !savedOnly && !osm, staleTime: 300000 })
  if (osm) return <OsmPreview />
  return <div className="national-explorer">
    <header className="explore-hero"><p>VIETNAM - TRAVEL EXPLORER</p><h1>Khám phá Du Lịch Việt Nam.</h1></header>
    {savedOnly ? <section className="explore-results"><h2>Địa điểm đã lưu</h2>
      {saved.length ? <Grid cards={saved.map(place => ({ place }))} /> : <p>Mở một địa điểm và bấm trái tim để lưu.</p>}
    </section> : options.data ? <SearchPage options={options.data} />
      : options.isError ? <div role="alert" className="explore-state">Không tải được bộ lọc. <button onClick={() => options.refetch()}>Thử lại</button></div>
        : <div role="status" className="explore-state">Đang tải bộ lọc…</div>}
  </div>
}
