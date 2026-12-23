import { lazy, Suspense, useLayoutEffect, useMemo, useRef, useState } from 'react'
import { useInfiniteQuery, useQuery } from '@tanstack/react-query'
import { Link, useLocation, useNavigate, useSearchParams } from 'react-router'
import { blog, entityLabels, savedPlaces, type BlogCard, type BlogOptions } from '../../api/explore'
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

export function PlaceCard({ card, selected, onHighlight, similar = false }: Highlight & { card: BlogCard; similar?: boolean }) {
  const location = useLocation()
  const { place } = card
  const [index, setIndex] = useState(0)
  const photo = place.images[index]
  const rating = place.rating != null && <span className="blog-rating">★ {place.rating}</span>
  return <Link className="blog-card" data-place={place.google_place_id}
    aria-current={selected === place.google_place_id ? "true" : undefined} to={detailUrl(card, location.search)}
    onMouseEnter={() => onHighlight?.(place.google_place_id)} onMouseLeave={() => onHighlight?.('')}
    onFocus={() => onHighlight?.(place.google_place_id)} onBlur={() => onHighlight?.('')}
    state={similar ? { fromDetail: true } : { fromList: true }}
    onClick={similar ? undefined : () => rememberScroll(location.key)}>
    {photo && <div className="blog-thumbnail">
      <img loading="lazy" alt="" src={blog.photo(photo)} onError={() => setIndex(i => i + 1)} />
      {rating}
    </div>}
    <div className="blog-info">
      {place.name && <h3>{place.name}</h3>}
      {place.entity_type && <p>{[entityLabels[place.entity_type], place.destination_name].filter(Boolean).join(' · ')}</p>}
      {!photo && rating}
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

function foldName(name: string) {
  return name.trim().toLowerCase().normalize('NFD').replace(/\p{M}/gu, '').replace(/đ/g, 'd')
}

function DestinationPicker({ destinations, value, onSelect }: {
  destinations: BlogOptions['destinations']; value: string; onSelect: (id: string) => void
}) {
  const [term, setTerm] = useState<string | null>(null)
  const [active, setActive] = useState(0)
  const open = term !== null
  const selected = destinations.find(d => String(d.destination_id) === value)
  const needle = foldName(term ?? '')
  const choices = destinations
    .filter(d => foldName(d.destination_name).includes(needle))
    .map(d => ({ id: String(d.destination_id), name: d.destination_name }))
  if (!needle) choices.unshift({ id: '', name: 'Mọi điểm đến' })

  function choose(id: string) {
    setTerm(null)
    onSelect(id)
  }

  useLayoutEffect(() => {
    if (open) document.getElementById('destination-' + active)?.scrollIntoView?.({ block: 'nearest' })
  }, [active, open])

  return <div className="blog-destination">
    <input className="explore-scope" role="combobox" aria-label="Điểm đến"
      aria-expanded={open} aria-controls="destination-list" aria-autocomplete="list"
      aria-activedescendant={open && choices[active] ? 'destination-' + active : undefined}
      autoComplete="off" placeholder={selected?.destination_name || 'Mọi điểm đến'}
      value={term ?? selected?.destination_name ?? ''}
      onFocus={() => { setTerm(''); setActive(0) }}
      onClick={() => { if (!open) { setTerm(''); setActive(0) } }}
      onBlur={() => setTerm(null)}
      onChange={e => { setTerm(e.target.value); setActive(0) }}
      onKeyDown={e => {
        if (e.nativeEvent.isComposing) return
        if (e.key === 'Escape') setTerm(null)
        if (e.key === 'Enter' && open && choices[active]) choose(choices[active].id)
        if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
          e.preventDefault()
          if (!open) { setTerm(''); setActive(0) }
          else if (choices.length) setActive((active + (e.key === 'ArrowDown' ? 1 : -1) + choices.length) % choices.length)
        }
      }} />
    {open && <div id="destination-list" role="listbox" aria-label="Danh sách điểm đến">
      {choices.map((choice, index) => <div key={choice.id} id={'destination-' + index}
        role="option" aria-selected={choice.id === value} className={index === active ? 'is-active' : ''}
        onMouseDown={e => e.preventDefault()} onClick={() => choose(choice.id)}>
        {choice.name}
      </div>)}
      {!choices.length && <div role="status">Không tìm thấy điểm đến</div>}
    </div>}
  </div>
}

function SearchPage({ options }: { options: BlogOptions }) {
  const destinations = useMemo(() => [...options.destinations].sort(
    (a, b) => a.destination_name.localeCompare(b.destination_name, 'vi')
  ), [options.destinations])
  const [params, setParams] = useSearchParams()
  const destination = params.get('destination') ?? ''
  const filters = {
    q: params.get('q') ?? '', destination, kind: params.get('kind') ?? '',
    province: destinations.find(d => String(d.destination_id) === destination)?.province_id ?? '',
  }
  const [query, setQuery] = useState(filters.q)
  const [active, setActive] = useState('')
  const [selected, setSelected] = useState('')
  const list = useRef<HTMLDivElement>(null)
  const location = useLocation()
  const navigate = useNavigate()

  function setFilters(changes: Partial<typeof filters>) {
    const next = new URLSearchParams()
    const updated = { ...filters, ...changes }
    updated.province = destinations.find(d => String(d.destination_id) === updated.destination)?.province_id ?? ''
    for (const [key, value] of Object.entries(updated)) {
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
    return { cards, places: cards.map(card => card.place).filter(place => !place.entity_type) }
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
        <div className="explore-filter-heading">
          <ExploreIcon name="spark" /><h2>Tìm theo sở thích</h2>
          <button className="explore-reset" onClick={() => setFilters({ destination: '', kind: '' })}>Xóa bộ lọc</button>
        </div>
        <form className="blog-search-form" role="search" aria-label="Tìm trong blog" onSubmit={e => {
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
        <div className="blog-filters">
          <DestinationPicker destinations={destinations} value={destination}
            onSelect={id => setFilters({ destination: id })} />
          <select className="explore-scope" aria-label="Phân loại" value={filters.kind} onChange={e => setFilters({ kind: e.target.value })}>
            <option value="">Tất cả phân loại</option>
            <option value="ATTRACTION">Địa điểm tham quan</option>
            {Object.entries(entityLabels).map(([kind, label]) => <option key={kind} value={kind}>{label}</option>)}
          </select>
        </div>
      </section>
      <div className="blog-scroll" ref={list}>
        {result.isLoading && <div role="status" className="explore-state">Đang tìm kiếm…</div>}
        {result.isError && !result.isFetchNextPageError && <div role="alert" className="explore-state">
          Chưa tải được kết quả. <button onClick={() => result.refetch()}>Thử lại</button>
        </div>}
        {result.data && <section className="explore-results">
          <div className="explore-results-heading"><h2>Kết quả tìm kiếm</h2>
            <span>{cards.length} / {result.data.pages[0].total} kết quả</span>
          </div>
          {cards.length ? <Grid cards={cards} selected={selected} onHighlight={setActive} /> : <p>Chưa tìm thấy kết quả phù hợp.</p>}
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
    {savedOnly ? <section className="explore-results"><h2>Địa điểm đã lưu</h2>
      {saved.length ? <Grid cards={saved.map(place => ({ place }))} /> : <p>Mở một địa điểm và bấm trái tim để lưu.</p>}
    </section> : options.data ? <SearchPage options={options.data} />
      : options.isError ? <div role="alert" className="explore-state">Không tải được bộ lọc. <button onClick={() => options.refetch()}>Thử lại</button></div>
        : <div role="status" className="explore-state">Đang tải bộ lọc…</div>}
  </div>
}
