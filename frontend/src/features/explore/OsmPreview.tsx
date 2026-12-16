import { useCallback, useLayoutEffect, useRef, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { ArrowLeft, ChevronLeft, ChevronRight, ExternalLink, Search, X } from 'lucide-react'
import { Link, useSearchParams } from 'react-router'
import { categoryLabels, displayName, hasCoordinates, osm, placeKey, type Category, type Destination, type OsmPlace } from '../../api/osm'
import { OsmMap } from './OsmMap'

const count = (n: number) => n.toLocaleString('vi-VN')
const categories = Object.keys(categoryLabels) as Category[]
const pageSize = 30

function ErrorNotice({ title, retry }: { title: string; retry: () => void }) {
  return <div className="osm-notice" role="alert">{title} <button onClick={retry}>Thử lại</button></div>
}

export function OsmPreview() {
  const [params, setParams] = useSearchParams()
  const catalog = useQuery({ queryKey: ['osm', 'destinations'], queryFn: ({ signal }) => osm.destinations(signal) })
  const all = catalog.data?.items ?? []
  const regions = new Map(all.map(d => [d.region_id, d.region_name]))
  const region = params.get('region') ?? ''
  const options = all.filter(d => !region || d.region_id === region)
  const destination = options.find(d => d.destination_id === Number(params.get('destination_id'))) ??
    options.find(d => d.boundary_status === 'approved')
  return <div className="national-explorer osm-preview">
    <header className="explore-hero">
      <div><p>KHÁM PHÁ VIỆT NAM</p><h1>OpenStreetMap</h1></div>
      <Link to="/explore"><ArrowLeft size={16} /> Khám phá hiện tại</Link>
    </header>
    {catalog.isPending ? <p role="status">Đang tải danh mục điểm đến…</p>
      : catalog.isError ? <ErrorNotice title="Không tải được danh mục điểm đến." retry={catalog.refetch} />
      : !all.length ? <p>Chưa có điểm đến.</p> :
      <>
        <div className="osm-selectors">
          <label>Vùng
            <select aria-label="Vùng" value={region} onChange={e => setParams({ source: 'osm', region: e.target.value })}>
              <option value="">Tất cả vùng</option>
              {[...regions].map(([id, name]) => <option key={id} value={id}>Miền {name}</option>)}
            </select>
          </label>
          <label>Điểm đến
            <select aria-label="Điểm đến" value={destination?.destination_id ?? ''} onChange={e =>
              setParams({ source: 'osm', region, destination_id: e.target.value })}>
              {options.map(d => <option key={d.destination_id} value={d.destination_id}>
                {d.name}{d.name !== d.province_name ? ' · ' + d.province_name : ''}
                {d.boundary_status !== 'approved' ? ' (Chờ duyệt ranh giới)' : ''}
              </option>)}
            </select>
          </label>
        </div>
        {!destination ? <p>Không tìm thấy điểm đến trong vùng này.</p>
          : destination.boundary_status !== 'approved' ?
            <p role="status">Ranh giới {destination.name} đang chờ duyệt. Chưa có kết quả chính thức.</p>
            : <DestinationView key={destination.destination_id} destination={destination} />}
      </>}
  </div>
}

function DestinationView({ destination }: { destination: Destination }) {
  const id = destination.destination_id
  const [category, setCategory] = useState<Category | ''>('')
  const [subcategory, setSubcategory] = useState('')
  const [term, setTerm] = useState('')
  const [search, setSearch] = useState('')
  const summary = useQuery({ queryKey: ['osm', 'summary', id], queryFn: ({ signal }) => osm.summary(id, signal) })
  const filters = {
    ...(category && { category }), ...(subcategory && { subcategory }), ...(search && { search }),
  }
  const results = useQuery({
    queryKey: ['osm', 'destinationPlaces', id, filters],
    queryFn: ({ signal }) => osm.destinationPlaces(id, filters, signal),
  })
  const types = summary.data?.subcategories.filter(s => s.subcategory && (!category || category === s.category)) ?? []
  return <>
    <section className="explore-filters" aria-label="Bộ lọc OpenStreetMap">
      <form className="explore-search-row" onSubmit={e => { e.preventDefault(); setSearch(term.trim()) }}>
        <label className="explore-query"><Search size={16} />
          <input type="search" aria-label="Tên địa điểm" value={term} placeholder="Tìm theo tên địa điểm…" maxLength={120}
            onChange={e => { setTerm(e.target.value); if (!e.target.value) { setSearch('') } }} />
        </label>
        <button className="explore-search-button">Tìm kiếm</button>
        <select className="explore-scope" aria-label="Loại chi tiết" value={subcategory} onChange={e => {
          setSubcategory(e.target.value)
        }}>
          <option value="">Mọi loại chi tiết</option>
          {[...new Set(types.map(s => s.subcategory))].map(name => <option key={name} value={name!}>{name}</option>)}
        </select>
      </form>
      <div className="explore-service-tabs">
        {(['', ...categories] as const).map(c => {
          const n = summary.data && (c ? summary.data.categories[c] : summary.data.total)
          return <button key={c} aria-pressed={category === c} onClick={() => {
            setCategory(c); setSubcategory('')
          }}>
            {c && <i className={c} />}{c ? categoryLabels[c] : 'Tất cả'} {n !== undefined && <b>{count(n)}</b>}
          </button>
        })}
        <button className="explore-reset" onClick={() => {
          setTerm(''); setSearch(''); setCategory(''); setSubcategory('')
        }}>Đặt lại</button>
      </div>
      {summary.isPending && <span role="status">Đang tải thống kê…</span>}
      {summary.isError && <ErrorNotice title="Không tải được thống kê." retry={summary.refetch} />}
    </section>
    <PageView key={JSON.stringify(filters)} destination={destination}
      places={results.data ?? []}
      pending={results.isPending} failed={results.isError} retry={results.refetch} />
  </>
}

type Results = {
  destination: Destination; places: OsmPlace[]
  pending: boolean; failed: boolean; retry: () => void
}

function PageView({ destination, places, pending, failed, retry }: Results) {
  const total = places.length
  const [start, setStart] = useState(0)
  const offset = start < total ? start : 0
  const cards = places.slice(offset, offset + pageSize)
  const id = destination.destination_id
  const boundary = useQuery({ queryKey: ['osm', 'boundary', id], queryFn: ({ signal }) => osm.boundary(id, signal), staleTime: 300_000 })
  const [key, setKey] = useState('')
  const [expanded, setExpanded] = useState(false)
  const list = useRef<HTMLDivElement>(null)
  const map = useRef<HTMLElement>(null)
  const selected = places.find(p => placeKey(p) === key)
  const detail = useQuery({
    queryKey: ['osm', 'detail', key], enabled: expanded && !!selected,
    queryFn: ({ signal }) => osm.detail(selected!, signal),
  })
  const chooseMarker = useCallback((place: OsmPlace) => {
    const index = places.indexOf(place)
    setStart(Math.floor(index / pageSize) * pageSize)
    setKey(placeKey(place))
    setExpanded(false)
  }, [places])
  useLayoutEffect(() => {
    const container = list.current
    if (!container) return
    const item = container.querySelector<HTMLElement>('[aria-pressed="true"]')
    if (!item) container.scrollTop = 0
    else if (item.offsetTop < container.scrollTop ||
      item.offsetTop + item.offsetHeight > container.scrollTop + container.clientHeight) {
      container.scrollTop = item.offsetTop
    }
  }, [key, offset])
  function changePage(next: number) {
    setStart(next)
    setKey('')
    setExpanded(false)
  }
  function chooseCard(place: OsmPlace) {
    setKey(placeKey(place))
    setExpanded(false)
    if (window.innerWidth < 1051) map.current?.scrollIntoView?.({ block: 'nearest' })
  }
  const page = 1 + offset / pageSize
  const pages = Math.ceil(total / pageSize)
  return <div className="explore-workspace">
    <section className="explore-results" aria-label="Danh sách địa điểm">
      <div className="explore-results-heading" aria-live="polite">
        <h2>{pending ? 'Đang tìm địa điểm…' : failed ? 'Kết quả' : `${count(total)} địa điểm`}</h2>
        {places.length > 0 && <span>{count(offset + 1)}–{count(offset + cards.length)} / {count(total)}</span>}
      </div>
      {failed ? <ErrorNotice title="Không tải được danh sách địa điểm." retry={retry} />
        : pending ? <div className="osm-loading" role="status">Đang tải dữ liệu OpenStreetMap…</div>
        : !places.length && <p role="status">Không có địa điểm phù hợp. Hãy thử thay đổi bộ lọc.</p>}
      <div ref={list} className="explore-results-list">
        {cards.map(p => <article className="explore-result-row" key={placeKey(p)} data-card={placeKey(p)}>
          <button className="explore-result-card" aria-pressed={selected === p} onClick={() => chooseCard(p)}>
            <strong>{displayName(p)}</strong>
            <span><i className={p.category} />{categoryLabels[p.category]}{p.subcategory && ' · ' + p.subcategory}</span>
            <span>{p.address?.trim() || 'Chưa có địa chỉ'}</span>
            <small>OpenStreetMap · {placeKey(p)}{!hasCoordinates(p) && ' · Thiếu tọa độ'}</small>
          </button>
        </article>)}
      </div>
      {pages > 0 && <nav className="osm-pages" aria-label="Phân trang">
        <button disabled={!offset} onClick={() => changePage(offset - pageSize)}><ChevronLeft size={16} /> Trước</button>
        <span>Trang {page}/{pages}</span>
        <button disabled={page >= pages} onClick={() => changePage(offset + pageSize)}>Sau <ChevronRight size={16} /></button>
      </nav>}
    </section>
    <section ref={map} className="osm-panel" aria-label="Bản đồ và chi tiết">
      <h2>{destination.name}</h2>
      {!pending && !failed && <p>Bản đồ hiển thị {count(places.filter(hasCoordinates).length)} điểm có tọa độ trong {count(total)} kết quả</p>}
      {boundary.isPending && <p role="status">Đang tải ranh giới…</p>}
      {boundary.isError && <ErrorNotice title="Không tải được ranh giới đã duyệt." retry={boundary.refetch} />}
      <OsmMap places={places} boundary={boundary.data} selected={selected}
        geometry={expanded ? detail.data?.geometry : null} onSelect={chooseMarker} />
      {selected && <div className="osm-selection">
        <button className="osm-close" aria-label="Đóng thông tin" onClick={() => { setKey(''); setExpanded(false) }}><X size={16} /></button>
        <strong>{displayName(selected)}</strong>
        <p>{categoryLabels[selected.category]}{selected.subcategory && ' · ' + selected.subcategory}</p>
        <p>{selected.address?.trim() || 'Chưa có địa chỉ'}</p>
        <p>{hasCoordinates(selected) ? `${selected.latitude}, ${selected.longitude}` : 'Thiếu tọa độ'}</p>
        <button className="osm-toggle" aria-expanded={expanded} onClick={() => setExpanded(!expanded)}>
          {expanded ? 'Thu gọn' : 'Xem chi tiết'}
        </button>
        <a href={`https://www.openstreetmap.org/${key}`} target="_blank" rel="noreferrer">OpenStreetMap <ExternalLink size={13} /></a>
        {expanded && (detail.isError ? <ErrorNotice title="Không tải được chi tiết." retry={detail.refetch} />
          : !detail.data ? <p role="status">Đang tải chi tiết…</p>
          : <div className="osm-tags">
            <b>{key} · {detail.data.geometry?.type ?? 'Thiếu hình học'}</b>
            <dl>{Object.entries(detail.data.tags ?? {}).map(([k,v]) =>
              <div key={k}><dt>{k}</dt><dd>{v}</dd></div>)}</dl>
          </div>)}
      </div>}
      <footer>
        {boundary.data && <p>Ranh giới · {boundary.data.properties.boundary_source_id} · {boundary.data.properties.boundary_version}</p>}
        <a href="https://www.openstreetmap.org/copyright">© OpenStreetMap contributors</a> · Geofabrik · ODbL 1.0<br />
        Nền 63 tỉnh năm 2020 · <a href="https://www.geoboundaries.org/api/current/gbHumanitarian/VNM/ADM1/">Government of Viet Nam / HDX · geoBoundaries</a> · CC BY 3.0 IGO
      </footer>
    </section>
  </div>
}
