import { useRef, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { Bus, ExternalLink, MapPin, Plane, Star, TrainFront } from 'lucide-react'
import { getJson } from '../../api/client'
import { normalizeTravelText } from '../../services/travelService'
import './transport-routes.css'

const modes = {
  bus: { label: 'Xe khách', Icon: Bus },
  train: { label: 'Tàu hỏa', Icon: TrainFront },
  flight: { label: 'Máy bay', Icon: Plane },
}
type Mode = keyof typeof modes
type Offer = {
  offer_sk?: string
  departure_date?: string
  departure_time?: string
  arrival_time?: string
  pickup_raw?: string
  vehicle_type?: string
  directory?: boolean
  requested_origin: string
  requested_destination: string
  transport_type: Mode
  operator_name: string
  source_url: string | null
  dropoff_raw?: string
  price_vnd?: number | string | null
  collected_at_utc?: string
  province?: string
  photo?: Photo
}
type Photo = { route: string; operator_name: string; image_url: string; rating?: number; review_count?: number }
type Media = { provinces: Record<string, string>; items: Photo[] }
type Fare = { amount: number; day: string }
type FareFile = {
  checked_at: string
  fares: { mode: Mode; destination: string; operator: string; url: string; price_vnd: number }[]
  fallback?: Offer[]
}
type Route = { key: string; origin: string; destination: string; mode: Mode; name: string; photo?: Photo; fare?: Fare; url?: string; offer: Offer }
type Listing = { destination: string; origin: string; operator: string; mode: Mode; province: string; url: string; stop?: string; photo?: Photo }

async function loadDirectory(file: string, signal: AbortSignal): Promise<Offer[]> {
  const response = await fetch('/vexere_' + file + '.json', { signal })
  if (!response.ok) throw new Error('Missing route directory')
  const { items }: { items: Listing[] } = await response.json()
  return items.map(row => ({
    requested_origin: row.origin, requested_destination: row.destination,
    transport_type: row.mode, operator_name: row.operator, source_url: row.url,
    province: row.province, photo: row.photo, dropoff_raw: row.stop, directory: true,
  }))
}

function routeLink(source: string | null, mode: Mode) {
  if (!source?.startsWith('https://vexere.com/')) return
  const url = new URL(source)
  if (mode === 'bus') url.search = ''
  else {
    url.searchParams.delete('date[depart]')
    url.searchParams.delete('date[return]')
    url.searchParams.delete('date')
  }
  return url.href
}

const localDay = new Intl.DateTimeFormat('sv-SE', { timeZone: 'Asia/Ho_Chi_Minh' })
function addFare(route: Route, value: Offer['price_vnd'], observed?: string) {
  const amount = Number(value)
  if (!Number.isSafeInteger(amount) || amount <= 0) return
  const day = observed && Number.isFinite(Date.parse(observed)) ? localDay.format(new Date(observed)) : ''
  if (!route.fare || day > route.fare.day || (day === route.fare.day && amount < route.fare.amount)) {
    route.fare = { amount, day }
  }
}

function getRoutes(items: Offer[], media: Media | undefined, scope: string, search: string, fares?: FareFile) {
  const photos = new Map(media?.items.map(item => [JSON.stringify([item.route, item.operator_name]), item]))
  const prices = new Map(fares?.fares.map(row => [JSON.stringify([row.mode, row.destination, row.operator, row.url]), row.price_vnd]))
  const choices = new Map<string, Route>()
  const needle = normalizeTravelText(search.trim())
  for (const offer of items) {
    const { requested_origin: origin, requested_destination: destination, transport_type: mode, operator_name: name } = offer
    if (!Object.hasOwn(modes, mode) || !origin || !destination) continue
    const province = offer.province ?? media?.provinces[destination] ?? destination
    if (scope && province !== scope) continue
    if (!normalizeTravelText([origin, destination, province, offer.pickup_raw, offer.dropoff_raw,
      offer.vehicle_type, name, modes[mode].label].join(' ')).includes(needle)) continue
    const url = routeLink(offer.source_url, mode)
    const key = offer.offer_sk || JSON.stringify([origin, destination, mode, name, offer.directory,
      offer.departure_date, offer.departure_time, offer.arrival_time, offer.vehicle_type,
      offer.pickup_raw, offer.dropoff_raw, offer.price_vnd, offer.collected_at_utc])
    if (choices.has(key)) continue
    const photo = mode === 'bus' && url ? photos.get(JSON.stringify([url, name])) ?? (
      offer.photo?.operator_name === name && offer.photo.route === url ? offer.photo : undefined
    ) : undefined
    const choice: Route = { key, origin, destination, mode, name, url, offer, photo }
    if (offer.directory && origin === 'Hồ Chí Minh') {
      addFare(choice, prices.get(JSON.stringify([mode, destination, name, url])), fares?.checked_at)
    } else {
      addFare(choice, offer.price_vnd, offer.collected_at_utc)
    }
    choices.set(key, choice)
  }
  return [...choices.values()].sort((a, b) => a.destination.localeCompare(b.destination, 'vi')
    || (a.fare?.amount ?? Infinity) - (b.fare?.amount ?? Infinity) || a.name.localeCompare(b.name, 'vi')
    || (a.offer.departure_time ?? '').localeCompare(b.offer.departure_time ?? ''))
}

function RouteCard({ route }: { route: Route }) {
  const { Icon, label } = modes[route.mode]
  const [failed, setFailed] = useState('')
  const { name, photo, fare, offer } = route
  const image = photo?.image_url
  return <article className="vx-route">
    <div className={`vx-image vx-${route.mode}`}>
      {image?.startsWith('https://static.vexere.com/') && failed !== image
        ? <img src={image} alt={name} loading="lazy" decoding="async" referrerPolicy="no-referrer" onError={() => setFailed(image)} />
        : <Icon size={42} strokeWidth={1.4} aria-label={label} />}
    </div>
    <div className="vx-details">
      <span className="vx-mode"><Icon size={14} />{label}</span>
      <h3>{route.origin} → {route.destination}</h3>
      <strong className="vx-operator">{name}</strong>
      {offer.departure_time && <div className="vx-time">
        <strong>{offer.departure_time}{offer.arrival_time && ` → ${offer.arrival_time}`}</strong>
        {offer.departure_date && <span>{offer.departure_date.split('-').reverse().join('/')}</span>}
      </div>}
      {offer.vehicle_type && offer.vehicle_type !== 'Unknown' && <span>{offer.vehicle_type}</span>}
      {offer.dropoff_raw && <span className="vx-mode"><MapPin size={13} />
        {[offer.pickup_raw, offer.dropoff_raw].filter(Boolean).join(' → ')}</span>}
      <div className="vx-footer">
        {photo?.rating != null && photo.rating > 0 && <span><Star size={13} fill="currentColor" />
          {photo.rating.toLocaleString('vi-VN')} {photo.review_count != null && `(${photo.review_count.toLocaleString('vi-VN')})`}</span>}
        {route.url && <a href={route.url} target="_blank" rel="noopener noreferrer">Vexere <ExternalLink size={13} /></a>}
      </div>
      <div className="vx-price">
        {fare ? <><strong>{offer.directory && 'Từ '}{fare.amount.toLocaleString('vi-VN')} ₫</strong>
          <small>Giá tham khảo{fare.day && ' · ' + fare.day.split('-').reverse().join('/')}</small></>
          : <small>Chưa có giá tham khảo</small>}
      </div>
    </div>
  </article>
}

type Props = { scope: string; search: string; showMap: boolean; toggleMap: () => void }
export function TransportRoutes({ scope, search, showMap, toggleMap }: Props) {
  const fares = useQuery({
    queryKey: ['vexere-fares'], staleTime: 300_000, retry: false,
    queryFn: async ({ signal }) => {
      const response = await fetch('/vexere_fares.json', { signal })
      if (!response.ok) throw new Error('Missing fares')
      const data: FareFile = await response.json()
      if (!Array.isArray(data.fares)) throw new Error('Invalid fares')
      return data
    },
  })
  const departures = useQuery({
    queryKey: ['vexere-departures'], staleTime: 300_000, retry: false,
    queryFn: async ({ signal }) => {
      const response = await fetch('/vexere_departures.json', { signal })
      if (!response.ok) throw new Error('Missing departures')
      const data: { items: Offer[] } = await response.json()
      if (!Array.isArray(data.items)) throw new Error('Invalid departures')
      return data.items
    },
  })
  const offers = useQuery({
    queryKey: ['transport-dashboard'],
    queryFn: ({ signal }) => getJson<{ items: Offer[] }>('/api/v1/transport/dashboard', undefined, signal),
  })
  const media = useQuery({
    queryKey: ['vexere-media'], staleTime: 300_000, retry: false,
    queryFn: async ({ signal }) => {
      const response = await fetch('/vexere_media.json', { signal })
      if (!response.ok) throw new Error('Missing media')
      const data: Media = await response.json()
      if (!Array.isArray(data.items) || !data.provinces) throw new Error('Invalid media')
      return data
    },
  })
  const directory = useQuery({
    queryKey: ['vexere-directory'], staleTime: 300_000, retry: false,
    queryFn: async ({ signal }) => {
      const results = await Promise.allSettled(['bus', 'rail_air'].map(file => loadDirectory(file, signal)))
      return { items: results.flatMap(r => r.status === 'fulfilled' ? r.value : []),
        partial: results.some(r => r.status === 'rejected') }
    },
  })
  const [mode, setMode] = useState<Mode | 'all'>('all')
  const saved = departures.data ?? fares.data?.fallback ?? []
  const schedules = new Map(saved.map(item => [item.offer_sk, item]))
  const published = offers.data?.items.map(item => item.offer_sk
    ? { ...schedules.get(item.offer_sk), ...item } : item) ?? saved
  const all = getRoutes([...(directory.data?.items ?? []), ...published], media.data, scope, search, fares.data)
  const routes = all.filter(route => mode === 'all' || route.mode === mode)
  const loading = departures.isPending || media.isPending || directory.isPending || fares.isPending
  return <section className="explore-results" aria-label="Tuyến di chuyển" aria-live="polite">
    <div className="explore-results-heading">
      <h2>Tuyến di chuyển</h2>
      {!loading && <span>{routes.length} LỰA CHỌN · VEXERE</span>}
      <button type="button" className="explore-map-toggle" aria-expanded={showMap} aria-controls="explore-vietnam-map" onClick={toggleMap}>
        <MapPin size={15} />{showMap ? 'Ẩn bản đồ' : 'Hiện bản đồ'}
      </button>
    </div>
    {media.isError && <p className="explore-results-note">Thiếu ảnh và một số liên kết tỉnh thành. <button onClick={() => void media.refetch()}>Thử lại</button></p>}
    <div className="vx-filters" role="group" aria-label="Phương tiện">
      <button aria-pressed={mode === 'all'} onClick={() => setMode('all')}>Tất cả {all.length}</button>
      {(['bus', 'train', 'flight'] as const).map(key => {
        const { label, Icon } = modes[key]
        return <button key={key} aria-pressed={mode === key} onClick={() => setMode(key)}>
          <Icon size={14} />{label} {all.filter(route => route.mode === key).length}
        </button>
      })}
    </div>
    <p className="explore-results-note">Dữ liệu tham khảo từ TP.HCM · Giờ và giá theo ngày đã ghi nhận</p>
    {(offers.isError || fares.isError || directory.data?.partial || directory.isError) && <p role="alert">
      {offers.isError && fares.data && !directory.data?.partial ? 'Đang dùng dữ liệu đã lưu.' : 'Chưa tải đủ thông tin tuyến và giá.'} <button onClick={() => {
      if (fares.isError) void fares.refetch()
      if (offers.isError) void offers.refetch()
      if (directory.data?.partial || directory.isError) void directory.refetch()
    }}>Thử lại</button></p>}
    {loading && <p role="status">Đang tải tuyến…</p>}
    {!routes.length ? !loading && <p className="explore-state">Chưa tìm thấy tuyến phù hợp.</p>
      : <RoutePages key={JSON.stringify([mode, scope, search])} routes={routes} />}
  </section>
}

function RoutePages({ routes }: { routes: Route[] }) {
  const [page, setPage] = useState(1)
  const start = useRef<HTMLDivElement>(null)
  const size = 4
  const total = Math.ceil(routes.length / size)
  const current = Math.min(page, total)
  const offset = (current - 1) * size
  function move(next: number) {
    setPage(next)
    if (start.current && start.current.getBoundingClientRect().top < 0) {
      start.current.scrollIntoView({ block: 'start' })
    }
  }
  return <div ref={start} className="vx-pages">
    {total > 1 && <nav aria-label="Phân trang chuyến đi" className="vx-pagination">
      <button disabled={current === 1} onClick={() => move(current - 1)}>← Trước</button>
      <label>Trang <select aria-label="Chọn trang" value={current} onChange={e => move(Number(e.target.value))}>
        {Array.from({ length: total }, (_, i) => <option key={i} value={i + 1}>{i + 1}</option>)}
      </select> / {total}</label>
      <button disabled={current === total} onClick={() => move(current + 1)}>Sau →</button>
    </nav>}
    <div className="vx-list">{routes.slice(offset, offset + size).map(route => <RouteCard key={route.key} route={route} />)}</div>
  </div>
}
