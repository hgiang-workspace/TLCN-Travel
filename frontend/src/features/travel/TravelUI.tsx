import { useEffect, useRef, useState } from 'react'
import type { ReactNode } from 'react'
import { Bookmark, CalendarPlus, Check, ExternalLink, ImageOff, MapPin, Plus, Star, X } from 'lucide-react'
import { useQuery } from '@tanstack/react-query'
import { useNavigate } from 'react-router'
import { currentDataMode, isMockMode, travelService } from '../../services/travelService'
import { addPlaceToTrip, saveConfiguredTrip, toggleSaved, useTravelState } from '../../state/travelStore'
import { categoryLabels, paceLabels, statusLabels } from '../../types/travel'
import type { TravelPlace, TravelTrip, TripPace, TripStatus } from '../../types/travel'
import { addDays, provinceKey, todayDate } from '../../services/itineraryEngine'
import { configurationErrors, endDateOf, tripPlaces, tripScope } from '../../services/tripPlanner'
import './travel.css'

export function MockBadge() {
  return isMockMode() ? <span className="travel-mock-badge">Dữ liệu minh họa</span> : null
}
export function TravelImage({ src, alt, className = '' }: { src?: string; alt: string; className?: string }) {
  const [failed, setFailed] = useState<string[]>([])
  const safe = src && (/^https?:\/\//.test(src) || src.startsWith('/')) ? src : undefined
  const image = safe && !failed.includes(safe) ? safe : !failed.includes('/travel-fallback.svg') ? '/travel-fallback.svg' : undefined
  return image ? <img src={image} alt={alt} className={className} loading="lazy" onError={() => setFailed(previous => [...previous, image])} />
    : <div className={`travel-image-empty ${className}`} role="img" aria-label={`Chưa có ảnh ${alt}`}><ImageOff size={28} /></div>
}
export function TravelLoading({ label = 'Đang tải địa điểm…' }: { label?: string }) {
  return <div className="travel-loading" role="status" aria-label={label}><span /><span /><span /></div>
}
export function TravelEmpty({ title, children }: { title: string; children?: ReactNode }) {
  return <div className="travel-empty"><MapPin size={30} strokeWidth={1.4} /><h3>{title}</h3>{children}</div>
}
export function Modal({ title, onClose, children, drawer = false }: { title: string; onClose: () => void; children: ReactNode; drawer?: boolean }) {
  const ref = useRef<HTMLDivElement>(null)
  useEffect(() => {
    const previous = document.activeElement as HTMLElement | null
    const overflow = document.body.style.overflow
    document.body.style.overflow = 'hidden'
    ref.current?.querySelector<HTMLElement>('button, input, select, a[href]')?.focus()
    const keydown = (event: KeyboardEvent) => {
      if (event.key === 'Escape') { event.preventDefault(); onClose() }
      if (event.key !== 'Tab') return
      const nodes = Array.from(ref.current?.querySelectorAll<HTMLElement>('button:not(:disabled), input:not(:disabled), select:not(:disabled), a[href], textarea') ?? [])
      const first = nodes[0], last = nodes.at(-1)
      if (event.shiftKey && document.activeElement === first) { event.preventDefault(); last?.focus() }
      else if (!event.shiftKey && document.activeElement === last) { event.preventDefault(); first?.focus() }
    }
    document.addEventListener('keydown', keydown)
    return () => { document.body.style.overflow = overflow; document.removeEventListener('keydown', keydown); previous?.focus() }
  }, [onClose])
  return <div className="travel-overlay" onClick={event => { if (event.target === event.currentTarget) onClose() }}>
    <div ref={ref} role="dialog" aria-modal="true" aria-label={title} className={drawer ? 'travel-drawer' : 'travel-modal'}>
      <header><h2>{title}</h2><button className="travel-icon" aria-label="Đóng" onClick={onClose}><X size={20} /></button></header>{children}
    </div>
  </div>
}

export function TravelPlaceCard({ place, onOpen, selection, onSelect }: {
  place: TravelPlace; onOpen: () => void; selection?: boolean; onSelect?: () => void
}) {
  const { saved } = useTravelState(place.mode)
  const selected = saved.some(p => p.id === place.id)
  return <article className="travel-place-card">
    <div className="travel-card-photo"><button className="travel-photo-open" onClick={onOpen} aria-label={`Xem ${place.name}`}><TravelImage src={place.images[0]} alt={place.name} /></button>
      <button className={`travel-bookmark ${selected ? 'is-saved' : ''}`} aria-label={`${selected ? 'Bỏ lưu' : 'Lưu'} ${place.name}`} aria-pressed={selected} onClick={() => toggleSaved(place)}><Bookmark size={18} fill={selected ? 'currentColor' : 'none'} /></button>
      {onSelect && <label className="travel-card-select"><input type="checkbox" aria-label={`Chọn ${place.name}`} checked={selection ?? false} onChange={onSelect} /><span><Check size={14} /></span></label>}
    </div>
    <div className="travel-card-copy"><div className="travel-card-eyebrow">{place.category ? categoryLabels[place.category] : 'Địa điểm'}<span>{place.rating !== null && <><Star size={12} fill="currentColor" />{place.rating.toLocaleString('vi-VN', { maximumFractionDigits: 1 })}{place.source === 'foody' ? '/10' : ''}</>}</span></div>
      <button className="travel-place-name" onClick={onOpen}>{place.name}</button><p><MapPin size={12} />{place.provinceName ?? 'Chưa có địa phương'}</p>
      {place.tags.length > 0 && <div className="travel-tags">{place.tags.slice(0, 2).map(tag => <span key={tag}>{tag}</span>)}</div>}
    </div>
  </article>
}

export function CreateTripDialog({ places = [], trip, onClose }: { places?: TravelPlace[]; trip?: TravelTrip; onClose: () => void }) {
  const mode = currentDataMode()
  const { saved } = useTravelState(mode)
  const initial = trip ? tripPlaces(trip) : places
  const [name, setName] = useState(trip?.name ?? (places[0]?.provinceName ? `Khám phá ${places[0].provinceName}` : 'Chuyến đi của tôi'))
  const [province, setProvince] = useState(trip ? tripScope(trip) : initial.length && initial.every(p => provinceKey(p) === provinceKey(initial[0])) ? provinceKey(initial[0]) : '')
  const [start, setStart] = useState(trip?.startDate ?? todayDate())
  const [end, setEnd] = useState(trip ? endDateOf(trip) ?? addDays(todayDate(), trip.days.length - 1) : addDays(todayDate(), 2))
  const [pace, setPace] = useState<TripPace>(trip?.pace ?? 'balanced')
  const [status, setStatus] = useState<TripStatus>(trip?.status ?? 'draft')
  const [strategy, setStrategy] = useState<'manual' | 'suggested'>('manual')
  const [selectedIds, setSelectedIds] = useState(initial.map(p => p.id))
  const [eventIds, setEventIds] = useState(trip ? [...trip.days.flatMap(day => day.stops.flatMap(stop => stop.event ? [stop.event.id] : [])), ...(trip.unassigned ?? []).flatMap(item => item.event ? [item.event.id] : [])] : [])
  const [errors, setErrors] = useState<string[]>([])
  const provinces = useQuery({ queryKey: ['travel', mode, 'provinces'], queryFn: travelService.getProvinces })
  const catalog = useQuery({ queryKey: ['travel', mode, 'places'], queryFn: () => travelService.getPlaces() })
  const weather = useQuery({ queryKey: ['travel', mode, 'weather', province], queryFn: () => travelService.getWeather(province), enabled: Boolean(province) })
  const events = useQuery({ queryKey: ['travel', mode, 'events', province], queryFn: () => travelService.getEvents(province), enabled: Boolean(province) })
  const available = [...new Map([...initial, ...saved].map(place => [place.id, place])).values()]
  const options = new Map([...(provinces.data ?? []).map(p => [p.id, p.name] as const), ...available.map(p => [provinceKey(p), p.provinceName ?? 'Chưa có địa phương'] as const)])
  if (mode === 'production' && !options.size) options.set('unknown', 'Chưa xác định địa phương')
  if (trip?.provinceId && !options.has(trip.provinceId)) options.set(trip.provinceId, trip.provinceName ?? 'Chưa có địa phương')
  const selected = available.filter(place => selectedIds.includes(place.id)).map(place => {
    const enriched = catalog.data?.find(p => p.id === place.id && p.mode === place.mode)
    return enriched ? { ...place, coordinates: place.coordinates ?? enriched.coordinates, indoor: place.indoor ?? enriched.indoor, durationMinutes: place.durationMinutes ?? enriched.durationMinutes } : place
  })
  const selectedEvents = (events.data ?? []).filter(event => eventIds.includes(event.id) && selectedIds.includes(event.placeId))
  const navigate = useNavigate()
  return <Modal title={trip ? 'Chỉnh sửa chuyến đi' : 'Tạo lịch trình'} onClose={onClose}><form className="travel-form planner-trip-form" onChange={() => setErrors([])} onSubmit={event => {
    event.preventDefault()
    const config = { name, provinceId: province, provinceName: options.get(province) ?? '', startDate: start, endDate: end, pace, status: trip ? status : strategy === 'suggested' ? 'planned' as const : 'draft' as const }
    const issues = configurationErrors(config, selected, mode)
    if (issues.length) { setErrors(issues); return }
    try {
      const id = saveConfiguredTrip(config, { places: selected, provinceId: province, startDate: start, endDate: end, pace, strategy, events: selectedEvents, weather: weather.data ?? [] }, trip)
      onClose(); navigate(`/trips/${encodeURIComponent(id)}`)
    } catch (error) { setErrors([error instanceof Error ? error.message : 'Chưa tạo được lịch trình.']) }
  }}>
    <label>Tên chuyến đi<input required maxLength={100} value={name} onChange={e => setName(e.target.value)} /></label>
    <label>Tỉnh thành<select aria-label="Tỉnh thành chuyến đi" value={province} onChange={e => setProvince(e.target.value)}><option value="">Chọn tỉnh thành</option>{[...options].map(([key, label]) => <option key={key} value={key}>{label}</option>)}</select></label>
    <div className="planner-date-fields"><label>Ngày bắt đầu<input type="date" required value={start} onChange={e => setStart(e.target.value)} /></label><label>Ngày kết thúc<input type="date" required value={end} onChange={e => setEnd(e.target.value)} /></label></div>
    <label>Nhịp độ<select value={pace} onChange={e => setPace(e.target.value as TripPace)}>{Object.entries(paceLabels).map(([key, label]) => <option key={key} value={key}>{label}</option>)}</select></label>
    {trip && <label>Trạng thái<select value={status} onChange={e => setStatus(e.target.value as TripStatus)}>{Object.entries(statusLabels).map(([key, label]) => <option key={key} value={key}>{label}</option>)}</select></label>}
    <fieldset className="planner-strategies"><legend>Cách sắp xếp</legend><label><input type="radio" name="strategy" checked={strategy === 'manual'} onChange={() => setStrategy('manual')} />Tự sắp xếp</label><label><input type="radio" name="strategy" checked={strategy === 'suggested'} onChange={() => setStrategy('suggested')} />Gợi ý lịch trình</label></fieldset>
    <fieldset className="planner-place-options"><legend>Địa điểm đã chọn & đã lưu <span>{selected.length}</span></legend>{!available.length ? <p>Chưa có địa điểm đã lưu. Bạn vẫn có thể tạo chuyến đi trống.</p> : available.map(place => <label key={place.id} className={province && provinceKey(place) !== province ? 'outside-province' : ''}><input type="checkbox" checked={selectedIds.includes(place.id)} onChange={() => setSelectedIds(previous => previous.includes(place.id) ? previous.filter(id => id !== place.id) : [...previous, place.id])} /><span>{place.name}<small>{place.provinceName ?? 'Chưa có địa phương'}</small></span></label>)}</fieldset>
    {(!trip || strategy === 'suggested') && (events.data ?? []).some(item => selectedIds.includes(item.placeId)) && <fieldset className="planner-place-options"><legend>Sự kiện tại điểm đã chọn</legend>{(events.data ?? []).filter(item => selectedIds.includes(item.placeId)).map(item => <label key={item.id}><input type="checkbox" checked={eventIds.includes(item.id)} onChange={() => setEventIds(previous => previous.includes(item.id) ? previous.filter(id => id !== item.id) : [...previous, item.id])} /><span>{item.title}<small>{item.date} · {item.startTime ?? 'Chưa có giờ'}</small></span></label>)}</fieldset>}
    {errors.length > 0 && <div className="planner-form-error" role="alert">{errors.map(error => <p key={error}>{error}</p>)}</div>}
    {strategy === 'suggested' && (weather.isError || events.isError || catalog.isError) && <p role="status">Một phần dữ liệu bổ sung chưa tải được. Gợi ý sẽ chỉ dùng dữ liệu đã có.</p>}
    <button className="travel-primary" disabled={!name.trim() || (strategy === 'suggested' && (weather.isFetching || events.isFetching || catalog.isFetching))}><Plus size={16} />{trip ? 'Lưu thay đổi' : 'Tạo lịch trình'}</button>
  </form></Modal>
}

export function AddToTripDialog({ place, onClose }: { place: TravelPlace; onClose: () => void }) {
  const state = useTravelState(place.mode)
  const trips = state.trips.filter(trip => !tripScope(trip) || tripScope(trip) === provinceKey(place))
  const [tripId, setTripId] = useState('')
  const [dayId, setDayId] = useState('')
  const [create, setCreate] = useState(false)
  const [added, setAdded] = useState(false)
  const [error, setError] = useState('')
  const trip = trips.find(t => t.id === tripId) ?? trips[0]
  const already = trip?.days.some(day => day.stops.some(stop => stop.place.id === place.id))
  if (create) return <CreateTripDialog places={[place]} onClose={onClose} />
  return <Modal title="Thêm vào lịch trình" onClose={onClose}>
    <div className="travel-form"><p>{place.name}</p>{trips.length > 0 && <>
      <label>Chuyến đi<select value={trip?.id ?? ''} onChange={e => { setTripId(e.target.value); setDayId(''); setAdded(false) }}>{trips.map(t => <option key={t.id} value={t.id}>{t.name}</option>)}</select></label>
      <label>Ngày<select value={dayId || trip?.days[0]?.id} onChange={e => setDayId(e.target.value)}>{trip?.days.map((day, i) => <option key={day.id} value={day.id}>Ngày {i + 1}</option>)}</select></label>
      <button className="travel-primary" disabled={already || added} onClick={() => { if (trip) { try { const success = addPlaceToTrip(trip.id, place, dayId || trip.days[0].id); setAdded(success); setError(success ? '' : 'Chưa đủ thời gian. Địa điểm được giữ trong Chưa phân bổ.') } catch (cause) { setError(cause instanceof Error ? cause.message : 'Chưa thêm được địa điểm.') } } }}><Check size={16} />{already || added ? 'Đã có trong lịch trình' : 'Thêm địa điểm'}</button>
      {error && <p role="alert">{error}</p>}
      {(added || already) && <p role="status">Địa điểm đã có trong chuyến đi.</p>}
    </>}<button className="travel-secondary" onClick={() => setCreate(true)}><Plus size={16} />Tạo lịch trình mới</button></div>
  </Modal>
}

export function PlaceDetailDrawer({ place, onClose }: { place: TravelPlace; onClose: () => void }) {
  const { saved } = useTravelState(place.mode)
  const [adding, setAdding] = useState(false)
  const query = useQuery({ queryKey: ['travel-reviews', place.mode, place.id], queryFn: () => travelService.getReviews(place.id), enabled: place.mode === 'mock' })
  const reviews = place.mode === 'mock' ? query.data ?? [] : place.reviews ?? []
  const selected = saved.some(p => p.id === place.id)
  const labels = { positive: 'Tích cực', neutral: 'Trung lập', negative: 'Tiêu cực', unknown: 'Chưa phân loại' }
  if (adding) return <AddToTripDialog place={place} onClose={() => setAdding(false)} />
  return <Modal title={place.name} onClose={onClose} drawer>
    <TravelImage src={place.images[0]} alt={place.name} className="travel-drawer-cover" />
    <div className="travel-detail-body"><div className="travel-detail-meta"><span><MapPin size={15} />{place.provinceName ?? 'Chưa có địa phương'}</span>{place.rating !== null && <span><Star size={15} />{place.rating.toLocaleString('vi-VN')}{place.source === 'foody' ? '/10' : '/5'}</span>}</div>
      {place.address && <p className="travel-address">{place.address}</p>}<div className="travel-tags">{place.tags.map(tag => <span key={tag}>{tag}</span>)}</div><p>{place.description}</p>
      <div className="travel-detail-actions"><button className="travel-secondary" aria-pressed={selected} onClick={() => toggleSaved(place)}><Bookmark size={16} fill={selected ? 'currentColor' : 'none'} />{selected ? 'Đã lưu địa điểm' : 'Lưu địa điểm'}</button><button className="travel-primary" onClick={() => setAdding(true)}><CalendarPlus size={16} />Thêm vào lịch trình</button></div>
      {place.sourceUrl && /^https?:\/\//.test(place.sourceUrl) && <a className="travel-source" href={place.sourceUrl} target="_blank" rel="noopener noreferrer">Xem nguồn<ExternalLink size={13} /></a>}
      <h3>Đánh giá & cảm nhận</h3>
      {query.isPending && place.mode === 'mock' ? <TravelLoading label="Đang tải đánh giá…" /> : query.isError && place.mode === 'mock' ? <p role="alert">Chưa tải được đánh giá. <button onClick={() => void query.refetch()}>Thử lại</button></p> : !reviews.length ? <p>Chưa có đánh giá để hiển thị.</p> : reviews.map(review => <article className="travel-review" key={review.id}><div><strong>{review.author}</strong><span className={`travel-sentiment ${review.sentiment}`}>{labels[review.sentiment]}</span></div><p>{review.text}</p>{review.date && <time dateTime={review.date}>{new Date(`${review.date}T12:00:00`).toLocaleDateString('vi-VN')}</time>}</article>)}
    </div>
  </Modal>
}
