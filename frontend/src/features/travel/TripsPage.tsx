import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { Link, useNavigate, useParams } from 'react-router'
import { ArrowDown, ArrowLeft, ArrowUp, CalendarDays, Clock3, Cloud, CloudRain, Copy, Info, MapPin, Pencil, Plus, Route, Sun, Trash2 } from 'lucide-react'
import { addPlaceToTrip, addTripDay, deleteTrip, duplicateTrip, retrySampleTrips, updateTrip, useTravelState } from '../../state/travelStore'
import { currentDataMode, travelService } from '../../services/travelService'
import { addDays, clock, hasCoordinates, haversine, provinceKey, reflowDay, timeMinutes } from '../../services/itineraryEngine'
import { displayedStops, endDateOf, tripPlaces, tripScope } from '../../services/tripPlanner'
import type { TravelPlace, TravelTrip, TripStop, UnassignedStop } from '../../types/travel'
import { paceLabels, statusLabels } from '../../types/travel'
import { CreateTripDialog, MockBadge, Modal, PlaceDetailDrawer, TravelEmpty, TravelImage, TravelLoading } from './TravelUI'
import { StopEditor } from './StopEditor'
import { ProvinceMap } from './ProvinceMap'
import './planner.css'

const dateLabel = (date?: string | null) => date ? new Date(date + 'T12:00:00').toLocaleDateString('vi-VN') : 'Chưa chọn ngày'

export function TripsPage() {
  const { trips, storageWarning, seededTrips, sampleLoadFailed } = useTravelState()
  const [creating, setCreating] = useState(false)
  const [editing, setEditing] = useState<TravelTrip | null>(null)
  const [deleting, setDeleting] = useState<TravelTrip | null>(null)
  const navigate = useNavigate()
  const mode = currentDataMode()
  const provinces = useQuery({ queryKey: ['travel', mode, 'provinces'], queryFn: travelService.getProvinces })
  return <div className="travel-page"><header className="travel-page-header"><div><p className="travel-eyebrow">NHỮNG CHUYẾN ĐI ĐANG CHỜ</p><h1>Lịch trình của tôi</h1><p>Những nơi muốn đến, theo nhịp đi của bạn.</p></div><div className="travel-header-actions"><MockBadge /><button className="travel-primary" onClick={() => setCreating(true)}><Plus size={17} />Tạo lịch trình</button></div></header>
    {storageWarning && <p role="status" className="travel-storage-warning">Chưa lưu được thay đổi trên thiết bị.</p>}
    {!trips.length && !seededTrips && !sampleLoadFailed ? <TravelLoading label="Đang tải lịch trình…" /> : !trips.length && sampleLoadFailed ? <TravelEmpty title="Chưa tải được lịch trình mẫu"><button className="travel-secondary" onClick={retrySampleTrips}>Thử lại</button></TravelEmpty> : !trips.length ? <TravelEmpty title="Chuyến đi đầu tiên của bạn"><button className="travel-primary" onClick={() => setCreating(true)}>Tạo lịch trình mới</button></TravelEmpty> : <div className="travel-trip-grid">{trips.map(trip => {
      const places = tripPlaces(trip)
      const names = [...new Set(places.map(place => place.provinceName).filter(Boolean))]
      const province = provinces.data?.find(p => p.id === tripScope(trip))
      return <article className="travel-trip-card planner-trip-card" key={trip.id}><Link to={`/trips/${encodeURIComponent(trip.id)}`} className="planner-trip-cover"><TravelImage src={province?.cover ?? places[0]?.images[0]} alt={trip.name} /><span className={`planner-status ${trip.status ?? 'draft'}`}>{statusLabels[trip.status ?? 'draft']}</span></Link><div><Link to={`/trips/${encodeURIComponent(trip.id)}`}><h2>{trip.name}</h2></Link><p><MapPin size={14} />{trip.provinceName || names.join(' · ') || 'Chưa chọn điểm đến'}</p>
        <p className="planner-card-dates"><CalendarDays size={14} />{dateLabel(trip.startDate)} → {dateLabel(endDateOf(trip))}</p>
        <footer><span><CalendarDays size={15} />{trip.days.length} ngày</span><span><Route size={15} />{places.length} địa điểm</span></footer>
        <div className="planner-card-actions"><button className="travel-icon" aria-label={`Chỉnh sửa ${trip.name}`} title="Chỉnh sửa" onClick={() => setEditing(trip)}><Pencil size={16} /></button><button className="travel-icon" aria-label={`Nhân bản ${trip.name}`} title="Nhân bản" onClick={() => { const id = duplicateTrip(trip.id); if (id) navigate(`/trips/${encodeURIComponent(id)}`) }}><Copy size={16} /></button><button className="travel-icon" aria-label={`Xóa ${trip.name}`} title="Xóa" onClick={() => setDeleting(trip)}><Trash2 size={16} /></button></div>
      </div></article>
    })}</div>}
    {(creating || editing) && <CreateTripDialog trip={editing ?? undefined} onClose={() => { setCreating(false); setEditing(null) }} />}
    {deleting && <Modal title="Xóa chuyến đi?" onClose={() => setDeleting(null)}><div className="travel-form"><p>“{deleting.name}” sẽ được xóa khỏi danh sách chuyến đi. Địa điểm đã lưu được giữ lại.</p><div className="travel-detail-actions"><button className="travel-secondary" onClick={() => setDeleting(null)}>Giữ chuyến đi</button><button className="travel-primary planner-delete" onClick={() => { deleteTrip(deleting.id); setDeleting(null) }}>Xóa chuyến đi</button></div></div></Modal>}
  </div>
}

export function TripDetailPage() {
  const { id } = useParams()
  const { trips, saved, storageWarning, seededTrips, sampleLoadFailed } = useTravelState()
  const trip = trips.find(t => t.id === id)
  const [active, setActive] = useState<TravelPlace | null>(null)
  const [addingDay, setAddingDay] = useState<string | null>(null)
  const [editingTrip, setEditingTrip] = useState(false)
  const [editingStop, setEditingStop] = useState<TripStop | null>(null)
  const [dayId, setDayId] = useState('')
  const [notice, setNotice] = useState('')
  const mode = currentDataMode()
  const scope = trip ? tripScope(trip) : ''
  const weather = useQuery({ queryKey: ['travel', mode, 'weather', scope], queryFn: () => travelService.getWeather(scope), enabled: Boolean(scope) })
  if (!trip && !seededTrips && !sampleLoadFailed) return <div className="travel-page"><TravelLoading label="Đang tải lịch trình…" /></div>
  if (!trip && sampleLoadFailed) return <div className="travel-page"><TravelEmpty title="Chưa tải được lịch trình mẫu"><button className="travel-secondary" onClick={retrySampleTrips}>Thử lại</button></TravelEmpty></div>
  if (!trip) return <div className="travel-page"><TravelEmpty title="Không tìm thấy lịch trình"><Link className="travel-secondary" to="/trips">Về lịch trình của tôi</Link></TravelEmpty></div>
  const selectedIndex = Math.max(0, trip.days.findIndex(day => day.id === dayId))
  const day = trip.days[selectedIndex]
  const stops = displayedStops(trip, selectedIndex)
  const date = trip.startDate ? addDays(trip.startDate, selectedIndex) : ''
  const dayWeather = weather.data?.find(w => w.date === date)
  const WeatherIcon = dayWeather?.condition === 'rainy' ? CloudRain : dayWeather?.condition === 'sunny' ? Sun : Cloud
  const assignedIds = new Set(trip.days.flatMap(d => d.stops.map(stop => stop.place.id)))
  const available = saved.filter(place => !assignedIds.has(place.id) && (!scope || provinceKey(place) === scope))
  const update = (fn: (current: TravelTrip) => TravelTrip) => updateTrip(trip.id, fn)
  const provinceName = trip.provinceName || tripPlaces(trip).find(place => provinceKey(place) === scope)?.provinceName || ''
  const applyOrder = (ordered: TripStop[]) => {
    const flowed = reflowDay({ id: day.id, stops: ordered }, date)
    update(current => ({ ...current, days: current.days.map(item => item.id === day.id ? flowed.day : item), unassigned: [...(current.unassigned ?? []), ...flowed.unassigned] }))
    if (flowed.unassigned.length) setNotice('Một số điểm đã chuyển sang Chưa phân bổ vì chưa đủ thời gian.')
  }
  const moveDay = (stop: TripStop, target: string) => {
    if (target === day.id) return
    const index = trip.days.findIndex(item => item.id === target)
    const targetDate = trip.startDate ? addDays(trip.startDate, index) : ''
    if (stop.event && stop.event.date !== targetDate) { setNotice('Sự kiện chỉ được xếp đúng ngày tổ chức.'); return }
    const flowed = reflowDay({ ...trip.days[index], stops: [...displayedStops(trip, index), stop] }, targetDate)
    update(current => ({ ...current, days: current.days.map(item => item.id === target ? flowed.day : { ...item, stops: item.stops.filter(s => s.id !== stop.id) }), unassigned: [...(current.unassigned ?? []), ...flowed.unassigned] }))
    setDayId(target)
    setNotice(flowed.unassigned.length ? 'Điểm chưa đủ thời gian được giữ trong Chưa phân bổ.' : '')
  }
  const assignPending = (item: UnassignedStop) => {
    try { const success = addPlaceToTrip(trip.id, item.place, day.id); setNotice(success ? '' : 'Chưa đủ thời gian trong ngày này.') } catch (error) { setNotice(error instanceof Error ? error.message : 'Chưa thêm được địa điểm.') }
  }
  return <div className="travel-page planner-detail"><Link className="travel-back" to="/trips"><ArrowLeft size={16} />Lịch trình của tôi</Link>
    <header className="travel-page-header"><div><p className="travel-eyebrow">CHUYẾN ĐI CỦA BẠN</p><h1>{trip.name}</h1><p>{trip.days.length} ngày · {assignedIds.size} điểm dừng</p><p>{dateLabel(trip.startDate)} → {dateLabel(endDateOf(trip))}</p></div><div className="travel-header-actions"><MockBadge /><span className={`planner-status ${trip.status ?? 'draft'}`}>{statusLabels[trip.status ?? 'draft']}</span><button className="travel-secondary" onClick={() => setEditingTrip(true)}><Pencil size={15} />Chỉnh sửa chuyến đi</button></div></header>
    {storageWarning && <p role="status" className="travel-storage-warning">Chưa lưu được thay đổi trên thiết bị.</p>}
    {notice && <p className="planner-notice" role="status">{notice}</p>}
    <div className="planner-workspace"><section className="planner-timeline" aria-label="Timeline chuyến đi">
      <div className="planner-day-tabs" role="tablist" aria-label="Ngày của chuyến đi">{trip.days.map((item, index) => <button role="tab" key={item.id} aria-selected={item.id === day.id} onClick={() => { setDayId(item.id); setNotice('') }}>Ngày {index + 1}<small>{trip.startDate ? dateLabel(addDays(trip.startDate, index)) : 'Chưa chọn ngày'}</small></button>)}</div>
      <div className="planner-day-heading"><div><h2>Ngày {selectedIndex + 1}</h2><span>{paceLabels[trip.pace ?? 'balanced']}</span></div><button className="travel-secondary" onClick={() => setAddingDay(day.id)}><Plus size={15} />Thêm địa điểm</button></div>
      <div className="planner-weather"><WeatherIcon size={18} /><span>{weather.isFetching ? 'Đang tải thời tiết…' : dayWeather ? `${dayWeather.low}–${dayWeather.high}°C · ${dayWeather.condition === 'rainy' ? 'Có mưa' : dayWeather.condition === 'sunny' ? 'Trời nắng' : 'Nhiều mây'}` : 'Chưa có thời tiết cho ngày này'}</span></div>
      <section aria-label={`Ngày ${selectedIndex + 1}`} className="planner-day-content">{!stops.length ? <TravelEmpty title="Ngày này còn trống"><button className="travel-secondary" onClick={() => setAddingDay(day.id)}>Thêm từ địa điểm đã lưu</button></TravelEmpty> : <ol className="planner-stops">{stops.map((stop, index) => {
        const previous = stops[index - 1]?.place.coordinates
        const distance = hasCoordinates(previous) && hasCoordinates(stop.place.coordinates) ? haversine(previous, stop.place.coordinates) : null
        return <li key={stop.id} className="planner-stop"><div className="planner-stop-time"><time>{stop.startTime}</time><span>{index + 1}</span></div><div className="planner-stop-body"><div className="planner-stop-main"><button className="travel-stop-photo" aria-label={`Xem ${stop.place.name}`} onClick={() => setActive(stop.place)}><TravelImage src={stop.place.images[0]} alt={stop.place.name} /></button><div><button className="travel-place-name" onClick={() => setActive(stop.place)}>{stop.place.name}</button><p>{stop.place.address ?? stop.place.provinceName}</p><span className="planner-duration"><Clock3 size={12} />{stop.durationMinutes} phút · đến {clock(timeMinutes(stop.startTime!)! + stop.durationMinutes!)}</span>{stop.event && <span className="planner-event">{stop.event.title}</span>}</div></div>
          {distance !== null && <p className="planner-distance">{distance.toLocaleString('vi-VN', { maximumFractionDigits: 1 })} km đường chim bay từ điểm trước</p>}
          <input className="planner-note" aria-label={`Ghi chú ${stop.place.name}`} placeholder="Thêm ghi chú…" maxLength={500} value={stop.note} onChange={e => update(current => ({ ...current, days: current.days.map(item => ({ ...item, stops: item.stops.map(s => s.id === stop.id ? { ...s, note: e.target.value } : s) })) }))} />
          <div className="planner-stop-actions"><select aria-label={`Chuyển ngày cho ${stop.place.name}`} value={day.id} onChange={e => moveDay(stop, e.target.value)}>{trip.days.map((item, i) => <option key={item.id} value={item.id}>Ngày {i + 1}</option>)}</select><div><button className="travel-icon" aria-label={`Chỉnh sửa giờ ${stop.place.name}`} onClick={() => setEditingStop(stop)}><Pencil size={14} /></button>{[-1, 1].map(direction => <button className="travel-icon" key={direction} aria-label={`${direction < 0 ? 'Đưa lên' : 'Đưa xuống'} ${stop.place.name}`} disabled={Boolean(stop.event) || index + direction < 0 || index + direction >= stops.length || Boolean(stops[index + direction]?.event)} onClick={() => { const ordered = [...stops]; [ordered[index], ordered[index + direction]] = [ordered[index + direction], ordered[index]]; applyOrder(ordered) }}>{direction < 0 ? <ArrowUp size={14} /> : <ArrowDown size={14} />}</button>)}<button className="travel-icon" aria-label={`Bỏ ${stop.place.name} khỏi lịch trình`} onClick={() => update(current => ({ ...current, days: current.days.map(item => ({ ...item, stops: item.stops.filter(s => s.id !== stop.id) })) }))}><Trash2 size={14} /></button></div></div>
        </div></li>
      })}</ol>}</section>
      <button className="travel-secondary travel-add-day" disabled={trip.days.length >= 14} onClick={() => update(addTripDay)}><Plus size={17} />Thêm ngày</button>
      <section className="planner-unassigned" aria-label="Địa điểm chưa phân bổ"><h2>Chưa phân bổ <span>{trip.unassigned?.length ?? 0}</span></h2>{!trip.unassigned?.length ? <p>Tất cả địa điểm đã có ngày đi.</p> : trip.unassigned.map(item => <div key={item.id}><strong>{item.event?.title ?? item.place.name}</strong><p>{item.reason}</p><button className="travel-secondary" disabled={Boolean(item.event && item.event.date !== date)} onClick={() => assignPending(item)}>Thêm vào ngày {selectedIndex + 1}</button></div>)}</section>
    </section><aside className="planner-map-panel" aria-label="Bản đồ chuyến đi"><ProvinceMap selectedName={provinceName} onSelect={() => {}} readOnly /><details className="planner-info"><summary><Info size={15} />Thông tin lịch trình</summary><p>Khoảng cách là đường chim bay, không phải đường bộ. Giờ và thời lượng là gợi ý; dành 30 phút nghỉ giữa các điểm. Đổi thứ tự sẽ sắp lại giờ trong ngày. Bản đồ hiển thị địa phương, chưa hỗ trợ tọa độ từng điểm.</p>{(trip.plannerWarnings ?? []).map(warning => <p key={warning}>{warning}</p>)}</details></aside></div>
    {active && <PlaceDetailDrawer place={active} onClose={() => setActive(null)} />}
    {editingTrip && <CreateTripDialog trip={trip} onClose={() => setEditingTrip(false)} />}
    {editingStop && <StopEditor stop={editingStop} others={stops.filter(stop => stop.id !== editingStop.id)} onSave={next => update(current => ({ ...current, days: current.days.map(item => item.id === day.id ? { ...item, stops: stops.map(stop => stop.id === next.id ? next : stop).sort((a, b) => timeMinutes(a.startTime!)! - timeMinutes(b.startTime!)!) } : item) }))} onClose={() => setEditingStop(null)} />}
    {addingDay && <Modal title="Thêm địa điểm đã lưu" onClose={() => setAddingDay(null)}><div className="travel-choose-places">{available.length ? available.map(place => <button key={place.id} onClick={() => { try { addPlaceToTrip(trip.id, place, addingDay); setAddingDay(null); setNotice('') } catch (error) { setNotice(error instanceof Error ? error.message : 'Chưa thêm được địa điểm.') } }}><TravelImage src={place.images[0]} alt={place.name} /><span><strong>{place.name}</strong><small>{place.provinceName ?? 'Chưa có địa phương'}</small></span><Plus size={17} /></button>) : <TravelEmpty title="Chưa có địa điểm phù hợp trong Saved"><Link className="travel-secondary" to="/saved" onClick={() => setAddingDay(null)}>Xem địa điểm đã lưu</Link></TravelEmpty>}</div></Modal>}
  </div>
}
