import type { DataMode, TravelPlace, TravelTrip, TripPace, TripStatus, TripStop, UnassignedStop } from '../types/travel'
import { addDays, clock, overlaps, provinceKey, reflowDay, stopDuration, timeMinutes, tripDates, validDate } from './itineraryEngine'

export type TripConfiguration = { name: string; provinceId: string; provinceName: string; startDate: string; endDate: string; pace: TripPace; status: TripStatus }
export function endDateOf(trip: TravelTrip): string | null {
  return trip.endDate ?? (trip.startDate && validDate(trip.startDate) ? addDays(trip.startDate, trip.days.length - 1) : null)
}
export function tripScope(trip: TravelTrip): string {
  if (trip.provinceId) return trip.provinceId
  const places = [...trip.days.flatMap(day => day.stops.map(stop => stop.place)), ...(trip.unassigned ?? []).map(item => item.place)]
  const keys = [...new Set(places.map(provinceKey))]
  return keys.length === 1 ? keys[0] : ''
}
export function configurationErrors(value: TripConfiguration, places: TravelPlace[], mode: DataMode): string[] {
  const errors = []
  if (!value.name.trim()) errors.push('Nhập tên chuyến đi.')
  if (!value.provinceId) errors.push('Chọn tỉnh thành.')
  if (!tripDates(value.startDate, value.endDate).length) errors.push('Ngày đi phải hợp lệ, từ 1 đến 14 ngày và ngày kết thúc không trước ngày bắt đầu.')
  if (places.some(place => place.mode !== mode || provinceKey(place) !== value.provinceId)) errors.push('Chỉ chọn địa điểm thuộc tỉnh thành của chuyến đi.')
  return errors
}
export function tripPlaces(trip: TravelTrip): TravelPlace[] {
  return [...new Map([...trip.days.flatMap(day => day.stops.map(stop => stop.place)), ...(trip.unassigned ?? []).map(item => item.place)].map(place => [place.id, place])).values()]
}
/** Optional metadata is additive: old v1 trips remain readable and retain stops. */
export function configureExistingTrip(trip: TravelTrip, config: TripConfiguration, selected: TravelPlace[]): TravelTrip {
  const dates = tripDates(config.startDate, config.endDate)
  const selectedIds = new Set(selected.map(place => place.id))
  const days = dates.map((date, i) => ({ id: trip.days[i]?.id ?? `${trip.id}:day:${date}`, stops: [] as TripStop[] }))
  const pending: UnassignedStop[] = []
  const seen = new Set<string>()
  for (let i = 0; i < trip.days.length; i++) for (const stop of trip.days[i].stops) {
    if (!selectedIds.has(stop.place.id) || seen.has(stop.place.id)) continue
    seen.add(stop.place.id)
    const target = stop.event ? dates.indexOf(stop.event.date) : i
    if (target < 0 || target >= days.length) pending.push({ id: stop.id, place: stop.place, event: stop.event, note: stop.note, reason: stop.event ? 'Sự kiện ngoài ngày đi.' : 'Ngày cũ nằm ngoài khoảng ngày mới.' })
    else days[target].stops.push(stop.event ? { ...stop, startTime: stop.event.startTime, durationMinutes: stop.event.durationMinutes } : stop)
  }
  for (const item of trip.unassigned ?? []) if (selectedIds.has(item.place.id) && !seen.has(item.place.id)) { pending.push(item); seen.add(item.place.id) }
  for (const place of selected) if (!seen.has(place.id)) pending.push({ id: `pending:${place.id}`, place, reason: 'Chưa sắp xếp ngày.' })
  const result = days.map((day, i) => {
    if (day.stops.some(stop => !stop.startTime)) {
      const flowed = reflowDay(day, dates[i]); pending.push(...flowed.unassigned); return flowed.day
    }
    const stops: TripStop[] = []
    for (const stop of day.stops) {
      if (overlaps(stops, stop)) pending.push({ id: stop.id, place: stop.place, event: stop.event, note: stop.note, reason: 'Giờ trùng lịch sau khi đổi ngày.' })
      else stops.push(stop)
    }
    return { ...day, stops: stops.sort((a, b) => timeMinutes(a.startTime!)! - timeMinutes(b.startTime!)!) }
  })
  return { ...trip, ...config, name: config.name.trim(), days: result, unassigned: pending }
}
export function displayedStops(trip: TravelTrip, dayIndex: number): TripStop[] {
  let cursor = 8 * 60
  return trip.days[dayIndex].stops.map(stop => {
    const start = timeMinutes(stop.startTime ?? '') ?? cursor
    const duration = stopDuration(stop)
    cursor = start + duration + 30
    return { ...stop, startTime: clock(start), durationMinutes: duration }
  })
}
export function cloneTrip(trip: TravelTrip): TravelTrip {
  const id = `${trip.mode}:trip:${crypto.randomUUID()}`
  return { ...structuredClone(trip), id, name: `${trip.name} (bản sao)`, status: 'draft', createdAt: new Date().toISOString(),
    days: trip.days.map((day, index) => ({ ...structuredClone(day), id: `${id}:day:${index + 1}`, stops: day.stops.map(stop => ({ ...structuredClone(stop), id: crypto.randomUUID() })) })),
    unassigned: (trip.unassigned ?? []).map(item => ({ ...structuredClone(item), id: crypto.randomUUID() })),
  }
}
