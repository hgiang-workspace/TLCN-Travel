import type { Coordinates, TravelEvent, TravelPlace, TravelWeather, TripDay, TripPace, TripStop, UnassignedStop } from '../types/travel'

export const paceCapacity: Record<TripPace, number> = { relaxed: 3, balanced: 5, discovery: 7 }
export const BREAK_MINUTES = 30
const DAY_START = 8 * 60, DAY_END = 20 * 60 + 30
export function validDate(value: string): boolean {
  return /^\d{4}-\d{2}-\d{2}$/.test(value) && Number.isFinite(Date.parse(value + 'T00:00:00Z'))
    && new Date(value + 'T00:00:00Z').toISOString().slice(0, 10) === value
}
export function addDays(date: string, count: number): string {
  if (!validDate(date)) return ''
  const value = new Date(date + 'T00:00:00Z')
  value.setUTCDate(value.getUTCDate() + count)
  return value.toISOString().slice(0, 10)
}
export function tripDates(start: string, end: string): string[] {
  if (!validDate(start) || !validDate(end) || end < start) return []
  const count = Math.round((Date.parse(end + 'T00:00:00Z') - Date.parse(start + 'T00:00:00Z')) / 86400000) + 1
  return count > 14 ? [] : Array.from({ length: count }, (_, i) => addDays(start, i))
}
export function todayDate() {
  const now = new Date()
  return `${now.getFullYear()}-${String(now.getMonth() + 1).padStart(2, '0')}-${String(now.getDate()).padStart(2, '0')}`
}
export function timeMinutes(value: string): number | null {
  if (!/^([01]\d|2[0-3]):[0-5]\d$/.test(value)) return null
  const [hours, minutes] = value.split(':').map(Number)
  return hours * 60 + minutes
}
export const clock = (value: number) => `${String(Math.floor(value / 60)).padStart(2, '0')}:${String(value % 60).padStart(2, '0')}`
export const provinceKey = (place: TravelPlace) => place.provinceId ?? (place.provinceName ? `name:${place.provinceName}` : 'unknown')
export function hasCoordinates(value: Coordinates | null | undefined): value is Coordinates {
  return Boolean(value && Number.isFinite(value.latitude) && Number.isFinite(value.longitude)
    && Math.abs(value.latitude) <= 90 && Math.abs(value.longitude) <= 180)
}
/** Great-circle kilometres. Never a road distance or a travel-time estimate. */
export function haversine(a: Coordinates, b: Coordinates): number {
  if (!hasCoordinates(a) || !hasCoordinates(b)) throw new Error('Tọa độ không hợp lệ.')
  const radians = (degrees: number) => degrees * Math.PI / 180
  const lat = radians(b.latitude - a.latitude), lon = radians(b.longitude - a.longitude)
  const h = Math.sin(lat / 2) ** 2 + Math.cos(radians(a.latitude)) * Math.cos(radians(b.latitude)) * Math.sin(lon / 2) ** 2
  return 6371 * 2 * Math.atan2(Math.sqrt(Math.min(1, h)), Math.sqrt(Math.max(0, 1 - h)))
}
export function stopDuration(stop: Pick<TripStop, 'place' | 'durationMinutes' | 'event'>): number {
  return stop.event?.durationMinutes ?? stop.durationMinutes ?? stop.place.durationMinutes ?? (stop.place.category === 'food' ? 60 : 90)
}
export function overlaps(stops: TripStop[], candidate: TripStop): boolean {
  const start = timeMinutes(candidate.startTime ?? '')
  if (start === null) return true
  const duration = stopDuration(candidate)
  if (!Number.isInteger(duration) || duration < 15 || duration > 480 || start + duration > 24 * 60) return true
  return stops.some(stop => {
    const other = timeMinutes(stop.startTime ?? '')
    return other !== null && start < other + stopDuration(stop) && start + duration > other
  })
}
function availableStart(place: TravelPlace, duration: number, stops: TripStop[], cursor: number): number | null {
  if (!Number.isInteger(duration) || duration < 15 || duration > 480) return null
  const windows = place.category === 'food' ? [[480, 600], [690, 840], [1080, 1230]] : [[DAY_START, DAY_END]]
  const intervals = [...stops].filter(s => timeMinutes(s.startTime ?? '') !== null).sort((a, b) => timeMinutes(a.startTime!)! - timeMinutes(b.startTime!)!)
  for (const [from, to] of windows) {
    let start = Math.max(from, cursor)
    for (const other of intervals) {
      const otherStart = timeMinutes(other.startTime!)!, otherEnd = otherStart + stopDuration(other)
      if (start + duration + BREAK_MINUTES <= otherStart) break
      if (start < otherEnd + BREAK_MINUTES && start + duration + BREAK_MINUTES > otherStart) start = otherEnd + BREAK_MINUTES
    }
    if (start + duration <= to) return start
  }
  return null
}
export type ItineraryInput = {
  places: TravelPlace[]; provinceId: string; startDate: string; endDate: string
  pace: TripPace; weather?: TravelWeather[]; events?: TravelEvent[]; strategy?: 'suggested' | 'manual'
}
export type ItineraryResult = { days: TripDay[]; unassigned: UnassignedStop[]; warnings: string[] }

export function generateItinerary(input: ItineraryInput): ItineraryResult {
  const dates = tripDates(input.startDate, input.endDate)
  if (!dates.length) throw new Error('Chọn ngày hợp lệ, tối đa 14 ngày và ngày kết thúc không trước ngày bắt đầu.')
  const unique = [...new Map(input.places.map(place => [place.id, place])).values()]
  const mode = unique[0]?.mode
  if (unique.some(place => provinceKey(place) !== input.provinceId || place.mode !== mode)) throw new Error('Các địa điểm phải thuộc cùng địa phương và cùng chế độ dữ liệu.')
  const days: TripDay[] = dates.map(date => ({ id: `day:${date}`, stops: [] }))
  const unassigned: UnassignedStop[] = [], warnings: string[] = []
  const reserved = new Set<string>()
  const capacity = paceCapacity[input.pace]
  const byId = new Map(unique.map(place => [place.id, place]))
  for (const event of [...(input.events ?? [])].sort((a, b) => a.date.localeCompare(b.date) || (a.startTime ?? '').localeCompare(b.startTime ?? '') || a.id.localeCompare(b.id))) {
    const place = byId.get(event.placeId)
    if (!place) { warnings.push(`Sự kiện ${event.title} không thuộc danh sách địa điểm đã chọn.`); continue }
    if (reserved.has(place.id)) { warnings.push(`Chỉ xếp một lần địa điểm ${place.name}.`); continue }
    reserved.add(place.id)
    const dayIndex = dates.indexOf(event.date)
    const item = { id: `event:${event.id}`, place, event, note: '', startTime: event.startTime, durationMinutes: event.durationMinutes }
    let reason = ''
    if (event.provinceId !== input.provinceId) reason = 'Sự kiện ngoài địa phương đã chọn.'
    else if (dayIndex < 0) reason = 'Sự kiện ngoài ngày đi.'
    else if (!event.startTime || !event.durationMinutes) reason = 'Chưa có giờ hoặc thời lượng sự kiện.'
    else if (days[dayIndex].stops.length >= capacity) reason = 'Ngày này đã đủ điểm theo nhịp độ.'
    else if (overlaps(days[dayIndex].stops, item)) reason = 'Giờ sự kiện trùng lịch hoặc vượt ngày tổ chức.'
    if (reason) unassigned.push({ id: item.id, place, event, reason })
    else days[dayIndex].stops.push(item)
  }
  let remaining = unique.filter(place => !reserved.has(place.id))
  if (remaining.some(place => !hasCoordinates(place.coordinates))) warnings.push('Một số địa điểm chưa có tọa độ; giữ thứ tự chọn khi không tính được khoảng cách.')
  let previousAnchor: Coordinates | undefined
  for (let dayIndex = 0; dayIndex < days.length; dayIndex++) {
    const day = days[dayIndex]
    const target = Math.min(capacity, day.stops.length + Math.ceil(remaining.length / (days.length - dayIndex)))
    let cursor = DAY_START
    let anchor = previousAnchor
    if (!anchor) anchor = remaining.find(place => hasCoordinates(place.coordinates))?.coordinates ?? undefined
    const rainy = input.weather?.some(w => w.date === dates[dayIndex] && w.provinceId === input.provinceId && w.condition === 'rainy') ?? false
    while (remaining.length && day.stops.length < target) {
      const candidates = remaining.map((place, index) => {
        const duration = stopDuration({ place })
        const start = availableStart(place, duration, day.stops, cursor)
        const preceding = start === null ? undefined : [...day.stops].filter(stop => {
          const time = timeMinutes(stop.startTime ?? '')
          return time !== null && time + stopDuration(stop) <= start
        }).sort((a, b) => timeMinutes(a.startTime!)! - timeMinutes(b.startTime!)!).at(-1)?.place.coordinates
        const reference = hasCoordinates(preceding) ? preceding : anchor
        const distance = reference && hasCoordinates(place.coordinates) ? haversine(reference, place.coordinates) : Number.POSITIVE_INFINITY
        return { place, index, start, distance, rain: rainy && place.indoor !== true ? 1 : 0 }
      }).filter((c): c is typeof c & { start: number } => c.start !== null)
      if (!candidates.length) break
      candidates.sort((a, b) => input.strategy === 'manual' ? a.index - b.index
        : a.start - b.start || a.rain - b.rain || a.distance - b.distance || a.index - b.index)
      const chosen = candidates[0]
      const stop: TripStop = { id: `stop:${dates[dayIndex]}:${chosen.place.id}`, place: chosen.place, note: '', startTime: clock(chosen.start), durationMinutes: stopDuration({ place: chosen.place }) }
      day.stops.push(stop)
      cursor = chosen.start + stop.durationMinutes! + BREAK_MINUTES
      if (hasCoordinates(chosen.place.coordinates)) anchor = chosen.place.coordinates
      remaining = remaining.filter(place => place.id !== chosen.place.id)
    }
    day.stops.sort((a, b) => timeMinutes(a.startTime!)! - timeMinutes(b.startTime!)!)
    const last = day.stops.at(-1)?.place.coordinates
    previousAnchor = hasCoordinates(last) ? last : undefined
  }
  for (const place of remaining) unassigned.push({ id: `pending:${place.id}`, place, reason: 'Chưa đủ thời gian hoặc số điểm trong nhịp độ đã chọn.' })
  return { days, unassigned, warnings: [...new Set(warnings)] }
}

/** Reflow an explicitly ordered day, keeping fixed events and all original IDs/notes. */
export function reflowDay(day: TripDay, date: string): { day: TripDay; unassigned: UnassignedStop[] } {
  const stops: TripStop[] = [], unassigned: UnassignedStop[] = []
  for (const stop of day.stops.filter(item => item.event)) {
    const normalized = { ...stop, startTime: stop.event!.startTime, durationMinutes: stop.event!.durationMinutes }
    if (!stop.event!.startTime || !stop.event!.durationMinutes || stop.event!.date !== date || overlaps(stops, normalized)) unassigned.push({ id: stop.id, place: stop.place, event: stop.event, note: stop.note, reason: 'Sự kiện không phù hợp ngày hoặc giờ đang chọn.' })
    else stops.push(normalized)
  }
  let cursor = DAY_START
  for (const stop of day.stops.filter(item => !item.event)) {
    const duration = stopDuration(stop), start = availableStart(stop.place, duration, stops, cursor)
    if (start === null) unassigned.push({ id: stop.id, place: stop.place, note: stop.note, reason: 'Chưa đủ thời gian trong ngày.' })
    else { stops.push({ ...stop, startTime: clock(start), durationMinutes: duration }); cursor = start + duration + BREAK_MINUTES }
  }
  stops.sort((a, b) => timeMinutes(a.startTime!)! - timeMinutes(b.startTime!)!)
  return { day: { ...day, stops }, unassigned }
}
