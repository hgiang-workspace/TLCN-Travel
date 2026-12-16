import { useEffect, useSyncExternalStore } from 'react'
import { currentDataMode, travelService } from '../services/travelService'
import type { DataMode, PlaceCategory, TravelPlace, TravelTrip } from '../types/travel'
import { cloneTrip, configurationErrors, configureExistingTrip, tripScope } from '../services/tripPlanner'
import type { TripConfiguration } from '../services/tripPlanner'
import { generateItinerary, provinceKey, reflowDay, todayDate, addDays } from '../services/itineraryEngine'
import type { ItineraryInput } from '../services/itineraryEngine'

export const LEGACY_SAVED_KEY = 'travel-explorer-saved-places'
export const travelStorageKey = (mode: DataMode) => `travel-intelligence:${mode}:travel:v1`
type TravelState = { version: 1; saved: TravelPlace[]; trips: TravelTrip[]; migratedLegacy: true; seededTrips: boolean; sampleLoadFailed: boolean; storageWarning: boolean }
const listeners = new Set<() => void>()
const cache = new Map<DataMode, { raw: string | null; state: TravelState }>()
const emit = () => listeners.forEach(listener => listener())
const object = (value: unknown): value is Record<string, unknown> => Boolean(value && typeof value === 'object' && !Array.isArray(value))
const strings = (value: unknown): string[] => Array.isArray(value) ? value.filter((x): x is string => typeof x === 'string') : []
function uniquePlaces(places: TravelPlace[]) {
  const result = new Map<string, TravelPlace>()
  for (const place of places) {
    const previous = result.get(place.id)
    result.set(place.id, previous ? { ...previous, sourceUrl: previous.sourceUrl ?? place.sourceUrl,
      images: [...new Set([...previous.images, ...place.images])], tags: [...new Set([...previous.tags, ...place.tags])],
    } : place)
  }
  return [...result.values()]
}

export function fromLegacyPlace(value: unknown): TravelPlace | null {
  if (!object(value) || typeof value.id !== 'string' || typeof value.name !== 'string' || typeof value.demo !== 'boolean') return null
  const mode: DataMode = value.demo ? 'mock' : 'production'
  const categories: Record<string, PlaceCategory> = { 'Tham quan': 'attraction', 'Ẩm thực': 'food', 'Ăn uống': 'food', 'Lưu trú': 'stay' }
  const aliases: Record<string, string> = { 'demo-xuan-huong': 'mock:place:lam-dong:xuan-huong', 'demo-lang-biang': 'mock:place:lam-dong:lang-biang' }
  const province = typeof value.province === 'string' ? value.province : null
  const provinceIds: Record<string, string> = { 'Đà Nẵng': 'mock:province:da-nang', 'Lâm Đồng': 'mock:province:lam-dong', 'An Giang': 'mock:province:an-giang' }
  const image = typeof value.image === 'string' ? value.image : ''
  const images = [...new Set([...strings(value.images), ...(image ? [mode === 'mock' && !image.startsWith('/') && !/^https?:\/\//.test(image) ? `/figma/explore/${image}` : image] : [])])]
  const food = object(value.food) ? value.food : null
  return { id: aliases[value.id] ?? value.id, mode, name: value.name,
    provinceId: mode === 'mock' && province ? provinceIds[province] ?? null : null, provinceName: province,
    category: typeof value.category === 'string' ? categories[value.category] ?? null : null,
    address: value.source === 'foody' && typeof value.description === 'string' ? value.description : null,
    description: typeof value.description === 'string' ? value.description : '', images,
    rating: food && typeof food.rating === 'number' ? food.rating : null,
    reviewCount: food && typeof food.reviewCount === 'number' ? food.reviewCount : null,
    tags: strings(value.aspects), sourceUrl: typeof value.sourceUrl === 'string' ? value.sourceUrl : undefined,
    source: value.source === 'foody' ? 'foody' : mode === 'mock' ? 'mock' : 'legacy',
  }
}

function validPlace(value: unknown, mode: DataMode): value is TravelPlace {
  return object(value) && value.mode === mode && typeof value.id === 'string'
    && typeof value.name === 'string' && typeof value.description === 'string'
    && Array.isArray(value.tags) && value.tags.every(tag => typeof tag === 'string')
    && Array.isArray(value.images) && value.images.every(image => typeof image === 'string')
}
function validTrip(value: unknown, mode: DataMode): value is TravelTrip {
  return object(value) && value.mode === mode && typeof value.id === 'string'
    && typeof value.name === 'string' && Array.isArray(value.days) && value.days.length > 0
    && value.days.every(day => object(day) && typeof day.id === 'string' && Array.isArray(day.stops)
      && day.stops.every(stop => object(stop) && typeof stop.id === 'string' && typeof stop.note === 'string' && validPlace(stop.place, mode)))
}

function write(mode: DataMode, state: TravelState) {
  const key = travelStorageKey(mode)
  try {
    const next = { ...state, storageWarning: false }
    const raw = JSON.stringify(next)
    localStorage.setItem(key, raw)
    cache.set(mode, { raw, state: next })
  } catch {
    cache.set(mode, { raw: cache.get(mode)?.raw ?? null, state: { ...state, storageWarning: true } })
  }
}

export function getTravelSnapshot(mode: DataMode): TravelState {
  let raw: string | null
  try { raw = localStorage.getItem(travelStorageKey(mode)) } catch { return cache.get(mode)?.state ?? initialize(mode) }
  const previous = cache.get(mode)
  if (previous && raw === previous.raw) return previous.state
  if (raw) {
    try {
      const parsed: unknown = JSON.parse(raw)
      if (!object(parsed) || parsed.version !== 1 || !Array.isArray(parsed.saved) || !Array.isArray(parsed.trips)) throw new Error('unsupported')
      const saved = parsed.saved.filter((p): p is TravelPlace => validPlace(p, mode))
      const trips = parsed.trips.filter((t): t is TravelTrip => validTrip(t, mode))
      if (saved.length !== parsed.saved.length || trips.length !== parsed.trips.length) {
        localStorage.setItem(`${travelStorageKey(mode)}:recovery`, raw)
      }
      const state: TravelState = { version: 1, saved: uniquePlaces(saved), trips,
        migratedLegacy: true, seededTrips: parsed.seededTrips === true, sampleLoadFailed: false, storageWarning: false }
      cache.set(mode, { raw, state })
      return state
    } catch {
      try { localStorage.setItem(`${travelStorageKey(mode)}:recovery`, raw) } catch { /* Keep original until a user action can persist. */ }
    }
  }
  return initialize(mode)
}

function initialize(mode: DataMode): TravelState {
  let legacy: unknown = []
  try { legacy = JSON.parse(localStorage.getItem(LEGACY_SAVED_KEY) ?? '[]') } catch { /* Never erase the legacy key. */ }
  const converted = (Array.isArray(legacy) ? legacy : []).map(fromLegacyPlace).filter((p): p is TravelPlace => p !== null && p.mode === mode)
  const state: TravelState = { version: 1, saved: uniquePlaces(converted), trips: [], migratedLegacy: true, seededTrips: mode === 'production', sampleLoadFailed: false, storageWarning: false }
  write(mode, state)
  return cache.get(mode)!.state
}

function change(mode: DataMode, update: (state: TravelState) => TravelState) {
  write(mode, update(getTravelSnapshot(mode)))
  emit()
}
function subscribe(listener: () => void) {
  listeners.add(listener)
  const onStorage = (event: StorageEvent) => {
    if (!event.key || event.key.startsWith('travel-intelligence:')) listener()
  }
  window.addEventListener('storage', onStorage)
  return () => { listeners.delete(listener); window.removeEventListener('storage', onStorage) }
}

export function useTravelState(mode: DataMode = currentDataMode()) {
  const state = useSyncExternalStore(subscribe, () => getTravelSnapshot(mode))
  useEffect(() => {
    if (mode !== 'mock' || state.seededTrips || state.sampleLoadFailed) return
    let cancelled = false
    void travelService.getSampleTrips().then(trips => {
      if (cancelled || getTravelSnapshot(mode).seededTrips) return
      change(mode, current => ({ ...current, trips: [...current.trips, ...trips.filter(t => !current.trips.some(existing => existing.id === t.id))], seededTrips: true, sampleLoadFailed: false }))
    }).catch(() => { if (!cancelled) change(mode, current => ({ ...current, sampleLoadFailed: true })) })
    return () => { cancelled = true }
  }, [mode, state.seededTrips, state.sampleLoadFailed])
  return state
}
export function retrySampleTrips() {
  change('mock', current => ({ ...current, sampleLoadFailed: false }))
}

export function toggleSaved(place: TravelPlace) {
  change(place.mode, state => ({ ...state, saved: state.saved.some(p => p.id === place.id)
    ? state.saved.filter(p => p.id !== place.id) : [...state.saved, place] }))
}
const newId = () => globalThis.crypto.randomUUID()
export function createTrip(name: string, places: TravelPlace[], dayCount = 3, mode: DataMode = currentDataMode()) {
  if (places.some(p => p.mode !== mode)) throw new Error('Mixed data modes')
  const id = `${mode}:trip:${newId()}`
  const unique = [...new Map(places.map(p => [p.id, p])).values()]
  const count = Math.max(1, Math.min(14, dayCount))
  const size = Math.max(1, Math.ceil(unique.length / count))
  const trip: TravelTrip = { id, mode, name: name.trim() || 'Chuyến đi mới', startDate: null, createdAt: new Date().toISOString(),
    days: Array.from({ length: count }, (_, i) => ({ id: `${id}:day:${i + 1}`, stops: unique.slice(i * size, (i + 1) * size).map(place => ({ id: newId(), place, note: '' })) })),
  }
  change(mode, state => ({ ...state, trips: [trip, ...state.trips] }))
  return id
}
export function updateTrip(id: string, update: (trip: TravelTrip) => TravelTrip, mode: DataMode = currentDataMode()) {
  change(mode, state => ({ ...state, trips: state.trips.map(trip => trip.id === id ? update(trip) : trip) }))
}
export function addPlaceToTrip(tripId: string, place: TravelPlace, dayId?: string) {
  updateTrip(tripId, trip => {
    if (trip.days.some(day => day.stops.some(stop => stop.place.id === place.id))) return trip
    const scope = tripScope(trip)
    if (scope && scope !== provinceKey(place)) throw new Error('Địa điểm ngoài tỉnh thành của chuyến đi.')
    const targetIndex = dayId ? trip.days.findIndex(day => day.id === dayId) : 0
    if (targetIndex < 0) return trip
    const previous = trip.unassigned?.find(item => item.place.id === place.id)
    if (previous?.event && (!trip.startDate || addDays(trip.startDate, targetIndex) !== previous.event.date)) throw new Error('Sự kiện chỉ được xếp đúng ngày tổ chức.')
    const pending = (trip.unassigned ?? []).filter(item => item.place.id !== place.id)
    return { ...trip, unassigned: pending, days: trip.days.map((day, index) => {
      if (!(dayId ? day.id === dayId : index === 0)) return day
      const candidate = { ...day, stops: [...day.stops, { id: previous?.id ?? newId(), place, note: previous?.note ?? '', event: previous?.event, startTime: previous?.event?.startTime, durationMinutes: previous?.event?.durationMinutes }] }
      if (!trip.startDate) return candidate
      const flowed = reflowDay(candidate, addDays(trip.startDate, index))
      pending.push(...flowed.unassigned)
      return flowed.day
    }) }
  }, place.mode)
  return getTravelSnapshot(place.mode).trips.find(trip => trip.id === tripId)?.days.some(day => day.stops.some(stop => stop.place.id === place.id)) ?? false
}
export function saveConfiguredTrip(config: TripConfiguration, input: ItineraryInput, trip?: TravelTrip) {
  const mode = trip?.mode ?? currentDataMode()
  const errors = configurationErrors(config, input.places, mode)
  if (errors.length) throw new Error(errors.join(' '))
  if (config.startDate !== input.startDate || config.endDate !== input.endDate || config.provinceId !== input.provinceId) throw new Error('Ngày đi hoặc địa phương chưa nhất quán.')
  if (trip && input.strategy === 'manual') {
    const updated = configureExistingTrip(trip, config, input.places)
    updateTrip(trip.id, () => updated, trip.mode)
    return trip.id
  }
  const result = generateItinerary(input)
  const id = trip?.id ?? `${mode}:trip:${newId()}`
  const notes = new Map([...(trip?.days.flatMap(day => day.stops.map(stop => [stop.place.id, stop.note] as const)) ?? []), ...(trip?.unassigned ?? []).map(item => [item.place.id, item.note ?? ''] as const)])
  const next: TravelTrip = { id, mode, ...config, name: config.name.trim(), createdAt: trip?.createdAt ?? new Date().toISOString(),
    days: result.days.map((day, i) => ({ ...day, id: `${id}:day:${i + 1}`, stops: day.stops.map(stop => ({ ...stop, note: notes.get(stop.place.id) ?? '' })) })),
    unassigned: result.unassigned.map(item => ({ ...item, note: notes.get(item.place.id) ?? '' })), plannerWarnings: result.warnings,
  }
  change(mode, state => ({ ...state, trips: trip ? state.trips.map(item => item.id === id ? next : item) : [next, ...state.trips] }))
  return id
}
export function duplicateTrip(id: string, mode: DataMode = currentDataMode()) {
  const source = getTravelSnapshot(mode).trips.find(trip => trip.id === id)
  if (!source) return null
  const next = cloneTrip(source)
  change(mode, state => ({ ...state, trips: [next, ...state.trips] }))
  return next.id
}
export function deleteTrip(id: string, mode: DataMode = currentDataMode()) {
  change(mode, state => ({ ...state, trips: state.trips.filter(trip => trip.id !== id) }))
}
export function addTripDay(trip: TravelTrip): TravelTrip {
  const start = trip.startDate ?? todayDate()
  return { ...trip, startDate: start, endDate: addDays(start, trip.days.length), days: [...trip.days, { id: newId(), stops: [] }] }
}
