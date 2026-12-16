import { expect, it } from 'vitest'
import { mockPlaces } from '../mocks/travel'
import type { TravelEvent, TravelPlace, TravelWeather, TripStop } from '../types/travel'
import { addDays, generateItinerary, hasCoordinates, haversine, overlaps, reflowDay, timeMinutes, tripDates, validDate } from './itineraryEngine'

const provinceId = mockPlaces[0].provinceId!
const place = (id: string, longitude: number | null, extra: Partial<TravelPlace> = {}): TravelPlace => ({ ...mockPlaces[0], id,
  name: id, category: 'attraction', coordinates: longitude === null ? null : { latitude: 0, longitude }, indoor: false, durationMinutes: 60, ...extra })
const input = (places: TravelPlace[]) => ({ places, provinceId, startDate: '2026-12-18', endDate: '2026-12-18', pace: 'balanced' as const })
const event = (p: TravelPlace, id: string, date = '2026-12-18', startTime = '10:00'): TravelEvent => ({ id, provinceId,
  placeId: p.id, title: id, description: '', date, startTime, durationMinutes: 90 })
function assertNoOverlap(stops: TripStop[]) {
  for (const stop of stops) expect(overlaps(stops.filter(item => item.id !== stop.id), stop)).toBe(false)
}

it('computes symmetric straight-line distance, preserves zero coordinates and rejects invalid ones', () => {
  const a = { latitude: 0, longitude: 0 }, b = { latitude: 0, longitude: 1 }
  expect(haversine(a, a)).toBe(0)
  expect(haversine(a, b)).toBeCloseTo(111.195, 2)
  expect(haversine(a, b)).toBe(haversine(b, a))
  expect(hasCoordinates(a)).toBe(true)
  expect(hasCoordinates(null)).toBe(false)
  expect(hasCoordinates({ latitude: 91, longitude: 0 })).toBe(false)
  expect(() => haversine({ latitude: NaN, longitude: 0 }, b)).toThrow()
})

it('validates calendar dates, leap days, reversed ranges and the 14-day bound', () => {
  expect(validDate('2024-02-29')).toBe(true)
  expect(validDate('2026-02-29')).toBe(false)
  expect(validDate('2026-04-31')).toBe(false)
  expect(addDays('2024-02-28', 1)).toBe('2024-02-29')
  expect(tripDates('2026-12-18', '2026-12-17')).toEqual([])
  expect(tripDates('2026-12-01', '2026-12-14')).toHaveLength(14)
  expect(tripDates('2026-12-01', '2026-12-15')).toEqual([])
  expect(() => generateItinerary({ ...input([]), startDate: '' })).toThrow()
})

it('uses nearest neighbor and clusters close places into days, without mutating inputs', () => {
  const places = [place('a', 0), place('c', 10), place('b', .01), place('d', 10.01)]
  const before = structuredClone(places)
  const result = generateItinerary({ ...input(places), endDate: '2026-12-19' })
  expect(result.days[0].stops.map(s => s.place.id)).toEqual(['a', 'b'])
  expect(result.days[1].stops.map(s => s.place.id)).toEqual(['c', 'd'])
  expect(result.unassigned).toEqual([])
  expect(result).toEqual(generateItinerary({ ...input(places), endDate: '2026-12-19' }))
  expect(places).toEqual(before)
  for (const day of result.days) assertNoOverlap(day.stops)
})

it('retains selection order for manual arrangement rather than applying nearest neighbor', () => {
  const places = [place('a', 0), place('far', 10), place('near', .01)]
  expect(generateItinerary({ ...input(places), strategy: 'manual' }).days[0].stops.map(s => s.place.id)).toEqual(['a', 'far', 'near'])
  expect(generateItinerary(input(places)).days[0].stops.map(s => s.place.id)).toEqual(['a', 'near', 'far'])
})

it('prioritizes indoor places on the matching rainy day, not on a different day', () => {
  const places = [place('outdoor', 0), place('museum', 1, { indoor: true })]
  const rainy: TravelWeather = { id: 'rain', provinceId, date: '2026-12-18', low: 20, high: 25, condition: 'rainy' }
  expect(generateItinerary({ ...input(places), weather: [rainy] }).days[0].stops[0].place.id).toBe('museum')
  expect(generateItinerary({ ...input(places), weather: [{ ...rainy, date: '2026-12-19' }] }).days[0].stops[0].place.id).toBe('outdoor')
})

it('puts restaurants in meal windows and never overlaps neighboring stops', () => {
  const food = place('lunch', .02, { category: 'food', indoor: true })
  const result = generateItinerary(input([place('walk', 0, { durationMinutes: 180 }), food, place('park', .01, { durationMinutes: 180 })]))
  const stop = result.days[0].stops.find(s => s.place.id === food.id)!
  const start = timeMinutes(stop.startTime!)!
  expect([[480, 600], [690, 840], [1080, 1230]].some(([a, b]) => start >= a && start + stop.durationMinutes! <= b)).toBe(true)
  assertNoOverlap(result.days[0].stops)
})

it('pins events to their exact date and time and exposes conflicts or out-of-range events', () => {
  const a = place('event-a', 0), b = place('event-b', 1), c = place('event-c', 2)
  const events = [event(a, 'festival', '2026-12-19'), event(b, 'clash', '2026-12-19', '10:30'), event(c, 'outside', '2026-12-20')]
  const result = generateItinerary({ ...input([a, b, c]), endDate: '2026-12-19', events })
  expect(result.days[0].stops).toHaveLength(0)
  expect(result.days[1].stops[0].event?.id).toBe('festival')
  expect(result.days[1].stops[0].startTime).toBe('10:00')
  expect(result.unassigned.map(s => s.place.id).sort()).toEqual(['event-b', 'event-c'])
  expect(result.days.flatMap(day => day.stops).map(s => s.place.id)).not.toContain('event-c')
  assertNoOverlap(result.days[1].stops)
})

it('uses the preceding fixed event as the nearest-neighbor anchor after its time slot', () => {
  const far = place('far', 0), fixed = place('event-location', 10), near = place('near-event', 10.01)
  const result = generateItinerary({ ...input([far, fixed, near]), events: [event(fixed, 'morning', '2026-12-18', '08:00')] })
  expect(result.days[0].stops.map(s => s.place.id)).toEqual(['event-location', 'near-event', 'far'])
  assertNoOverlap(result.days[0].stops)
})

it('does not guess missing event hours or create a place absent from the selected data', () => {
  const a = place('a', 0)
  const result = generateItinerary({ ...input([a]), events: [{ ...event(a, 'unknown-time'), startTime: undefined }, event(place('not-selected', 2), 'absent')] })
  expect(result.days[0].stops).toHaveLength(0)
  expect(result.unassigned[0].place.id).toBe('a')
  expect(result.unassigned[0].reason).toContain('Chưa có giờ')
  expect(result.warnings).toHaveLength(1)
  const noDuration = generateItinerary({ ...input([a]), events: [{ ...event(a, 'unknown-duration'), durationMinutes: undefined }] })
  expect(noDuration.days[0].stops).toHaveLength(0)
  expect(noDuration.unassigned).toHaveLength(1)
})

it('deduplicates place identities, reports capacity overflow and keeps missing coordinates unknown', () => {
  const places = Array.from({ length: 8 }, (_, i) => place(String(i), i === 0 ? null : i))
  const result = generateItinerary({ ...input([...places, places[0]]), pace: 'relaxed' })
  expect(result.days[0].stops).toHaveLength(3)
  expect(result.unassigned).toHaveLength(5)
  const ids = [...result.days.flatMap(d => d.stops.map(s => s.place.id)), ...result.unassigned.map(s => s.place.id)]
  expect(new Set(ids).size).toBe(8)
  expect(result.warnings.some(w => w.includes('chưa có tọa độ'))).toBe(true)
  expect(() => generateItinerary(input([{ ...places[0], provinceId: 'another' }]))).toThrow('địa phương')
  expect(() => generateItinerary(input([places[0], { ...places[1], mode: 'production' }]))).toThrow('chế độ')
})

it('handles empty data and durations that cannot fit without inventing replacements', () => {
  expect(generateItinerary(input([])).days[0].stops).toEqual([])
  const result = generateItinerary(input([place('impossible', 0, { durationMinutes: 900 })]))
  expect(result.days[0].stops).toEqual([])
  expect(result.unassigned.map(s => s.place.id)).toEqual(['impossible'])
})

it('reflows a manual reorder without losing IDs/notes and refuses events on the wrong day', () => {
  const a = place('a', 0), b = place('b', 1)
  const day = { id: 'day', stops: [
    { id: 'b-stop', place: b, note: 'Giữ ghi chú' },
    { id: 'a-stop', place: a, note: '', event: event(a, 'fixed') },
  ] }
  const correct = reflowDay(day, '2026-12-18')
  expect(correct.day.stops.find(s => s.id === 'b-stop')?.note).toBe('Giữ ghi chú')
  expect(correct.day.stops.find(s => s.id === 'a-stop')?.startTime).toBe('10:00')
  assertNoOverlap(correct.day.stops)
  const wrong = reflowDay(day, '2026-12-19')
  expect(wrong.unassigned[0].event?.id).toBe('fixed')
})
