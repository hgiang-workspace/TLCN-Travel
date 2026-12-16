import { beforeEach, afterEach, expect, it, vi } from 'vitest'
import { mockEvents, mockPlaces } from '../mocks/travel'
import { configureExistingTrip, endDateOf } from '../services/tripPlanner'
import type { TripConfiguration } from '../services/tripPlanner'

let store: typeof import('./travelStore')
const config: TripConfiguration = { name: 'Hai ngày ở biển', provinceId: mockPlaces[0].provinceId!, provinceName: 'Đà Nẵng', startDate: '2026-12-18', endDate: '2026-12-19', pace: 'balanced', status: 'planned' }
const selection = [mockPlaces[0], mockPlaces[1], mockPlaces[2]]
const input = { ...config, places: selection, strategy: 'suggested' as const }
beforeEach(async () => { vi.resetModules(); vi.stubEnv('VITE_USE_MOCK_DATA', 'true'); localStorage.clear(); store = await import('./travelStore') })
afterEach(() => vi.unstubAllEnvs())

it('persists a generated itinerary and retains its place snapshots after unsaving and reload', async () => {
  store.toggleSaved(selection[0])
  const id = store.saveConfiguredTrip(config, input)
  const trip = store.getTravelSnapshot('mock').trips.find(t => t.id === id)!
  expect(trip.days).toHaveLength(2)
  expect(trip.days.flatMap(day => day.stops)).toHaveLength(3)
  expect(trip.days.flatMap(day => day.stops).every(stop => stop.startTime && stop.durationMinutes)).toBe(true)
  store.toggleSaved(selection[0])
  vi.resetModules()
  const refreshed = await import('./travelStore')
  const loaded = refreshed.getTravelSnapshot('mock')
  expect(loaded.saved).toHaveLength(0)
  expect(loaded.trips[0].days.flatMap(day => day.stops).map(stop => stop.place.id)).toContain(selection[0].id)
  expect(loaded.trips[0].startDate).toBe('2026-12-18')
  expect(endDateOf(loaded.trips[0])).toBe('2026-12-19')
})

it('duplicates with independent trip/day/stop IDs and deletes only the chosen trip', () => {
  store.toggleSaved(selection[0])
  const id = store.saveConfiguredTrip(config, input)
  const copyId = store.duplicateTrip(id)!
  let trips = store.getTravelSnapshot('mock').trips
  const original = trips.find(t => t.id === id)!, copy = trips.find(t => t.id === copyId)!
  expect(copy.name).toBe(original.name + ' (bản sao)')
  expect(copy.days[0].id).not.toBe(original.days[0].id)
  expect(copy.days[0].stops[0].id).not.toBe(original.days[0].stops[0].id)
  store.updateTrip(copyId, t => ({ ...t, days: t.days.map((d, i) => i ? d : { ...d, stops: d.stops.map(s => ({ ...s, note: 'Chỉ bản sao' })) }) }))
  trips = store.getTravelSnapshot('mock').trips
  expect(trips.find(t => t.id === id)!.days[0].stops[0].note).toBe('')
  store.deleteTrip(copyId)
  expect(store.getTravelSnapshot('mock').trips.map(t => t.id)).toEqual([id])
  expect(store.getTravelSnapshot('mock').saved).toHaveLength(1)
})

it('preserves removed-day stops as unassigned when a date range becomes shorter', () => {
  const id = store.createTrip('Lịch cũ', selection, 3)
  const old = store.getTravelSnapshot('mock').trips.find(t => t.id === id)!
  const changed = configureExistingTrip(old, { ...config, endDate: config.startDate }, selection)
  expect(changed.days).toHaveLength(1)
  const preserved = [...changed.days.flatMap(day => day.stops.map(s => s.place.id)), ...changed.unassigned!.map(s => s.place.id)]
  expect(new Set(preserved).size).toBe(3)
  expect(changed.unassigned).toHaveLength(2)
})

it('keeps pending events fixed to their real fixture date when manually assigning them', () => {
  const source = mockEvents[1]
  const place = mockPlaces.find(p => p.id === source.placeId)!
  const oneDay = { ...config, endDate: config.startDate }
  const id = store.saveConfiguredTrip(oneDay, { ...oneDay, places: [place], events: [source], strategy: 'suggested' })
  let trip = store.getTravelSnapshot('mock').trips.find(t => t.id === id)!
  expect(trip.unassigned).toHaveLength(1)
  expect(() => store.addPlaceToTrip(id, place, trip.days[0].id)).toThrow('đúng ngày')
  const newConfig = { ...oneDay, startDate: source.date, endDate: source.date }
  store.saveConfiguredTrip(newConfig, { ...newConfig, places: [place], strategy: 'manual' }, trip)
  trip = store.getTravelSnapshot('mock').trips.find(t => t.id === id)!
  store.addPlaceToTrip(id, place, trip.days[0].id)
  trip = store.getTravelSnapshot('mock').trips.find(t => t.id === id)!
  expect(trip.days[0].stops[0].event?.id).toBe(source.id)
  expect(trip.days[0].stops[0].startTime).toBe(source.startTime)
  expect(trip.unassigned).toHaveLength(0)
})

it('refuses out-of-province and mixed-mode records without changing storage', () => {
  expect(() => store.saveConfiguredTrip(config, { ...input, places: [mockPlaces[10]] })).toThrow('tỉnh thành')
  expect(() => store.saveConfiguredTrip(config, { ...input, places: [{ ...selection[0], mode: 'production' }] })).toThrow('tỉnh thành')
  expect(store.getTravelSnapshot('mock').trips).toHaveLength(0)
})
