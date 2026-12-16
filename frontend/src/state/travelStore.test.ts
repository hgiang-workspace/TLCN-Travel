import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { mockPlaces } from '../mocks/travel'
import type { TravelPlace } from '../types/travel'

let store: typeof import('./travelStore')
beforeEach(async () => {
  vi.resetModules()
  localStorage.clear()
  vi.stubEnv('VITE_USE_MOCK_DATA', 'true')
  store = await import('./travelStore')
})
afterEach(() => { vi.restoreAllMocks(); vi.unstubAllEnvs() })

it('isolates modes and migrates legacy records once without deleting original data', async () => {
  const legacy = [
    { id: 'demo-xuan-huong', name: 'Hồ Xuân Hương', demo: true, province: 'Lâm Đồng', category: 'Tham quan', description: 'Bản minh họa cũ', aspects: ['Yên tĩnh'], image: '2a2c05ce358edd1d.png' },
    { id: 'real-1', name: 'Địa điểm thật', demo: false, description: 'Nguồn cũ', aspects: [], sourceUrl: 'https://example.org/source' },
    { id: 'real-1', name: 'Địa điểm thật', demo: false, description: 'Nguồn cũ', aspects: [] },
    { invalid: true },
  ]
  const raw = JSON.stringify(legacy)
  localStorage.setItem(store.LEGACY_SAVED_KEY, raw)
  const mock = store.getTravelSnapshot('mock')
  const production = store.getTravelSnapshot('production')
  expect(mock.saved).toHaveLength(1)
  expect(mock.saved[0].id).toBe('mock:place:lam-dong:xuan-huong')
  expect(production.saved).toHaveLength(1)
  expect(production.saved[0].mode).toBe('production')
  expect(production.saved[0].sourceUrl).toBe('https://example.org/source')
  expect(localStorage.getItem(store.LEGACY_SAVED_KEY)).toBe(raw)
  expect(store.travelStorageKey('mock')).not.toBe(store.travelStorageKey('production'))
  store.toggleSaved(mock.saved[0])
  vi.resetModules()
  const refreshed = await import('./travelStore')
  expect(refreshed.getTravelSnapshot('mock').saved).toHaveLength(0)
  expect(refreshed.getTravelSnapshot('production').saved).toHaveLength(1)
  expect(localStorage.getItem(store.LEGACY_SAVED_KEY)).toBe(raw)
})

it('saves each identity once, toggles removal, and survives a fresh module instance', async () => {
  store.toggleSaved(mockPlaces[0])
  store.toggleSaved(mockPlaces[1])
  expect(store.getTravelSnapshot('mock').saved).toHaveLength(2)
  vi.resetModules()
  const refreshed = await import('./travelStore')
  expect(refreshed.getTravelSnapshot('mock').saved.map(p => p.id)).toEqual([mockPlaces[0].id, mockPlaces[1].id])
  refreshed.toggleSaved(mockPlaces[0])
  expect(refreshed.getTravelSnapshot('mock').saved.map(p => p.id)).toEqual([mockPlaces[1].id])
  expect(refreshed.getTravelSnapshot('production').saved).toEqual([])
})

it('creates linked trips, deduplicates stops and retains notes after reload', async () => {
  const id = store.createTrip('Biển và cà phê', [mockPlaces[0], mockPlaces[0], mockPlaces[1]], 2)
  let trip = store.getTravelSnapshot('mock').trips[0]
  expect(trip.id).toBe(id)
  expect(trip.days).toHaveLength(2)
  expect(trip.days.flatMap(d => d.stops)).toHaveLength(2)
  store.addPlaceToTrip(id, mockPlaces[0], trip.days[1].id)
  expect(store.getTravelSnapshot('mock').trips[0].days.flatMap(d => d.stops)).toHaveLength(2)
  store.addPlaceToTrip(id, mockPlaces[2], trip.days[1].id)
  store.updateTrip(id, current => ({ ...current, days: current.days.map((day, i) => i ? day : { ...day, stops: day.stops.map(stop => ({ ...stop, note: 'Ghé buổi sáng' })) }) }))
  vi.resetModules()
  const refreshed = await import('./travelStore')
  trip = refreshed.getTravelSnapshot('mock').trips[0]
  expect(trip.days[0].stops[0].note).toBe('Ghé buổi sáng')
  expect(trip.days[1].stops.map(s => s.place.id)).toContain(mockPlaces[2].id)
  expect(() => store.createTrip('Không trộn', [{ ...mockPlaces[0], mode: 'production' } as TravelPlace])).toThrow('Mixed data modes')
})

it('preserves corrupt storage as a recovery copy and remains usable without persistence', () => {
  localStorage.setItem(store.travelStorageKey('mock'), '{broken')
  expect(store.getTravelSnapshot('mock').saved).toEqual([])
  expect(localStorage.getItem(`${store.travelStorageKey('mock')}:recovery`)).toBe('{broken')
  vi.spyOn(Storage.prototype, 'setItem').mockImplementation(() => { throw new Error('quota') })
  store.toggleSaved(mockPlaces[0])
  expect(store.getTravelSnapshot('mock').saved[0].id).toBe(mockPlaces[0].id)
  expect(store.getTravelSnapshot('mock').storageWarning).toBe(true)
})
