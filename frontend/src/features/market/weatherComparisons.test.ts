import { expect, it } from 'vitest'
import { eventColor, eventsInMonth, eventWeatherWindow, monthIndex, monthKey, pairWeatherTrends, sourceLabel } from './weatherComparisons'
import type { WeatherEvent } from './weatherComparisons'

const weather = [{ period_start: '2025-05-01', temperature_mean_c: 25, rain_sum_mm: 0, expected_days: 31, available_days: 31 }]
const event = (id: string, start: string, end: string): WeatherEvent => ({
  event_sk: id, geo_id: 'fixture', event_name: id, start_date: start, end_date: end, source_url: 'https://example.com/fixture',
})

it('pairs exact calendar months, preserving observed zero interest/rain without imputing absent months', () => {
  const pairs = pairWeatherTrends(weather, [
    { period_start: '2025-05-01', interest_score: 0 },
    { period_start: '2025-06-01', interest_score: 80 },
  ])
  expect(pairs).toEqual([{ month: '2025-05', interest_score: 0, temperature_mean_c: 25, rain_sum_mm: 0 }])
})

it('shows three months before and after the complete event span without filling absent weather', () => {
  const data = eventWeatherWindow([event('a', '2025-05-03', '2025-05-06')], weather)
  expect(data.map(row => row.month)).toEqual(['2025-02', '2025-03', '2025-04', '2025-05', '2025-06', '2025-07', '2025-08'])
  expect(data[0].rain_sum_mm).toBeNull()
  expect(data[3].rain_sum_mm).toBe(0)
})

it('retains both overlapping events and treats multi-day events within a month as that month', () => {
  const events = [event('a', '2025-05-03', '2025-05-06'), event('b', '2025-05-10', '2025-06-10')]
  expect(eventsInMonth(events, monthIndex('2025-05'))).toHaveLength(2)
  expect(eventsInMonth(events, monthIndex('2025-06')).map(row => row.event_sk)).toEqual(['b'])
  const data = eventWeatherWindow(events, weather, 2)
  expect(data[0].month).toBe('2025-03')
  expect(data.at(-1)?.month).toBe('2025-08')
})

it('keeps month numbering correct over year boundaries and handles no events', () => {
  expect(monthKey(monthIndex('2025-12') + 1)).toBe('2026-01')
  expect(eventWeatherWindow([], weather)).toEqual([])
  expect(eventWeatherWindow([event('a', '2025-12-20', '2026-01-03')], [], 2).map(row => row.month))
    .toEqual(['2025-10', '2025-11', '2025-12', '2026-01', '2026-02', '2026-03'])
})

it('does not use spelling or city/province guesses as exact label matches', () => {
  expect(sourceLabel('  HÀ NỘI ')).toBe(sourceLabel('Hà Nội'))
  expect(sourceLabel('Ha Noi')).not.toBe(sourceLabel('Hà Nội'))
  expect(sourceLabel('Đà Lạt')).not.toBe(sourceLabel('Lâm Đồng'))
})

it('does not repeat colors when a geography has more than eight events', () => {
  expect(new Set(Array.from({ length: 20 }, (_, index) => eventColor(index))).size).toBe(20)
})
